//! One queue of the disk and the thread that serves it.
//!
//! The thread touches the machine's memory and its ring only inside a step ([`Shared::step`]), and each step is short: it
//! takes one request, copies one part, or answers. A shut waits for the step under way and holds off the next. Everything
//! that may take longer (the volume, the scratch) is done between steps, and its request counts as under way.

use std::collections::VecDeque;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use virtio_queue::desc::split::Descriptor;
use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes, GuestAddress};
use vmm_sys_util::eventfd::EventFd;

use super::request::{self, IN, Request, Runs, Status};
use super::store::Place;
use super::volume::{PART, Ring};
use super::{SECTOR, Shared};
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::virtio::Interrupt;
use crate::vm::virtio::ring::{self, Stop};

/// How much of a write goes into the scratch, and into the save, in one piece.
const PIECE: usize = 1 << 20;

/// How long a queue told to stop waits for the volume to answer what it was asked.
const PATIENCE: Duration = if cfg!(test) {
    Duration::from_millis(500)
} else {
    Duration::from_secs(30)
};

/// What a shut looks at: everything of the queue that is the machine's.
pub struct Lane {
    /// Which start of the device this is of: a thread of one before finds itself gone.
    pub start: u64,
    pub queue: Queue,
    pub interrupt: Interrupt,
    pub memory: GuestMemoryMmap,
    /// The first descriptors of the requests taken and not answered, in the order they were taken.
    pub under_way: Vec<u16>,
}

impl Lane {
    fn answer(&mut self, head: u16, written: u32) {
        if let Err(error) = self.queue.add_used(&self.memory, head, written) {
            tracing::warn!(%error, "cannot answer a block's request");
        }
        if let Some(at) = self.under_way.iter().position(|taken| *taken == head) {
            self.under_way.remove(at);
        }
        // In the same step: a save that knows of the answer also knows that it was told.
        if self.queue.needs_notification(&self.memory).unwrap_or(true) {
            self.interrupt.trigger();
        }
    }

    fn finish(&mut self, head: u16, at: GuestAddress, status: Status, written: u64) {
        let _ = self.memory.write_obj(status as u8, at);
        let written = if status == Status::Done { written } else { 0 };
        self.answer(head, u32::try_from(written + 1).unwrap_or(u32::MAX));
    }
}

/// The machine reset the device, or started it anew: this thread's requests are nobody's.
#[derive(Debug)]
pub struct Gone;

/// A read whose sectors, some of them, are asked of the volume.
struct Reading {
    head: u16,
    status: GuestAddress,
    data: Runs,
    left: usize,
    well: bool,
}

impl Reading {
    fn finish(&self, lane: &mut Lane) {
        let status = match self.well {
            true => Status::Done,
            false => Status::Failed,
        };
        lane.finish(self.head, self.status, status, self.data.length());
    }
}

/// A part of a read to ask the volume for.
struct Part {
    reading: usize,
    sector: u64,
    from: u64,
    length: usize,
}

pub struct Serving {
    pub shared: Arc<Shared>,
    pub index: usize,
    pub start: u64,
    pub kick: EventFd,
    pub stop: Stop,
}

impl Serving {
    /// Serves the queue until it is told to stop and nothing is under way, or its device is reset.
    pub fn run(self) {
        let mut ring = self.shared.volume.rings()[self.index]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut desk = Desk {
            serving: &self,
            ring: &mut ring,
            readings: Vec::new(),
            parts: VecDeque::new(),
            asked: Vec::new(),
            buffer: Vec::new(),
        };
        if desk.serve().is_err() {
            tracing::debug!(
                queue = self.index,
                "a kept block's queue ends with its device's reset"
            );
        }
        ring.forget();
    }

    fn step<T>(&self, step: impl FnOnce(&mut Lane) -> T) -> Result<T, Gone> {
        self.shared.step(self.index, self.start, step)
    }
}

struct Desk<'a> {
    serving: &'a Serving,
    ring: &'a mut Ring,
    /// Reads under way, each in a place of its own.
    readings: Vec<Option<Reading>>,
    /// What waits for a place in the volume's ring.
    parts: VecDeque<Part>,
    /// The parts asked for, each at its place in the volume's ring.
    asked: Vec<Option<Part>>,
    buffer: Vec<u8>,
}

impl Desk<'_> {
    fn serve(&mut self) -> Result<(), Gone> {
        self.again()?;
        let mut stopping: Option<Instant> = None;
        loop {
            while let Some(done) = self.ring.done() {
                self.answered(done.part, done.asker.is_some(), done.well)?;
            }
            self.ask();
            if stopping.is_none() && self.serving.stop.is_set() {
                stopping = Some(Instant::now());
            }
            match stopping {
                None => {
                    if self.take()? {
                        continue;
                    }
                }
                Some(since) => {
                    if self.readings.iter().all(Option::is_none) || since.elapsed() > PATIENCE {
                        return Ok(());
                    }
                }
            }
            if self.ring.soon() {
                continue;
            }
            if self.ring.wait_for_more() {
                let stop = match stopping {
                    None => self.serving.stop.fd(),
                    Some(_) => -1,
                };
                wait([self.serving.kick.as_raw_fd(), self.ring.fd(), stop]);
            }
            // A kick that comes once the queue stops is for whoever serves it next.
            if stopping.is_none() {
                let _ = self.serving.kick.read();
            }
            self.ring.hear();
        }
    }

    /// Does again, before anything else, what was under way in the save the machine goes on from.
    fn again(&mut self) -> Result<(), Gone> {
        let heads = self.serving.step(|lane| lane.under_way.clone())?;
        for head in heads {
            let chain = self
                .serving
                .step(|lane| request::again(&lane.memory, &lane.queue, head))?;
            match chain {
                Some(chain) => self.begin(head, &chain)?,
                None => tracing::warn!(
                    queue = self.serving.index,
                    head,
                    "a request that was under way in the save is no request the ring could have given: it is left unanswered"
                ),
            }
        }
        Ok(())
    }

    /// Takes one request from the ring; false when there is none.
    fn take(&mut self) -> Result<bool, Gone> {
        let taken = self.serving.step(|lane| {
            let Lane { queue, memory, .. } = lane;
            if !ring::reachable(queue, &*memory) {
                return None;
            }
            loop {
                if let Some(chain) = queue.pop_descriptor_chain(&*memory) {
                    let head = chain.head_index();
                    let Some(chain) = ring::parts(chain, queue.size()) else {
                        ring::wrong(
                            queue,
                            "a request links more parts than the queue has places",
                        );
                        return None;
                    };
                    lane.under_way.push(head);
                    return Some((head, chain));
                }
                // Asked to be told of the next one, the ring may have one already.
                if !matches!(queue.enable_notification(&*memory), Ok(true)) {
                    return None;
                }
            }
        })?;
        let Some((head, chain)) = taken else {
            return Ok(false);
        };
        self.begin(head, &chain)?;
        Ok(true)
    }

    fn begin(&mut self, head: u16, chain: &[Descriptor]) -> Result<(), Gone> {
        let shared = &self.serving.shared;
        let asked = self.serving.step(|lane| {
            let asked = request::read(&lane.memory, chain, shared.store.sectors, &shared.id);
            match asked {
                None => lane.answer(head, 0),
                Some(request::Asked {
                    request: Request::Answered(status, written),
                    status: at,
                }) => lane.finish(head, at, status, u64::from(written)),
                asked => return asked,
            }
            None
        })?;
        let Some(request::Asked { request, status }) = asked else {
            return Ok(());
        };
        match request {
            Request::In { sector, data } => self.read(head, status, sector, data),
            Request::Out { sector, data } => {
                let length = data.length();
                let pieces = (0..length).step_by(PIECE).map(|from| {
                    let size = (length - from).min(PIECE as u64) as usize;
                    (sector + from / SECTOR, size, Some((&data, from)))
                });
                self.write(head, status, pieces)
            }
            Request::Zero(ranges) => {
                let most = PIECE as u64 / SECTOR;
                let pieces = ranges.iter().flat_map(|(sector, count)| {
                    (0..*count).step_by(most as usize).map(move |from| {
                        let size = (count - from).min(most) * SECTOR;
                        (sector + from, size as usize, None)
                    })
                });
                self.write(head, status, pieces)
            }
            Request::Answered(..) => Ok(()),
        }
    }

    /// Writes pieces, each from where the request's data is in the machine's memory, or zeroes. The last one is told to the
    /// next save in the same step that answers the request: a save has either both or neither.
    fn write<'r>(
        &self,
        head: u16,
        status: GuestAddress,
        pieces: impl Iterator<Item = (u64, usize, Option<(&'r Runs, u64)>)>,
    ) -> Result<(), Gone> {
        let store = &self.serving.shared.store;
        let mut pieces = pieces.peekable();
        let mut outcome = Status::Done;
        while let Some((sector, size, from)) = pieces.next() {
            while !store.has_room() && !self.serving.stop.is_set() {
                store.wait();
            }
            let mut data = vec![0; size];
            if let Some((runs, from)) = from {
                for (part, into) in data.chunks_mut(PART).enumerate() {
                    let from = from + (part * PART) as u64;
                    let copied = self
                        .serving
                        .step(|lane| runs.gather(&lane.memory, from, into))?;
                    if copied.is_err() {
                        outcome = Status::Failed;
                    }
                }
            }
            if outcome == Status::Failed {
                break;
            }
            match store.lay(sector, data) {
                Ok(laid) if pieces.peek().is_none() => {
                    return self.serving.step(|lane| {
                        laid.tell();
                        lane.finish(head, status, Status::Done, 0);
                    });
                }
                Ok(laid) => self.serving.step(|_| laid.tell())?,
                Err(error) => {
                    tracing::error!(%error, sector, "cannot keep what a machine wrote to its disk");
                    outcome = Status::Failed;
                    break;
                }
            }
        }
        self.serving
            .step(|lane| lane.finish(head, status, outcome, 0))
    }

    fn read(
        &mut self,
        head: u16,
        status: GuestAddress,
        sector: u64,
        data: Runs,
    ) -> Result<(), Gone> {
        let store = &self.serving.shared.store;
        let end = sector + data.length() / SECTOR;
        let place = match self.readings.iter().position(Option::is_none) {
            Some(place) => place,
            None => {
                self.readings.push(None);
                self.readings.len() - 1
            }
        };
        let (mut at, mut left, mut well) = (sector, 0, true);
        while at < end {
            let (from, upto) = store.place(at, end);
            let mut part = at;
            while part < upto {
                let length = ((upto - part) * SECTOR).min(PART as u64) as usize;
                let offset = (part - sector) * SECTOR;
                if from == Place::Volume {
                    self.parts.push_back(Part {
                        reading: place,
                        sector: part,
                        from: offset,
                        length,
                    });
                    left += 1;
                } else {
                    self.buffer.resize(length, 0);
                    match store.read(from, part, &mut self.buffer) {
                        Ok(()) => {
                            let buffer = &self.buffer;
                            well &= self
                                .serving
                                .step(|lane| data.scatter(&lane.memory, offset, buffer))?
                                .is_ok();
                        }
                        Err(error) => {
                            tracing::error!(%error, sector = part, "cannot read back what a machine wrote to its disk");
                            well = false;
                        }
                    }
                }
                part += length as u64 / SECTOR;
            }
            at = upto;
        }
        let reading = Reading {
            head,
            status,
            data,
            left,
            well,
        };
        if left == 0 {
            return self.serving.step(|lane| reading.finish(lane));
        }
        self.readings[place] = Some(reading);
        self.ask();
        Ok(())
    }

    /// Asks the volume for as many of the waiting parts as its ring has places for.
    fn ask(&mut self) {
        while !self.parts.is_empty() {
            let Some(place) = self.ring.part() else {
                break;
            };
            let Some(part) = self.parts.pop_front() else {
                break;
            };
            if let Err(error) =
                self.ring
                    .ask(place, IN, part.sector, part.length, Some(part.reading))
            {
                // Only this vmm's own memory is written: it cannot fail but by a mistake of ours.
                tracing::error!(error = format!("{error:#}"), "cannot ask the volume");
            }
            let place = usize::from(place);
            if self.asked.len() <= place {
                self.asked.resize_with(place + 1, || None);
            }
            self.asked[place] = Some(part);
        }
        self.ring.tell();
    }

    /// The volume answered a part: `ours` is false for one that a thread before this asked for.
    fn answered(&mut self, place: u16, ours: bool, well: bool) -> Result<(), Gone> {
        let part = self
            .asked
            .get_mut(usize::from(place))
            .and_then(Option::take)
            .filter(|_| ours);
        let reading = part
            .as_ref()
            .and_then(|part| self.readings[part.reading].as_mut());
        let (Some(part), Some(reading)) = (part, reading) else {
            self.ring.give_back(place);
            return Ok(());
        };
        let (source, at) = (self.ring.memory(), self.ring.data(place));
        reading.left -= 1;
        reading.well &= well;
        let copied = self.serving.step(|lane| {
            if reading.well {
                let length = part.length as u64;
                reading.well = reading
                    .data
                    .scatter_from(&lane.memory, part.from, source, at, length)
                    .is_ok();
            }
            if reading.left == 0 {
                reading.finish(lane);
            }
        });
        if reading.left == 0 {
            self.readings[part.reading] = None;
        }
        self.ring.give_back(place);
        copied
    }
}

/// Waits until one of the events rings, a second at most.
pub fn wait(events: [RawFd; 3]) {
    let mut polled = events.map(|fd| libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    });
    // SAFETY: polled is a valid array of three pollfd that outlives the call; one below zero is passed over.
    unsafe { libc::poll(polled.as_mut_ptr(), 3, 1000) };
}

impl Shared {
    /// One short piece of work on the machine's memory and a queue of its, while the device is not shut.
    fn step<T>(
        &self,
        index: usize,
        start: u64,
        step: impl FnOnce(&mut Lane) -> T,
    ) -> Result<T, Gone> {
        // A shut that waits goes first: a lock alone would let this thread take it again and again.
        if self.shutting.load(Ordering::SeqCst) {
            drop(self.door.lock().unwrap_or_else(PoisonError::into_inner));
        }
        let mut lane = self.lane(index);
        match lane.as_mut() {
            Some(lane) if lane.start == start => Ok(step(lane)),
            _ => Err(Gone),
        }
    }
}
