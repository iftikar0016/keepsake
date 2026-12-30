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

use super::request::{self, FLUSH, IN, OUT, RANGE, Request, Runs, Status, UNMAP, WRITE_ZEROES};
use super::store::Place;
use super::volume::{Done, PART, Ring};
use super::{SECTOR, Shared};
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::virtio::Interrupt;
use crate::vm::virtio::ring::{self, Stop};

/// How much of a write goes into the scratch, and into the save, in one piece.
const PIECE: usize = 1 << 20;

/// How many parts may wait for a place in the volume's ring before no more requests are taken: 64 MiB of writes.
const WAITING: usize = 1024;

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

/// The machine reset the device, or started it anew: this thread's requests are nobody's. Or they are left to the next one.
#[derive(Debug)]
pub struct Gone;

/// A request of which some parts are asked of the volume.
struct Reading {
    head: u16,
    status: GuestAddress,
    /// Where a read's data goes; nothing for any other.
    data: Runs,
    left: usize,
    well: bool,
    /// For one that goes to the volume too (`Through`): the runs of sectors it has taken.
    through: Option<Vec<(u64, u64)>>,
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

/// A part of a request to ask the volume for.
struct Part {
    reading: usize,
    kind: u32,
    sector: u64,
    /// Where it belongs in a read's data.
    from: u64,
    length: usize,
    /// What it carries, for any other.
    data: Vec<u8>,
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
        desk.leave();
        ring.forget();
    }

    fn step<T>(&self, step: impl FnOnce(&mut Lane) -> T) -> Result<T, Gone> {
        self.shared.step(self.index, self.start, step)
    }
}

struct Desk<'a> {
    serving: &'a Serving,
    ring: &'a mut Ring,
    /// The requests under way with the volume, each in a place of its own.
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
                self.answered(done)?;
            }
            self.ask();
            if stopping.is_none() && self.serving.stop.is_set() {
                stopping = Some(Instant::now());
            }
            match stopping {
                None => {
                    if self.parts.len() < WAITING && self.take()? {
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
        let through = &shared.through;
        let asked = self.serving.step(|lane| {
            let asked = request::read(&lane.memory, chain, shared.store.sectors, &shared.id)
                .or_else(|| {
                    lane.answer(head, 0);
                    None
                })?;
            // Within the step: a save has the request under way, or it is one of after that save.
            let on = through.on.load(Ordering::SeqCst);
            match asked.request {
                Request::Answered(status, written) => {
                    lane.finish(head, asked.status, status, u64::from(written));
                    None
                }
                // What is written is in the next save, and nothing the machine says after this answer leaves before two
                // keepers have that save on their disks (rule 2): more than a flush promises.
                Request::Flush if !on => {
                    lane.finish(head, asked.status, Status::Done, 0);
                    None
                }
                Request::In { .. } => Some((asked, false)),
                _ => {
                    through.asked.fetch_add(usize::from(on), Ordering::SeqCst);
                    Some((asked, on))
                }
            }
        })?;
        let Some((request::Asked { request, status }, on)) = asked else {
            return Ok(());
        };
        let through = match (&request, on) {
            (_, false) => None,
            (Request::Out { sector, data }, true) => {
                Some(vec![(*sector, sector + data.length() / SECTOR)])
            }
            (Request::Zero(ranges), true) => Some(
                ranges
                    .iter()
                    .map(|(sector, count)| (*sector, sector + count))
                    .collect(),
            ),
            (_, true) => Some(Vec::new()),
        };
        match request {
            Request::In { sector, data } => self.read(head, status, sector, data),
            Request::Out { sector, data } => {
                let length = data.length();
                let pieces = (0..length).step_by(PIECE).map(|from| {
                    let size = (length - from).min(PIECE as u64) as usize;
                    (sector + from / SECTOR, size, Some((&data, from)))
                });
                self.write(head, status, pieces, through)
            }
            Request::Zero(ranges) => {
                let most = PIECE as u64 / SECTOR;
                let pieces = ranges.iter().flat_map(|(sector, count)| {
                    (0..*count).step_by(most as usize).map(move |from| {
                        let size = (count - from).min(most) * SECTOR;
                        (sector + from, size as usize, None)
                    })
                });
                self.write(head, status, pieces, through)
            }
            Request::Flush => {
                let place = self.place(Reading {
                    head,
                    status,
                    data: Runs::default(),
                    left: 1,
                    well: true,
                    through,
                });
                self.parts.push_back(Part {
                    reading: place,
                    kind: FLUSH,
                    sector: 0,
                    from: 0,
                    length: 0,
                    data: Vec::new(),
                });
                self.ask();
                Ok(())
            }
            Request::Answered(..) => Ok(()),
        }
    }

    /// Writes pieces, each from where the request's data is in the machine's memory, or zeroes. The last one is told to the
    /// next save in the same step that answers the request: a save has either both or neither.
    ///
    /// With `through` they go to the volume too, and the request is answered once that has answered all of them. Until then
    /// it is under way in every save, which may have some of its pieces: whoever goes on does it again.
    fn write<'r>(
        &mut self,
        head: u16,
        status: GuestAddress,
        pieces: impl Iterator<Item = (u64, usize, Option<(&'r Runs, u64)>)>,
        through: Option<Vec<(u64, u64)>>,
    ) -> Result<(), Gone> {
        let place = match through {
            None => None,
            Some(runs) => Some(self.goes_through(head, status, runs)?),
        };
        let serving = self.serving;
        let store = &serving.shared.store;
        let mut pieces = pieces.peekable();
        let mut outcome = Status::Done;
        while let Some((sector, size, from)) = pieces.next() {
            while !self.has_room() {
                store.wait();
                self.hear()?;
            }
            let mut data = vec![0; size];
            if let Some((runs, from)) = from {
                for (part, into) in data.chunks_mut(PART).enumerate() {
                    let from = from + (part * PART) as u64;
                    let copied = serving.step(|lane| runs.gather(&lane.memory, from, into))?;
                    if copied.is_err() {
                        outcome = Status::Failed;
                    }
                }
            }
            if outcome == Status::Failed {
                break;
            }
            if let Some(place) = place {
                match from {
                    Some(_) => self.asks(place, sector, &data),
                    None => self.asks_for_zeroes(place, sector, size),
                }
            }
            match store.lay(sector, data) {
                Ok(laid) if place.is_none() && pieces.peek().is_none() => {
                    return serving.step(|lane| {
                        laid.tell();
                        lane.finish(head, status, Status::Done, 0);
                    });
                }
                Ok(laid) => serving.step(|_| laid.tell())?,
                Err(error) => {
                    tracing::error!(%error, sector, "cannot keep what a machine wrote to its disk");
                    outcome = Status::Failed;
                    break;
                }
            }
        }
        let Some(place) = place else {
            return serving.step(|lane| lane.finish(head, status, outcome, 0));
        };
        self.ask();
        // The part that stood for the pieces still to come.
        let last = |reading: &mut Reading| reading.well &= outcome == Status::Done;
        self.part_done(place, last, |_, _| ())
    }

    /// Has a write wait until no other one that is under way with the volume touches the same sectors, and gives it its place.
    fn goes_through(
        &mut self,
        head: u16,
        status: GuestAddress,
        runs: Vec<(u64, u64)>,
    ) -> Result<usize, Gone> {
        let place = self.place(Reading {
            head,
            status,
            data: Runs::default(),
            left: 1,
            well: true,
            through: Some(Vec::new()),
        });
        let serving = self.serving;
        let began = Instant::now();
        while !serving.shared.through.takes(&runs) {
            serving.step(|_| ())?;
            if serving.stop.is_set() && began.elapsed() > PATIENCE {
                // The queue stops with it under way, as with any other that the volume does not answer.
                return Err(Gone);
            }
            // It may be one of this queue's own.
            self.hear()?;
            std::thread::sleep(Duration::from_micros(50));
        }
        if let Some(reading) = &mut self.readings[place] {
            reading.through = Some(runs);
        }
        Ok(place)
    }

    fn asks(&mut self, place: usize, sector: u64, data: &[u8]) {
        for (part, data) in data.chunks(PART).enumerate() {
            self.asks_for(Part {
                reading: place,
                kind: OUT,
                sector: sector + (part * PART) as u64 / SECTOR,
                from: 0,
                length: data.len(),
                data: data.to_vec(),
            });
        }
    }

    fn asks_for_zeroes(&mut self, place: usize, sector: u64, size: usize) {
        let mut range = [0; RANGE];
        range[..8].copy_from_slice(&sector.to_le_bytes());
        range[8..12].copy_from_slice(&((size as u64 / SECTOR) as u32).to_le_bytes());
        range[12..].copy_from_slice(&UNMAP.to_le_bytes());
        self.asks_for(Part {
            reading: place,
            kind: WRITE_ZEROES,
            sector: 0,
            from: 0,
            length: RANGE,
            data: range.to_vec(),
        });
    }

    fn asks_for(&mut self, part: Part) {
        if let Some(reading) = &mut self.readings[part.reading] {
            reading.left += 1;
        }
        self.parts.push_back(part);
    }

    fn place(&mut self, reading: Reading) -> usize {
        let place = match self.readings.iter().position(Option::is_none) {
            Some(place) => place,
            None => {
                self.readings.push(None);
                self.readings.len() - 1
            }
        };
        self.readings[place] = Some(reading);
        place
    }

    /// Whether the disk may change more before the next save. If not that save is asked for. A queue that is to stop goes on.
    fn has_room(&self) -> bool {
        let Shared {
            store,
            bell,
            through,
            ..
        } = &*self.serving.shared;
        let room = store.has_room(through.on.load(Ordering::SeqCst)) || self.serving.stop.is_set();
        if !room {
            bell.ring();
        }
        room
    }

    /// Waits until the next save has room for so much that is read into the machine's memory.
    fn fills(&self, bytes: usize) -> Result<(), Gone> {
        while !self.has_room() {
            self.serving.shared.store.wait();
            self.serving.step(|_| ())?;
        }
        self.serving.shared.store.filled(bytes);
        Ok(())
    }

    /// Takes in what the volume answered, and asks it for more, while a request waits for something else.
    fn hear(&mut self) -> Result<(), Gone> {
        while let Some(done) = self.ring.done() {
            self.answered(done)?;
        }
        self.ask();
        Ok(())
    }

    /// Before the thread ends: what was to go to the volume does, so that it has what the scratch has, whatever became of the
    /// request. One that the volume does not answer in time is counted until it does.
    fn leave(&mut self) {
        self.parts.retain(|part| part.kind != IN);
        let until = Instant::now() + PATIENCE;
        let writes = |desk: &Self| {
            let asked = desk.asked.iter().flatten();
            asked.filter(|part| part.kind != IN).count()
        };
        while !self.parts.is_empty() || writes(self) > 0 {
            if Instant::now() > until {
                break;
            }
            self.ask();
            while let Some(done) = self.ring.done() {
                self.asked_for(&done);
                self.ring.give_back(done.part);
            }
            if self.ring.wait_for_more() {
                wait([self.ring.fd(), -1, -1]);
            }
            self.ring.hear();
        }
        let through = &self.serving.shared.through;
        through.late.fetch_add(writes(self), Ordering::SeqCst);
        for reading in self.readings.drain(..).flatten() {
            if let Some(runs) = reading.through {
                through.done(&runs);
            }
        }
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
        let mut parts = Vec::new();
        let (mut at, mut well) = (sector, true);
        while at < end {
            let (from, upto) = store.place(at, end);
            let mut part = at;
            while part < upto {
                let length = ((upto - part) * SECTOR).min(PART as u64) as usize;
                let offset = (part - sector) * SECTOR;
                if from == Place::Volume {
                    parts.push((part, offset, length));
                } else {
                    self.fills(length)?;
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
            left: 0,
            well,
            through: None,
        };
        if parts.is_empty() {
            return self.serving.step(|lane| reading.finish(lane));
        }
        let place = self.place(reading);
        for (sector, from, length) in parts {
            self.asks_for(Part {
                reading: place,
                kind: IN,
                sector,
                from,
                length,
                data: Vec::new(),
            });
        }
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
            let laid = match part.data.is_empty() {
                true => Ok(()),
                false => (self.ring.memory())
                    .write_slice(&part.data, self.ring.data(place))
                    .map_err(anyhow::Error::from),
            };
            let asker = Some(part.reading);
            if let Err(error) = laid.and_then(|()| {
                self.ring
                    .ask(place, part.kind, part.sector, part.length, asker)
            }) {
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

    /// The part that the volume answered; none for one that a thread before this asked for.
    fn asked_for(&mut self, done: &Done) -> Option<Part> {
        if done.asker.is_none() {
            if !done.read {
                self.serving
                    .shared
                    .through
                    .late
                    .fetch_sub(1, Ordering::SeqCst);
            }
            return None;
        }
        self.asked.get_mut(usize::from(done.part))?.take()
    }

    /// The volume answered a part.
    fn answered(&mut self, done: Done) -> Result<(), Gone> {
        let Some(part) = self.asked_for(&done) else {
            self.ring.give_back(done.part);
            return Ok(());
        };
        if part.kind == IN {
            self.fills(part.length)?;
        }
        let (source, at) = (self.ring.memory().clone(), self.ring.data(done.part));
        let well = |reading: &mut Reading| reading.well &= done.well;
        let told = self.part_done(part.reading, well, |reading, lane| {
            if reading.well && part.kind == IN {
                let length = part.length as u64;
                reading.well = reading
                    .data
                    .scatter_from(&lane.memory, part.from, &source, at, length)
                    .is_ok();
            }
        });
        self.ring.give_back(done.part);
        told
    }

    /// One part less of a request is under way: `with` is done in the same step that answers it, if it was the last.
    fn part_done(
        &mut self,
        place: usize,
        well: impl FnOnce(&mut Reading),
        with: impl FnOnce(&mut Reading, &mut Lane),
    ) -> Result<(), Gone> {
        let Some(reading) = self.readings[place].as_mut() else {
            return Ok(());
        };
        reading.left -= 1;
        well(reading);
        let last = reading.left == 0;
        self.serving.step(|lane| {
            with(reading, lane);
            if last {
                reading.finish(lane);
            }
        })?;
        if last
            && let Some(reading) = self.readings[place].take()
            && let Some(runs) = reading.through
        {
            self.serving.shared.through.done(&runs);
        }
        Ok(())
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
