//! What the machine receives: read from the tap straight into the buffers its driver gave, and told at once. Nothing of it is
//! held back: what arrives is not the machine's word.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read as _};
use std::os::fd::AsRawFd;

use virtio_queue::{Queue, QueueT};
use vm_memory::bitmap::Bitmap;
use vm_memory::{Address, Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryError};
use vmm_sys_util::eventfd::EventFd;

use super::{LARGEST, Shared, ring, wait};
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::virtio::ring::{Stop, parts, reachable, wrong};
use crate::vm::virtio::tap::HEADER;

/// Where a packet's header says how many buffers it fills.
const BUFFERS: usize = 10;
/// The parts one read from the tap may be spread over (UIO_MAXIOV).
const SPREAD: usize = 1024;
/// The bytes and the packets after which the driver is told, though more waits on the tap.
const AT_ONCE: usize = 64 << 10;
const PACKETS: usize = 16;

enum Next {
    More,
    /// The tap has nothing.
    Quiet,
    /// The driver gave no buffers for what waits.
    Short,
    /// The tap gives this queue nothing: the driver doesn't use it.
    Apart,
}

/// A piece of the machine's memory the driver gave, in one mapping.
#[derive(Clone, Copy)]
struct Part {
    at: GuestAddress,
    to: *mut u8,
    length: usize,
}

struct Buffer {
    head: u16,
    parts: usize,
    room: usize,
}

/// The buffers taken from the queue and not answered yet. They are the driver's again when the device stops: a queue goes on
/// from its first unanswered request.
#[derive(Default)]
struct Given {
    buffers: VecDeque<Buffer>,
    parts: VecDeque<Part>,
    room: usize,
}

impl Given {
    /// Takes buffers until the largest packet fits, or there are no more.
    fn fill(&mut self, queue: &mut Queue, memory: &GuestMemoryMmap) -> Result<(), &'static str> {
        while self.room < LARGEST {
            let Some(chain) = queue.pop_descriptor_chain(memory) else {
                break;
            };
            let head = chain.head_index();
            let given = parts(chain, queue.size())
                .ok_or("a buffer links more parts than the queue has places")?;
            let (mut count, mut room) = (0, 0);
            for part in given.iter().filter(|part| part.is_write_only()) {
                let mut at = part.addr();
                for slice in GuestMemoryBackend::get_slices(memory, at, part.len() as usize) {
                    let slice = slice.map_err(|_| "a buffer lies outside the machine's memory")?;
                    self.parts.push_back(Part {
                        at,
                        to: slice.ptr_guard_mut().as_ptr(),
                        length: slice.len(),
                    });
                    at = at.unchecked_add(slice.len() as u64);
                    room += slice.len();
                    count += 1;
                }
            }
            self.buffers.push_back(Buffer {
                head,
                parts: count,
                room,
            });
            self.room += room;
        }
        Ok(())
    }

    /// How many of the first buffers `length` bytes fill: `None` when there are too few.
    fn filled(&self, length: usize, mergeable: bool) -> Option<usize> {
        let mut room = 0;
        let most = if mergeable { usize::MAX } else { 1 };
        let mut buffers = self.buffers.iter().take(most).enumerate();
        buffers.find_map(|(index, buffer)| {
            room += buffer.room;
            (room >= length).then_some(index + 1)
        })
    }

    /// Answers the first `count` buffers, which `length` bytes were put into, all of them to be seen at once.
    fn answer(
        &mut self,
        queue: &mut Queue,
        memory: &GuestMemoryMmap,
        count: usize,
        length: usize,
    ) -> Result<(), GuestMemoryError> {
        let mut left = length;
        let taken = self.buffers.iter().take(count).map(|buffer| {
            let put = left.min(buffer.room);
            left -= put;
            // At most the largest packet: it fits.
            (buffer.head, put as u32)
        });
        ring::answer(queue, memory, taken)?;
        for buffer in self.buffers.drain(..count) {
            self.room -= buffer.room;
            self.parts.drain(..buffer.parts);
        }
        Ok(())
    }
}

/// Marks what was written through the parts' own pointers, for the next save.
fn mark<'a>(memory: &GuestMemoryMmap, parts: impl Iterator<Item = &'a Part>, length: usize) {
    let mut left = length;
    for part in parts {
        if left == 0 {
            return;
        }
        let written = left.min(part.length);
        left -= written;
        if let Ok(slice) = memory.get_slice(part.at, written) {
            slice.bitmap().mark_dirty(0, written);
        }
    }
}

struct Receiver<'a> {
    shared: &'a Shared,
    pair: usize,
    memory: &'a GuestMemoryMmap,
    mergeable: bool,
    given: Given,
    /// Where a packet waits that was read before the driver gave enough buffers for the largest one.
    aside: Box<[u8]>,
    waiting: Option<usize>,
}

pub fn serve(
    shared: &Shared,
    pair: usize,
    memory: &GuestMemoryMmap,
    stop: &Stop,
    kick: &EventFd,
    mergeable: bool,
) {
    let tap = &shared.taps.0[pair];
    let wake = &shared.wakes[pair * 2];
    let mut receiver = Receiver {
        shared,
        pair,
        memory,
        mergeable,
        given: Given::default(),
        aside: vec![0; LARGEST].into(),
        waiting: None,
    };
    while !stop.is_set() {
        let (kicks, arrives) = match receiver.take(tap, stop) {
            Next::More => continue,
            Next::Quiet => (-1, tap.as_raw_fd()),
            Next::Short => (kick.as_raw_fd(), -1),
            Next::Apart => (-1, -1),
        };
        let [_, kicked, woken, _] = wait([
            (stop.fd(), libc::POLLIN),
            (kicks, libc::POLLIN),
            (wake.as_raw_fd(), libc::POLLIN),
            (arrives, libc::POLLIN),
        ]);
        if kicked {
            let _ = kick.read();
        }
        if woken {
            let _ = wake.read();
        }
    }
}

impl Receiver<'_> {
    /// Gives the machine what waits on the tap for as long as nobody wants the device shut.
    fn take(&mut self, tap: &File, stop: &Stop) -> Next {
        let mut held = self.shared.enter(self.pair * 2);
        let Some(active) = held.as_mut() else {
            return Next::Apart;
        };
        let queue = &mut active.queue;
        let before = queue.next_used();
        let _ = queue.disable_notification(self.memory);
        let (mut bytes, mut packets) = (0, 0);
        let next = loop {
            if stop.is_set() || self.shared.wanted() || bytes >= AT_ONCE || packets >= PACKETS {
                break Next::More;
            }
            if !reachable(queue, self.memory) {
                break Next::Short;
            }
            if let Err(why) = self.given.fill(queue, self.memory) {
                wrong(queue, why);
                break Next::Short;
            }
            match self.one(tap, queue) {
                Ok(0) => {
                    // More buffers may have come before the driver was asked to say so.
                    if !queue.enable_notification(self.memory).unwrap_or(false) {
                        break Next::Short;
                    }
                }
                Ok(length) => {
                    bytes += length;
                    packets += 1;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break Next::Quiet,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                // Detached from the tap: whoever attaches it again says so.
                Err(error) => {
                    if error.raw_os_error() != Some(libc::EBADFD) {
                        tracing::warn!(%error, "a net's tap cannot be read: its queue receives nothing more until the device is started again");
                    }
                    break Next::Apart;
                }
            }
        };
        if ring::wanted(queue, self.memory, before) {
            active.interrupt.trigger();
        }
        next
    }

    /// Gives the machine one packet: its length, or 0 when the driver has to give more buffers first.
    fn one(&mut self, mut tap: &File, queue: &mut Queue) -> io::Result<usize> {
        if self.waiting.is_none()
            && let Some(length) = self.straight(tap, queue)?
        {
            return Ok(length);
        }
        let length = match self.waiting {
            Some(length) => length,
            None if self.given.buffers.is_empty() => return Ok(0),
            None => *self.waiting.insert(tap.read(&mut self.aside)?),
        };
        let Some(count) = self.given.filled(length, self.mergeable) else {
            // A packet that all the buffers this driver can give have no room for is gone, as with any network.
            let all = self.given.buffers.len() >= usize::from(queue.size());
            if all || !self.mergeable && !self.given.buffers.is_empty() {
                self.waiting = None;
                return Ok(length.max(1));
            }
            return Ok(0);
        };
        self.waiting = None;
        self.aside[BUFFERS..BUFFERS + 2].copy_from_slice(&(count as u16).to_le_bytes());
        let mut from = &self.aside[..length];
        for part in &self.given.parts {
            let (now, later) = from.split_at(from.len().min(part.length));
            self.memory
                .write_slice(now, part.at)
                .map_err(io::Error::other)?;
            from = later;
            if from.is_empty() {
                break;
            }
        }
        self.given
            .answer(queue, self.memory, count, length)
            .map_err(io::Error::other)?;
        Ok(length.max(1))
    }

    /// Reads a packet from the tap into the driver's buffers themselves; `None` when they have no room for the largest one,
    /// as nobody knows how long the next is.
    fn straight(&mut self, tap: &File, queue: &mut Queue) -> io::Result<Option<usize>> {
        let Some(most) = self.given.filled(LARGEST, self.mergeable) else {
            return Ok(None);
        };
        let buffers = self.given.buffers.iter().take(most);
        let spread = buffers.map(|buffer| buffer.parts).sum();
        let first = self.given.parts[0];
        if spread > SPREAD || first.length < HEADER as usize {
            return Ok(None);
        }
        let mut into: Vec<libc::iovec> = Vec::with_capacity(spread);
        into.extend(
            self.given
                .parts
                .iter()
                .take(spread)
                .map(|part| libc::iovec {
                    iov_base: part.to.cast(),
                    iov_len: part.length,
                }),
        );
        // SAFETY: each part is memory of the machine's that the driver gave to be written, in a mapping that lives as long as
        // `memory`. Nothing here has a reference to it: only the kernel writes there.
        let read = unsafe { libc::readv(tap.as_raw_fd(), into.as_ptr(), into.len() as i32) };
        let length = usize::try_from(read).map_err(|_| io::Error::last_os_error())?;
        mark(self.memory, self.given.parts.iter(), length);
        let count = self.given.filled(length, self.mergeable).unwrap_or(most);
        self.memory
            .write_obj(
                (count as u16).to_le(),
                first.at.unchecked_add(BUFFERS as u64),
            )
            .map_err(io::Error::other)?;
        self.given
            .answer(queue, self.memory, count, length)
            .map_err(io::Error::other)?;
        Ok(Some(length.max(1)))
    }
}
