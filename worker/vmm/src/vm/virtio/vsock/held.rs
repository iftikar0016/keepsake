//! What a protected machine says over vsock stays in its transmit ring until a save that has it there is confirmed: only
//! then is it taken, and heard by anybody. So nothing of it is ever forgotten, and nothing has to be kept beside the ring.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::Ordering;

use virtio_queue::QueueT;
use vm_memory::{Bytes, GuestAddress};

use crate::vm::bus::lock;
use crate::vm::kept::door::{Closed, Door};
use crate::vm::kept::gate::{Bell, Sealed, Shut};
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::virtio::{Active, Positions};

/// The transmit queue's place among the device's queues.
pub const TX: usize = 1;

#[derive(Default)]
pub struct Held {
    pub door: Door,
    bell: Bell,
    said: Mutex<Said>,
}

/// How far the transmit ring may be taken. The indexes are the ring's own and wrap around.
#[derive(Default)]
struct Said {
    /// Whether anything is held back at all: only once the machine is protected.
    back: bool,
    /// Where the machine says how far it filled the ring.
    ring: Option<(GuestMemoryMmap, GuestAddress)>,
    /// What comes before this may be taken.
    confirmed: u16,
    /// How far the ring was filled at each save that is not confirmed yet.
    sealed: VecDeque<(u64, u16)>,
}

impl Said {
    fn filled(&self) -> Option<u16> {
        let (memory, at) = self.ring.as_ref()?;
        memory.load(*at, Ordering::Acquire).ok().map(u16::from_le)
    }
}

impl Held {
    pub fn new(bell: Bell) -> Self {
        Self {
            bell,
            ..Self::default()
        }
    }

    /// The device starts on `queues`. A ring of a new driver has nothing in it that a save before knows of.
    pub fn starts(&self, memory: &GuestMemoryMmap, queues: &[Option<Active>]) {
        self.door.starts(queues);
        let mut said = lock(&self.said);
        said.sealed.clear();
        let tx = queues.get(TX).and_then(Option::as_ref);
        said.confirmed = tx.map_or(0, |tx| tx.queue.next_avail());
        said.ring = tx.map(|tx| (memory.clone(), GuestAddress(tx.queue.avail_ring() + 2)));
    }

    pub fn stopped(&self) {
        self.door.stopped();
        lock(&self.said).ring = None;
    }

    /// Whether the request at `next` may be taken now.
    pub fn may_take(&self, next: u16) -> bool {
        let said = lock(&self.said);
        !said.back || next != said.confirmed
    }

    /// Asks for a save when the ring holds something that no save has yet.
    pub fn ask(&self) {
        let said = lock(&self.said);
        let newest = said.sealed.back().map_or(said.confirmed, |(_, at)| *at);
        if said.back && said.filled().is_some_and(|filled| filled != newest) {
            self.bell.ring();
        }
    }

    pub fn close(&self) -> impl Shut + '_ {
        Shuttered {
            held: self,
            closed: self.door.close(),
        }
    }

    pub fn let_go(&self, save: u64) {
        let mut said = lock(&self.said);
        while let Some((_, at)) = said.sealed.pop_front_if(|(sealed, _)| *sealed <= save) {
            said.confirmed = at;
        }
    }

    pub fn hold(&self, back: bool) {
        let mut said = lock(&self.said);
        said.back = back;
        said.sealed.clear();
    }
}

struct Shuttered<'a> {
    held: &'a Held,
    closed: Closed<'a>,
}

impl Shut for Shuttered<'_> {
    fn positions(&self) -> Positions {
        self.closed.positions()
    }

    fn seal(&mut self, save: u64, open: bool) -> Sealed {
        if open {
            return Sealed::default();
        }
        let mut said = lock(&self.held.said);
        if !said.back {
            said.back = true;
            let tx = self.closed.positions().get(TX).copied().flatten();
            said.confirmed = tx.map_or(0, |at| at.next_avail);
        }
        if let Some(filled) = said.filled() {
            said.sealed.push_back((save, filled));
        }
        Sealed::default()
    }
}
