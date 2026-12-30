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

use super::connections::Key;
use super::packet::Header;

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
    /// The machine attempts something.
    attempts: Option<Attempts>,
    /// What was taken from the ring and is not to be heard yet: until its save is confirmed.
    aside: Aside,
}

/// How much is laid aside at most: as much as the nets hold back.
const ASIDE_MOST: usize = 32 << 20;

/// While the machine attempts something no save is confirmed, and what waits in the ring would keep back what it says to
/// whoever has it attempt that. So the ring is emptied: what is said on that one connection is heard, and the rest is laid
/// aside. Lost with this vmm it is no loss: whoever goes on with the machine has none of these connections.
#[derive(Default)]
struct Attempts {
    heard: Option<Key>,
}

#[derive(Default)]
struct Aside {
    packets: Vec<Packet>,
    bytes: usize,
    /// Its save is the first after the attempt.
    out: bool,
}

type Packet = (Header, Vec<u8>);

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
        said.aside = Aside::default();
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
        // First what was said before it.
        !said.aside.out
            && match said.attempts {
                Some(_) => said.aside.bytes < ASIDE_MOST,
                None => !said.back || next != said.confirmed,
            }
    }

    /// While the machine attempts something only what is said on this connection is heard.
    pub fn hears(&self, key: Key) {
        if let Some(attempts) = &mut lock(&self.said).attempts {
            attempts.heard = Some(key);
        }
    }

    pub fn attempts(&self, on: bool) {
        // The device is between two packets.
        let closed = self.door.close();
        let mut said = lock(&self.said);
        if on {
            said.attempts = Some(Attempts::default());
        } else if said.attempts.take().is_some()
            && let Some(at) = closed.positions().get(TX).copied().flatten()
        {
            // From here on the ring waits for a save again.
            said.confirmed = at.next_avail;
        }
    }

    pub fn is_full(&self) -> bool {
        lock(&self.said).aside.bytes >= ASIDE_MOST
    }

    /// Lays a packet aside that is not to be heard yet: whether it did.
    pub fn lays_aside(&self, header: &Header, payload: &[u8]) -> bool {
        let mut said = lock(&self.said);
        let Some(attempts) = &said.attempts else {
            return false;
        };
        let key = Key {
            host: header.dst_port,
            guest: header.src_port,
        };
        if attempts.heard == Some(key) {
            return false;
        }
        // Small ones count as a page: each may owe the machine an answer.
        said.aside.bytes += payload.len().max(4096);
        said.aside.packets.push((*header, payload.to_vec()));
        true
    }

    /// What was laid aside and may be heard now, once.
    pub fn may_be_heard(&self) -> Vec<Packet> {
        let mut said = lock(&self.said);
        match said.aside.out {
            true => std::mem::take(&mut said.aside).packets,
            false => Vec::new(),
        }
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
            // The first save after an attempt has what was laid aside: the ring was past it.
            said.aside.out = !said.aside.packets.is_empty();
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
