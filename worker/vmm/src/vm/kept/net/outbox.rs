//! What a protected machine said and nobody has heard yet. A packet is put in here once it is copied out of the machine. A
//! save closes what was gathered since the one before, and once that save is confirmed it goes to the tap, in the order the
//! machine said it.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{ErrorKind, Write as _};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError, TryLockError};

use vmm_sys_util::eventfd::EventFd;

use crate::vm::kept::gate::Packet;

/// The bytes the outbox holds before nothing more is taken from the machine, which then waits as behind a slow network.
pub const MOST: usize = 32 << 20;
/// What a packet costs beside its bytes, so that many small ones count too.
const EACH: usize = 64;
/// The bytes of packets that go into one save: all of them, or none. The other end asks again for what is lost.
const COPIED: usize = 256 << 10;
const NOBODY: usize = usize::MAX;

struct Said {
    pair: usize,
    data: Vec<u8>,
}

impl Said {
    fn cost(&self) -> usize {
        self.data.len() + EACH
    }
}

struct State {
    /// Every save up to this one is confirmed. All of them, while nothing is held back.
    confirmed: u64,
    /// Said since the last save.
    open: VecDeque<Said>,
    /// The same packets, for the next save; none once they are too many.
    copies: Option<Vec<Packet>>,
    copied: usize,
    /// Closed by a save, the oldest first; under 0 what no save has to be waited for.
    closed: VecDeque<(u64, VecDeque<Said>)>,
    bytes: usize,
    /// Somebody waits for the outbox to drain.
    full: bool,
}

impl State {
    fn holds(&self) -> bool {
        self.confirmed != u64::MAX
    }

    /// Rule 2: the one place that says which packet may go out next.
    fn free(&mut self) -> Option<&mut VecDeque<Said>> {
        while self.closed.front().is_some_and(|(_, said)| said.is_empty()) {
            self.closed.pop_front();
        }
        let confirmed = self.confirmed;
        self.closed
            .front_mut()
            .filter(|(save, _)| *save <= confirmed)
            .map(|(_, said)| said)
    }

    fn put_first(&mut self, said: Said) {
        self.bytes += said.cost();
        match self.closed.front_mut() {
            Some((0, first)) => first.push_front(said),
            _ => self.closed.push_front((0, VecDeque::from([said]))),
        }
    }
}

pub struct Outbox {
    state: Mutex<State>,
    /// Held by the one that writes to the tap: one at a time, so that the order stays.
    writing: Mutex<()>,
    /// The queue of the tap that took no more, for the machine's sending threads to wait on.
    stuck: AtomicUsize,
}

impl Outbox {
    pub fn new(holding: bool) -> Self {
        Self {
            state: Mutex::new(State {
                confirmed: if holding { 0 } else { u64::MAX },
                open: VecDeque::new(),
                copies: Some(Vec::new()),
                copied: 0,
                closed: VecDeque::new(),
                bytes: 0,
                full: false,
            }),
            writing: Mutex::new(()),
            stuck: AtomicUsize::new(NOBODY),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether no more is to be taken from the machine now. Whoever is told so is woken once there is room.
    pub fn full(&self) -> bool {
        let mut state = self.state();
        state.full |= state.bytes >= MOST;
        state.full
    }

    /// Takes a packet the machine sent through queue pair `pair`; whether it is held back until a save is confirmed. One that
    /// is not is to be written now ([`Self::write`]).
    pub fn put(&self, pair: usize, data: Vec<u8>) -> bool {
        let mut state = self.state();
        let said = Said { pair, data };
        state.bytes += said.cost();
        if !state.holds() {
            match state.closed.back_mut() {
                Some((0, last)) => last.push_back(said),
                _ => state.closed.push_back((0, VecDeque::from([said]))),
            }
            return false;
        }
        state.copied += said.data.len();
        if state.copied > COPIED {
            state.copies = None;
        } else if let Some(copies) = &mut state.copies {
            copies.push(Packet {
                net: 0,
                data: said.data.clone(),
            });
        }
        state.open.push_back(said);
        true
    }

    /// Rule 2: what was said since the last save goes out once `save` is confirmed. From the first save on that is not `open`
    /// everything is held back. Answers with a copy for the save.
    pub fn seal(&self, save: u64, open: bool) -> Vec<Packet> {
        if open {
            return Vec::new();
        }
        let mut state = self.state();
        if !state.holds() {
            state.confirmed = save.saturating_sub(1);
        }
        let open = std::mem::take(&mut state.open);
        if !open.is_empty() {
            state.closed.push_back((save, open));
        }
        state.copied = 0;
        state.copies.replace(Vec::new()).unwrap_or_default()
    }

    pub fn confirmed(&self, save: u64) {
        let mut state = self.state();
        state.confirmed = state.confirmed.max(save);
    }

    /// Holds back what is said from now on, or nothing any more, not even what waits.
    pub fn hold(&self, on: bool) {
        let mut state = self.state();
        if on {
            if !state.holds() {
                state.confirmed = 0;
            }
            return;
        }
        state.confirmed = u64::MAX;
        let open = std::mem::take(&mut state.open);
        state.closed.push_back((0, open));
        state.copies = Some(Vec::new());
        state.copied = 0;
    }

    /// What was said in the save the machine goes on from. Rule 2: that save may never have been confirmed, one keeper is
    /// enough to go on from it. So these are said again, before anything else, and go out with the first save taken here.
    pub fn first(&self, packets: Vec<Vec<u8>>) {
        let mut state = self.state();
        for data in packets.into_iter().rev() {
            let said = Said { pair: 0, data };
            state.bytes += said.cost();
            state.copied += said.data.len();
            if state.copied > COPIED {
                state.copies = None;
            } else if let Some(copies) = &mut state.copies {
                let data = said.data.clone();
                copies.insert(0, Packet { net: 0, data });
            }
            state.open.push_front(said);
        }
    }

    /// Writes everything that may go out to the tap's queues, unless another thread is at it, which then writes this too.
    /// Never waits: what the tap has no room for stays first in the row, and `wakes` has the sending threads see to it.
    pub fn write(&self, taps: &[File], wakes: &[EventFd]) {
        let wake = || wakes.iter().for_each(|wake| drop(wake.write(1)));
        loop {
            let writing = match self.writing.try_lock() {
                Ok(writing) => writing,
                Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
                Err(TryLockError::WouldBlock) => return,
            };
            while let Some((said, room)) = self.next() {
                if room {
                    wake();
                }
                if !written(taps, &said) {
                    self.stuck.store(said.pair, Ordering::Release);
                    self.state().put_first(said);
                    wake();
                    return;
                }
            }
            drop(writing);
            // Something put in after the last look, by one that found this thread still at it.
            if self.state().free().is_none() {
                return;
            }
        }
    }

    /// The next packet that may go out, and whether that made room somebody waits for.
    fn next(&self) -> Option<(Said, bool)> {
        let mut state = self.state();
        let said = state.free()?.pop_front()?;
        state.bytes -= said.cost();
        let room = state.full && state.bytes < MOST / 2;
        if room {
            state.full = false;
        }
        Some((said, room))
    }

    /// The queue pair whose tap queue took no more; whoever finds it writable again writes on ([`Self::unstuck`]).
    pub fn stuck(&self) -> Option<usize> {
        Some(self.stuck.load(Ordering::Acquire)).filter(|pair| *pair != NOBODY)
    }

    pub fn unstuck(&self) {
        self.stuck.store(NOBODY, Ordering::Release);
    }
}

/// Writes a packet to its queue of the tap: false when the tap has no room now. One the tap refuses is gone, as with any
/// network. A packet is written to the queue of the pair it came through, so that what comes back goes to the same
/// processor; the first queue takes it when the tap knows its own no more.
fn written(taps: &[File], said: &Said) -> bool {
    for mut tap in taps.get(said.pair).into_iter().chain(taps.first()) {
        loop {
            match tap.write(&said.data) {
                Ok(_) => return true,
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => return false,
                Err(error) if error.raw_os_error() == Some(libc::EBADFD) => break,
                Err(error) => {
                    tracing::debug!(%error, length = said.data.len(), "the tap refuses a packet of the machine's");
                    return true;
                }
            }
        }
    }
    true
}
