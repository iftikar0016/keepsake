//! What a protected machine's devices share with what saves it.
//!
//! A save is taken with the processors stopped and every device shut. A device is never stopped for it: it finishes the one
//! small thing it is at, and waits. What it was told to send or to write since the save before goes into the save, and what
//! it sends is held back until the save is confirmed.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

pub use virtax_keeper::wire::{Packet, Write};

use crate::vm::virtio::Positions;

/// A device that touches a protected machine's memory by itself.
pub trait Kept: Send + Sync {
    /// Shuts the device: from its return until what it returns is dropped, the device neither reads nor writes the machine's
    /// memory, takes nothing from its queues, answers nothing and raises no interrupt. It returns within 50 µs: a device that
    /// has longer work (a read from the pool) does it with nothing of the machine's held, and counts it as under way.
    /// The processors are stopped before, and run again after.
    fn shut(&self) -> Box<dyn Shut + '_>;

    /// The save `save`, and every one before it, is confirmed: what was sealed for them may go out. Called by the thread that
    /// hears the keepers, never while the device is shut by the same thread; must not wait for the machine.
    fn let_go(&self, _save: u64) {}

    /// Whether what the machine says is held back from now on. `false` once the machine is protected no more: everything goes
    /// out now, and from then on at once.
    fn hold(&self, _on: bool) {}

    /// An attempt begins, or is over and the next save has all of it: while one is under way no save is taken, and the device
    /// must not wait for one. Called while no save is taken.
    fn attempts(&self, _on: bool) {}

    /// Whether the attempt under way did more here than one save is to have. The device may wait then: the attempt has failed.
    fn is_full(&self) -> bool {
        false
    }

    /// The machine goes on from a save, and these packets were sealed in it or shortly before: whether they ever went out is
    /// not known, so they are said again. Not at once: the save they come from may never have been confirmed. They are part of
    /// the next save, and go out with it before anything else. Whoever gets one twice throws the second away, as with any
    /// network. Called before the device's first save.
    fn again(&self, _packets: Vec<Vec<u8>>) {}

    /// For a full copy to a keeper: reads into `into` the next run of sectors, at `from` or after it, that were written since
    /// the machine began to be kept, at most 1 MiB of them, and says where the run starts. `None` when there are no more.
    /// What it reads may be newer than the last save. Called while the device goes on.
    fn written_from(&self, _from: u64, _into: &mut Vec<u8>) -> std::io::Result<Option<u64>> {
        Ok(None)
    }

    /// Whether nothing that the device was told before the first save that is not open is still on its way to the outside. The
    /// machine is protected only then: from there on its volumes stand still.
    fn still(&self) -> bool {
        true
    }

    /// While the machine goes on and is still being saved: begins what `Backend::settle` does, so that little is left for it
    /// and the machine stands still only shortly as it is protected no more. Takes as long as what was written takes.
    fn settle_ahead(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

/// A device that is shut. Dropping it lets the device go on.
pub trait Shut {
    /// Where each queue stands, as `Backend::quiesce` would answer: `None` for a queue the driver did not start.
    fn positions(&self) -> Positions;

    /// For each queue, the first descriptors of the requests taken from it and not answered yet, in the order they were
    /// taken. A device that goes on from this save does them again (`Active::under_way`).
    fn under_way(&self) -> Vec<Vec<u16>> {
        Vec::new()
    }

    /// Closes what the device was told to send and to write since the save before: `save` carries it. The packets stay with
    /// the device too, until `Kept::let_go`. The writes' `disk` and the packets' `net` are left 0: the saver numbers them.
    ///
    /// An `open` save changes nothing for the outside: what the machine says goes out at once, and what it writes goes to its
    /// volumes too. From the first one on that is not open everything is held back. No open one follows that.
    fn seal(&mut self, _save: u64, _open: bool) -> Sealed {
        Sealed::default()
    }
}

#[derive(Debug, Default)]
pub struct Sealed {
    pub writes: Vec<Write>,
    pub packets: Vec<Packet>,
}

/// Rung by a device that has something for the outside, so that a save is taken soon. An idle machine says nothing, and is
/// hardly ever saved.
#[derive(Clone, Default)]
pub struct Bell(Arc<(AtomicBool, Mutex<u32>, Condvar)>);

impl Bell {
    /// Cheap to ring again and again: only the first ring since the last answer wakes anybody, and only somebody who waits.
    pub fn ring(&self) {
        if !self.0.0.swap(true, Ordering::AcqRel) {
            let waited = self.0.1.lock().unwrap_or_else(PoisonError::into_inner);
            if *waited > 0 {
                self.0.2.notify_all();
            }
        }
    }

    /// Answers the bell: whether it rang since it was last answered. To be answered before a save is taken, with every device
    /// shut, so that what rings after it is not missed.
    #[must_use]
    pub fn answered(&self) -> bool {
        self.0.0.swap(false, Ordering::AcqRel)
    }

    /// Waits for a ring until `until`; whether there was one. Leaves the bell to be answered.
    #[must_use]
    pub fn rings(&self, until: Instant) -> bool {
        let mut held = self.0.1.lock().unwrap_or_else(PoisonError::into_inner);
        while !self.0.0.load(Ordering::Acquire) {
            let left = until.saturating_duration_since(Instant::now());
            if left == Duration::ZERO {
                return false;
            }
            *held += 1;
            held = self
                .0
                .2
                .wait_timeout(held, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
            *held -= 1;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ring_is_heard_once_and_one_before_the_wait_is_not_missed() {
        let bell = Bell::default();
        let soon = || Instant::now() + Duration::from_millis(20);
        assert!(!bell.rings(soon()) && !bell.answered());
        bell.ring();
        bell.ring();
        assert!(bell.rings(soon()) && bell.answered() && !bell.answered());
        let ringer = bell.clone();
        let ringing = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(5));
            ringer.ring();
        });
        assert!(bell.rings(Instant::now() + Duration::from_secs(5)));
        ringing.join().unwrap();
    }
}
