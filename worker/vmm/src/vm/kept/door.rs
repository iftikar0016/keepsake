//! The door between a device's thread and the machine: the thread goes in for each request and comes out again, and a save
//! shuts it. What a device takes from a queue and answers within one stay inside is, in every save, either not done or done.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};

use virtio_queue::Queue;

use super::gate::{Kept, Shut};
use crate::vm::bus::lock;
use crate::vm::virtio::{Active, Position, Positions};

/// Shutting it waits for one stay at most, however busy the device is: whoever wants in takes a turn first, and a save that
/// waits has it.
#[derive(Default)]
pub struct Door {
    turn: Mutex<()>,
    inside: Mutex<Positions>,
    saved: AtomicBool,
}

/// Being inside: only then does the device touch the machine's memory or its queues, or raise an interrupt.
pub struct Inside<'a>(MutexGuard<'a, Positions>);

/// The door shut, nobody inside.
pub struct Closed<'a> {
    // Dropped in this order: whoever has the turn next finds nobody inside.
    inside: MutexGuard<'a, Positions>,
    _turn: MutexGuard<'a, ()>,
}

impl Door {
    pub fn enter(&self) -> Inside<'_> {
        let _turn = lock(&self.turn);
        Inside(lock(&self.inside))
    }

    pub fn close(&self) -> Closed<'_> {
        let turn = lock(&self.turn);
        Closed {
            inside: lock(&self.inside),
            _turn: turn,
        }
    }

    /// Whether the machine is being saved to its keepers.
    pub fn is_saved(&self) -> bool {
        self.saved.load(Ordering::Acquire)
    }

    /// The device starts, on `queues`.
    pub fn starts(&self, queues: &[Option<Active>]) {
        *lock(&self.inside) = queues
            .iter()
            .map(|active| active.as_ref().map(|active| Position::of(&active.queue)))
            .collect();
    }

    /// The device stopped: none of its queues stands anywhere.
    pub fn stopped(&self) {
        lock(&self.inside).fill(None);
    }
}

impl Inside<'_> {
    /// Where the queue stands now: noted before going out, once each request taken is answered.
    pub fn stands(&mut self, index: usize, queue: &Queue) {
        if let Some(position) = self.0.get_mut(index) {
            *position = Some(Position::of(queue));
        }
    }
}

impl Shut for Closed<'_> {
    fn positions(&self) -> Positions {
        self.inside.clone()
    }
}

/// A device that says nothing to the outside and answers each request within one stay.
impl Kept for Door {
    fn shut(&self) -> Box<dyn Shut + '_> {
        self.saved.store(true, Ordering::Release);
        Box::new(self.close())
    }

    fn hold(&self, on: bool) {
        if !on {
            self.saved.store(false, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    use super::*;

    #[test]
    fn a_save_gets_in_though_the_device_never_rests_and_nobody_goes_in_meanwhile() {
        let door = Arc::new(Door::default());
        let (over, stays) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let device = {
            let (door, over, stays) = (door.clone(), over.clone(), stays.clone());
            std::thread::spawn(move || {
                while !over.load(Ordering::Relaxed) {
                    let _inside = door.enter();
                    stays.fetch_add(1, Ordering::Relaxed);
                }
            })
        };
        let began = Instant::now();
        for _ in 0..200 {
            let shut = door.shut();
            let before = stays.load(Ordering::Relaxed);
            std::thread::sleep(Duration::from_micros(50));
            assert_eq!(stays.load(Ordering::Relaxed), before, "a stay while shut");
            drop(shut);
        }
        assert!(
            began.elapsed() < Duration::from_secs(2),
            "a save is starved by a busy device: {:?}",
            began.elapsed()
        );
        over.store(true, Ordering::Relaxed);
        device.join().unwrap();
    }
}
