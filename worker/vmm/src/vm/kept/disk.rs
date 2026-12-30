//! A protected machine's disk. Virtax's volume stays as it was when the machine was protected, and is only read. What the
//! machine writes goes to a file of this vmm's own and into the next save.
//!
//! While the machine only begins to be protected, what it writes goes to the volume too, and is answered once the volume has
//! answered it; so is a flush. The first save that is not open ends that (`Through`).
//!
//! To the machine it is the disk it had: the same features, size and queues. A flush is answered at once, for nothing the
//! machine says after it leaves before two keepers have what was written before it on their disks.
//!
//! `store` has what was written, `volume` drives the storage server's own block for what was not, `lane` serves a queue, and
//! `settle` writes everything back into the volume once the machine is kept no more.

mod lane;
mod map;
mod request;
mod settle;
mod store;
mod volume;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use virtax_machine::BlockName;
use virtio_queue::QueueT;

use super::gate::{Bell, Kept, Sealed, Shut};
use crate::storage::Lease;
use crate::vm::virtio::ring::Stop;
use crate::vm::virtio::{Activated, Activation, Backend, Ending, Position, Positions};
use lane::{Lane, Serving};
pub use settle::settle;
use store::Store;
use volume::Volume;

const SECTOR: u64 = 512;
const QUEUE_SIZE: u16 = 256;
const ID_BYTES: usize = 20;
/// Where a block's configuration says how many queues it has.
const NUM_QUEUES: usize = 34;
/// The most sectors one read for a full copy gives.
const COPY_MOST: u64 = (1 << 20) / SECTOR;

/// Where a disk's writes since its machine began to be kept are.
pub struct Written {
    /// Made by the disk for its own use, and gone with it.
    pub scratch: PathBuf,
    /// What a keeper handed over: the sectors, and the map that says which it has. Nothing for a machine that begins to be
    /// kept.
    pub kept: Option<(PathBuf, PathBuf)>,
}

pub struct Disk {
    shared: Arc<Shared>,
    queues: u16,
    workers: Vec<Worker>,
    starts: u64,
    /// Where each queue stood, and what it had under way, when the volume did not answer in time as it was stopped.
    left: Vec<Option<(Position, Vec<u16>)>>,
}

struct Worker {
    index: usize,
    stop: Stop,
    thread: JoinHandle<()>,
}

/// What the disk, its queues' threads and the saver share.
struct Shared {
    store: Store,
    /// Rung when the next save has no more room for what the disk changes.
    bell: Bell,
    volume: Volume,
    through: Through,
    id: [u8; ID_BYTES],
    lanes: Vec<Mutex<Option<Lane>>>,
    /// Set while the device is being shut or is shut; whoever shut it holds the door.
    shutting: AtomicBool,
    door: Mutex<()>,
}

/// What goes to the volume as well.
struct Through {
    /// Whether what the machine asks from now on does. Changed only while the device is shut.
    on: AtomicBool,
    /// The requests taken while it was, and not answered yet.
    asked: AtomicUsize,
    /// What the volume was asked by a thread that gave up waiting, and did not answer yet.
    late: AtomicUsize,
    /// The runs of sectors of those requests. One that touches another's waits for it: the volume serves them in any order, and
    /// would keep another one of the two than the scratch.
    runs: Mutex<Vec<(u64, u64)>>,
}

impl Through {
    fn runs(&self) -> MutexGuard<'_, Vec<(u64, u64)>> {
        self.runs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes all of these runs, unless one of them touches one that is taken.
    fn takes(&self, wanted: &[(u64, u64)]) -> bool {
        let mut runs = self.runs();
        let free = !runs
            .iter()
            .any(|(from, to)| wanted.iter().any(|(first, end)| first < to && from < end));
        if free {
            runs.extend_from_slice(wanted);
        }
        free
    }

    /// A request is answered, or nobody's any more.
    fn done(&self, taken: &[(u64, u64)]) {
        let mut runs = self.runs();
        for run in taken {
            if let Some(at) = runs.iter().position(|it| it == run) {
                runs.swap_remove(at);
            }
        }
        drop(runs);
        self.asked.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Shared {
    fn lane(&self, index: usize) -> MutexGuard<'_, Option<Lane>> {
        self.lanes[index]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Disk {
    /// `queues` is how many the machine has processors: it is shown as many as the storage server serves, up to that.
    pub fn new(
        lease: Lease,
        block: BlockName,
        queues: u16,
        written: Written,
        bell: Bell,
    ) -> anyhow::Result<Self> {
        let mut id = [0; ID_BYTES];
        id.iter_mut()
            .zip(block.as_str().bytes())
            .for_each(|(to, from)| *to = from);
        // A running machine's lease served its plain block before, and the storage server serves one link for each attachment.
        let lease = match written.kept {
            Some(_) => lease,
            None => {
                let (storage, name) = (lease.storage().clone(), lease.volume().clone());
                drop(lease);
                storage.attach(&name, &block)?
            }
        };
        // One ring more than the machine's queues, if the storage server has it, for the way back while the machine goes on.
        let volume = Volume::join(lease, block, queues.max(1).saturating_add(1))?;
        let queues = queues.max(1).min(u16::try_from(volume.rings().len())?);
        let store = Store::open(&written, volume.sectors())?;
        let through = Through {
            // One that goes on from a save is protected from its first instruction on.
            on: AtomicBool::new(written.kept.is_none()),
            asked: AtomicUsize::new(0),
            late: AtomicUsize::new(0),
            runs: Mutex::default(),
        };
        Ok(Self {
            shared: Arc::new(Shared {
                store,
                bell,
                volume,
                through,
                id,
                lanes: (0..queues).map(|_| Mutex::new(None)).collect(),
                shutting: AtomicBool::new(false),
                door: Mutex::new(()),
            }),
            queues,
            workers: Vec::new(),
            starts: 0,
            left: vec![None; usize::from(queues)],
        })
    }

    /// Takes the queues from their threads, which find themselves gone at their next step.
    fn reset_threads(&mut self) -> Ending {
        let mut ending = Ending::default();
        for worker in std::mem::take(&mut self.workers) {
            *self.shared.lane(worker.index) = None;
            worker.stop.set();
            ending.join(worker.thread);
        }
        ending
    }
}

impl Backend for Disk {
    fn id(&self) -> u16 {
        2
    }

    fn class(&self) -> u32 {
        0x01_80_00
    }

    fn features(&self) -> u64 {
        self.shared.volume.features
    }

    fn queues(&self) -> u16 {
        self.queues
    }

    fn queue_size(&self) -> u16 {
        QUEUE_SIZE
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        let mut config = self.shared.volume.config;
        config[NUM_QUEUES..NUM_QUEUES + 2].copy_from_slice(&self.queues.to_le_bytes());
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = usize::try_from(offset)
                .ok()
                .and_then(|offset| config.get(offset + index))
                .copied()
                .unwrap_or(0);
        }
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        self.reset_threads().end();
        self.starts += 1;
        for (index, active) in activation.queues.into_iter().enumerate() {
            let (Some(mut active), true) = (active, index < usize::from(self.queues)) else {
                continue;
            };
            let left = self.left[index]
                .take()
                .filter(|_| activation.activated == Activated::AfterPause);
            if let Some((position, under_way)) = left {
                active.queue.set_next_avail(position.next_avail);
                active.queue.set_next_used(position.next_used);
                active.under_way = under_way;
            }
            let stop = Stop::new()?;
            let serving = Serving {
                shared: self.shared.clone(),
                index,
                start: self.starts,
                kick: active.kick,
                stop: stop.clone(),
            };
            *self.shared.lane(index) = Some(Lane {
                start: self.starts,
                queue: active.queue,
                interrupt: active.interrupt,
                memory: activation.memory.clone(),
                under_way: active.under_way,
            });
            let thread = std::thread::Builder::new()
                .name("virtax-kept-blk".into())
                .spawn(move || serving.run())?;
            self.workers.push(Worker {
                index,
                stop,
                thread,
            });
        }
        Ok(())
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        let mut positions = vec![None; usize::from(self.queues)];
        let workers = std::mem::take(&mut self.workers);
        workers.iter().for_each(|worker| worker.stop.set());
        let mut late = 0;
        for worker in workers {
            worker
                .thread
                .join()
                .map_err(|_| anyhow::anyhow!("a kept block's thread panicked"))?;
            let Some(lane) = self.shared.lane(worker.index).take() else {
                continue;
            };
            let position = Position::of(&lane.queue);
            positions[worker.index] = Some(position);
            late += lane.under_way.len();
            self.left[worker.index] = Some((position, lane.under_way));
        }
        anyhow::ensure!(
            late == 0,
            "the volume did not answer {late} requests in time as its machine was stopped"
        );
        self.left.fill(None);
        Ok(positions)
    }

    fn reset(&mut self) -> Ending {
        self.left.fill(None);
        self.reset_threads()
    }

    fn adopt(&mut self, saved: &[u8]) -> bool {
        saved
            .first_chunk::<8>()
            .is_some_and(|was| u64::from_le_bytes(*was) != self.shared.volume.sectors())
    }

    fn lease(&mut self) -> Option<Lease> {
        self.reset().end();
        self.shared
            .volume
            .hand_over()
            .inspect_err(|error| {
                tracing::error!(
                    error = format!("{error:#}"),
                    "a kept block's volume cannot be handed over"
                );
            })
            .ok()
    }

    fn settle(&mut self) -> anyhow::Result<()> {
        self.shared.settle()
    }

    fn kept(&self) -> Option<Arc<dyn Kept>> {
        Some(self.shared.clone())
    }
}

impl Drop for Disk {
    fn drop(&mut self) {
        self.reset().end();
    }
}

impl Kept for Shared {
    fn shut(&self) -> Box<dyn Shut + '_> {
        let door = self.door.lock().unwrap_or_else(PoisonError::into_inner);
        self.shutting.store(true, Ordering::SeqCst);
        Box::new(Closed {
            shared: self,
            lanes: (0..self.lanes.len())
                .map(|index| self.lane(index))
                .collect(),
            _door: door,
        })
    }

    fn let_go(&self, save: u64) {
        self.store.confirmed(save);
    }

    fn attempts(&self, on: bool) {
        self.store.attempts(on);
    }

    fn is_full(&self) -> bool {
        self.store.is_full()
    }

    fn still(&self) -> bool {
        let Through {
            on, asked, late, ..
        } = &self.through;
        !on.load(Ordering::SeqCst)
            && asked.load(Ordering::SeqCst) == 0
            && late.load(Ordering::SeqCst) == 0
    }

    fn written_from(&self, from: u64, into: &mut Vec<u8>) -> std::io::Result<Option<u64>> {
        into.clear();
        let Some((_, first, _)) = self.store.next_written(from, COPY_MOST) else {
            return Ok(None);
        };
        // The scratch and what was handed over lie next to each other: a run goes on through both.
        let (mut at, end) = (first, first + COPY_MOST);
        while at < end
            && let Some((place, start, upto)) = self.store.next_written(at, end - at)
            && start == at
        {
            let had = into.len();
            into.resize(had + ((upto - at) * SECTOR) as usize, 0);
            self.store.read(place, at, &mut into[had..])?;
            at = upto;
        }
        Ok(Some(first))
    }

    fn settle_ahead(&self) -> anyhow::Result<()> {
        self.begin_settling()
    }
}

struct Closed<'a> {
    shared: &'a Shared,
    lanes: Vec<MutexGuard<'a, Option<Lane>>>,
    _door: MutexGuard<'a, ()>,
}

impl Shut for Closed<'_> {
    fn positions(&self) -> Positions {
        self.lanes
            .iter()
            .map(|lane| lane.as_ref().map(|lane| Position::of(&lane.queue)))
            .collect()
    }

    fn under_way(&self) -> Vec<Vec<u16>> {
        self.lanes
            .iter()
            .map(|lane| {
                lane.as_ref()
                    .map(|lane| lane.under_way.clone())
                    .unwrap_or_default()
            })
            .collect()
    }

    fn seal(&mut self, save: u64, open: bool) -> Sealed {
        if !open {
            self.shared.through.on.store(false, Ordering::SeqCst);
        }
        Sealed {
            writes: self.shared.store.seal(save),
            packets: Vec::new(),
        }
    }
}

impl Drop for Closed<'_> {
    fn drop(&mut self) {
        self.shared.shutting.store(false, Ordering::SeqCst);
    }
}

#[cfg(test)]
#[path = "disk/tests.rs"]
mod tests;
