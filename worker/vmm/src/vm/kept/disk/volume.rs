//! The volume as this vmm itself reads it, and writes it on the way back. The storage server knows only the vhost-user block
//! it always serves; its driver is here, in a little memory of its own, so the storage server never touches the machine's.

use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, Ordering, fence};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use virtax_machine::{BlockName, VolumeName};
use virtio_queue::desc::split::Descriptor;
use virtio_queue::{Queue, QueueT};
use vm_memory::mmap::MmapRegion;
use vm_memory::{Bytes, FileOffset, GuestAddress, GuestRegionMmap};
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::request::IN;
use crate::storage::{Lease, Storage};
use crate::vm::memory::{GuestMemoryMmap, plain};
use crate::vm::virtio::vhost_user::VhostUserBlock;
use crate::vm::virtio::{
    Activated, Activation, Active, Backend, Changes, Interrupt, Keep, RING_EVENT_IDX, Rejoin,
    VERSION_1,
};

/// The most one request to the volume carries: a longer read is several, which the storage server serves side by side.
pub const PART: usize = 64 << 10;
/// The requests a ring has under way at once. Each has three descriptors of its own: header, data, status.
const PARTS: u16 = 128;
const SIZE: u16 = 512;

const TABLE: u64 = 0;
const AVAILABLE: u64 = 0x2000;
const USED: u64 = 0x3000;
const HEADERS: u64 = 0x5000;
const STATUSES: u64 = 0x5800;
const DATA: u64 = 0x10000;
const STRIDE: u64 = DATA + PARTS as u64 * PART as u64;

const NEXT: u16 = 1;
const WRITE: u16 = 2;

/// The first wait between two tries to join the volume again, doubled after each that fails.
const AGAIN_FIRST: Duration = Duration::from_millis(50);
const AGAIN_MOST: Duration = Duration::from_secs(2);

/// How long an answer is looked for without sleeping.
const SOON: Duration = Duration::from_micros(30);

pub struct Volume {
    storage: Storage,
    name: VolumeName,
    block: BlockName,
    link: Arc<Link>,
    rings: Vec<Arc<Mutex<Ring>>>,
    /// What the storage server offers, and the device's configuration as it shows it.
    pub features: u64,
    pub config: [u8; 60],
}

struct Link {
    /// None once the volume is left.
    block: Mutex<Option<VhostUserBlock>>,
    rejoin: Option<Rejoin>,
    memory: GuestMemoryMmap,
    events: Vec<(EventFd, EventFd)>,
    ended: AtomicBool,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Volume {
    /// Joins the volume, with up to `queues` rings.
    pub fn join(lease: Lease, named: BlockName, queues: u16) -> anyhow::Result<Self> {
        let (storage, name) = (lease.storage().clone(), lease.volume().clone());
        let block = VhostUserBlock::new(lease, named.clone(), queues)?;
        let queues = block.queues();
        let features = block.features();
        let mut config = [0; 60];
        block.read_config(0, &mut config);
        let size = STRIDE * u64::from(queues);
        let mapping =
            MmapRegion::from_file(FileOffset::new(plain(size)?, 0), usize::try_from(size)?)?;
        let region = GuestRegionMmap::new(mapping, GuestAddress(0))
            .ok_or_else(|| anyhow::anyhow!("no memory for the volume's rings"))?;
        let memory = GuestMemoryMmap::from_regions(vec![region])?;
        let events = (0..queues)
            .map(|_| Ok((EventFd::new(EFD_NONBLOCK)?, EventFd::new(EFD_NONBLOCK)?)))
            .collect::<std::io::Result<Vec<_>>>()?;
        let rings = events
            .iter()
            .enumerate()
            .map(|(index, (kick, call))| {
                Ring::lay(&memory, index as u64 * STRIDE, kick, call)
                    .map(|ring| Arc::new(Mutex::new(ring)))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let link = Arc::new(Link {
            rejoin: block.rejoiner(),
            block: Mutex::new(Some(block)),
            memory,
            events,
            ended: AtomicBool::new(false),
        });
        let broken = Arc::downgrade(&link);
        let volume = Self {
            storage,
            name,
            block: named,
            link: link.clone(),
            rings,
            features,
            config,
        };
        let mut held = locked(&link.block);
        let Some(block) = held.as_mut() else {
            return Ok(volume);
        };
        // The volume keeps its size for as long as the machine is kept: its keepers know that size.
        block.watch(Changes::with_broken(|| {}, move || join_again(&broken)));
        block.activate(link.activation(Activated::ByDriver)?)?;
        drop(held);
        Ok(volume)
    }

    /// Lets the volume go and attaches it anew, for whoever drives it next: the storage server serves one link for each
    /// attachment.
    pub fn hand_over(&self) -> anyhow::Result<Lease> {
        self.link.ended.store(true, Ordering::SeqCst);
        drop(locked(&self.link.block).take());
        Ok(self.storage.attach(&self.name, &self.block)?)
    }

    pub fn sectors(&self) -> u64 {
        self.config
            .first_chunk::<8>()
            .map_or(0, |sectors| u64::from_le_bytes(*sectors))
    }

    pub fn rings(&self) -> &[Arc<Mutex<Ring>>] {
        &self.rings
    }
}

impl Drop for Volume {
    fn drop(&mut self) {
        self.link.ended.store(true, Ordering::SeqCst);
    }
}

impl Link {
    /// The rings from where the storage server's answers stand: what it was asked before and did not answer it does then.
    fn activation(&self, activated: Activated) -> anyhow::Result<Activation> {
        let queues = self
            .events
            .iter()
            .enumerate()
            .map(|(index, (kick, call))| {
                let at = index as u64 * STRIDE;
                let mut queue = Queue::new(SIZE)?;
                queue.set_size(SIZE);
                queue.try_set_desc_table_address(GuestAddress(at + TABLE))?;
                queue.try_set_avail_ring_address(GuestAddress(at + AVAILABLE))?;
                queue.try_set_used_ring_address(GuestAddress(at + USED))?;
                let used = queue.used_idx(&self.memory, Ordering::Acquire)?.0;
                queue.set_next_avail(used);
                queue.set_next_used(used);
                queue.set_event_idx(true);
                queue.set_ready(true);
                Ok(Some(Active {
                    queue,
                    kick: kick.try_clone()?,
                    interrupt: Interrupt::own(call.try_clone()?),
                    under_way: Vec::new(),
                }))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(Activation {
            activated,
            memory: self.memory.clone(),
            features: VERSION_1 | RING_EVENT_IDX,
            queues,
        })
    }
}

/// The storage server broke away: joins it again, however long that takes, on the thread that saw it break. What waits for
/// the volume waits on meanwhile.
fn join_again(link: &Weak<Link>) {
    let mut wait = AGAIN_FIRST;
    loop {
        let Some(link) = link
            .upgrade()
            .filter(|link| !link.ended.load(Ordering::SeqCst))
        else {
            return;
        };
        let keep: &Keep<'_> = &|keep| {
            keep();
            true
        };
        let joined = match &link.rejoin {
            Some(rejoin) => rejoin(keep).map_err(|why| anyhow::anyhow!("{why:?}")),
            None => Ok(()),
        };
        let joined = joined.and_then(|()| match locked(&link.block).as_mut() {
            Some(block) => block.activate(link.activation(Activated::AfterPause)?),
            None => Ok(()),
        });
        match joined {
            Ok(()) => {
                // An answer given just before it broke away may not have been told.
                for (_, call) in &link.events {
                    let _ = call.write(1);
                }
                return;
            }
            Err(error) => {
                tracing::warn!(error = format!("{error:#}"), again_in = ?wait, "a kept machine's volume cannot be joined again yet");
            }
        }
        drop(link);
        std::thread::sleep(wait);
        wait = (wait * 2).min(AGAIN_MOST);
    }
}

/// One of the volume's rings, for one thread at a time.
pub struct Ring {
    memory: GuestMemoryMmap,
    at: u64,
    kick: EventFd,
    call: EventFd,
    /// The next place in the available ring, and up to where the storage server was told of it.
    next: u16,
    told: u16,
    seen: u16,
    free: Vec<u16>,
    /// Who asked for each part under way: `None` for one whose asker is gone.
    askers: Vec<Option<usize>>,
    /// Which parts under way are reads: the others change the volume, or flush it.
    reads: Vec<bool>,
}

/// An answered part. Its data stays until it is given back.
pub struct Done {
    pub part: u16,
    pub asker: Option<usize>,
    pub read: bool,
    pub well: bool,
}

impl Ring {
    fn lay(
        memory: &GuestMemoryMmap,
        at: u64,
        kick: &EventFd,
        call: &EventFd,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            memory: memory.clone(),
            at,
            kick: kick.try_clone()?,
            call: call.try_clone()?,
            next: 0,
            told: 0,
            seen: 0,
            free: (0..PARTS).rev().collect(),
            askers: vec![None; usize::from(PARTS)],
            reads: vec![true; usize::from(PARTS)],
        })
    }

    /// The event that rings when a part is answered.
    pub fn fd(&self) -> std::os::fd::RawFd {
        self.call.as_raw_fd()
    }

    pub fn hear(&self) {
        let _ = self.call.read();
    }

    /// A part nobody uses, whose data may be laid before it is asked.
    pub fn part(&mut self) -> Option<u16> {
        self.free.pop()
    }

    pub fn give_back(&mut self, part: u16) {
        self.free.push(part);
    }

    /// Whether nothing is under way.
    pub fn quiet(&self) -> bool {
        self.free.len() == usize::from(PARTS)
    }

    /// Nobody waits any more for what is under way: its answers are thrown away.
    pub fn forget(&mut self) {
        self.askers.fill(None);
    }

    pub fn memory(&self) -> &GuestMemoryMmap {
        &self.memory
    }

    /// Where a part's data is in the ring's memory.
    pub fn data(&self, part: u16) -> GuestAddress {
        GuestAddress(self.at + DATA + u64::from(part) * PART as u64)
    }

    /// Asks the volume; the storage server hears of it at the next [`Self::tell`].
    pub fn ask(
        &mut self,
        part: u16,
        kind: u32,
        sector: u64,
        length: usize,
        asker: Option<usize>,
    ) -> anyhow::Result<()> {
        let header = GuestAddress(self.at + HEADERS + 16 * u64::from(part));
        let status = GuestAddress(self.at + STATUSES + u64::from(part));
        self.memory.write_obj(kind, header)?;
        self.memory.write_obj(sector, GuestAddress(header.0 + 8))?;
        self.memory.write_obj(0xffu8, status)?;
        let head = part * 3;
        let way = if kind == IN { WRITE } else { 0 };
        let mut chain = vec![Descriptor::new(header.0, 16, NEXT, head + 1)];
        if length > 0 {
            chain.push(Descriptor::new(
                self.data(part).0,
                u32::try_from(length)?,
                NEXT | way,
                head + 2,
            ));
        }
        chain.push(Descriptor::new(status.0, 1, WRITE, 0));
        for (index, descriptor) in chain.into_iter().enumerate() {
            let place = self.at + TABLE + 16 * (u64::from(head) + index as u64);
            self.memory.write_obj(descriptor, GuestAddress(place))?;
        }
        let place = self.at + AVAILABLE + 4 + 2 * u64::from(self.next % SIZE);
        self.memory.write_obj(head, GuestAddress(place))?;
        self.next = self.next.wrapping_add(1);
        self.memory.store(
            self.next,
            GuestAddress(self.at + AVAILABLE + 2),
            Ordering::Release,
        )?;
        self.askers[usize::from(part)] = asker;
        self.reads[usize::from(part)] = kind == IN;
        Ok(())
    }

    /// Tells the storage server of what was asked, if it waits to be told.
    pub fn tell(&mut self) {
        let before = std::mem::replace(&mut self.told, self.next);
        if before == self.next {
            return;
        }
        fence(Ordering::SeqCst);
        let wanted: u16 = self
            .memory
            .load(
                GuestAddress(self.at + USED + 4 + 8 * u64::from(SIZE)),
                Ordering::Relaxed,
            )
            .unwrap_or(before);
        if self.next.wrapping_sub(wanted).wrapping_sub(1) < self.next.wrapping_sub(before) {
            let _ = self.kick.write(1);
        }
    }

    /// The next answered part.
    pub fn done(&mut self) -> Option<Done> {
        let used: u16 = self
            .memory
            .load(GuestAddress(self.at + USED + 2), Ordering::Acquire)
            .ok()?;
        if used == self.seen {
            return None;
        }
        let place = self.at + USED + 4 + 8 * u64::from(self.seen % SIZE);
        self.seen = self.seen.wrapping_add(1);
        let head: u32 = self.memory.read_obj(GuestAddress(place)).ok()?;
        let part = u16::try_from(head / 3).ok().filter(|part| *part < PARTS)?;
        let status: u8 = self
            .memory
            .read_obj(GuestAddress(self.at + STATUSES + u64::from(part)))
            .ok()?;
        Some(Done {
            part,
            asker: self.askers[usize::from(part)].take(),
            read: self.reads[usize::from(part)],
            well: status == 0,
        })
    }

    /// Looks for an answer for a moment, without sleeping: whether one came. The volume mostly answers sooner than a thread
    /// falls asleep and wakes again.
    pub fn soon(&self) -> bool {
        let until = Instant::now() + SOON;
        while !self.answered() {
            if self.quiet() || Instant::now() > until {
                return false;
            }
            std::hint::spin_loop();
        }
        true
    }

    fn answered(&self) -> bool {
        self.memory
            .load::<u16>(GuestAddress(self.at + USED + 2), Ordering::Acquire)
            .is_ok_and(|used| used != self.seen)
    }

    /// Has the event ring at the next answer; false when one is there already.
    pub fn wait_for_more(&self) -> bool {
        let event = GuestAddress(self.at + AVAILABLE + 4 + 2 * u64::from(SIZE));
        let _ = self.memory.store(self.seen, event, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        !self.answered()
    }
}

const _: () = assert!(PARTS * 3 <= SIZE && 0x3000 + 6 + 8 * SIZE as u64 <= HEADERS);
