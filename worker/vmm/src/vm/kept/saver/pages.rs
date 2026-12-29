//! What a machine's memory holds and what it held at the last save: finds what changed, and reads runs for a full copy.
//!
//! What was written is known from two places. KVM's log has what the processors wrote: a page is watched (write-protected)
//! until it is written, which costs a fault, and then stays in the log, unwatched, until it is watched again. So a page that
//! is written in save after save costs one fault, and is compared every time. The regions' bitmaps have what the vmm's own
//! devices wrote; nothing is watched for those.

use std::cell::UnsafeCell;
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use anyhow::Context;
use kvm_bindings::{KVM_MEM_LOG_DIRTY_PAGES, kvm_enable_cap, kvm_userspace_memory_region};
use kvm_ioctls::VmFd;
use virtax_keeper::wire::{CHUNK, PAGE, PageHead, Run};
use vm_memory::{GuestMemoryBackend, GuestMemoryRegion};

use crate::vm::bus::lock;
use crate::vm::memory::GuestMemoryMmap;

const CAP_MANUAL_DIRTY_LOG_PROTECT2: u32 = 168;

#[repr(C)]
struct ClearDirtyLog {
    slot: u32,
    pages: u32,
    first: u64,
    bitmap: *const u64,
}
/// _IOWR(0xAE, 0xc0, struct kvm_clear_dirty_log)
const KVM_CLEAR_DIRTY_LOG: libc::c_ulong = (3 << 30) | (24 << 16) | (0xAE << 8) | 0xc0;

/// A page is watched again once it did not change for this many saves: soon at first, since most are written once and then
/// left alone. One that is written again within `SOON` saves of that costs a fault each time, which is as much as comparing
/// it some 60 times: it is given more time from then on. For a busy Postgres this is a fifth fewer pages to compare than the
/// same 32 saves for every page, with as many faults.
const QUIET: u8 = 6;
const QUIET_LONG: u8 = 64;
const SOON: u32 = 64;

/// How much of a full copy is read at once: a save may have to wait for that.
pub const SLICE: usize = 64;

/// A region of the machine's memory.
struct Slot {
    number: u32,
    at: u64,
    /// Its first page's number among all of the machine's.
    first: u64,
    pages: usize,
    live: *mut u8,
    /// What the keepers have of each page, once `known` says so.
    before: *mut u8,
    known: Vec<AtomicU64>,
}

// SAFETY: both pointers are to mappings that live as long as the slot; who may touch `before` when is what `Memory` says.
unsafe impl Send for Slot {}
// SAFETY: as above.
unsafe impl Sync for Slot {}

impl Slot {
    fn knows(&self, page: usize) -> bool {
        self.known[page / 64].load(Ordering::Relaxed) >> (page % 64) & 1 != 0
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        // SAFETY: the mapping `Memory::new` made, of this length; nobody has it any more.
        unsafe { libc::munmap(self.before.cast(), self.pages * PAGE) };
    }
}

/// The machine's memory, and what it held at the newest save. Whoever compares holds `turn` to write, whoever reads for a
/// full copy holds it to read: so what a full copy is given of a page is always what the next save is compared with.
pub struct Memory {
    guest: GuestMemoryMmap,
    slots: Vec<Slot>,
    /// The newest save the previous content is of.
    turn: RwLock<u64>,
}

impl Memory {
    pub fn new(guest: &GuestMemoryMmap, save: u64) -> anyhow::Result<Self> {
        let mut slots = Vec::new();
        let mut first = 0;
        for (number, region) in guest.iter().enumerate() {
            let pages = usize::try_from(region.len())? / PAGE;
            // Touched only where a page is written, so it takes no more room than those.
            // SAFETY: a new anonymous mapping, with no address asked for.
            let before = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    pages * PAGE,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                    -1,
                    0,
                )
            };
            if before == libc::MAP_FAILED {
                return Err(std::io::Error::last_os_error())
                    .context("no room for what the machine's memory held before");
            }
            slots.push(Slot {
                number: u32::try_from(number)?,
                at: region.start_addr().0,
                first,
                pages,
                live: region.as_ptr(),
                before: before.cast(),
                known: (0..pages.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
            });
            first += pages as u64;
        }
        Ok(Self {
            guest: guest.clone(),
            slots,
            turn: RwLock::new(save),
        })
    }

    pub fn runs(&self) -> Vec<Run> {
        self.slots
            .iter()
            .map(|slot| Run {
                at: slot.at,
                size: (slot.pages * PAGE) as u64,
            })
            .collect()
    }

    /// Keeps full copies out until the save is taken; it is set to the save's number before the machine goes on.
    pub fn take(&self) -> RwLockWriteGuard<'_, u64> {
        self.turn.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn reads(&self) -> RwLockReadGuard<'_, u64> {
        self.turn.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn newest(&self) -> u64 {
        *self.reads()
    }

    /// Reads the next run of at most [`SLICE`] pages, from page `from` on, for a full copy, and says how many it read and
    /// which save is the newest. 0 pages: there are no more.
    ///
    /// A page that is known is read as the last save left it, never as it is now: the next save carries only what differs
    /// from that. One that is not known was not written since the log is on, or it goes whole into the next save: it may be
    /// read as it is, even half written. What is read must be sent before any save newer than the one said here.
    pub fn slice(&self, from: u64, into: &mut [u8; SLICE * PAGE]) -> (usize, u64) {
        let save = self.reads();
        let Some(slot) = self
            .slots
            .iter()
            .find(|slot| (slot.first..slot.first + slot.pages as u64).contains(&from))
        else {
            return (0, *save);
        };
        let first = (from - slot.first) as usize;
        let count = SLICE.min(slot.pages - first);
        for (page, into) in (first..first + count).zip(into.as_chunks_mut::<PAGE>().0) {
            let from = if slot.knows(page) {
                slot.before
            } else {
                slot.live
            };
            // SAFETY: the page is within both mappings. Nobody writes `before` while `turn` is held to read; the machine may
            // write `live`, and what is then read of it does not matter, as said above.
            unsafe {
                std::ptr::copy_nonoverlapping(from.add(page * PAGE), into.as_mut_ptr(), PAGE);
            }
        }
        (count, *save)
    }
}

/// One page to compare: its slot from bit 32 on, its number within that below, and two marks.
type Item = u64;
/// It is in KVM's log: it can be watched again.
const LOGGED: u64 = 1 << 62;
/// It did not change since the last save.
const SAME: u64 = 1 << 63;

fn place(item: Item) -> (usize, usize) {
    (
        ((item & !(LOGGED | SAME)) >> 32) as usize,
        (item & 0xffff_ffff) as usize,
    )
}

/// What changed, as one thread found it: the chunks of all pages follow each other in the order of the heads.
#[derive(Default)]
pub struct Changes {
    pub heads: Vec<PageHead>,
    pub chunks: Vec<u8>,
}

/// Appends the chunks of `live` that differ from `before`, or all of them if `whole`, and brings `before` up to them. Which
/// ones, one bit each. Each changed chunk is read once: what is sent and what is remembered are the same even if somebody writes
/// the page meanwhile, who then is in the log of the next save.
///
/// # Safety
/// Both are whole pages, and nobody else touches `before`.
unsafe fn renew(live: *const u8, before: *mut u8, whole: bool, out: &mut Vec<u8>) -> u64 {
    type Words = [u64; CHUNK / 8];
    // Most pages did not change, and this is the fastest way to know.
    // SAFETY: both are whole pages.
    if !whole && unsafe { libc::memcmp(live.cast(), before.cast(), PAGE) } == 0 {
        return 0;
    }
    let mut chunks = 0;
    for chunk in 0..PAGE / CHUNK {
        // SAFETY: the chunk is within both pages, which are aligned for words.
        unsafe {
            let was = before.add(chunk * CHUNK).cast::<Words>();
            let now = live.add(chunk * CHUNK).cast::<Words>().read_volatile();
            if whole || now != was.read() {
                was.write(now);
                let at = out.len();
                out.reserve(CHUNK);
                out.as_mut_ptr()
                    .add(at)
                    .cast::<Words>()
                    .write_unaligned(now);
                out.set_len(at + CHUNK);
                chunks |= 1 << chunk;
            }
        }
    }
    chunks
}

/// The pages of one save to compare. The saver fills it between two turns; in a turn each item is one thread's.
#[derive(Default)]
struct List(UnsafeCell<Vec<Item>>);

// SAFETY: it is behind a lock that is held to write by who fills it. Who holds that to read touches only the items it took
// by counting `Work::next` up, and nobody else takes those.
unsafe impl Sync for List {}

/// What the threads that compare share.
struct Work {
    memory: Arc<Memory>,
    list: RwLock<List>,
    /// The next item nobody took, and how many are done.
    next: AtomicUsize,
    done: AtomicUsize,
    turn: AtomicU64,
    awake: AtomicBool,
    ended: AtomicBool,
    found: Vec<Mutex<Changes>>,
}

impl Work {
    /// Compares pages until none is left. A thread that comes late finds none, and nobody waits for it.
    fn compare(&self, thread: usize) {
        let mut found = lock(&self.found[thread]);
        let list = self.list.read().unwrap_or_else(PoisonError::into_inner);
        // SAFETY: the list itself changes only while the lock is held to write.
        let (items, count) =
            unsafe { ((*list.0.get()).as_ptr().cast_mut(), (*list.0.get()).len()) };
        loop {
            let from = self.next.fetch_add(8, Ordering::Relaxed);
            if from >= count {
                return;
            }
            let to = (from + 8).min(count);
            for index in from..to {
                // SAFETY: this thread alone took the index, which is within the list. Its page is within its slot, the
                // machine stands still, and `turn` is held to write by the saver, so nobody else touches `before`.
                unsafe {
                    let item = items.add(index);
                    let (slot, page) = place(*item);
                    let slot = &self.memory.slots[slot];
                    let whole = !slot.knows(page);
                    let chunks = renew(
                        slot.live.add(page * PAGE),
                        slot.before.add(page * PAGE),
                        whole,
                        &mut found.chunks,
                    );
                    if whole {
                        slot.known[page / 64].fetch_or(1 << (page % 64), Ordering::Relaxed);
                    }
                    if chunks == 0 {
                        *item |= SAME;
                    } else {
                        found.heads.push(PageHead {
                            page: slot.first + page as u64,
                            chunks,
                        });
                    }
                }
            }
            self.done.fetch_add(to - from, Ordering::Release);
        }
    }

    fn help(&self, thread: usize) {
        let mut seen = 0;
        while !self.ended.load(Ordering::Acquire) {
            // Asleep between saves; woken a little before one, and then it looks without sleeping.
            if !self.awake.load(Ordering::Acquire) {
                std::thread::park_timeout(Duration::from_millis(500));
                continue;
            }
            let turn = self.turn.load(Ordering::Acquire);
            if turn != seen {
                seen = turn;
                self.compare(thread);
            }
            std::hint::spin_loop();
        }
    }
}

/// How each slot's pages are watched. The saver's alone.
struct Watch {
    /// For how many saves each page did not change, and for how many it may until it is watched again: 0 while it is watched.
    quiet: Vec<u8>,
    limit: Vec<u8>,
    /// When it was last watched again, by `Finder::saves`; 0: never.
    since: Vec<u32>,
    /// The pages to be watched again.
    rest: Vec<u64>,
    /// The pages that the next save compares whatever the log says.
    again: Vec<u64>,
}

/// Finds what changed since the save before.
pub struct Finder {
    vm: Arc<VmFd>,
    work: Arc<Work>,
    helpers: Vec<std::thread::JoinHandle<()>>,
    watches: Vec<Watch>,
    /// How many saves it looked for.
    saves: u32,
    /// How many pages the last log had, but for those watched again since.
    unwatched: usize,
    /// How many pages the last save had to compare.
    pub compared: usize,
    /// How many of them had to fault since the save before, so as to be logged.
    pub faulted: usize,
}

/// Turns KVM's log of written pages on or off, for all of the machine's memory. On, a page stays in the log until it is watched
/// again by hand.
pub fn log(vm: &VmFd, guest: &GuestMemoryMmap, on: bool) -> anyhow::Result<()> {
    if on {
        let manual = kvm_enable_cap {
            cap: CAP_MANUAL_DIRTY_LOG_PROTECT2,
            args: [1, 0, 0, 0],
            ..Default::default()
        };
        vm.enable_cap(&manual)
            .context("this KVM cannot watch chosen pages again")?;
    }
    for (number, region) in guest.iter().enumerate() {
        let region = kvm_userspace_memory_region {
            slot: u32::try_from(number)?,
            flags: if on { KVM_MEM_LOG_DIRTY_PAGES } else { 0 },
            guest_phys_addr: region.start_addr().0,
            memory_size: region.len(),
            userspace_addr: region.as_ptr() as u64,
        };
        // SAFETY: the same slot at the same place, with only its flag changed; its mapping lives as long as the machine.
        unsafe { vm.set_user_memory_region(region) }
            .context("cannot turn KVM's log of written pages")?;
    }
    Ok(())
}

/// Empties the log, which is on, and has every page in it watched again. The machine does not run yet: what is in the log are
/// pages that KVM was told to put in sight, and counts as written.
pub fn empty_log(vm: &VmFd, guest: &GuestMemoryMmap) -> anyhow::Result<()> {
    for (number, region) in guest.iter().enumerate() {
        let slot = u32::try_from(number)?;
        let pages = usize::try_from(region.len())? / PAGE;
        let logged = vm
            .get_dirty_log(slot, pages * PAGE)
            .context("cannot ask KVM what was written")?;
        if logged.iter().all(|word| *word == 0) {
            continue;
        }
        let clear = ClearDirtyLog {
            slot,
            pages: u32::try_from(pages)?,
            first: 0,
            bitmap: logged.as_ptr(),
        };
        // SAFETY: the bitmap has a bit for each page of the slot.
        let done = unsafe { libc::ioctl(vm.as_raw_fd(), KVM_CLEAR_DIRTY_LOG, &raw const clear) };
        anyhow::ensure!(
            done == 0,
            "cannot have pages watched: {}",
            std::io::Error::last_os_error()
        );
    }
    Ok(())
}

impl Finder {
    /// Turns KVM's log on. From then on whatever is written is found, so a full copy may begin.
    pub fn start(vm: Arc<VmFd>, memory: Arc<Memory>, threads: usize) -> anyhow::Result<Self> {
        let watches = memory
            .slots
            .iter()
            .map(|slot| Watch {
                quiet: vec![0; slot.pages],
                limit: vec![0; slot.pages],
                since: vec![0; slot.pages],
                rest: vec![0; slot.pages.div_ceil(64)],
                again: vec![0; slot.pages.div_ceil(64)],
            })
            .collect();
        let work = Arc::new(Work {
            memory,
            list: RwLock::default(),
            next: AtomicUsize::new(0),
            done: AtomicUsize::new(0),
            turn: AtomicU64::new(0),
            awake: AtomicBool::new(false),
            ended: AtomicBool::new(false),
            found: (0..threads.max(1)).map(|_| Mutex::default()).collect(),
        });
        log(&vm, &work.memory.guest, true)?;
        let mut finder = Self {
            vm,
            work,
            helpers: Vec::new(),
            watches,
            saves: 0,
            unwatched: 0,
            compared: 0,
            faulted: 0,
        };
        for thread in 1..threads {
            let work = finder.work.clone();
            let helper = std::thread::Builder::new()
                .name("virtax-compare".into())
                .spawn(move || work.help(thread))?;
            finder.helpers.push(helper);
        }
        Ok(finder)
    }

    /// Forgets what the vmm wrote until now: for a machine whose keepers get a full copy first. The log is on already.
    pub fn forget_the_vmms(&self) {
        for region in self.work.memory.guest.iter() {
            (**region).bitmap().reset();
        }
    }

    /// Wakes the helpers, a little before a save, or lets them sleep.
    pub fn wake(&self, awake: bool) {
        if self.work.awake.swap(awake, Ordering::AcqRel) != awake && awake {
            self.helpers
                .iter()
                .for_each(|helper| helper.thread().unpark());
        }
    }

    /// Begins to compare what was written: the helpers go ahead until `changes` helps them and waits. The machine stands
    /// still, its devices are shut and `Memory::take` is held.
    pub fn compare(&mut self) -> anyhow::Result<()> {
        let slots = &self.work.memory.slots;
        // Asked for all slots before anything is taken from a bitmap: what fails here loses nothing.
        let logs = slots
            .iter()
            .map(|slot| self.vm.get_dirty_log(slot.number, slot.pages * PAGE))
            .collect::<Result<Vec<_>, _>>()
            .context("cannot ask KVM what was written")?;
        let mut logged = 0;
        {
            let mut list = self
                .work
                .list
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let list = list.0.get_mut();
            list.clear();
            for (index, ((log, region), watch)) in logs
                .iter()
                .zip(self.work.memory.guest.iter())
                .zip(&mut self.watches)
                .enumerate()
            {
                let marked = (**region).bitmap().get_and_reset();
                for (word, ((log, marked), again)) in
                    log.iter().zip(marked).zip(&mut watch.again).enumerate()
                {
                    let mut bits = log | marked | std::mem::take(again);
                    while bits != 0 {
                        let bit = bits.trailing_zeros();
                        bits &= bits - 1;
                        let page = (word * 64) as u64 + u64::from(bit);
                        let mark = if log >> bit & 1 != 0 { LOGGED } else { 0 };
                        logged += usize::from(mark != 0);
                        list.push((index as u64) << 32 | page | mark);
                    }
                }
            }
            self.compared = list.len();
            self.work.done.store(0, Ordering::Relaxed);
            self.work.next.store(0, Ordering::Relaxed);
        }
        self.faulted = logged.saturating_sub(self.unwatched);
        self.unwatched = logged;
        self.work.turn.fetch_add(1, Ordering::Release);
        Ok(())
    }

    /// Helps to compare, and hands over what changed. The machine may go on after that.
    pub fn changes(&mut self) -> Vec<Changes> {
        self.work.compare(0);
        while self.work.done.load(Ordering::Acquire) < self.compared {
            std::hint::spin_loop();
        }
        self.work
            .found
            .iter()
            .map(|found| std::mem::take(&mut *lock(found)))
            .collect()
    }

    /// The changes just found are not sent after all: their pages go whole into the next save.
    pub fn unsent(&mut self, changes: &[Changes]) {
        for head in changes.iter().flat_map(|changes| &changes.heads) {
            for (slot, watch) in self.work.memory.slots.iter().zip(&mut self.watches) {
                if let Some(page) = head.page.checked_sub(slot.first)
                    && (page as usize) < slot.pages
                {
                    let (word, bit) = (page as usize / 64, 1 << (page % 64));
                    slot.known[word].fetch_and(!bit, Ordering::Relaxed);
                    watch.again[word] |= bit;
                }
            }
        }
    }

    /// Has the pages that did not change for a while watched again. Done while the machine runs: whatever it writes into such
    /// a page until KVM watches it is in no log, so the next save compares the page in any case.
    pub fn watch(&mut self) -> anyhow::Result<()> {
        self.saves = self.saves.wrapping_add(1).max(1);
        let mut rests = vec![None; self.watches.len()];
        {
            let mut list = self
                .work
                .list
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            for &item in list.0.get_mut().iter().filter(|&&item| item & LOGGED != 0) {
                let (slot, page) = place(item);
                let watch = &mut self.watches[slot];
                let quiet = &mut watch.quiet[page];
                *quiet = if item & SAME != 0 { *quiet + 1 } else { 0 };
                let (limit, since) = (&mut watch.limit[page], &mut watch.since[page]);
                if *limit == 0 {
                    let again = *since != 0 && self.saves.wrapping_sub(*since) <= SOON;
                    *limit = if again { QUIET_LONG } else { QUIET };
                }
                if *quiet >= *limit {
                    (*quiet, *limit, *since) = (0, 0, self.saves);
                    watch.rest[page / 64] |= 1 << (page % 64);
                    self.unwatched = self.unwatched.saturating_sub(1);
                    let (first, last) = rests[slot].get_or_insert((page / 64, page / 64));
                    *first = (*first).min(page / 64);
                    *last = (*last).max(page / 64);
                }
            }
        }
        for ((slot, watch), words) in self
            .work
            .memory
            .slots
            .iter()
            .zip(&mut self.watches)
            .zip(rests)
        {
            let Some((first, last)) = words else {
                continue;
            };
            let clear = ClearDirtyLog {
                slot: slot.number,
                pages: ((last + 1) * 64).min(slot.pages) as u32 - first as u32 * 64,
                first: first as u64 * 64,
                bitmap: watch.rest[first..].as_ptr(),
            };
            // SAFETY: the bitmap has a bit for each page named.
            let done =
                unsafe { libc::ioctl(self.vm.as_raw_fd(), KVM_CLEAR_DIRTY_LOG, &raw const clear) };
            let error = std::io::Error::last_os_error();
            for (rest, again) in watch.rest[first..=last]
                .iter_mut()
                .zip(&mut watch.again[first..=last])
            {
                *again |= std::mem::take(rest);
            }
            anyhow::ensure!(done == 0, "cannot have pages watched again: {error}");
        }
        Ok(())
    }
}

impl Drop for Finder {
    fn drop(&mut self) {
        self.work.ended.store(true, Ordering::Release);
        for helper in self.helpers.drain(..) {
            helper.thread().unpark();
            let _ = helper.join();
        }
        if let Err(error) = log(&self.vm, &self.work.memory.guest, false) {
            tracing::warn!("KVM goes on logging what the machine writes: {error:#}");
        }
    }
}
