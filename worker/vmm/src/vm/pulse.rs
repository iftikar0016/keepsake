//! An experiment: saves a running machine again and again, from inside its monitor. It holds the processors, asks KVM's own
//! log which pages they wrote, compares those with what they held at the save before, and lets the machine go on.
//!
//! A page that is written in save after save stays unwatched, so that writing it costs no fault, and is compared every time.
//! One that did not change for a while is watched again (KVM_CLEAR_DIRTY_LOG takes just the pages it is given).
//!
//! What devices write (vhost-net, the storage server) is not in KVM's log: this measures what saving costs, nothing more.
//!
//! Told what to do by the file VIRTAX_PULSE names, read again every tenth of a second: "off", or
//! "INTERVAL_US QUIET THREADS". When it is told "off" it writes what it measured beside that file.

use std::fmt::Write as _;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::vm::memory::GuestMemoryMmap;
use anyhow::Context;
use kvm_bindings::{KVM_MEM_LOG_DIRTY_PAGES, kvm_enable_cap, kvm_userspace_memory_region};
use kvm_ioctls::VmFd;
use vm_memory::{Address, GuestMemoryBackend, GuestMemoryRegion};

use super::vcpu::Stopper;

const PAGE: usize = 4096;
const WORDS: usize = PAGE / 8;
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

struct Slot {
    number: u32,
    at: u64,
    pages: usize,
    memory: *mut u8,
    before: Vec<u8>,
    quiet: Vec<u8>,
    rest: Vec<u64>,
    rests: usize,
}

/// One page to compare: which slot, which page of it.
type Item = (u32, u32);

/// What the threads that compare share. Raw pointers into the slots: each item is one page, taken by one thread.
struct Shared {
    items: AtomicU64,
    count: AtomicUsize,
    next: AtomicUsize,
    turn: AtomicU64,
    left: AtomicUsize,
    awake: AtomicBool,
    ended: AtomicBool,
    views: Vec<(usize, usize)>,
    same: AtomicU64,
    bytes: AtomicU64,
}

/// Compares `new` with `old`, brings `old` up to it, and says how many bytes sending the change would take: a bit for each
/// word of 8 bytes and the words that changed, or 0 when nothing did.
///
/// # Safety
/// Both point at a whole page; nobody else touches `old`.
unsafe fn renew(new: *const u64, old: *mut u64) -> u64 {
    let mut changed = 0u64;
    let mut at = 0;
    while at < WORDS {
        let mut differs = 0u64;
        // SAFETY: at + 8 is within the page, as WORDS is a multiple of 8.
        unsafe {
            for word in at..at + 8 {
                differs |= new.add(word).read_volatile() ^ old.add(word).read();
            }
            if differs != 0 {
                for word in at..at + 8 {
                    let value = new.add(word).read_volatile();
                    changed += u64::from(value != old.add(word).read());
                    old.add(word).write(value);
                }
            }
        }
        at += 8;
    }
    if changed == 0 {
        0
    } else {
        (changed * 8 + 72).min(PAGE as u64 + 8)
    }
}

fn compare(shared: &Shared) {
    let items = shared.items.load(Ordering::Acquire) as *const Item;
    let count = shared.count.load(Ordering::Acquire);
    let (mut same, mut bytes) = (0, 0);
    loop {
        let from = shared.next.fetch_add(16, Ordering::Relaxed);
        if from >= count {
            break;
        }
        for index in from..(from + 16).min(count) {
            // SAFETY: the list outlives the turn, and each index is given to one thread; the views are the slots' memory and copies.
            unsafe {
                let item = items.add(index).cast_mut();
                let (slot, page) = *item;
                let (memory, before) = shared.views[slot as usize];
                let offset = page as usize * PAGE;
                let sent = renew(
                    (memory + offset) as *const u64,
                    (before + offset) as *mut u64,
                );
                if sent == 0 {
                    same += 1;
                    // Marked for the one who gives the turns: this page did not change.
                    (*item).0 = slot | 1 << 31;
                }
                bytes += sent;
            }
        }
    }
    shared.same.fetch_add(same, Ordering::Relaxed);
    shared.bytes.fetch_add(bytes, Ordering::Relaxed);
}

fn helper(shared: &Shared) {
    let mut seen = 0;
    loop {
        // Asleep between saves; woken a little before one, and then it looks without sleeping.
        while !shared.awake.load(Ordering::Acquire) {
            if shared.ended.load(Ordering::Acquire) {
                return;
            }
            std::thread::park_timeout(Duration::from_millis(50));
        }
        while shared.awake.load(Ordering::Acquire) {
            let turn = shared.turn.load(Ordering::Acquire);
            if turn != seen {
                seen = turn;
                compare(shared);
                shared.left.fetch_sub(1, Ordering::AcqRel);
            }
            std::hint::spin_loop();
        }
    }
}

#[derive(Default)]
struct Figures {
    held: Vec<f64>,
    stop: Vec<f64>,
    ask: Vec<f64>,
    rest: Vec<f64>,
    compare: Vec<f64>,
    pages: Vec<f64>,
    same: Vec<f64>,
    rested: Vec<f64>,
    bytes: Vec<f64>,
    late: u64,
}

fn say(out: &mut String, name: &str, all: &mut [f64]) {
    if all.is_empty() {
        return;
    }
    let mean = all.iter().sum::<f64>() / all.len() as f64;
    all.sort_by(f64::total_cmp);
    let at = |share: usize| all[(all.len() * share / 100).min(all.len() - 1)];
    let _ = write!(
        out,
        ",\"{name}\":{{\"mean\":{mean:.1},\"p50\":{:.1},\"p90\":{:.1},\"p99\":{:.1},\"max\":{:.1}}}",
        at(50),
        at(90),
        at(99),
        at(100)
    );
}

fn us(from: Instant) -> f64 {
    from.elapsed().as_secs_f64() * 1e6
}

fn log(vm: &VmFd, slots: &[Slot], on: bool) -> anyhow::Result<()> {
    for slot in slots {
        let region = kvm_userspace_memory_region {
            slot: slot.number,
            flags: if on { KVM_MEM_LOG_DIRTY_PAGES } else { 0 },
            guest_phys_addr: slot.at,
            memory_size: (slot.pages * PAGE) as u64,
            userspace_addr: slot.memory as u64,
        };
        // SAFETY: the same slot at the same place, with only its flag changed; its mapping lives as long as the machine.
        unsafe { vm.set_user_memory_region(region) }
            .context("cannot turn KVM's log of written pages")?;
    }
    Ok(())
}

fn pulse(
    vm: &VmFd,
    stopper: &Stopper,
    slots: &mut [Slot],
    every: Duration,
    quiet: u8,
    threads: usize,
    told: &dyn Fn() -> bool,
) -> anyhow::Result<String> {
    log(vm, slots, true)?;
    let shared = Arc::new(Shared {
        items: AtomicU64::new(0),
        count: AtomicUsize::new(0),
        next: AtomicUsize::new(0),
        turn: AtomicU64::new(0),
        left: AtomicUsize::new(0),
        awake: AtomicBool::new(false),
        ended: AtomicBool::new(false),
        views: slots
            .iter_mut()
            .map(|slot| (slot.memory as usize, slot.before.as_mut_ptr() as usize))
            .collect(),
        same: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    });
    let helpers: Vec<_> = (1..threads)
        .map(|_| {
            let shared = shared.clone();
            std::thread::spawn(move || helper(&shared))
        })
        .collect();
    // What the memory holds now is what the first save is compared with.
    for slot in slots.iter_mut() {
        // SAFETY: both are the slot's whole length; the machine may write meanwhile, and what it writes is in KVM's log.
        unsafe {
            std::ptr::copy_nonoverlapping(slot.memory, slot.before.as_mut_ptr(), slot.pages * PAGE)
        };
    }
    let ahead = Duration::from_micros(120);
    let mut figures = Figures::default();
    let mut items: Vec<Item> = Vec::with_capacity(1 << 16);
    let began = Instant::now();
    let mut next = began + every;
    while told() {
        if let Some(wait) = (next - ahead).checked_duration_since(Instant::now()) {
            std::thread::sleep(wait);
        }
        shared.awake.store(true, Ordering::Release);
        helpers.iter().for_each(|helper| helper.thread().unpark());
        while Instant::now() < next {
            std::hint::spin_loop();
        }

        let t0 = Instant::now();
        stopper.stop();
        let stop = us(t0);
        let t1 = Instant::now();
        items.clear();
        for (index, slot) in slots.iter().enumerate() {
            let written = vm
                .get_dirty_log(slot.number, slot.pages * PAGE)
                .context("cannot ask KVM what was written")?;
            for (word, mut bits) in written.into_iter().enumerate() {
                while bits != 0 {
                    items.push((index as u32, (word * 64) as u32 + bits.trailing_zeros()));
                    bits &= bits - 1;
                }
            }
        }
        let ask = us(t1);
        let t2 = Instant::now();
        let mut rested = 0;
        for slot in slots.iter_mut().filter(|slot| slot.rests > 0) {
            rested += slot.rests;
            let clear = ClearDirtyLog {
                slot: slot.number,
                pages: slot.pages as u32,
                first: 0,
                bitmap: slot.rest.as_ptr(),
            };
            // SAFETY: the bitmap has a bit for each page of the slot.
            let done =
                unsafe { libc::ioctl(vm.as_raw_fd(), KVM_CLEAR_DIRTY_LOG, &raw const clear) };
            anyhow::ensure!(
                done == 0,
                "cannot have pages watched again: {}",
                std::io::Error::last_os_error()
            );
            slot.rest.fill(0);
            slot.rests = 0;
        }
        let rest = us(t2);
        let t3 = Instant::now();
        shared.same.store(0, Ordering::Relaxed);
        shared.bytes.store(0, Ordering::Relaxed);
        shared
            .items
            .store(items.as_mut_ptr() as u64, Ordering::Release);
        shared.count.store(items.len(), Ordering::Release);
        shared.next.store(0, Ordering::Release);
        shared.left.store(helpers.len(), Ordering::Release);
        shared.turn.fetch_add(1, Ordering::AcqRel);
        compare(&shared);
        while shared.left.load(Ordering::Acquire) != 0 {
            std::hint::spin_loop();
        }
        let compared = us(t3);
        stopper.go();
        figures.held.push(us(t0));
        shared.awake.store(false, Ordering::Release);

        for &(slot, page) in &items {
            let same = slot >> 31 != 0;
            let slot = &mut slots[(slot & !(1 << 31)) as usize];
            let count = &mut slot.quiet[page as usize];
            *count = if same { count.saturating_add(1) } else { 0 };
            if *count >= quiet {
                *count = 0;
                slot.rest[page as usize / 64] |= 1 << (page % 64);
                slot.rests += 1;
            }
        }
        figures.stop.push(stop);
        figures.ask.push(ask);
        figures.rest.push(rest);
        figures.compare.push(compared);
        figures.pages.push(items.len() as f64);
        figures
            .same
            .push(shared.same.load(Ordering::Relaxed) as f64);
        figures.rested.push(rested as f64);
        figures
            .bytes
            .push(shared.bytes.load(Ordering::Relaxed) as f64);
        next += every;
        if next < Instant::now() + ahead {
            figures.late += 1;
            next = Instant::now() + ahead;
        }
    }
    let took = began.elapsed().as_secs_f64();
    shared.ended.store(true, Ordering::Release);
    for helper in helpers {
        helper.thread().unpark();
        let _ = helper.join();
    }
    log(vm, slots, false)?;
    for slot in slots.iter_mut() {
        slot.quiet.fill(0);
        slot.rest.fill(0);
        slot.rests = 0;
    }
    let saves = figures.held.len();
    let mut out = format!(
        "{{\"saves\":{saves},\"per_second\":{:.1},\"late\":{},\"threads\":{threads},\"quiet\":{quiet}",
        saves as f64 / took,
        figures.late
    );
    say(&mut out, "held_us", &mut figures.held);
    say(&mut out, "stop_us", &mut figures.stop);
    say(&mut out, "list_us", &mut figures.ask);
    say(&mut out, "rest_us", &mut figures.rest);
    say(&mut out, "copy_us", &mut figures.compare);
    say(&mut out, "pages", &mut figures.pages);
    say(&mut out, "same_pages", &mut figures.same);
    say(&mut out, "rested_runs", &mut figures.rested);
    say(&mut out, "packed_bytes", &mut figures.bytes);
    out.push('}');
    Ok(out)
}

/// Begins to listen to the file that VIRTAX_PULSE names, if it names one: a machine without it is left alone.
pub fn listen(vm: &Arc<VmFd>, memory: &GuestMemoryMmap, stopper: Stopper) {
    let Some(orders) = std::env::var_os("VIRTAX_PULSE").map(std::path::PathBuf::from) else {
        return;
    };
    let (vm, memory) = (vm.clone(), memory.clone());
    let spawned = std::thread::Builder::new()
        .name("virtax-pulse".into())
        .spawn(move || {
            let manual = kvm_enable_cap {
                cap: CAP_MANUAL_DIRTY_LOG_PROTECT2,
                args: [1, 0, 0, 0],
                ..Default::default()
            };
            if let Err(error) = vm.enable_cap(&manual) {
                tracing::error!(%error, "this KVM cannot watch chosen pages again");
                return;
            }
            let mut slots: Vec<Slot> = memory
                .iter()
                .enumerate()
                .map(|(number, region)| {
                    let pages = region.len() as usize / PAGE;
                    Slot {
                        number: number as u32,
                        at: region.start_addr().raw_value(),
                        pages,
                        memory: region.as_ptr(),
                        before: Vec::new(),
                        quiet: vec![0; pages],
                        rest: vec![0; pages.div_ceil(64)],
                        rests: 0,
                    }
                })
                .collect();
            let read = || {
                std::fs::read_to_string(&orders)
                    .unwrap_or_default()
                    .trim()
                    .to_owned()
            };
            loop {
                let order = read();
                let words: Vec<u64> = order
                    .split_whitespace()
                    .filter_map(|word| word.parse().ok())
                    .collect();
                let [every, quiet, threads] = words[..] else {
                    std::thread::sleep(Duration::from_millis(100));
                    continue;
                };
                for slot in &mut slots {
                    slot.before.resize(slot.pages * PAGE, 0);
                }
                let looked = std::cell::Cell::new(Instant::now());
                let told = || {
                    if looked.get().elapsed() < Duration::from_millis(100) {
                        return true;
                    }
                    looked.set(Instant::now());
                    read() == order
                };
                let answer = pulse(
                    &vm,
                    &stopper,
                    &mut slots,
                    Duration::from_micros(every.max(500)),
                    quiet.clamp(1, 255) as u8,
                    threads.clamp(1, 16) as usize,
                    &told,
                )
                .unwrap_or_else(|error| format!("{{\"error\":{:?}}}", format!("{error:#}")));
                let _ = std::fs::write(orders.with_extension("json"), answer);
            }
        });
    if let Err(error) = spawned {
        tracing::error!(%error, "no thread for the pulse");
    }
}
