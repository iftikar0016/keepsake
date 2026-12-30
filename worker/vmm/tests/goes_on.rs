//! A machine that checks itself all the time is saved while it runs, thrown away, and goes on in a new vm from a save, some
//! hundred times in a row, and never notices. Nor does anybody hear from it what it then does not know any more.
//!
//! The saver and the keepers are played by this test: it takes each save as the saver does and lays it down as a keeper does.
//! So it can leave a save out, or break a rule, and see that the machine or the listener notices.

#![cfg(target_arch = "x86_64")]
#![allow(clippy::unwrap_used)]

#[path = "goes_on/parts.rs"]
mod parts;

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kvm_bindings::{KVM_MEM_LOG_DIRTY_PAGES, kvm_userspace_memory_region};
use parts::{COMMAND_LINE, DISK, Heard, Served, guest, kernel};
use tokio::sync::mpsc;
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, VolumeName,
};
use virtax_vmm::fitting::{self, Fittings};
use virtax_vmm::storage::Storage;
use virtax_vmm::vm::kept::claim::Claim;
use virtax_vmm::vm::kept::saver::Subject;
use virtax_vmm::vm::kept::{Part, Shuts};
use virtax_vmm::vm::{Backing, Beginning, Ending, Setup, Vm, vcpu};
use virtax_vmm::{GoesOn, Kept};
use vm_memory::bitmap::Bitmap;
use vm_memory::{GuestMemoryBackend, GuestMemoryRegion};

const MEMORY: u64 = 96 << 20;
const PAGE: usize = 4096;

/// What the test leaves out or does wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Broken {
    Nothing,
    /// Each processor's local interrupt controller goes on as it was at the first save.
    Lapic,
    /// A processor is saved in the middle of its accesses.
    Halves,
    /// What the vmm's own devices wrote into the machine's memory is not in the saves.
    Marks,
    /// What the machine says goes out before the save that knows of it is confirmed.
    Hold,
}

/// What a keeper has.
struct Keeper {
    dir: PathBuf,
    memory: File,
    disk: File,
    map: Vec<u64>,
}

impl Keeper {
    fn new(dir: &Path) -> Self {
        std::fs::create_dir_all(dir).unwrap();
        let make = |name: &str, size: u64| {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(dir.join(name))
                .unwrap();
            file.set_len(size).unwrap();
            file
        };
        std::fs::write(dir.join("packets"), b"").unwrap();
        Self {
            memory: make("memory", MEMORY),
            disk: make("disk-0", DISK),
            map: vec![0; (DISK / 512).div_ceil(64) as usize],
            dir: dir.to_owned(),
        }
    }

    fn lay_down(&mut self, save: &Save) {
        for (at, page) in &save.pages {
            self.memory.write_all_at(page, *at).unwrap();
        }
        for (sector, data) in &save.writes {
            self.disk.write_all_at(data, sector * 512).unwrap();
            for sector in *sector..*sector + (data.len() / 512) as u64 {
                self.map[(sector / 64) as usize] |= 1 << (sector % 64);
            }
        }
        let map: Vec<u8> = self
            .map
            .iter()
            .flat_map(|word| word.to_le_bytes())
            .collect();
        std::fs::write(self.dir.join("disk-0.map"), map).unwrap();
        std::fs::write(
            self.dir.join("state"),
            prost::Message::encode_to_vec(&save.state),
        )
        .unwrap();
    }
}

struct Save {
    pages: Vec<(u64, Vec<u8>)>,
    writes: Vec<(u64, Vec<u8>)>,
    state: virtax_vmm::proto::saved::State,
}

/// Takes saves, as the saver does.
struct Saver {
    subject: Subject,
    broken: Broken,
    number: u64,
    held_us: Vec<u64>,
    stop_us: Vec<u64>,
    shut_us: Vec<u64>,
    state_us: Vec<u64>,
}

impl Saver {
    fn new(subject: Subject, broken: Broken, number: u64) -> Self {
        for (slot, region) in subject.guest.iter().enumerate() {
            let region = kvm_userspace_memory_region {
                slot: slot as u32,
                flags: KVM_MEM_LOG_DIRTY_PAGES,
                guest_phys_addr: region.start_addr().0,
                memory_size: region.len(),
                userspace_addr: region.as_ptr().addr() as u64,
            };
            // SAFETY: the slot as it was, with only its log turned on.
            unsafe { subject.vm.set_user_memory_region(region) }.unwrap();
        }
        Self {
            subject,
            broken,
            number,
            held_us: Vec::new(),
            stop_us: Vec::new(),
            shut_us: Vec::new(),
            state_us: Vec::new(),
        }
    }

    /// The pages written since the last save, or all of them.
    fn pages(&self, all: bool) -> Vec<(u64, Vec<u8>)> {
        let mut pages = Vec::new();
        let mut offset = 0;
        for (slot, region) in self.subject.guest.iter().enumerate() {
            let size = region.len() as usize;
            let log = self.subject.vm.get_dirty_log(slot as u32, size).unwrap();
            for page in 0..size / PAGE {
                let at = page * PAGE;
                let marked = region.bitmap().dirty_at(at) && self.broken != Broken::Marks;
                if all || log[page / 64] >> (page % 64) & 1 != 0 || marked {
                    let mut bytes = vec![0; PAGE];
                    // SAFETY: within the region; nobody writes while the machine stands still.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            region.as_ptr().add(at),
                            bytes.as_mut_ptr(),
                            PAGE,
                        );
                    }
                    pages.push((offset + at as u64, bytes));
                }
            }
            (**region).bitmap().reset();
            offset += region.len();
        }
        pages
    }

    fn take(&mut self, all: bool) -> anyhow::Result<Save> {
        self.number += 1;
        let us = |from: Instant| from.elapsed().as_micros() as u64;
        let began = Instant::now();
        self.subject.stopper.stop();
        self.stop_us.push(us(began));
        let shutting = Instant::now();
        let mut shuts: Shuts<'_> = self
            .subject
            .devices
            .iter()
            .map(|device| (device, device.kept.shut()))
            .collect();
        let _ = self.subject.bell.answered();
        self.shut_us.push(us(shutting));
        let reading = Instant::now();
        let nothing: Arc<dyn Fn() + Send + Sync> = Arc::new(|| ());
        let state = (self.subject.state)(&shuts, &nothing);
        self.state_us.push(us(reading));
        let mut writes = Vec::new();
        for (device, shut) in &mut shuts {
            let sealed = shut.seal(self.number, false);
            if matches!(device.part, Part::Disk { .. }) {
                writes.extend(
                    sealed
                        .writes
                        .into_iter()
                        .map(|write| (write.sector, write.data)),
                );
            }
        }
        self.held_us.push(us(began));
        // Not among the measured: a real saver compares here, with several threads.
        let pages = self.pages(all);
        drop(shuts);
        self.subject.stopper.go();
        Ok(Save {
            pages,
            writes,
            state: state?,
        })
    }

    fn let_go(&self, save: u64) {
        for device in &self.subject.devices {
            device.kept.let_go(save);
        }
    }
}

struct Try {
    runtime: tokio::runtime::Runtime,
    machine: Machine,
    storage: Storage,
    boot: fitting::Boot,
    dir: tempfile::TempDir,
    heard: Arc<Heard>,
}

impl Try {
    fn new(cpus: u32) -> Self {
        Self::with(cpus, guest)
    }

    fn with(cpus: u32, guest: impl FnOnce(&Path) -> PathBuf) -> Self {
        // In memory, as what is measured is not this server's disk.
        let dir = tempfile::tempdir_in("/dev/shm").unwrap();
        let archive = guest(dir.path());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let socket = Served::serve(dir.path(), runtime.handle());
        let storage = Storage::new(&socket, runtime.handle().clone());
        Self {
            runtime,
            machine: Machine {
                id: MachineId::from("virtax-try"),
                cpus,
                memory: Bytes(MEMORY),
                most: Most {
                    cpus,
                    memory: Bytes(MEMORY),
                },
                boot: Boot {
                    by: By::Kernel,
                    block: BlockName::from("root"),
                },
                blocks: Blocks {
                    first: Block {
                        name: BlockName::from("root"),
                        volume: VolumeName::from("root"),
                    },
                    rest: Vec::new(),
                },
                nets: Vec::new(),
            },
            storage,
            boot: fitting::Boot::Kernel {
                kernel: kernel().into(),
                command_line: COMMAND_LINE.into(),
                initramfs: Some(archive.display().to_string().into()),
            },
            dir,
            heard: Arc::default(),
        }
    }

    fn kept(&self, goes_on: bool) -> Kept {
        static SCRATCHES: AtomicU64 = AtomicU64::new(0);
        let number = SCRATCHES.fetch_add(1, Ordering::Relaxed);
        Kept {
            term: 1,
            scratch: format!("{}/scratch-{number}", self.dir.path().display()),
            goes_on: goes_on.then(|| GoesOn {
                term: 1,
                save: 0,
                from: self.dir.path().join("keeper").display().to_string(),
            }),
            ..Default::default()
        }
    }

    fn fittings(&self, kept: Option<Kept>) -> Fittings {
        Fittings {
            interrupt_controller: fitting::InterruptController::GicV3,
            seen: None,
            boot: self.boot.clone(),
            taps: Default::default(),
            memory: None,
            files: Default::default(),
            state: None,
            assets: None,
            kept,
        }
    }

    /// Builds the machine with `start`, and listens to it.
    fn up(
        &self,
        fittings: &Fittings,
        start: impl FnOnce(Setup<'_>) -> anyhow::Result<Vm>,
    ) -> anyhow::Result<(Vm, mpsc::UnboundedReceiver<Ending>)> {
        self.up_in(&Backing::Plain, fittings, start)
    }

    /// The same, with its memory there.
    fn up_in(
        &self,
        memory: &Backing,
        fittings: &Fittings,
        start: impl FnOnce(Setup<'_>) -> anyhow::Result<Vm>,
    ) -> anyhow::Result<(Vm, mpsc::UnboundedReceiver<Ending>)> {
        let (out, written) = virtax_vmm::vm::serial::output();
        let before = self.heard.reads.lock().unwrap().take();
        if let Some(before) = before {
            before.join().unwrap();
        }
        let reads = self.heard.clone().console(written);
        *self.heard.reads.lock().unwrap() = Some(reads);
        let (endings, ended) = mpsc::unbounded_channel();
        let vm = start(Setup {
            machine: &self.machine,
            fittings,
            memory,
            storage: &self.storage,
            assets: None,
            out,
            endings,
        })?;
        self.runtime
            .spawn(self.heard.clone().socket(vm.connector()));
        Ok((vm, ended))
    }

    /// Boots the machine as any other, and waits until all of its workers are at work.
    fn booted(&self) -> (Vm, Fittings, mpsc::UnboundedReceiver<Ending>) {
        let fittings = self.fittings(None);
        let (vm, ended) = self
            .up(&fittings, |setup| Vm::start(setup, Beginning::Boot))
            .unwrap();
        self.beats(|workers| workers.len() >= 7 && workers.values().all(|done| *done > 0));
        (vm, fittings, ended)
    }

    fn beats(&self, until: impl Fn(&BTreeMap<String, u64>) -> bool) {
        let began = Instant::now();
        while !until(&self.heard.workers.lock().unwrap()) {
            assert!(
                began.elapsed() < Duration::from_secs(20),
                "{:?} {:?}",
                self.heard.workers.lock().unwrap(),
                self.heard.wrong.lock().unwrap()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

fn middle(name: &str, mut all: Vec<u64>) -> String {
    if all.is_empty() {
        return format!("{name} never");
    }
    all.sort_unstable();
    let at = |share: usize| all[(all.len() * share / 100).min(all.len() - 1)];
    format!("{name} {}/{}/{}", at(50), at(90), at(99))
}

/// Says where each processor is, for whoever looks for what went wrong.
fn look_inside(state: &virtax_vmm::proto::saved::State) {
    for cpu in &state.processors {
        let word =
            |bytes: &[u8], at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let msr = |index: u32| {
            let found = cpu.msrs.iter().find(|msr| msr.index == index);
            found.map_or(0, |msr| msr.data)
        };
        let apic = |at: usize| u32::from_le_bytes(cpu.lapic[at..at + 4].try_into().unwrap());
        let bits = |at: usize| (0..8).map(|i| apic(at + i * 16)).collect::<Vec<_>>();
        println!(
            "virtax-try: rip {:x} flags {:x} tsc {:x} deadline {:x} timer {:x} asked {:x?} served {:x?} state {:?}",
            word(&cpu.regs, 16 * 8),
            word(&cpu.regs, 17 * 8),
            msr(0x10),
            msr(0x6e0),
            apic(0x320),
            bits(0x200),
            bits(0x100),
            cpu.mp_state
        );
    }
}

/// Tests share the one switch that leaves accesses half done.
static ALONE: Mutex<()> = Mutex::new(());

/// Saves the machine every few milliseconds, throws it away after a while and has it go on from the newest save a keeper has,
/// `runs` times: what was wrong, if anything was.
fn goes_on(cpus: u32, runs: u32, broken: Broken) -> Result<(), String> {
    let _alone = ALONE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let trial = Try::new(cpus);
    let (vm, fittings, mut ended) = trial.booted();
    vcpu::testing::leave_halves(broken == Broken::Halves);
    let first = trial.kept(false);
    vm.exchange_for_kept(&trial.machine, &first).unwrap();
    drop(fittings);
    let mut keeper = Keeper::new(&trial.dir.path().join("keeper"));
    let mut saver = Saver::new(
        vm.subject(&trial.machine, String::new()).unwrap(),
        broken,
        0,
    );
    keeper.lay_down(&saver.take(true).unwrap());
    let mut vm = Some(vm);
    let mut chance = 0x9e37_79b9_7f4a_7c15u64;
    let mut random = move |most: u64| {
        chance ^= chance << 13;
        chance ^= chance >> 7;
        chance ^= chance << 17;
        chance % most
    };
    let (mut lapics, mut went_on_us) = (None, Vec::new());
    let (mut stop_us, mut shut_us, mut state_us, mut held_us) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let began = Instant::now();
    let mut newest = std::collections::VecDeque::new();
    let mut run = 0;
    let outcome = loop {
        // The saves of one run. A keeper has each only a little later, and the last ones never.
        let mut on_the_way = std::collections::VecDeque::new();
        // Every third run lasts until each worker did something: one that hangs is not woken by the next run then.
        let before = trial.heard.workers.lock().unwrap().clone();
        let stands = || {
            let workers = trial.heard.workers.lock().unwrap();
            let still = |name: &&String| *name != "socket" && workers[*name] == before[*name];
            workers.keys().find(still).cloned()
        };
        let (lasts, since) = (run % 3 == 2, Instant::now());
        let mut left = 2 + random(6);
        while left > 0 || (lasts && stands().is_some()) {
            left = left.saturating_sub(1);
            if since.elapsed() > Duration::from_secs(5) {
                break;
            }
            std::thread::sleep(Duration::from_micros(500 + random(6000)));
            let mut save = match saver.take(false) {
                Ok(save) => save,
                Err(error) => return Err(format!("a save failed: {error:#}")),
            };
            if broken == Broken::Lapic {
                let now = save.state.processors.iter().map(|cpu| cpu.lapic.clone());
                let first: &Vec<_> = lapics.get_or_insert_with(|| now.collect());
                for (cpu, lapic) in save.state.processors.iter_mut().zip(first) {
                    cpu.lapic.clone_from(lapic);
                }
            }
            if broken == Broken::Hold {
                saver.let_go(saver.number);
            }
            newest.push_back(save.state.clone());
            if newest.len() > 6 {
                newest.pop_front();
            }
            on_the_way.push_back((saver.number, save));
            if on_the_way.len() > random(3) as usize
                && let Some((number, save)) = on_the_way.pop_front()
            {
                keeper.lay_down(&save);
                saver.let_go(number);
            }
        }
        std::thread::sleep(Duration::from_micros(random(3000)));
        if let Ok(ending) = ended.try_recv() {
            break Err(format!("the machine ended in run {run}: {ending:?}"));
        }
        // Thrown away in the middle of what it does.
        let number = saver.number;
        stop_us.append(&mut saver.stop_us);
        shut_us.append(&mut saver.shut_us);
        state_us.append(&mut saver.state_us);
        held_us.append(&mut saver.held_us);
        drop(saver);
        if let Some(vm) = vm.take() {
            vm.going();
        }
        if let (true, Some(name)) = (lasts, stands()) {
            for save in &newest {
                look_inside(save);
            }
            break Err(format!(
                "{name} stands still in run {run}: {before:?}, {:?}",
                trial.heard.workers.lock().unwrap()
            ));
        }
        let wrong = trial.heard.wrong.lock().unwrap().take();
        if let Some(wrong) = wrong {
            break Err(format!("in run {run}: {wrong}"));
        }
        if run == runs {
            break Ok(());
        }
        run += 1;
        let going = Instant::now();
        let kept = trial.kept(true);
        let claim = Claim::new(&kept.goes_on.as_ref().unwrap().from);
        let state = match claim.state() {
            Ok(state) => state,
            Err(error) => break Err(format!("{error:#}")),
        };
        let fittings = trial.fittings(Some(kept));
        let next = trial.up(&fittings, |setup| {
            Vm::start_paused(setup, Beginning::GoOn(Box::new(state), &claim))
        });
        let next = match next {
            Ok((next, its_end)) => {
                ended = its_end;
                next
            }
            Err(error) => break Err(format!("run {run} does not begin: {error:#}")),
        };
        saver = Saver::new(
            next.subject(&trial.machine, String::new()).unwrap(),
            broken,
            number,
        );
        next.go_on();
        went_on_us.push(going.elapsed().as_micros() as u64);
        vm = Some(next);
    };
    vcpu::testing::leave_halves(false);
    println!(
        "virtax-try: {broken:?}, {cpus} processors: {run} runs in {:?}, {} saves, heard over vsock in {} runs, beat {}, {:?}",
        began.elapsed(),
        held_us.len(),
        trial.heard.connected.load(Ordering::SeqCst),
        trial.heard.beat.load(Ordering::SeqCst),
        trial.heard.workers.lock().unwrap(),
    );
    println!("virtax-try: {outcome:?}");
    println!(
        "virtax-try: us, half/90/99 in 100 at most: {}, {}, {}, {}, {}",
        middle("stop", stop_us),
        middle("shut", shut_us),
        middle("state", state_us),
        middle("all but memory", held_us),
        middle("goes on", went_on_us),
    );
    outcome
}

#[test]
#[ignore = "needs /dev/kvm, a C compiler and the guest's kernel (VIRTAX_TRY_KERNEL)"]
fn a_machine_thrown_away_again_and_again_goes_on_and_never_notices() {
    goes_on(1, 300, Broken::Nothing).unwrap();
}

#[test]
#[ignore = "needs /dev/kvm, a C compiler and the guest's kernel (VIRTAX_TRY_KERNEL)"]
fn a_machine_of_four_processors_does_too() {
    goes_on(4, 300, Broken::Nothing).unwrap();
}

/// The test above is worth something: each thing left out is noticed.
#[test]
#[ignore = "needs /dev/kvm, a C compiler and the guest's kernel (VIRTAX_TRY_KERNEL)"]
fn what_is_left_out_of_a_save_is_noticed() {
    for broken in [Broken::Lapic, Broken::Halves, Broken::Marks, Broken::Hold] {
        assert!(
            goes_on(2, 300, broken).is_err(),
            "{broken:?} went unnoticed"
        );
    }
}

/// Whether it was gone for a moment or for hours, the machine's clock is right as it goes on, and its timers go on.
#[test]
#[ignore = "needs /dev/kvm, a C compiler and the guest's kernel (VIRTAX_TRY_KERNEL)"]
fn a_machine_that_was_gone_for_hours_has_the_right_time() {
    gone_for_hours(Try::new(2));
}

/// Nor is that time taken for what a program used up that was running as the machine was saved: another one that is always busy
/// on the same processor would have it all to itself until it had as much. Here there is such a pair on each processor.
#[test]
#[ignore = "needs /dev/kvm, a C compiler and the guest's kernel (VIRTAX_TRY_KERNEL)"]
fn a_program_that_ran_as_the_machine_went_is_not_charged_for_the_hours() {
    let mut trial = Try::new(2);
    if let fitting::Boot::Kernel { command_line, .. } = &mut trial.boot {
        *command_line = format!("{COMMAND_LINE} pairs");
    }
    gone_for_hours(trial);
}

fn gone_for_hours(trial: Try) {
    const GONE: u64 = 3 * 3600;
    let _alone = ALONE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (vm, _fittings, _ended) = trial.booted();
    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    };
    let right = |by: u64, when: &str| {
        let (says, is) = (trial.heard.wall.load(Ordering::SeqCst), now() + by);
        assert!(
            says.abs_diff(is) <= 1,
            "{when} it says {says}, and it is {is}"
        );
    };
    right(0, "before");
    vm.exchange_for_kept(&trial.machine, &trial.kept(false))
        .unwrap();
    let mut keeper = Keeper::new(&trial.dir.path().join("keeper"));
    let subject = vm.subject(&trial.machine, String::new()).unwrap();
    let mut saver = Saver::new(subject, Broken::Nothing, 0);
    let mut save = saver.take(true).unwrap();
    drop(saver);
    vm.going();
    drop(vm);
    // The save was taken hours ago.
    let chips = save.state.chips.as_mut().unwrap();
    let at = std::mem::offset_of!(kvm_bindings::kvm_clock_data, realtime);
    let realtime = &mut chips.clock[at..at + 8];
    let taken = u64::from_ne_bytes((&*realtime).try_into().unwrap());
    assert!(
        taken / 1_000_000_000 >= now() - 60,
        "the save knows its time"
    );
    realtime.copy_from_slice(&(taken - GONE * 1_000_000_000).to_ne_bytes());
    keeper.lay_down(&save);
    let kept = trial.kept(true);
    let claim = Claim::new(&kept.goes_on.as_ref().unwrap().from);
    let state = claim.state().unwrap();
    let fittings = trial.fittings(Some(kept));
    let (vm, _ended) = trial
        .up(&fittings, |setup| {
            Vm::start_paused(setup, Beginning::GoOn(Box::new(state), &claim))
        })
        .unwrap();
    let before = trial.heard.workers.lock().unwrap().clone();
    let beat = trial.heard.beat.load(Ordering::SeqCst);
    let subject = vm.subject(&trial.machine, String::new()).unwrap();
    let mut saver = Saver::new(subject, Broken::Nothing, 1);
    vm.go_on();
    let began = Instant::now();
    let went_on = || {
        // What it says first it may have written down before the save, with the time as it was.
        let workers = trial.heard.workers.lock().unwrap();
        let mut others = workers.iter().filter(|(name, _)| *name != "socket");
        // And its kernel looks every half second whether its clocks agree: the guest says if it takes another one.
        began.elapsed() > Duration::from_millis(1500)
            && trial.heard.beat.load(Ordering::SeqCst) > beat + 20
            && others.all(|(name, done)| *done > before[name] + 5)
    };
    while !went_on() {
        assert!(
            began.elapsed() < Duration::from_secs(20),
            "it stands still: {:?}, and before {before:?}",
            trial.heard.workers.lock().unwrap()
        );
        std::thread::sleep(Duration::from_millis(5));
        let save = saver.take(false).unwrap();
        keeper.lay_down(&save);
        saver.let_go(saver.number);
    }
    // This server's clock did not go on by those hours, and the machine's did.
    right(GONE, "after");
    assert_eq!(*trial.heard.wrong.lock().unwrap(), None);
    drop(saver);
}

/// Any save is made a point, and an ordinary machine is started from it, with virtax's own disks: it goes on in the middle of
/// what it did. `answered`: what its disks had under way at the save is done again.
fn starts_from_points(answered: bool) -> Result<(), String> {
    /// So many at random, and so many as a request is under way.
    const POINTS: [usize; 2] = [12, 8];
    let _alone = ALONE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let trial = Try::new(2);
    let (vm, _fittings, _ended) = trial.booted();
    vm.exchange_for_kept(&trial.machine, &trial.kept(false))
        .unwrap();
    let mut keeper = Keeper::new(&trial.dir.path().join("keeper"));
    let subject = vm.subject(&trial.machine, String::new()).unwrap();
    let mut saver = Saver::new(subject, Broken::Nothing, 0);
    keeper.lay_down(&saver.take(true).unwrap());
    let read = |name: &str| std::fs::read(trial.dir.path().join(name)).unwrap();
    // From here on nothing writes to it.
    let volume = read("volume");
    let mut points = Vec::new();
    let mut left = if answered { POINTS } else { [0, 4] };
    let mut under_way = 0;
    for number in 0..4000u64 {
        std::thread::sleep(Duration::from_micros(500 + (number * 7919) % 5000));
        let save = saver.take(false).unwrap();
        let has = (save.state.devices.iter())
            .filter_map(|device| device.transport.as_ref())
            .flat_map(|transport| &transport.queues)
            .map(|queue| queue.under_way.len())
            .sum::<usize>();
        keeper.lay_down(&save);
        saver.let_go(saver.number);
        let which = usize::from(has > 0);
        if left[which] > 0 && (has > 0 || number % 12 == 0) {
            left[which] -= 1;
            under_way += has;
            let mut volume = volume.clone();
            let written = read("keeper/disk-0");
            for sector in 0..volume.len() / 512 {
                if keeper.map[sector / 64] >> (sector % 64) & 1 != 0 {
                    let at = sector * 512..(sector + 1) * 512;
                    volume[at.clone()].copy_from_slice(&written[at]);
                }
            }
            let workers = trial.heard.workers.lock().unwrap().clone();
            points.push((read("keeper/state"), read("keeper/memory"), volume, workers));
        }
        if left == [0, 0] {
            break;
        }
    }
    drop(saver);
    vm.going();
    drop(vm);
    assert_eq!(left, [0, 0], "hardly anything was under way");
    println!(
        "virtax-try: {} points, {under_way} requests under way in them",
        points.len()
    );
    for (number, (state, memory, volume, before)) in points.into_iter().enumerate() {
        let point = virtax_vmm::vm::kept::past::ordinary(&state).unwrap();
        // No guest is booted there.
        let trial = Try::with(2, |dir| dir.join("none"));
        let write = |name: &str, data: &[u8]| {
            let mut options = OpenOptions::new();
            let file = options.read(true).write(true).create(true).truncate(false);
            let file = file.open(trial.dir.path().join(name)).unwrap();
            file.write_all_at(data, 0).unwrap();
            file
        };
        write("volume", &volume);
        let memory = write("memory", &memory);
        if answered {
            for (at, bytes) in &point.memory {
                memory.write_all_at(bytes, *at).unwrap();
            }
        }
        let state = virtax_vmm::saved::decode(&point.state).unwrap();
        // It begins in the middle of a line.
        trial.heard.cut_off();
        let (vm, mut ended) = trial
            .up_in(
                &Backing::File(Arc::new(memory)),
                &trial.fittings(None),
                |setup| Vm::start(setup, Beginning::Carry(&state)),
            )
            .map_err(|error| format!("point {number}: {error:#}"))?;
        let began = Instant::now();
        loop {
            let wrong = trial.heard.wrong.lock().unwrap().take();
            if let Some(wrong) = wrong {
                return Err(format!("point {number}: {wrong}"));
            }
            let workers = trial.heard.workers.lock().unwrap().clone();
            let on =
                |(name, done): (&String, &u64)| *done > before.get(name).copied().unwrap_or(0) + 3;
            if workers.len() >= 7 && workers.iter().filter(|it| it.0 != "socket").all(on) {
                break;
            }
            if began.elapsed() > Duration::from_secs(5) || ended.try_recv().is_ok() {
                return Err(format!(
                    "point {number} stands still: {before:?}, {workers:?}"
                ));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        vm.going();
    }
    Ok(())
}

#[test]
#[ignore = "needs /dev/kvm, a C compiler and the guest's kernel (VIRTAX_TRY_KERNEL)"]
fn an_ordinary_machine_starts_from_any_save() {
    starts_from_points(true).unwrap();
    let lost = starts_from_points(false).expect_err("a request that is lost goes unnoticed");
    println!("virtax-try: without what was under way: {lost}");
}
