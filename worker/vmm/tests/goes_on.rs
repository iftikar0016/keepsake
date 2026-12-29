//! A machine that checks itself all the time is saved while it runs, thrown away, and goes on in a new vm from a save, some
//! hundred times in a row, and never notices. Nor does anybody hear from it what it then does not know any more.
//!
//! The saver and the keepers are played by this test: it takes each save as the saver does and lays it down as a keeper does.
//! So it can leave a save out, or break a rule, and see that the machine or the listener notices.

#![cfg(target_arch = "x86_64")]

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kvm_bindings::{KVM_MEM_LOG_DIRTY_PAGES, kvm_userspace_memory_region};
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};
use virtax_machine::{
    Block, BlockName, Blocks, Boot, By, Bytes, Machine, MachineId, Most, VolumeName,
};
use virtax_storage::storage_server::{self, StorageServer};
use virtax_storage::{AttachAnswer, AttachRequest, DetachAnswer, DetachRequest, vhost};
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
const DISK: u64 = 8 << 20;
const PAGE: usize = 4096;
const PORT: u32 = 7000;

/// A storage server that serves one volume from a file.
#[derive(Clone)]
struct Served {
    file: Arc<File>,
    vhost: PathBuf,
    watcher: Arc<vhost::Watcher>,
    listening: Arc<AtomicBool>,
}

struct FileBlock(Arc<File>);

impl vhost::Block for FileBlock {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        DISK
    }
    fn read(&self, at: u64, into: &mut [u8]) -> std::io::Result<()> {
        self.0.read_exact_at(into, at)
    }
    fn write(&self, at: u64, data: &[u8]) -> std::io::Result<()> {
        self.0.write_all_at(data, at)
    }
    fn write_zeroes(&self, at: u64, len: u64) -> std::io::Result<()> {
        self.0.write_all_at(&vec![0; len as usize], at)
    }
    fn discard(&self, _at: u64, _len: u64) -> std::io::Result<()> {
        Ok(())
    }
    fn flush(&self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Plenty;

impl vhost::Room for Plenty {
    fn free(&self) -> std::io::Result<vhost::Free> {
        Ok(vhost::Free {
            free: 1 << 40,
            total: 1 << 40,
        })
    }
}

#[tonic::async_trait]
impl storage_server::Storage for Served {
    async fn attach(
        &self,
        request: Request<AttachRequest>,
    ) -> Result<Response<AttachAnswer>, Status> {
        let volume = request.into_inner().volume;
        if !self.listening.swap(true, Ordering::SeqCst) {
            let socket =
                virtax_vmm::storage::socket(&self.vhost, &VolumeName::from(volume.as_str()));
            let listener = UnixListener::bind(&socket).expect("the stand-in listens");
            let (served, volume) = (self.clone(), volume.clone());
            std::thread::spawn(move || {
                while let Ok((stream, _)) = listener.accept() {
                    let (served, volume) = (served.clone(), volume.clone());
                    std::thread::spawn(move || {
                        let around = vhost::Around {
                            channel: &vhost::Channel::default(),
                            watcher: &served.watcher,
                            volume: &volume,
                            mapped: &Arc::new(vhost::Mapped::default()),
                        };
                        let block = Arc::new(FileBlock(served.file.clone()));
                        let _ = vhost::serve(stream, block, [7; vhost::ID_BYTES], 4, around);
                    });
                }
            });
        }
        Ok(Response::new(AttachAnswer {
            attached: volume,
            ..Default::default()
        }))
    }

    async fn detach(
        &self,
        request: Request<DetachRequest>,
    ) -> Result<Response<DetachAnswer>, Status> {
        Ok(Response::new(DetachAnswer {
            detached: request.into_inner().volume,
            ..Default::default()
        }))
    }
}

/// An archive as the kernel unpacks it before it starts anything: `/init`, and the console it opens for it.
fn initramfs(init: &[u8]) -> Vec<u8> {
    let mut archive = Vec::new();
    let mut add = |name: &str, mode: u32, device: (u32, u32), data: &[u8]| {
        let fields = [
            1,
            mode,
            0,
            0,
            1,
            0,
            data.len() as u32,
            0,
            0,
            device.0,
            device.1,
            name.len() as u32 + 1,
            0,
        ];
        archive.extend_from_slice(b"070701");
        for field in fields {
            archive.extend_from_slice(format!("{field:08x}").as_bytes());
        }
        archive.extend_from_slice(name.as_bytes());
        archive.push(0);
        archive.resize(archive.len().next_multiple_of(4), 0);
        archive.extend_from_slice(data);
        archive.resize(archive.len().next_multiple_of(4), 0);
    };
    add("dev", 0o040_755, (0, 0), b"");
    add("dev/console", 0o020_600, (5, 1), b"");
    add("init", 0o100_755, (0, 0), init);
    add("TRAILER!!!", 0, (0, 0), b"");
    archive
}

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
            virtax_vmm::saved::encode(&save.state),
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
        let state = (self.subject.state)(&shuts);
        self.state_us.push(us(reading));
        let mut writes = Vec::new();
        for (device, shut) in &mut shuts {
            let sealed = shut.seal(self.number);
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

/// What was heard of the machine, over all of its runs. Each number must be higher than any heard before: the machine knows
/// of all that it ever said.
#[derive(Default)]
struct Heard {
    beat: AtomicU64,
    counted: AtomicU64,
    /// How often a run was heard over vsock.
    connected: AtomicU64,
    wrong: Mutex<Option<String>>,
    text: Mutex<String>,
    up: AtomicBool,
    /// What reads the console of the run there is.
    reads: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// How far each of the machine's workers was at the newest beat.
    workers: Mutex<BTreeMap<String, u64>>,
}

impl Heard {
    fn wrong(&self, what: String) {
        self.wrong.lock().unwrap().get_or_insert(what);
    }

    /// Reads the console of one run until it ends. What the runs write is one text: a run begins right after the last byte
    /// that was let go of the run before.
    fn console(
        self: Arc<Self>,
        mut written: virtax_vmm::vm::serial::Written,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            while let Some(bytes) = written.blocking_recv() {
                let mut text = self.text.lock().unwrap();
                text.push_str(&String::from_utf8_lossy(&bytes));
                while let Some(end) = text.find('\n') {
                    let line: String = text.drain(..=end).collect();
                    self.line(line.trim());
                }
            }
        })
    }

    fn line(&self, line: &str) {
        let whole = line.rsplit_once('#').filter(|(said, sum)| {
            let real = said.bytes().fold(0u32, |sum, byte| {
                sum.wrapping_mul(31).wrapping_add(byte.into())
            });
            u32::from_str_radix(sum, 16) == Ok(real)
        });
        let Some((said, _)) = whole else {
            // The kernel's own, before the guest's first word.
            if !self.up.load(Ordering::SeqCst) {
                return;
            }
            self.wrong(format!(
                "the console has a line that nobody wrote: {line:?}"
            ));
            return;
        };
        self.up.store(true, Ordering::SeqCst);
        if said.starts_with("broken") {
            self.wrong(said.to_owned());
        }
        let mut words = said.split(' ');
        if words.next() != Some("beat") {
            return;
        }
        let beat: u64 = words.next().unwrap().parse().unwrap();
        let before = self.beat.swap(beat, Ordering::SeqCst);
        if beat <= before {
            self.wrong(format!(
                "the console said beat {beat} after {before}: the machine forgot what it said"
            ));
        }
        let mut workers = self.workers.lock().unwrap();
        for word in words {
            let (name, count) = word.split_once('=').unwrap();
            workers.insert(name.to_owned(), count.parse().unwrap());
        }
    }

    async fn socket(self: Arc<Self>, connector: virtax_vmm::vm::virtio::vsock::Connector) {
        let Ok(mut stream) = connector.connect_when_listening(PORT).await else {
            return;
        };
        self.connected.fetch_add(1, Ordering::SeqCst);
        let mut bytes = [0; 8];
        while stream.read_exact(&mut bytes).await.is_ok() {
            let count = u64::from_le_bytes(bytes);
            let before = self.counted.swap(count, Ordering::SeqCst);
            if count <= before {
                self.wrong(format!(
                    "vsock said {count} after {before}: the machine forgot what it said"
                ));
            }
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
        // In memory, as what is measured is not this server's disk.
        let dir = tempfile::tempdir_in("/dev/shm").unwrap();
        let init = dir.path().join("init");
        let source = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/goes_on/guest.c");
        let compiled = std::process::Command::new("cc")
            .args(["-O2", "-mavx2", "-static", "-o"])
            .arg(&init)
            .arg(source)
            .status()
            .expect("a C compiler");
        assert!(compiled.success());
        let archive = dir.path().join("initramfs");
        std::fs::write(&archive, initramfs(&std::fs::read(&init).unwrap())).unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let volume = dir.path().join("volume");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&volume)
            .unwrap();
        file.set_len(DISK).unwrap();
        let vhosts = dir.path().join("vhost");
        std::fs::create_dir(&vhosts).unwrap();
        let served = Served {
            file: Arc::new(file),
            vhost: vhosts,
            watcher: vhost::Watcher::start(Arc::new(Plenty), vhost::BUDGET).unwrap(),
            listening: Arc::default(),
        };
        let socket = dir.path().join("blocks.sock");
        let router = tonic::transport::Server::builder().add_service(StorageServer::new(served));
        let listening = socket.clone();
        runtime.spawn(async move {
            virtax_program::serve_unix(router, &listening, Default::default()).await
        });
        while !socket.exists() {
            std::thread::sleep(Duration::from_millis(5));
        }
        let storage = Storage::new(&socket, runtime.handle().clone());
        let kernel = std::env::var("VIRTAX_TRY_KERNEL")
            .unwrap_or_else(|_| "/usr/share/virtax/guest/bzImage".into());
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
                kernel: kernel.into(),
                command_line: "console=ttyS0 quiet panic=-1".into(),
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
        let (out, written) = virtax_vmm::vm::serial::output();
        if let Some(before) = self.heard.reads.lock().unwrap().take() {
            before.join().unwrap();
        }
        let reads = self.heard.clone().console(written);
        *self.heard.reads.lock().unwrap() = Some(reads);
        let (endings, ended) = mpsc::unbounded_channel();
        let vm = start(Setup {
            machine: &self.machine,
            fittings,
            memory: &Backing::Plain,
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
        self.beats(|workers| workers.len() == 7 && workers.values().all(|done| *done > 0));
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
    let mut stood: BTreeMap<String, (u64, u32)> = BTreeMap::new();
    let mut run = 0;
    let outcome = loop {
        // The saves of one run. A keeper has each only a little later, and the last ones never.
        let mut on_the_way = std::collections::VecDeque::new();
        for _ in 0..2 + random(6) {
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
        if let Some(wrong) = trial.heard.wrong.lock().unwrap().take() {
            break Err(format!("in run {run}: {wrong}"));
        }
        for (name, done) in &*trial.heard.workers.lock().unwrap() {
            let stands = stood.entry(name.clone()).or_insert((0, run));
            if *done > stands.0 {
                *stands = (*done, run);
            }
        }
        if let Some((name, (done, since))) = stood.iter().find(|(_, (_, since))| run > since + 40) {
            break Err(format!(
                "{name} stands still at {done} since run {since}, and this is run {run}"
            ));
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
