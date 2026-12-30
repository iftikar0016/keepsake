//! The whole way of a protected machine, with the real monitor and three real keepers on this server: it is protected while
//! it runs, its monitor is killed again and again and another one goes on, its guest starts again, it is protected no more,
//! and it ends. The machine is the one of tests/goes_on.rs, which checks itself all the time.

#![cfg(target_arch = "x86_64")]
#![allow(clippy::unwrap_used)]

#[path = "../../bin/src/work/wake/callers.rs"]
#[allow(dead_code)]
mod callers;
#[path = "goes_on/lab.rs"]
mod lab;
#[path = "goes_on/parts.rs"]
mod parts;

use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parts::{COMMAND_LINE, DISK, Heard, Served, guest, kernel};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use virtax_keeper::client::{Claimed, Client, Dropped};
use virtax_keeper::wire;
use virtax_machine::proto as machine;
use virtax_vmm::vm::kept::standby::{Plan, Standby};
use virtax_vmm::vmm_client::VmmClient;
use virtax_vmm::*;

const NAME: &str = "mch_try";
const WITHIN: Duration = Duration::from_secs(20);

/// A program that dies with the test, however that ends.
fn start(program: &Path, arguments: &[String], log: &Path) -> Child {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)
        .unwrap();
    let mut command = Command::new(program);
    // SAFETY: a plain system call between fork and exec.
    unsafe {
        command.pre_exec(|| {
            libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
            Ok(())
        });
    }
    command
        .args(arguments)
        .env("NO_COLOR", "1")
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap_or_else(|error| panic!("{} does not start: {error}", program.display()))
}

struct Program(Child);

impl Program {
    /// Kills it, without waiting until the system has cleared it away: that takes the longer the more memory it had. Dropped
    /// later, it is waited for.
    fn dies(&mut self) -> Instant {
        let died = Instant::now();
        let _ = self.0.kill();
        died
    }

    /// How long its threads have run.
    fn ran(&self) -> Duration {
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", self.0.id())).unwrap();
        let ticks: u64 = stat
            .split(' ')
            .skip(13)
            .take(2)
            .map(|ticks| ticks.parse::<u64>().unwrap())
            .sum();
        Duration::from_millis(ticks * 10)
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Monitor {
    program: Program,
    client: VmmClient<Channel>,
    typing: Option<mpsc::Sender<ConsoleRequest>>,
    tap: &'static str,
}

impl Monitor {
    async fn restarts_the_guest(&self) {
        let r = ConsoleRequest {
            typed: Some(Characters { bytes: b"r".into() }),
        };
        let typing = self.typing.as_ref().expect("a console");
        typing.send(r).await.unwrap();
    }
}

/// Taps as workers set them up, as if on as many servers of one network, gone with the test's last thread and program.
struct Net;

const BRIDGE: &str = "vxkept";
const TAPS: [&str; 4] = ["vxkept0", "vxkept1", "vxkept2", "vxkept3"];

fn ip(arguments: &str) -> bool {
    let done = Command::new("ip").args(arguments.split(' ')).output();
    done.expect("ip runs").status.success()
}

impl Net {
    fn new() -> Self {
        // In a network of its own, so that two runs on one server do not meet. Everything that speaks IP is started from this
        // thread.
        // SAFETY: a plain system call.
        assert_eq!(unsafe { libc::unshare(libc::CLONE_NEWNET) }, 0, "root only");
        assert!(ip("link set lo up"));
        let made = ip(&format!(
            "link add {BRIDGE} type bridge stp_state 0 forward_delay 0"
        ));
        assert!(made, "a bridge is made by root only");
        for tap in TAPS {
            assert!(ip(&format!(
                "tuntap add dev {tap} mode tap multi_queue vnet_hdr"
            )));
            assert!(ip(&format!("link set {tap} master {BRIDGE} up")));
        }
        assert!(ip(&format!("addr add 10.98.0.1/24 dev {BRIDGE}")));
        assert!(ip(&format!("link set {BRIDGE} up")));
        Self
    }
}

/// One connection to the machine, held open through everything: each number sent is answered with the sum of all so far.
struct Connection {
    over: Arc<AtomicBool>,
    asked: Arc<AtomicU64>,
    /// The longest wait for an answer since this was last looked at, in microseconds.
    waited: Arc<AtomicU64>,
    speaking: std::thread::JoinHandle<Result<Duration, String>>,
}

impl Connection {
    fn open() -> Self {
        let (over, asked) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let waited = Arc::new(AtomicU64::new(0));
        let (ends, asks, waits) = (over.clone(), asked.clone(), waited.clone());
        let speaking = std::thread::spawn(move || {
            let at = "10.98.0.2:7000".parse().unwrap();
            // It may listen only a little later.
            let began = Instant::now();
            let mut stream = loop {
                match std::net::TcpStream::connect_timeout(&at, WITHIN) {
                    Ok(stream) => break stream,
                    Err(error) if began.elapsed() > WITHIN => {
                        return Err(format!("no connection: {error}"));
                    }
                    Err(_) => std::thread::sleep(Duration::from_millis(5)),
                }
            };
            stream.set_nodelay(true).unwrap();
            stream.set_read_timeout(Some(WITHIN)).unwrap();
            let (mut sum, mut longest) = (0u64, Duration::ZERO);
            for number in 1u64.. {
                if ends.load(Ordering::SeqCst) {
                    break;
                }
                let began = Instant::now();
                let mut answer = [0; 8];
                stream
                    .write_all(&number.to_le_bytes())
                    .and_then(|()| stream.read_exact(&mut answer))
                    .map_err(|error| format!("question {number}: {error}"))?;
                sum += number;
                let answer = u64::from_le_bytes(answer);
                if answer != sum {
                    return Err(format!(
                        "question {number} is answered with {answer}, not {sum}"
                    ));
                }
                longest = longest.max(began.elapsed());
                waits.fetch_max(began.elapsed().as_micros() as u64, Ordering::SeqCst);
                asks.store(number, Ordering::SeqCst);
            }
            Ok(longest)
        });
        Self {
            over,
            asked,
            waited,
            speaking,
        }
    }

    /// Waits until it was answered again, and more than once.
    async fn goes_on(&self, after: &str) {
        let (from, began) = (self.asked.load(Ordering::SeqCst), Instant::now());
        while self.asked.load(Ordering::SeqCst) < from + 3 {
            assert!(
                began.elapsed() < WITHIN && !self.speaking.is_finished(),
                "after {after} the connection does not go on"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// How many questions were answered, and the longest wait for an answer.
    fn close(self) -> (u64, Duration) {
        self.over.store(true, Ordering::SeqCst);
        let longest = self.speaking.join().unwrap().unwrap();
        (self.asked.load(Ordering::SeqCst), longest)
    }
}

struct Try {
    net: Net,
    dir: tempfile::TempDir,
    blocks: PathBuf,
    archive: PathBuf,
    keepers: Vec<Program>,
    named: Vec<wire::Keeper>,
    heard: Arc<Heard>,
    monitors: u32,
    memory: u64,
    /// How many MiB of it the guest fills with something else than zeros.
    fill: u64,
    /// The keepers claim the machine by themselves, too.
    watched: bool,
    /// Only the first keeper keeps a past.
    one_past: bool,
    /// What the keepers are told besides: what is said last counts.
    told: Vec<String>,
    /// The same for the guest: words on its kernel's command line.
    asked: &'static str,
}

impl Try {
    fn new(memory: u64) -> Self {
        let dir = tempfile::tempdir_in("/dev/shm").unwrap();
        let blocks = Served::serve(dir.path(), &tokio::runtime::Handle::current());
        let named = (0..3)
            .map(|number| Self::server(dir.path(), number))
            .collect();
        let mut trial = Self {
            archive: guest(dir.path()),
            blocks,
            keepers: Vec::new(),
            named,
            heard: Arc::default(),
            monitors: 0,
            memory,
            fill: 0,
            watched: false,
            one_past: false,
            told: Vec::new(),
            asked: "",
            dir,
            net: Net::new(),
        };
        for number in 0..3 {
            let keeper = trial.start_keeper(number);
            trial.keepers.push(keeper);
        }
        for number in 0..3 {
            trial.keeper_is_up(number);
        }
        trial
    }

    fn server(dir: &Path, number: usize) -> wire::Keeper {
        let name = format!("server-{number}");
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let at = free.local_addr().unwrap().to_string();
        std::fs::create_dir(dir.join(&name)).unwrap();
        wire::Keeper { name, at }
    }

    /// One more server, whose keeper has nothing of the machine.
    fn another(&mut self) -> usize {
        let number = self.named.len();
        self.named.push(Self::server(self.dir.path(), number));
        let keeper = self.start_keeper(number);
        self.keepers.push(keeper);
        self.keeper_is_up(number);
        number
    }

    fn start_keeper(&self, number: usize) -> Program {
        let keeper = std::env::var_os("VIRTAX_TRY_KEEPER").map_or_else(
            || Path::new(env!("CARGO_BIN_EXE_virtax-vmm")).with_file_name("virtax-keeper"),
            PathBuf::from,
        );
        let wire::Keeper { name, at } = &self.named[number];
        let home = self.dir.path().join(name);
        let arguments = [
            "serve",
            "--name",
            name,
            "--listen",
            at,
            "--data",
            &home.join("data").display().to_string(),
            "--socket",
            &home.join("socket").display().to_string(),
            "--half-mb",
            "64",
            // The test is the worker, and it alone says who goes on.
            "--silence-ms",
            "3600000",
            "--closed-ms",
            "3600000",
        ]
        .map(str::to_owned);
        let given = if self.watched {
            arguments.len() - 4
        } else {
            arguments.len()
        };
        let mut arguments = arguments[..given].to_vec();
        if self.one_past && number > 0 {
            arguments.extend(["--past-mb", "0"].map(str::to_owned));
        }
        arguments.extend(self.told.iter().cloned());
        Program(start(&keeper, &arguments, &home.join("log")))
    }

    /// Has the keepers claim the machine as on servers, as soon as they do not hear from it: a worker listens on each. As long
    /// as nobody has to, nothing comes of what they say.
    fn watch(&mut self) -> Vec<virtax_keeper::client::Watch> {
        self.watched = true;
        self.keepers.clear();
        self.keepers = (0..3).map(|number| self.start_keeper(number)).collect();
        (0..3)
            .map(|number| {
                self.keeper_is_up(number);
                self.keeper(number).watch().unwrap()
            })
            .collect()
    }

    fn keeper_is_up(&self, number: usize) {
        let began = Instant::now();
        while let Err(error) = self.keeper(number).state() {
            let log = self.dir.path().join(format!("server-{number}/log"));
            assert!(
                began.elapsed() < WITHIN,
                "a keeper does not start: {error:#}\n{}",
                std::fs::read_to_string(log).unwrap()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn keeper(&self, number: usize) -> Client {
        Client::new(self.socket(number))
    }

    fn socket(&self, number: usize) -> PathBuf {
        self.dir.path().join(format!("server-{number}/socket"))
    }

    fn kept(&self, claimed: &Claimed, on: usize) -> Kept {
        let named = |of: &[virtax_keeper::wire::Keeper]| -> Vec<Keeper> {
            of.iter()
                .map(|keeper| Keeper {
                    name: keeper.name.clone(),
                    at: keeper.at.clone(),
                })
                .collect()
        };
        Kept {
            term: claimed.term,
            on: self.named[on].name.clone(),
            keepers: named(&claimed.keepers.keepers),
            next: named(&claimed.keepers.next),
            before: claimed.keepers.before.clone(),
            token: claimed.token.clone(),
            scratch: self
                .dir
                .path()
                .join(format!("scratch-{}", self.monitors))
                .display()
                .to_string(),
            goes_on: (!claimed.dir.as_os_str().is_empty()).then(|| GoesOn {
                term: claimed.at.term,
                save: claimed.at.save,
                from: claimed.dir.display().to_string(),
            }),
            pace: None,
            node_key: None,
            looks_at: 0,
        }
    }

    /// Starts a monitor with nothing in it.
    async fn spare(&mut self) -> Monitor {
        self.monitors += 1;
        let orders = self.dir.path().join(format!("vmm-{}.sock", self.monitors));
        let arguments = [
            "--orders".to_owned(),
            orders.display().to_string(),
            "--storage".to_owned(),
            self.blocks.display().to_string(),
        ];
        let program = Program(start(
            Path::new(env!("CARGO_BIN_EXE_virtax-vmm")),
            &arguments,
            &self.dir.path().join("vmm.log"),
        ));
        // Its socket is there a moment before it is listened on.
        while std::os::unix::net::UnixStream::connect(&orders).is_err() {
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
        Monitor {
            program,
            client: VmmClient::new(virtax_program::unix_channel(orders)),
            typing: None,
            tap: TAPS[self.monitors as usize % 2],
        }
    }

    /// Hears the machine of this monitor, and no other's, from now on.
    async fn listen(&self, monitor: &mut Monitor) {
        let (typing, typed) = mpsc::channel(4);
        let mut written = monitor
            .client
            .console(ReceiverStream::new(typed))
            .await
            .unwrap()
            .into_inner();
        monitor.typing = Some(typing);
        self.heard.cut_off();
        let heard = self.heard.clone();
        tokio::spawn(async move {
            while let Ok(Some(characters)) = written.message().await {
                heard.takes_in(&characters.bytes);
            }
        });
    }

    fn machine(&self) -> machine::Machine {
        machine::Machine {
            id: NAME.into(),
            cpus: 2,
            memory: self.memory,
            most: Some(machine::Most {
                cpus: 2,
                memory: self.memory,
            }),
            blocks: vec![machine::Block {
                name: "root".into(),
                volume: "root".into(),
            }],
            boot: Some(machine::Boot {
                by: machine::boot::By::Kernel.into(),
                block: "root".into(),
            }),
            nets: vec![machine::Net {
                name: "eth0".into(),
                address: "10.98.0.2".into(),
            }],
        }
    }

    fn fittings(&self, tap: &str, kept: Option<Kept>) -> Fittings {
        Fittings {
            boot: Some(fittings::Boot::Kernel(KernelBoot {
                kernel: kernel(),
                command_line: format!("{COMMAND_LINE} fill={} {}", self.fill, self.asked),
                initramfs: Some(self.archive.display().to_string()),
            })),
            taps: vec![Tap {
                net: "eth0".into(),
                tap: tap.into(),
                largest: None,
            }],
            kept,
            ..Default::default()
        }
    }

    /// Starts a monitor and the machine in it.
    async fn up(&mut self, kept: Option<Kept>) -> Monitor {
        let mut monitor = self.spare().await;
        self.listen(&mut monitor).await;
        let took = monitor
            .client
            .take(TakeRequest {
                machine: Some(self.machine()),
                fittings: Some(self.fittings(monitor.tap, kept)),
            })
            .await;
        took.unwrap_or_else(|error| panic!("{error}\n{}", self.logs()));
        monitor
            .client
            .start(StartRequest::default())
            .await
            .unwrap_or_else(|error| panic!("{error}\n{}", self.logs()));
        monitor
    }

    /// Starts a monitor that stands by for the machine beside keeper `on`.
    async fn stand_by(&mut self, on: usize) -> Monitor {
        let mut monitor = self.spare().await;
        let asked = StandbyRequest {
            machine: Some(self.machine()),
            fittings: Some(self.fittings(monitor.tap, None)),
            keeper: self.socket(on).display().to_string(),
        };
        monitor
            .client
            .standby(asked)
            .await
            .unwrap_or_else(|error| panic!("{error}\n{}", self.logs()));
        monitor
    }

    /// Waits until its monitor says that these keepers have all of the machine and are given every save, and no other.
    async fn keep_up(&self, monitor: &mut Monitor, keepers: &[usize]) {
        let (names, began) = (
            keepers.iter().map(|at| &self.named[*at].name),
            Instant::now(),
        );
        let names: Vec<_> = names.cloned().collect();
        loop {
            let answer = monitor.client.holding(HoldingRequest::default()).await;
            let holding = answer.unwrap().into_inner().holding;
            let Some(holding_answer::Holding::Busy(busy)) = holding else {
                panic!("the monitor has no machine");
            };
            let now = busy.kept.expect("it is protected");
            if now.follow == names {
                return;
            }
            let logs = || format!("{now:?}, not {names:?}\n{}", self.logs());
            assert!(began.elapsed() < WITHIN, "{}", logs());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Waits until it is ready to go on.
    async fn is_ready(&self, standby: &mut Monitor) -> Duration {
        let began = Instant::now();
        loop {
            let answer = standby.client.holding(HoldingRequest::default()).await;
            let Some(holding_answer::Holding::Busy(busy)) = answer.unwrap().into_inner().holding
            else {
                panic!("the monitor has no machine");
            };
            if busy.standby.is_some_and(|now| now.ready) {
                return began.elapsed();
            }
            assert!(
                began.elapsed() < 6 * WITHIN,
                "not ready: {busy:?}\n{}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn kept_now(&self, monitor: &mut Monitor) -> KeptNow {
        self.kept_by(&mut monitor.client).await
    }

    async fn kept_by(&self, client: &mut VmmClient<Channel>) -> KeptNow {
        let answer = client.holding(HoldingRequest::default()).await;
        let Some(holding_answer::Holding::Busy(busy)) = answer.unwrap().into_inner().holding else {
            panic!("the monitor has no machine");
        };
        busy.kept.expect("it is protected")
    }

    async fn guest_starts_again(&self, monitor: &Monitor) {
        monitor.restarts_the_guest().await;
        self.heard.starts_again();
        let began = Instant::now();
        while self.heard.starting.load(Ordering::SeqCst) {
            let late = began.elapsed() > WITHIN;
            assert!(!late, "its guest does not start again\n{}", self.logs());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    fn logs(&self) -> String {
        let log = std::fs::read_to_string(self.dir.path().join("vmm.log")).unwrap_or_default();
        let lines: Vec<_> = log.lines().rev().take(25).collect();
        lines.into_iter().rev().collect::<Vec<_>>().join("\n")
    }

    /// Waits until the machine was heard to go on, with all of its workers at work, and nothing wrong: how long it took to
    /// be heard at all.
    async fn goes_on(&self, after: &str) -> Duration {
        let (began, beat) = (Instant::now(), self.heard.beat.load(Ordering::SeqCst));
        let before = self.heard.workers.lock().unwrap().clone();
        let mut heard = None;
        loop {
            let wrong = self.heard.wrong.lock().unwrap().clone();
            assert!(wrong.is_none(), "after {after}: {wrong:?}\n{}", self.logs());
            if heard.is_none() && self.heard.beat.load(Ordering::SeqCst) != beat {
                heard = Some(began.elapsed());
            }
            let now = self.heard.workers.lock().unwrap().clone();
            // Nobody talks with it over vsock here.
            let idle = now
                .iter()
                .find(|(name, done)| *name != "socket" && Some(*done) == before.get(*name));
            if let (Some(heard), None) = (heard, idle) {
                return heard;
            }
            assert!(
                began.elapsed() < WITHIN,
                "after {after}: {heard:?} until it was heard; before {before:?}, now {now:?}\n{}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_micros(500)).await;
        }
    }

    async fn protect(&self, monitor: &mut Monitor, on: usize) -> KeptNow {
        self.protect_at(monitor, on, None).await
    }

    async fn protect_at(&self, monitor: &mut Monitor, on: usize, pace: Option<Pace>) -> KeptNow {
        static BEGUN: AtomicU32 = AtomicU32::new(0);
        let begin = wire::Begin {
            token: format!("token-{}", BEGUN.fetch_add(1, Ordering::SeqCst)),
            keepers: self.named.clone(),
        };
        let claimed = self.keeper(on).claim(NAME, Some(begin), WITHIN).unwrap();
        monitor
            .client
            .protect(ProtectRequest {
                kept: Some(Kept {
                    pace,
                    ..self.kept(&claimed, on)
                }),
            })
            .await
            .unwrap_or_else(|error| panic!("{error}\n{}", self.logs()))
            .into_inner()
            .kept
            .expect("it is protected")
    }
}

/// Its disk changes over between the volume and what is kept beside it, with writes and reads under way each time.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs /dev/kvm, a C compiler, the guest's kernel (VIRTAX_TRY_KERNEL) and virtax-keeper built (VIRTAX_TRY_KEEPER)"]
async fn a_machine_is_protected_and_no_more_again_and_again_while_it_runs() {
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    let connection = Connection::open();
    for round in 0..20 {
        trial.protect(&mut monitor, round % 3).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        trial.goes_on(&format!("protection {round}")).await;
        let began = Instant::now();
        monitor
            .client
            .unprotect(UnprotectRequest {})
            .await
            .unwrap_or_else(|error| panic!("{error}\n{}", trial.logs()));
        println!("virtax-try: protected no more in {:?}", began.elapsed());
        tokio::time::sleep(Duration::from_millis(150)).await;
        trial
            .goes_on(&format!("the end of protection {round}"))
            .await;
        connection.goes_on("the end of protection").await;
        trial.keeper(round % 3).forget(NAME).unwrap();
    }
    let (answered, longest) = connection.close();
    println!(
        "virtax-try: one connection was open through all of it: {answered} questions answered, the longest wait {longest:.0?}"
    );
    drop(monitor.program);
}

/// Its saves follow each other as closely as they can, so that one is always near as what its disk wrote is put into the volume.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn protection_ends_though_a_save_is_under_way() {
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    let pace = Pace {
        least_us: 100,
        most_us: 100,
        still: 1000,
    };
    for round in 0..60 {
        trial.protect_at(&mut monitor, round % 3, Some(pace)).await;
        let ended = monitor.client.unprotect(UnprotectRequest {});
        tokio::time::timeout(WITHIN, ended)
            .await
            .unwrap_or_else(|_| panic!("round {round}: it hangs\n{}", trial.logs()))
            .unwrap_or_else(|error| panic!("round {round}: {error}\n{}", trial.logs()));
        trial
            .goes_on(&format!("the end of protection {round}"))
            .await;
        trial.keeper(round % 3).forget(NAME).unwrap();
    }
    drop(monitor.program);
}

/// While it begins to be protected its callers are answered as before, however much memory it has to copy.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn nobody_waits_as_a_machine_begins_to_be_protected() {
    for (memory, fill) in [(256, 0), (2048, 1600), (4096, 0)] {
        let mut trial = Try::new(memory << 20);
        trial.fill = fill;
        let _workers = trial.watch();
        let mut monitor = trial.up(None).await;
        trial.goes_on("its boot").await;
        let began = Instant::now();
        while fill != 0 && !trial.heard.filled.load(Ordering::SeqCst) {
            assert!(began.elapsed() < 6 * WITHIN, "{}", trial.logs());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let connection = Connection::open();
        connection.goes_on("its boot").await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        let waited = || Duration::from_micros(connection.waited.swap(0, Ordering::SeqCst));
        let before = waited();
        let began = Instant::now();
        trial.protect(&mut monitor, 0).await;
        let took = began.elapsed();
        connection.goes_on("it was protected").await;
        let during = waited();
        tokio::time::sleep(Duration::from_millis(500)).await;
        println!(
            "virtax-try: {memory} MiB, {fill} of them filled, protected in {took:?}; the longest wait before {before:?}, meanwhile {during:?}, after {:?}",
            waited()
        );
        // Held back until all of it was copied, somebody would wait for about as long as that takes.
        assert!(fill == 0 || during < took / 5, "{during:?} of {took:?}");
        trial.goes_on("it was protected").await;
        connection.close();
        drop(monitor.program);
    }
}

/// Killed at any moment as it begins to be protected: either nobody goes on with it, and it starts from its volume, or it
/// goes on and knows of all it ever said.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn killed_as_it_begins_to_be_protected_it_starts_anew_or_goes_on() {
    let mut trial = Try::new(256 << 20);
    let (mut anew, mut on) = (0, 0);
    // How long a beginning takes here, so that half of the kills are around its end.
    let mut takes = Duration::ZERO;
    // On a busy computer until each way was seen, too.
    for round in 0..72u32 {
        if round >= 24 && anew > 2 && on > 2 {
            break;
        }
        trial.heard.cut_off();
        trial.heard.starts_again();
        let mut monitor = trial.up(None).await;
        trial.goes_on("its boot").await;
        let connection = Connection::open();
        connection.goes_on("its boot").await;
        let begin = wire::Begin {
            token: format!("round-{round}"),
            keepers: trial.named.clone(),
        };
        let claimed = trial.keeper(0).claim(NAME, Some(begin), WITHIN).unwrap();
        let kept = Some(trial.kept(&claimed, 0));
        let mut client = monitor.client.clone();
        let began = Instant::now();
        let protecting = tokio::spawn(async move { client.protect(ProtectRequest { kept }).await });
        if round == 0 {
            protecting.await.unwrap().unwrap();
            takes = began.elapsed();
        } else {
            let at = match round % 2 {
                0 => takes * (round / 2 % 12) / 12,
                _ => takes * (90 + round) / 100,
            };
            tokio::time::sleep(at).await;
        }
        monitor.program.dies();
        // On a busy computer the second keeper may not have heard yet that the machine is protected again, and says that it
        // no longer is, as of the round before. No worker would ask it then. The third one heard, or it would not have begun.
        let mut server = 1;
        let mut claimed = trial.keeper(server).claim(NAME, None, WITHIN);
        if claimed.as_ref().is_err_and(|error| error.is::<Dropped>()) {
            server = 2;
            claimed = trial.keeper(server).claim(NAME, None, WITHIN);
        }
        match claimed {
            Ok(claimed) => {
                on += 1;
                let kept = trial.kept(&claimed, server);
                monitor = trial.up(Some(kept)).await;
                trial.goes_on(&format!("kill {round}")).await;
                connection.goes_on(&format!("kill {round}")).await;
                monitor.program.dies();
            }
            Err(error) => {
                // The second one: it was killed before it ever spoke to this keeper.
                let why = format!("{error:#}");
                let nothing = ["a save to go on from", "its keepers are not known here yet"];
                assert!(nothing.iter().any(|no| why.contains(no)), "{why}");
                anew += 1;
            }
        }
        trial.keeper(0).forget(NAME).unwrap();
    }
    println!("virtax-try: killed as it began: {anew} times it started anew, {on} times it went on");
    assert!(anew > 2 && on > 2, "each way is to be seen");
}

/// Two keepers have what a machine's saves said since before it went on elsewhere, the third lost everything and got a full
/// copy of it as it ran: they have the same, page by page. A change that no save has is not seen here: a full copy has what the
/// next save is compared with (`Memory::slice`), so all three would lack it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn what_its_saves_say_is_what_a_full_copy_finds() {
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    trial.protect(&mut monitor, 0).await;
    for round in 0..6 {
        let on = round % 3;
        monitor.program.dies();
        let claimed = trial.keeper(on).claim(NAME, None, WITHIN).unwrap();
        monitor = trial.up(Some(trial.kept(&claimed, on))).await;
        trial.goes_on(&format!("takeover {round}")).await;
        let lost = (round + 1) % 3;
        trial.keepers[lost] = Program(Command::new("true").spawn().unwrap());
        let home = trial.dir.path().join(&trial.named[lost].name);
        std::fs::remove_dir_all(home.join("data")).unwrap();
        trial.keepers[lost] = trial.start_keeper(lost);
        trial.keeper_is_up(lost);
        trial.keep_up(&mut monitor, &[0, 1, 2]).await;
        trial.goes_on("a keeper got a full copy").await;
        monitor.program.dies();
        // The last save may have reached one keeper alone: the first claim that asks it brings the others up to it.
        for keeper in 0..3 {
            trial.keeper(keeper).claim(NAME, None, WITHIN).unwrap();
        }
        let has = [0, 1, 2].map(|keeper| {
            let claimed = trial.keeper(keeper).claim(NAME, None, WITHIN).unwrap();
            let memory = std::fs::read(claimed.dir.join("memory")).unwrap();
            (claimed.at, memory)
        });
        for (keeper, (at, memory)) in has.iter().enumerate() {
            let pages = memory.chunks(4096).zip(has[0].1.chunks(4096));
            let differ: Vec<usize> = pages
                .enumerate()
                .filter(|(_, (one, other))| one != other)
                .map(|(page, _)| page)
                .collect();
            assert!(
                *at == has[0].0 && differ.is_empty(),
                "round {round}: keeper {keeper} has {at:?}, and other pages than the first: {differ:?}"
            );
        }
        let claimed = trial.keeper(on).claim(NAME, None, WITHIN).unwrap();
        monitor = trial.up(Some(trial.kept(&claimed, on))).await;
        trial.goes_on("the comparison").await;
    }
    println!("virtax-try: six times all three keepers had the same, page by page");
    drop(monitor.program);
}

/// A keeper that dies or comes back is no surprise to a machine, and its monitor says which of them keep up.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn its_monitor_says_which_keepers_keep_up() {
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    trial.protect(&mut monitor, 0).await;
    let connection = Connection::open();
    trial.keep_up(&mut monitor, &[0, 1, 2]).await;
    for gone in [2, 0, 1] {
        let stay: Vec<usize> = (0..3).filter(|keeper| *keeper != gone).collect();
        trial.keepers[gone] = Program(Command::new("true").spawn().unwrap());
        trial.keep_up(&mut monitor, &stay).await;
        trial.goes_on("a keeper died").await;
        connection.goes_on("a keeper died").await;
        trial.keepers[gone] = trial.start_keeper(gone);
        trial.keep_up(&mut monitor, &[0, 1, 2]).await;
        connection.goes_on("a keeper came back").await;
    }
    connection.close();
    drop(monitor.program);
}

/// Asked all the while its guest starts again and again, its monitor never says that it is not kept.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn a_machine_whose_guest_starts_again_is_kept_all_the_while() {
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    trial.protect(&mut monitor, 0).await;
    let (over, mut client) = (Arc::new(AtomicBool::new(false)), monitor.client.clone());
    let ends = over.clone();
    let asking = tokio::spawn(async move {
        let (mut asked, mut none, mut boots) = (0u32, 0u32, 0);
        while !ends.load(Ordering::SeqCst) {
            let answer = client.holding(HoldingRequest::default()).await;
            let Some(holding_answer::Holding::Busy(busy)) = answer.unwrap().into_inner().holding
            else {
                panic!("the monitor has no machine");
            };
            asked += 1;
            none += u32::from(busy.kept.is_none_or(|now| now.confirmed == 0));
            boots = busy.boots;
        }
        (asked, none, boots)
    });
    for _ in 0..10 {
        trial.guest_starts_again(&monitor).await;
        trial.goes_on("its guest started again").await;
    }
    over.store(true, Ordering::SeqCst);
    let (asked, none, boots) = asking.await.unwrap();
    println!("virtax-try: asked {asked} times through {boots} runs, {none} times not kept");
    assert_eq!((none, boots), (0, 11));

    // Once it ended all its way it is not.
    let stopped = monitor.client.stop(StopRequest { grace: None }).await;
    assert!(stopped.unwrap().into_inner().kept.is_none());
}

/// Whoever stands by has what it was given, and not what has its name by the time the first save comes.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn who_stands_by_takes_nothing_that_came_in_the_place_of_what_it_was_given() {
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;

    // Its memory is opened before it answers: one that is not there is refused at once.
    let mut other = trial.spare().await;
    let mut fittings = trial.fittings(monitor.tap, None);
    fittings.memory = Some("mem_of_nobody".into());
    let refused = other
        .client
        .standby(StandbyRequest {
            machine: Some(trial.machine()),
            fittings: Some(fittings),
            keeper: trial.socket(1).display().to_string(),
        })
        .await
        .expect_err("a memory that is not there");
    assert!(refused.message().contains("memory"), "{refused}");
    drop(other);

    // No save has come yet. The tap of its name is another machine's now.
    let mut standby = trial.spare().await;
    if standby.tap == monitor.tap {
        standby = trial.spare().await;
    }
    let asked = StandbyRequest {
        machine: Some(trial.machine()),
        fittings: Some(trial.fittings(standby.tap, None)),
        keeper: trial.socket(1).display().to_string(),
    };
    standby.client.standby(asked).await.unwrap();
    let tap = standby.tap;
    assert!(ip(&format!("link del {tap}")));
    assert!(ip(&format!(
        "tuntap add dev {tap} mode tap multi_queue vnet_hdr"
    )));
    assert!(ip(&format!("link set {tap} up")));
    trial.protect(&mut monitor, 0).await;
    let began = Instant::now();
    let ended = loop {
        if let Some(ended) = standby.program.0.try_wait().unwrap() {
            break ended;
        }
        assert!(began.elapsed() < WITHIN, "it goes on\n{}", trial.logs());
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(ended.code(), Some(1), "{}", trial.logs());
    let log = trial.logs();
    assert!(log.contains("is not the one that was given"), "{log}");
    trial.goes_on("a standby ended").await;
}

/// Stopped before any keeper has it whole: its volume has everything, as without protection.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn a_machine_stopped_before_its_keepers_have_it_loses_nothing_of_its_disk() {
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    let begin = wire::Begin {
        token: "token".into(),
        keepers: trial.named.clone(),
    };
    let claimed = trial.keeper(0).claim(NAME, Some(begin), WITHIN).unwrap();
    trial.keepers.clear();
    let kept = Some(trial.kept(&claimed, 0));
    let mut client = monitor.client.clone();
    let protecting = tokio::spawn(async move { client.protect(ProtectRequest { kept }).await });
    let volume = || std::fs::read(trial.dir.path().join("volume")).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = volume();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(before != volume(), "it is written to the volume too");
    let began = Instant::now();
    monitor
        .client
        .stop(StopRequest { grace: None })
        .await
        .unwrap();
    println!("virtax-try: stopped in {:?}", began.elapsed());
    let log = std::fs::read_to_string(trial.dir.path().join("vmm.log")).unwrap();
    assert!(!log.contains("not confirmed"), "{}", trial.logs());
    protecting.abort();
    // The console of a run that is over holds nothing of the next one's back.
    trial.heard.cut_off();
    trial.heard.starts_again();
    monitor
        .client
        .start(StartRequest::default())
        .await
        .unwrap_or_else(|error| panic!("{error}\n{}", trial.logs()));
    trial.goes_on("a start after it").await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs /dev/kvm, a C compiler, the guest's kernel (VIRTAX_TRY_KERNEL) and virtax-keeper built (VIRTAX_TRY_KEEPER)"]
async fn a_protected_machine_goes_on_wherever_its_monitor_dies() {
    let memory: u64 =
        std::env::var("VIRTAX_TRY_MEMORY_MIB").map_or(128, |mib| mib.parse().unwrap());
    let mut trial = Try::new(memory << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    let connection = Connection::open();
    connection.goes_on("its boot").await;

    let began = Instant::now();
    let now = trial.protect(&mut monitor, 0).await;
    println!("virtax-try: protected in {:.0?}", began.elapsed());
    assert!(now.confirmed > 0 && now.whole.len() >= 2);
    trial.goes_on("it was protected").await;
    connection.goes_on("it was protected").await;

    // What its saves could not follow is refused, in words that say why.
    let client = &mut monitor.client;
    for refused in [
        client.pause(PauseRequest {}).await.map(drop),
        client.save(SaveRequest {}).await.map(drop),
        client
            .resize(ResizeRequest {
                cpus: Some(1),
                memory: None,
            })
            .await
            .map(drop),
        client
            .unplug(UnplugRequest {
                unplug: Some(unplug_request::Unplug::Block("other".into())),
            })
            .await
            .map(drop),
        client
            .plug(PlugRequest {
                plug: Some(plug_request::Plug::Block(PlugBlock::default())),
            })
            .await
            .map(drop),
    ] {
        let refused = refused.expect_err("a protected machine stays as it is");
        assert!(refused.message().contains("protected"), "{refused}");
    }

    // Killed wherever it is, and claimed by each server in turn.
    let mut gaps = Vec::new();
    for round in 0..30 {
        tokio::time::sleep(Duration::from_millis(20 + 37 * (round % 7))).await;
        drop(monitor.program);
        let died = Instant::now();
        let on = (round as usize + 1) % 3;
        let claimed = trial.keeper(on).claim(NAME, None, WITHIN).unwrap();
        let took = died.elapsed();
        let kept = trial.kept(&claimed, on);
        monitor = trial.up(Some(kept)).await;
        let up = died.elapsed();
        trial.goes_on(&format!("kill {round}")).await;
        connection.goes_on(&format!("kill {round}")).await;
        gaps.push((took, up));
    }
    gaps.sort_by_key(|gap| gap.1);
    println!(
        "virtax-try: 30 kills: the machine ran again after {:.0?} (half of the times), {:.0?} at most",
        gaps[15].1, gaps[29].1
    );
    let (answered, longest) = connection.close();
    println!(
        "virtax-try: one connection was open through all of it: {answered} questions answered, the longest wait {longest:.0?}"
    );

    // Its guest starts again: it stays protected, and what goes on after that is the new run.
    let began = Instant::now();
    trial.guest_starts_again(&monitor).await;
    println!(
        "virtax-try: its guest started again, was protected all the while, and was up after {:.1?}",
        began.elapsed()
    );
    trial.goes_on("its guest started again").await;
    let now = monitor.client.holding(HoldingRequest::default()).await;
    let Some(holding_answer::Holding::Busy(busy)) = now.unwrap().into_inner().holding else {
        panic!("the monitor has no machine");
    };
    assert!(busy.kept.is_some() && busy.boots == 2, "{busy:?}");
    for round in 0..3 {
        drop(monitor.program);
        let claimed = trial.keeper(round).claim(NAME, None, WITHIN).unwrap();
        let kept = trial.kept(&claimed, round);
        monitor = trial.up(Some(kept)).await;
        trial.goes_on("a kill after its guest started again").await;
    }

    // Protected no more: what its disk was told to write is in its volume, and it goes on as any other.
    let began = Instant::now();
    let busy = monitor
        .client
        .unprotect(UnprotectRequest {})
        .await
        .unwrap_or_else(|error| panic!("{error}\n{}", trial.logs()))
        .into_inner();
    println!(
        "virtax-try: protected no more after {:.0?}, with all it wrote in its volume",
        began.elapsed()
    );
    assert!(busy.kept.is_none());
    trial.goes_on("it was protected no more").await;
    trial.keeper(0).forget(NAME).unwrap();
    let volume = std::fs::read(trial.dir.path().join("volume")).unwrap();
    assert_eq!(volume.len() as u64, DISK);
    assert!(volume.iter().any(|byte| *byte != 0));

    // And again, until it ends by itself: then nobody is to take it over.
    trial.protect(&mut monitor, 1).await;
    trial.goes_on("it was protected again").await;
    monitor
        .client
        .stop(StopRequest { grace: None })
        .await
        .unwrap();
    // Its last save is with its keepers, for what its disk was told.
    let claimed = trial.keeper(2).claim(NAME, None, WITHIN).unwrap();
    assert!(claimed.at.save > 0);
    // Started again it is not protected, and heard at once.
    trial.heard.cut_off();
    trial.heard.starts_again();
    monitor
        .client
        .start(StartRequest::default())
        .await
        .unwrap_or_else(|error| panic!("{error}\n{}", trial.logs()));
    trial.goes_on("a start after its end").await;
    drop((trial.keepers, trial.net));
}

/// How many bytes were sent that the other end has not acknowledged.
fn unacknowledged(stream: &std::net::TcpStream) -> i32 {
    let mut bytes = 0;
    // SAFETY: the call writes one int, which lives across it.
    let asked = unsafe {
        libc::ioctl(
            std::os::fd::AsRawFd::as_raw_fd(stream),
            libc::TIOCOUTQ,
            &raw mut bytes,
        )
    };
    assert_eq!(asked, 0);
    bytes
}

/// The caller has asked something while the machine was gone, and would ask again only seconds later.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn who_asked_a_machine_that_was_gone_is_heard_as_soon_as_it_is_back() {
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    // A caller elsewhere hears nothing of a neighbour that is gone; this one is on the same server.
    assert!(ip(&format!(
        "neigh replace 10.98.0.2 lladdr 02:00:0a:62:00:02 dev {BRIDGE} nud permanent"
    )));
    let mut caller = std::net::TcpStream::connect("10.98.0.2:7000").unwrap();
    caller.set_nodelay(true).unwrap();
    caller.set_read_timeout(Some(WITHIN)).unwrap();
    let std::net::SocketAddr::V4(from) = caller.local_addr().unwrap() else {
        panic!("the caller has no IPv4 address");
    };
    let (mut answer, mut sum) = ([0; 8], 1u64);
    caller.write_all(&1u64.to_le_bytes()).unwrap();
    caller.read_exact(&mut answer).unwrap();
    trial.protect(&mut monitor, 0).await;
    trial.goes_on("it was protected").await;

    let mut waits = Vec::new();
    for (round, wakes) in [(1, true), (2, false)] {
        drop(monitor.program);
        caller.write_all(&1u64.to_le_bytes()).unwrap();
        tokio::time::sleep(Duration::from_millis(7500)).await;
        let claimed = trial.keeper(round).claim(NAME, None, WITHIN).unwrap();
        monitor = trial.up(Some(trial.kept(&claimed, round))).await;
        let runs = Instant::now();
        let tap = monitor.tap;
        let waking = std::thread::spawn(move || {
            wakes.then(|| {
                let one = callers::Caller {
                    from,
                    port: 7000,
                    sees: vec!["10.98.0.2:7000".parse().unwrap()],
                };
                callers::wake(tap, [10, 98, 0, 2].into(), vec![one]).unwrap()
            })
        });
        // Until the machine has the question: its answer also waits for the guest's program, on a busy server for long.
        while unacknowledged(&caller) > 0 {
            assert!(runs.elapsed() < WITHIN, "the question is not heard");
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
        waits.push(runs.elapsed());
        caller.read_exact(&mut answer).unwrap();
        sum += 1;
        assert_eq!(u64::from_le_bytes(answer), sum);
        println!(
            "virtax-try: heard {:?} and answered {:?} after the machine ran again: {:?}",
            waits[waits.len() - 1],
            runs.elapsed(),
            waking.join().unwrap()
        );
        trial.goes_on("an outage").await;
    }
    assert!(waits[0] < Duration::from_secs(1), "{waits:?}");
    assert!(waits[1] > Duration::from_secs(2), "{waits:?}");
    drop(monitor.program);
}

/// Takeovers by monitors that stand by, `rounds` times, each beside another keeper: from the kill to when the monitor said
/// that the machine runs, and that alone from when it was asked.
async fn taken_over(trial: &mut Try, mut monitor: Monitor, rounds: usize) -> Monitor {
    let mut dice = 0x9e37_79b9_7f4a_7c15u64;
    let mut roll = move |most: u64| {
        dice ^= dice << 13;
        dice ^= dice >> 7;
        dice ^= dice << 17;
        dice % most
    };
    let (mut all, mut alone, mut looked) = (Vec::new(), Vec::new(), 0);
    let runtime = tokio::runtime::Handle::current();
    for round in 0..rounds {
        let on = (round + 1) % 3;
        let mut standby = trial.stand_by(on).await;
        // Another one that is only looked at: it never goes on.
        let watched = (round % 10 == 3).then(|| trial.watched(on, &runtime));
        trial.is_ready(&mut standby).await;
        if round % 25 == 7 {
            // While they follow, the guest begins anew: its memory is zeros again.
            trial.guest_starts_again(&monitor).await;
            trial.goes_on("its guest started again").await;
        }
        if round % 25 == 13 || round % 25 == 3 {
            // The row of saves breaks, and begins again.
            drop(std::mem::replace(
                &mut trial.keepers[on],
                Program(Command::new("true").spawn().unwrap()),
            ));
            trial.keepers[on] = trial.start_keeper(on);
            trial.keeper_is_up(on);
            trial.goes_on("a keeper started again").await;
            trial.is_ready(&mut standby).await;
        }
        let began = Instant::now();
        while watched.as_ref().is_some_and(|watched| !watched.now().ready) {
            assert!(began.elapsed() < WITHIN, "the one looked at is not ready");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        tokio::time::sleep(Duration::from_millis(roll(60))).await;
        let died = monitor.program.dies();
        let claimed = trial.keeper(on).claim(NAME, None, WITHIN).unwrap();
        if let Some(watched) = watched {
            // Read before the other goes on: its first save changes the file.
            let memory = File::open(claimed.dir.join("memory")).unwrap();
            match watched.stop_at(claimed.at).compare(&memory) {
                Some((true, differ)) => {
                    assert_eq!(differ, 0, "round {round}: so many pages differ");
                    looked += 1;
                }
                // On a computer that is very busy it may be a few saves behind. It says so, and would not go on by itself.
                late => println!("virtax-try: round {round}: not there in time: {late:?}"),
            }
        }
        trial.listen(&mut standby).await;
        let asked = Instant::now();
        let kept = trial.kept(&claimed, on);
        standby
            .client
            .go_on(GoOnRequest { kept: Some(kept) })
            .await
            .unwrap_or_else(|error| panic!("round {round}: {error}\n{}", trial.logs()));
        alone.push(asked.elapsed());
        all.push(died.elapsed());
        trial.goes_on(&format!("takeover {round}")).await;
        monitor = standby;
    }
    assert!(looked > 0 || rounds < 4, "no copy was there in time");
    alone.sort();
    all.sort();
    println!(
        "virtax-try: {rounds} takeovers: it went on in {:.1?} (half of the times), {:.1?} at most; with the keepers' claim before that {:.1?} and {:.1?}; {looked} copies were compared, all exact",
        alone[rounds / 2],
        alone[rounds - 1],
        all[rounds / 2],
        all[rounds - 1]
    );
    monitor
}

impl Try {
    /// Stands by in this process, so that its memory can be looked at.
    fn watched(&self, on: usize, runtime: &tokio::runtime::Handle) -> Standby {
        let fittings = virtax_vmm::fitting::Fittings::try_from(Fittings {
            taps: Vec::new(),
            ..self.fittings(TAPS[0], None)
        });
        let mut machine = virtax_machine::Machine::try_from(self.machine()).unwrap();
        machine.nets.clear();
        let plan = Plan {
            machine,
            fittings: fittings.unwrap(),
            memory: virtax_vmm::vm::Backing::Plain,
            storage: virtax_vmm::storage::Storage::new(&self.blocks, runtime.clone()),
            out: virtax_vmm::vm::serial::output().0,
            assets: Box::new(|_| Ok(None)),
        };
        Standby::start(plan, self.socket(on), || ()).unwrap()
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs /dev/kvm, a C compiler, the guest's kernel (VIRTAX_TRY_KERNEL) and virtax-keeper built (VIRTAX_TRY_KEEPER)"]
async fn a_monitor_that_stands_by_goes_on_at_once() {
    let rounds = std::env::var("VIRTAX_TRY_ROUNDS").map_or(60, |rounds| rounds.parse().unwrap());
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    let connection = Connection::open();
    connection.goes_on("its boot").await;
    trial.protect(&mut monitor, 0).await;
    let monitor = taken_over(&mut trial, monitor, rounds).await;
    drop(monitor.program);
}

/// Has everything that is sent to the machine come to this tap, as workers do, whatever else is heard of it from another.
fn points_at(tap: &str) {
    let done = Command::new("bridge")
        .args(["fdb", "replace", "02:00:0a:62:00:02", "dev", tap])
        .args(["master", "static", "sticky"])
        .output();
    let done = done.expect("bridge runs");
    assert!(done.status.success(), "{done:?}");
}

/// What is killed in the middle of a hand-over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Dies {
    Nobody,
    /// The monitor the machine leaves.
    Old,
    /// The one it goes to.
    New,
    /// The keeper beside neither of the two.
    Third,
}

/// Handed over while it runs, back and forth between the servers: its monitor has it stand still, the keeper it goes to
/// claims it, and at that its monitor ends and says nothing more. In every second round somebody is killed, at any moment.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn a_machine_handed_over_while_it_runs_forgets_nothing_and_speaks_with_one_voice() {
    let rounds = std::env::var("VIRTAX_TRY_ROUNDS").map_or(100, |rounds| rounds.parse().unwrap());
    let mut trial = Try::new(128 << 20);
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    let connection = Connection::open();
    connection.goes_on("its boot").await;
    trial.protect(&mut monitor, 0).await;
    let mut dice = 0x9e37_79b9_7f4a_7c15u64;
    let mut roll = move |most: u64| {
        dice ^= dice << 13;
        dice ^= dice >> 7;
        dice ^= dice << 17;
        dice % most
    };
    let mut from = 0;
    let (mut waits, mut standstills) = (Vec::new(), Vec::new());
    for round in 0..rounds {
        let on = (from + 1 + roll(2) as usize) % 3;
        let third = 3 - from - on;
        let dies = match round % 8 {
            1 | 5 => Dies::Old,
            3 => Dies::Third,
            7 => Dies::New,
            _ => Dies::Nobody,
        };
        let mut standby = trial.stand_by(on).await;
        trial.is_ready(&mut standby).await;
        // Every keeper has it again, as a worker that hands a machine over sees to.
        trial.keep_up(&mut monitor, &[0, 1, 2]).await;
        tokio::time::sleep(Duration::from_millis(roll(40))).await;
        connection.waited.store(0, Ordering::SeqCst);
        let moment = Duration::from_micros(roll(12_000));
        let old = monitor.program.0.id();
        let killing = match dies {
            Dies::Old => Some(old),
            Dies::New => Some(standby.program.0.id()),
            Dies::Third => Some(trial.keepers[third].0.id()),
            Dies::Nobody => None,
        };
        let killing = killing.map(|pid| {
            std::thread::spawn(move || {
                std::thread::sleep(moment);
                // SAFETY: a plain system call, on a program of this test that nobody has waited for.
                unsafe { libc::kill(i32::try_from(pid).unwrap(), libc::SIGKILL) };
            })
        });
        // The cluster agreed: from here on it is sent there, and waits on the tap.
        points_at(standby.tap);
        let began = Instant::now();
        let handed = monitor.client.hand_over(HandOverRequest {}).await;
        assert!(handed.is_ok() || killing.is_some(), "{handed:?}");
        let keeper = trial.keeper(on);
        let claimed = tokio::task::block_in_place(|| keeper.claim(NAME, None, WITHIN)).unwrap();
        let claimed_after = began.elapsed();
        // One that may be gone by now is not listened to.
        if dies != Dies::New {
            trial.listen(&mut standby).await;
        }
        let kept = trial.kept(&claimed, on);
        let went_on = standby.client.go_on(GoOnRequest { kept: Some(kept) }).await;
        let took = began.elapsed();
        if let Some(killing) = killing {
            killing.join().unwrap();
        }
        let after =
            format!("hand-over {round} from {from} to {on}, killed: {dies:?} after {moment:?}");
        let since = Instant::now();
        let ended = loop {
            if let Some(ended) = monitor.program.0.try_wait().unwrap() {
                break ended;
            }
            assert!(
                since.elapsed() < Duration::from_secs(1),
                "{after}: the one before still lives"
            );
            tokio::time::sleep(Duration::from_micros(200)).await;
        };
        if dies != Dies::Old {
            assert_eq!(ended.code(), Some(86), "{after}: the one before is refused");
        }
        if dies == Dies::New {
            // Wherever it was: the third one goes on.
            drop(standby.program);
            let claimed = trial.keeper(third).claim(NAME, None, WITHIN).unwrap();
            standby = trial.up(Some(trial.kept(&claimed, third))).await;
            points_at(standby.tap);
            from = third;
        } else {
            went_on.unwrap_or_else(|error| panic!("{after}: {error}\n{}", trial.logs()));
            from = on;
        }
        trial.goes_on(&after).await;
        connection.goes_on(&after).await;
        if dies == Dies::Nobody {
            waits.push(Duration::from_micros(
                connection.waited.load(Ordering::SeqCst),
            ));
            standstills.push((claimed_after, took));
        }
        if dies == Dies::Third {
            trial.keepers[third] = trial.start_keeper(third);
            trial.keeper_is_up(third);
        }
        monitor = standby;
    }
    waits.sort();
    standstills.sort_by_key(|(_, took)| *took);
    let half = waits.len() / 2;
    println!(
        "virtax-try: {rounds} hand-overs, somebody killed in half of them. In the others the longest wait for an answer was {:.1?} (half of the times), {:.1?} (nine of ten), {:.1?} at most; claimed after {:.1?}, and it ran after {:.1?}, {:.1?} at most",
        waits[half],
        waits[waits.len() * 9 / 10],
        waits[waits.len() - 1],
        standstills[half].0,
        standstills[half].1,
        standstills[standstills.len() - 1].1,
    );
    // A question that got lost is asked again after 200 ms at the earliest.
    assert!(
        waits[half] < Duration::from_millis(200),
        "questions get lost"
    );
    let (answered, longest) = connection.close();
    println!(
        "virtax-try: one connection was open through all of it: {answered} questions answered, the longest wait {longest:.0?}"
    );
    drop(monitor.program);
}

/// As large as VIRTAX_TRY_MEMORY_MIB says, seven eighths of it not zeros: it takes as long as with a small one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others, and needs six times the memory of the machine: VIRTAX_TRY_MEMORY_MIB (2048)"]
async fn a_large_machine_is_taken_over_as_fast_as_a_small_one() {
    let mib = std::env::var("VIRTAX_TRY_MEMORY_MIB").map_or(2048, |mib| mib.parse().unwrap());
    let mut trial = Try::new(mib << 20);
    trial.fill = mib / 8 * 7 - 64;
    let mut monitor = trial.up(None).await;
    let began = Instant::now();
    while !trial.heard.filled.load(Ordering::SeqCst) {
        assert!(began.elapsed() < 15 * WITHIN, "{}", trial.logs());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let began = Instant::now();
    trial.protect(&mut monitor, 0).await;
    println!(
        "virtax-try: {mib} MiB are protected in {:?}",
        began.elapsed()
    );
    for round in 0..5 {
        let on = (round + 1) % 3;
        let mut standby = trial.stand_by(on).await;
        let ready = trial.is_ready(&mut standby).await;
        trial.goes_on("a monitor stood by").await;
        let (ran, began) = (standby.program.ran(), Instant::now());
        tokio::time::sleep(Duration::from_secs(1)).await;
        println!(
            "virtax-try: standing by takes {:.0} % of a processor",
            (standby.program.ran() - ran).as_secs_f64() / began.elapsed().as_secs_f64() * 100.0
        );
        let died = monitor.program.dies();
        let claimed = trial.keeper(on).claim(NAME, None, WITHIN).unwrap();
        trial.listen(&mut standby).await;
        let kept = trial.kept(&claimed, on);
        let asked = Instant::now();
        let went_on = standby.client.go_on(GoOnRequest { kept: Some(kept) }).await;
        went_on.unwrap_or_else(|error| panic!("{error}\n{}", trial.logs()));
        println!(
            "virtax-try: ready after {ready:?}, goes on in {:?}, {:?} from the kill on",
            asked.elapsed(),
            died.elapsed()
        );
        trial.goes_on("a takeover").await;
        monitor = standby;
    }
}

/// One monitor stands by through thousands of saves, while its keeper is killed and the guest begins anew: at the claimed save
/// its memory is the machine's, byte for byte.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn after_thousands_of_saves_what_stands_by_is_the_machine() {
    let mut trial = Try::new(256 << 20);
    trial.fill = 100;
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    trial.protect(&mut monitor, 0).await;
    let watched = trial.watched(1, &tokio::runtime::Handle::current());
    let began = Instant::now();
    let (mut cut, mut anew, mut anew_too) = (false, false, false);
    let taken = loop {
        let answer = monitor.client.holding(HoldingRequest::default()).await;
        let Some(holding_answer::Holding::Busy(busy)) = answer.unwrap().into_inner().holding else {
            panic!("the monitor has no machine");
        };
        let taken = busy.kept.expect("it is protected").taken;
        if taken > 1000 && !std::mem::replace(&mut anew, true) {
            trial.guest_starts_again(&monitor).await;
        }
        if taken > 1500 && !std::mem::replace(&mut cut, true) {
            drop(std::mem::replace(
                &mut trial.keepers[1],
                Program(Command::new("true").spawn().unwrap()),
            ));
            trial.keepers[1] = trial.start_keeper(1);
            trial.keeper_is_up(1);
        }
        if taken > 2000 && !std::mem::replace(&mut anew_too, true) {
            trial.guest_starts_again(&monitor).await;
        }
        if taken > 3000 {
            break taken;
        }
        assert!(began.elapsed() < 10 * WITHIN, "only {taken} saves");
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    while !watched.now().ready {
        assert!(began.elapsed() < 12 * WITHIN, "it is not ready again");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    monitor.program.dies();
    let claimed = trial.keeper(1).claim(NAME, None, WITHIN).unwrap();
    let memory = File::open(claimed.dir.join("memory")).unwrap();
    let same = watched.stop_at(claimed.at).compare(&memory);
    println!(
        "virtax-try: {taken} saves in {:?}, then {same:?}",
        began.elapsed()
    );
    assert_eq!(same, Some((true, 0)), "exact, and pages that differ");
}

/// Told to go on before it is ready, at any moment: the machine goes on all the same, from the claim's file.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn told_to_go_on_too_early_it_takes_the_claims_file() {
    let mut trial = Try::new(1 << 30);
    trial.fill = 800;
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    let began = Instant::now();
    while !trial.heard.filled.load(Ordering::SeqCst) {
        assert!(began.elapsed() < 6 * WITHIN, "{}", trial.logs());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    trial.protect(&mut monitor, 0).await;
    for round in 0..20 {
        let on = (round + 1) % 3;
        let claim = |trial: &Try, monitor: &mut Monitor| {
            monitor.program.dies();
            trial.keeper(on).claim(NAME, None, WITHIN).unwrap()
        };
        // Every fourth time the claim comes first. No save follows on it, and without one nothing is built.
        let first = (round % 4 == 0).then(|| claim(&trial, &mut monitor));
        let mut standby = trial.stand_by(on).await;
        tokio::time::sleep(Duration::from_millis(round as u64 * 10)).await;
        let claimed = first.unwrap_or_else(|| claim(&trial, &mut monitor));
        trial.listen(&mut standby).await;
        let kept = trial.kept(&claimed, on);
        let went_on = standby.client.go_on(GoOnRequest { kept: Some(kept) }).await;
        went_on.unwrap_or_else(|error| panic!("round {round}: {error}\n{}", trial.logs()));
        trial.goes_on(&format!("takeover {round}")).await;
        monitor = standby;
    }
    let log = std::fs::read_to_string(trial.dir.path().join("vmm.log")).unwrap();
    let count = |step: &str, how: &str| {
        let lines = log.lines().filter(|line| line.contains(step));
        lines.filter(|line| line.contains(how)).count()
    };
    let (exact, read) = (
        count("stood by for goes on here", "exact=true"),
        count("stood by for goes on here", "exact=false"),
    );
    println!(
        "virtax-try: 20 times too early: {exact} were exact all the same, {read} read the claim's file, {} were not built yet",
        20 - exact - read
    );
    assert!(exact + read < 20, "it was built each time");
}

/// Its keeper is asked for the machine as it was at moments of the last seconds that nobody noted. An ordinary machine is
/// started from each: it goes on in the middle of what it did then, and says next what it said next then.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn machines_start_from_moments_of_its_past_and_say_what_it_said_then() {
    use virtax_vmm::fitting;
    use virtax_vmm::vm::{Backing, Beginning, Setup, Vm};
    const MOMENTS: u64 = 12;
    let now = || std::time::UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64;
    let mut trial = Try::new(128 << 20);
    // On servers each has a disk and processors of its own for it. Here three would be in each other's way.
    trial.one_past = true;
    trial.keepers.clear();
    trial.keepers = (0..3).map(|number| trial.start_keeper(number)).collect();
    (0..3).for_each(|number| trial.keeper_is_up(number));
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    // As fast as it goes this guest is saved with half a gigabyte a second, which no copy that lags behind keeps up with while
    // one moment after the other is made of it.
    let pace = Pace {
        least_us: 20_000,
        most_us: 20_000,
        still: 1000,
    };
    trial.protect_at(&mut monitor, 0, Some(pace)).await;
    let connection = Connection::open();
    let began = Instant::now();
    let past_since = |trial: &Try| trial.keeper(0).state().unwrap()[0].past_since;
    let said =
        |trial: &Try| std::fs::read_to_string(trial.dir.path().join("server-0/log")).unwrap();
    while past_since(&trial).is_none() {
        assert!(
            began.elapsed() < WITHIN,
            "no past is kept: {}",
            said(&trial)
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Which number was heard last at each moment.
    let mut beats = Vec::new();
    let note = |trial: &Try, beats: &mut Vec<(u64, u64)>| {
        beats.push((now(), trial.heard.beat.load(Ordering::SeqCst)));
    };
    let mut moments = Vec::new();
    let (mut took, mut chance) = (Vec::new(), 0x9e37_79b9_7f4a_7c15u64);
    let volume = std::fs::read(trial.dir.path().join("volume")).unwrap();
    for number in 0..MOMENTS {
        let until = Instant::now() + Duration::from_millis(if number == 0 { 3000 } else { 300 });
        while Instant::now() < until {
            note(&trial, &mut beats);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        chance = chance.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(11);
        // Not the oldest of it, which goes as others come.
        let from = past_since(&trial);
        let from = from.unwrap_or_else(|| panic!("there is none any more: {}", said(&trial)));
        let half = (now() - from) / 2;
        let asked = from + half + (chance >> 16) % half;
        let (keeper, log) = (trial.keeper(0), trial.dir.path().join("server-0/log"));
        let making = tokio::task::spawn_blocking(move || {
            let began = Instant::now();
            let made = keeper.moment(NAME, Some(asked), WITHIN);
            let (at, was, dir, held) = made.unwrap_or_else(|error| {
                panic!("{error:#}\n{}", std::fs::read_to_string(&log).unwrap())
            });
            let took = began.elapsed();
            let read = |name: &str| std::fs::read(dir.join(name)).unwrap();
            let files = ["state", "memory", "disk-0", "disk-0.map"].map(read);
            drop(held);
            (at, was, files, took)
        });
        while !making.is_finished() {
            note(&trial, &mut beats);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let (at, was, files, made) = making.await.unwrap();
        assert!(
            was <= asked && asked - was < 1_000_000_000,
            "{was} for {asked}"
        );
        took.push(made);
        moments.push((at, was, files));
    }
    trial.goes_on("its past was asked for").await;
    let (_, longest) = connection.close();
    monitor.program.dies();
    drop(monitor);
    took.sort_unstable();
    println!(
        "virtax-try: {MOMENTS} moments, half of them made in {:?}; its caller waited {longest:.0?} at most",
        took[took.len() / 2]
    );

    let machine: virtax_machine::Machine = trial.machine().try_into().unwrap();
    for (at, was, [state, memory, disk, map]) in moments {
        let point = virtax_vmm::vm::kept::past::ordinary(&state).unwrap();
        let home = tempfile::tempdir_in(trial.dir.path()).unwrap();
        let blocks = Served::serve(home.path(), &tokio::runtime::Handle::current());
        let write = |name: &str, data: &[u8]| {
            let mut options = File::options();
            let file = options.read(true).write(true).create(true).truncate(false);
            let mut file = file.open(home.path().join(name)).unwrap();
            file.write_all(data).unwrap();
            file
        };
        let mut volume = volume.clone();
        for sector in 0..volume.len() / 512 {
            if map[sector / 8] >> (sector % 8) & 1 != 0 {
                let at = sector * 512..(sector + 1) * 512;
                volume[at.clone()].copy_from_slice(&disk[at]);
            }
        }
        write("volume", &volume);
        let mut memory = memory;
        for (at, bytes) in point.memory {
            memory[at as usize..][..2].copy_from_slice(&bytes);
        }
        let memory = write("memory", &memory);
        let tap = fitting::Tap {
            tap: String::from(TAPS[0]).into(),
            largest: fitting::Largest::USUAL,
        };
        let fittings = fitting::Fittings {
            interrupt_controller: fitting::InterruptController::GicV3,
            seen: None,
            boot: fitting::Boot::Kernel {
                kernel: kernel().into(),
                command_line: String::new(),
                initramfs: None,
            },
            taps: [("eth0".into(), tap)].into_iter().collect(),
            memory: None,
            files: Default::default(),
            state: None,
            assets: None,
            kept: None,
        };
        let heard = Arc::new(Heard::default());
        let (out, written) = virtax_vmm::vm::serial::output();
        heard.clone().console(written);
        let (endings, _ended) = mpsc::unbounded_channel();
        let storage = virtax_vmm::storage::Storage::new(&blocks, tokio::runtime::Handle::current());
        let state = virtax_vmm::saved::decode(&point.state).unwrap();
        let vm = tokio::task::block_in_place(|| {
            let setup = Setup {
                machine: &machine,
                fittings: &fittings,
                memory: &Backing::File(Arc::new(memory)),
                storage: &storage,
                assets: None,
                out,
                endings,
            };
            Vm::start(setup, Beginning::Carry(&state))
        });
        let vm = vm.unwrap_or_else(|error| panic!("save {at:?}: {error:#}"));
        let (mut first, began) = (0, Instant::now());
        // It goes on with everything, and finds nothing wrong.
        while heard.beat.load(Ordering::SeqCst) < first + 40 || first == 0 {
            if first == 0 {
                first = heard.beat.load(Ordering::SeqCst);
            }
            let wrong = heard.wrong.lock().unwrap().clone();
            assert!(
                wrong.is_none() && began.elapsed() < WITHIN,
                "save {at:?}: {wrong:?}, {first}"
            );
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
        // What was heard by then it had said. What it had said and was not heard yet is what was held back for a save or two.
        let said = beats
            .iter()
            .take_while(|(at, _)| *at <= was)
            .last()
            .unwrap()
            .1;
        assert!(
            (said + 1..said + 12).contains(&first),
            "save {at:?}: {said} was heard by then, and it goes on with {first}"
        );
        vm.going();
    }
}

/// A keeper is gone for good, and another one gets its place while the guest works and a caller asks it all the time. Then the
/// first server is lost too: the machine goes on beside each of the two that are left, which only have it since.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others"]
async fn a_keeper_that_is_gone_is_exchanged_while_the_machine_runs() {
    let mut trial = Try::new(2048 << 20);
    trial.fill = 1200;
    let mut monitor = trial.up(None).await;
    trial.goes_on("its boot").await;
    let began = Instant::now();
    while !trial.heard.filled.load(Ordering::SeqCst) {
        assert!(began.elapsed() < 6 * WITHIN, "{}", trial.logs());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    trial.protect(&mut monitor, 0).await;
    let connection = Connection::open();
    connection.goes_on("it was protected").await;
    trial.keepers[2].dies();
    let another = trial.another();
    let waited = || Duration::from_micros(connection.waited.swap(0, Ordering::SeqCst));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (_, asked) = (waited(), connection.asked.load(Ordering::SeqCst));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (before, two) = (waited(), trial.kept_now(&mut monitor).await);
    let answered = (connection.asked.load(Ordering::SeqCst) - asked) / 2;

    let asked = connection.asked.load(Ordering::SeqCst);
    let began = Instant::now();
    let replace = ReplaceRequest {
        leaving: trial.named[2].name.clone(),
        coming: Some(Keeper {
            name: trial.named[another].name.clone(),
            at: trial.named[another].at.clone(),
        }),
        give_up: false,
    };
    monitor.client.replace(replace.clone()).await.unwrap();
    let names = |of: &[usize]| -> Vec<String> {
        of.iter().map(|at| trial.named[*at].name.clone()).collect()
    };
    let now = loop {
        let now = trial.kept_now(&mut monitor).await;
        if now.keepers == names(&[0, 1, another]) {
            break now;
        }
        assert_eq!(now.keepers, names(&[0, 1, 2]), "nobody else, until then");
        assert!(began.elapsed() < 6 * WITHIN, "{now:?}\n{}", trial.logs());
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let took = began.elapsed();
    let during = waited();
    let rate = (connection.asked.load(Ordering::SeqCst) - asked) as f64 / took.as_secs_f64();
    println!(
        "virtax-try: exchanged in {took:.1?}; {answered} answers a second before, the longest wait {before:.1?}, still {}/{} us; {rate:.0} a second meanwhile, the longest wait {during:.1?}, still {}/{} us",
        two.still_p50_us, two.still_p99_us, now.still_p50_us, now.still_p99_us
    );
    // Asked again it says so, and it is too late to give it up.
    monitor.client.replace(replace.clone()).await.unwrap();
    let late = ReplaceRequest {
        give_up: true,
        ..replace
    };
    monitor.client.replace(late).await.unwrap_err();

    trial.keepers[0].dies();
    for on in [1, another, 1] {
        monitor.program.dies();
        let claimed = trial.keeper(on).claim(NAME, None, WITHIN).unwrap();
        let kept = trial.kept(&claimed, on);
        assert_eq!(claimed.keepers.keepers[2].name, trial.named[another].name);
        monitor = trial.up(Some(kept)).await;
        trial.goes_on("two servers were lost").await;
        connection.goes_on("two servers were lost").await;
    }
    let (answered, longest) = connection.close();
    println!("virtax-try: {answered} questions answered in all, the longest wait {longest:.0?}");
    drop(monitor.program);
}

/// One order to init or to the monitor, whose answers are read until they end.
async fn asks<A: prost::Message + Default>(
    monitor: &Monitor,
    method: &str,
    asked: impl prost::Message,
) -> Result<Vec<A>, tonic::Status> {
    // As workers pass a call on.
    let said = [
        CallRequest {
            method: method.to_owned(),
            said: None,
        },
        CallRequest {
            method: String::new(),
            said: Some(Characters {
                bytes: asked.encode_to_vec(),
            }),
        },
    ];
    let mut client = monitor.client.clone();
    let mut answers = client.call(tokio_stream::iter(said)).await?.into_inner();
    let mut all = Vec::new();
    while let Some(answer) = answers.message().await? {
        all.push(A::decode(answer.bytes.as_slice()).unwrap());
    }
    Ok(all)
}

/// Has the machine attempt a command of its shell.
async fn attempts(
    monitor: &Monitor,
    command: &str,
    name: &str,
    within: u64,
) -> Result<machine::Attempted, tonic::Status> {
    let asked = machine::Attempt {
        command: ["sh", "-c", command].map(str::to_owned).to_vec(),
        name: name.to_owned(),
        within,
        ..Default::default()
    };
    let mut answers = asks(monitor, virtax_vmm::attempt::METHOD, asked).await?;
    Ok(answers.pop().expect("a word on it"))
}

/// What a command of its shell writes, run as any other.
async fn runs(monitor: &Monitor, command: &str) -> Result<String, tonic::Status> {
    use virtax_init_proto::init::{ExecRequest, Written, written};
    let asked = ExecRequest {
        command: ["sh", "-c", command].map(str::to_owned).to_vec(),
        ..Default::default()
    };
    let mut wrote = String::new();
    for answer in asks::<Written>(monitor, "/virtax.init.Init/Exec", asked).await? {
        if let Some(written::Written::Output(bytes)) = answer.written {
            wrote.push_str(&String::from_utf8_lossy(&bytes));
        }
    }
    Ok(wrote.trim().to_owned())
}

/// Whether init knows a command by this name: it does if the attempt it was counts, and never otherwise.
async fn knows(monitor: &Monitor, name: &str) -> bool {
    use virtax_init_proto::init::{JoinRequest, Written};
    let asked = JoinRequest {
        exec: name.to_owned(),
        ..Default::default()
    };
    match asks::<Written>(monitor, "/virtax.init.Init/Join", asked).await {
        Ok(_) => true,
        Err(status) if status.code() == tonic::Code::NotFound => false,
        Err(status) => panic!("{status}"),
    }
}

impl Try {
    /// A machine with our init in it that is protected.
    async fn that_attempts(memory: u64) -> (Self, Monitor, Connection) {
        let mut trial = Self::new(memory);
        trial.archive = parts::guest_with_init(trial.dir.path());
        let mut monitor = trial.up(None).await;
        trial.goes_on("its boot").await;
        let connection = Connection::open();
        connection.goes_on("its boot").await;
        trial.protect(&mut monitor, 0).await;
        trial.goes_on("it was protected").await;
        trial.keep_up(&mut monitor, &[0, 1, 2]).await;
        (trial, monitor, connection)
    }

    /// Its monitor ended by itself: another one goes on, as its worker has it.
    async fn goes_back(&mut self, monitor: Monitor, on: usize, after: &str) -> Monitor {
        let mut monitor = monitor;
        let began = Instant::now();
        while monitor.program.0.try_wait().unwrap().is_none() {
            let late = began.elapsed() > Duration::from_secs(3);
            assert!(!late, "after {after} its monitor still lives");
            tokio::time::sleep(Duration::from_micros(500)).await;
        }
        let claimed = self.keeper(on).claim(NAME, None, WITHIN).unwrap();
        let kept = self.kept(&claimed, on);
        self.up(Some(kept)).await
    }
}

/// Whatever an attempt that fails did to the machine never was: not for the machine, not for whoever has a connection to it,
/// and nobody outside heard of it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the others, and virtax-init built (VIRTAX_TRY_INIT) and a static busybox"]
async fn an_attempt_that_fails_never_was() {
    let rounds = std::env::var("VIRTAX_TRY_ROUNDS").map_or(100, |rounds| rounds.parse().unwrap());
    let (mut trial, mut monitor, connection) = Try::that_attempts(256 << 20).await;
    let outside = std::net::TcpListener::bind("10.98.0.1:7100").unwrap();
    outside.set_nonblocking(true).unwrap();
    runs(&monitor, "echo before > /n").await.unwrap();
    let wrecks = [
        ("rm -rf /bin/[a-r]* /assets /n; exit 1", "ended with 1"),
        ("echo x > /n; kill -9 -1; exit 1", ""),
        (
            "echo x > /n; dd if=/dev/urandom of=/dev/vda bs=64k; sync; exit 2",
            "ended with 2",
        ),
        ("echo x > /n; reboot -f; sleep 9", ""),
        ("echo x > /n; echo c > /proc/sysrq-trigger; sleep 9", ""),
        ("echo x > /n; poweroff -f; sleep 9", ""),
        ("echo x > /n; sleep 60", "not over within 1 s"),
        (
            "echo x > /n; echo nobody-may-hear-this > /dev/console; (echo 7 | nc -w 1 10.98.0.1 7100 &); sleep 0.2; exit 3",
            "ended with 3",
        ),
        (
            "echo x > /n; for i in $(seq 40); do echo $i | nc -w 1 10.98.0.1 7100 & done; dd if=/dev/zero of=/full bs=1M; exit 4",
            "",
        ),
        ("no-such-command", "ended with 127"),
    ];
    let mut took = Vec::new();
    for round in 0..rounds {
        let (command, why) = wrecks[round % wrecks.len()];
        let name = format!("wreck-{round}");
        let began = Instant::now();
        // On a busy server the others take their time.
        let within = if why.starts_with("not over") { 1 } else { 20 };
        let said = attempts(&monitor, command, &name, within).await;
        // A machine whose attempt ended it may be gone before the word on it.
        if let Ok(said) = &said {
            let failed = machine::attempted::Outcome::Failed;
            assert_eq!(said.outcome(), failed, "{command}: {said:?}");
            assert!(said.why.contains(why), "{command}: {said:?}");
        } else {
            assert!(why.is_empty(), "{command}: {said:?}\n{}", trial.logs());
        }
        let ended = Instant::now();
        monitor = trial.goes_back(monitor, (round + 1) % 3, command).await;
        trial.goes_on(command).await;
        connection.goes_on(command).await;
        took.push((ended - began, ended.elapsed()));
        assert_eq!(runs(&monitor, "cat /n").await.unwrap(), "before");
        assert!(!knows(&monitor, &name).await, "init knows of {command}");
        assert!(outside.accept().is_err(), "somebody heard of {command}");
        // What it asked for goes on from the save before, too: nothing of it comes later.
        trial.keep_up(&mut monitor, &[0, 1, 2]).await;
    }
    took.sort_by_key(|took| took.1);
    println!(
        "virtax-try: {rounds} attempts failed, and none of them ever was; the machine was back {:.0?} after the word on it (half of the times), {:.0?} at most",
        took[took.len() / 2].1,
        took[took.len() - 1].1
    );
    let (answered, longest) = connection.close();
    println!(
        "virtax-try: one connection was open through all of it: {answered} questions answered, the longest wait {longest:.0?}"
    );
    drop(monitor.program);
}

/// What an attempt that works did is there, and never lost from the word on that it worked: its monitor is killed right then.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the one before"]
async fn an_attempt_that_works_is_there_from_the_word_on() {
    let rounds = std::env::var("VIRTAX_TRY_ROUNDS").map_or(50, |rounds| rounds.parse().unwrap());
    let (mut trial, mut monitor, connection) = Try::that_attempts(256 << 20).await;
    let outside = std::net::TcpListener::bind("10.98.0.1:7100").unwrap();
    outside.set_nonblocking(true).unwrap();
    let mut words = Vec::new();
    for round in 0..rounds {
        // It asks outside, and nobody hears that before it is over.
        let command = format!(
            "echo {round} > /n; dd if=/n of=/dev/vda bs=512 seek=8192 conv=sync; (echo {round} | nc -w 5 10.98.0.1 7100 &) ; sleep 0.{}; cat /n",
            round % 3
        );
        let name = format!("works-{round}");
        let began = Instant::now();
        let said = {
            let asked = attempts(&monitor, &command, &name, 20);
            tokio::pin!(asked);
            if round % 3 == 2 {
                let early = tokio::time::timeout(Duration::from_millis(150), &mut asked).await;
                assert!(early.is_err(), "the word came too early: {early:?}");
                assert!(outside.accept().is_err(), "somebody heard of it early");
            }
            asked.await
        };
        let said = said.unwrap_or_else(|error| panic!("{error}\n{}", trial.logs()));
        words.push(began.elapsed());
        let counts = machine::attempted::Outcome::Counts;
        assert_eq!(said.outcome(), counts, "{said:?}\n{}", trial.logs());
        assert_eq!(
            String::from_utf8_lossy(&said.output).trim(),
            round.to_string()
        );
        if round % 2 == 0 {
            monitor.program.dies();
            monitor = trial.goes_back(monitor, (round + 1) % 3, "a kill").await;
        }
        trial.goes_on("an attempt that worked").await;
        connection.goes_on("an attempt that worked").await;
        let began = Instant::now();
        while outside.accept().is_err() {
            assert!(began.elapsed() < WITHIN, "what it said is never heard");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let there = "cat /n; dd if=/dev/vda bs=512 skip=8192 count=1 | head -n 1";
        let there = runs(&monitor, there).await.unwrap();
        assert_eq!(there, format!("{round}\n{round}"));
        assert!(knows(&monitor, &name).await);
        trial.keep_up(&mut monitor, &[0, 1, 2]).await;
    }
    words.sort();
    println!(
        "virtax-try: {rounds} attempts worked, half of them with the monitor killed right after the word on it: all they did is there; the word came after {:.0?} (half of the times)",
        words[words.len() / 2]
    );
    let (answered, longest) = connection.close();
    println!(
        "virtax-try: one connection was open through all of it: {answered} questions answered, the longest wait {longest:.0?}"
    );
    drop(monitor.program);
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Cut {
    /// Its monitor is killed.
    Monitor,
    /// Its server is gone: the monitor and the keeper beside it.
    Server,
    /// Another keeper is gone.
    Keeper,
    /// Whoever asked for the attempt goes away, as a worker does that dies.
    Caller,
    /// Another server claims the machine.
    Claimed,
}

/// Cut off at any moment, also as its one save is on its way, an attempt is there with all it did or with nothing, and what
/// whoever asked for it was told is true.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the one before"]
async fn wherever_it_is_cut_off_an_attempt_is_there_whole_or_never_was() {
    use machine::attempted::Outcome;
    let rounds = std::env::var("VIRTAX_TRY_ROUNDS").map_or(100, |rounds| rounds.parse().unwrap());
    let (mut trial, mut monitor, connection) = Try::that_attempts(256 << 20).await;
    let whole = "for i in 1 2 3 4 5 6 7 8; do cat /part$i; done | sort -u; dd if=/dev/vda bs=512 skip=8192 count=1 | head -n 1";
    let does = |round: u64| {
        format!(
            "for i in 1 2 3 4; do echo {round} > /part$i; done; sleep 0.05; echo {round} > /line; dd if=/line of=/dev/vda bs=512 seek=8192 conv=sync; dd if=/dev/urandom of=/some bs=1M count=8; sleep 0.05; for i in 5 6 7 8; do echo {round} > /part$i; done"
        )
    };
    let mut takes = Duration::ZERO;
    for _ in 0..5 {
        let began = Instant::now();
        let said = attempts(&monitor, &does(0), "first", 20).await.unwrap();
        assert_eq!(said.outcome(), Outcome::Counts, "{said:?}");
        takes = began.elapsed();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (mut on, mut there) = (0, 0);
    let mut seen = std::collections::BTreeMap::<String, u32>::new();
    for round in 1..=rounds {
        let cuts = [
            Cut::Monitor,
            Cut::Server,
            Cut::Keeper,
            Cut::Caller,
            Cut::Claimed,
        ];
        let cut = cuts[round as usize % cuts.len()];
        // Somewhere in it, about when it ends, or the moment the word on it is there.
        let at = match round / 5 % 3 {
            0 => takes.mul_f64((round * 37 % 100) as f64 / 100.0),
            1 => takes.mul_f64(0.85 + (round * 37 % 60) as f64 / 200.0),
            _ => WITHIN,
        };
        let (name, after) = (
            format!("cut-{round}"),
            format!("round {round}, {cut:?} after {at:?}"),
        );
        let before = runs(&monitor, whole).await.unwrap();
        let (command, to) = (does(round), (on + 1) % 3);
        let said = {
            let asked = attempts(&monitor, &command, &name, 20);
            tokio::pin!(asked);
            let began = Instant::now();
            let early = tokio::time::timeout(at, &mut asked).await.ok();
            if early.is_some() {
                takes = began.elapsed();
            }
            // SAFETY: a plain system call, on programs of this test that nobody has waited for.
            let kill = |program: &Program| unsafe {
                libc::kill(program.0.id() as i32, libc::SIGKILL);
            };
            match cut {
                Cut::Monitor => kill(&monitor.program),
                Cut::Server => {
                    kill(&monitor.program);
                    kill(&trial.keepers[on]);
                }
                Cut::Keeper => kill(&trial.keepers[to]),
                Cut::Caller => {}
                Cut::Claimed => {
                    let keeper = trial.keeper(to);
                    tokio::task::block_in_place(|| keeper.claim(NAME, None, WITHIN)).unwrap();
                }
            }
            match early {
                Some(said) => Some(said),
                None if cut == Cut::Caller => None,
                None => Some(asked.await),
            }
        };
        // Whether its monitor lives on: one that ends takes a while to be gone.
        let since = Instant::now();
        while monitor.program.0.try_wait().unwrap().is_none() && since.elapsed() < WITHIN / 20 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        if monitor.program.0.try_wait().unwrap().is_some() {
            monitor = trial.goes_back(monitor, to, &after).await;
            let was = std::mem::replace(&mut on, to);
            if cut == Cut::Server {
                trial.keepers[was] = trial.start_keeper(was);
                trial.keeper_is_up(was);
            }
        }
        if cut == Cut::Keeper {
            trial.keepers[to] = trial.start_keeper(to);
            trial.keeper_is_up(to);
        }
        trial.goes_on(&after).await;
        connection.goes_on(&after).await;
        let now = runs(&monitor, whole).await.unwrap();
        let counts = knows(&monitor, &name).await;
        let new = format!("{round}\n{round}");
        assert_eq!(now, if counts { new } else { before }, "{after}: {said:?}");
        let word = match said {
            None => "nobody to tell".to_owned(),
            Some(Err(_)) => "no word".to_owned(),
            Some(Ok(said)) => {
                let is_true = match said.outcome() {
                    Outcome::Unknown => true,
                    Outcome::Counts => counts,
                    Outcome::Failed => !counts,
                };
                assert!(is_true, "{after}: told {said:?}, and it is not so");
                format!("told {:?}", said.outcome())
            }
        };
        there += u64::from(counts);
        let is = if counts {
            "it is there"
        } else {
            "it never was"
        };
        *seen.entry(format!("{cut:?}, {word}: {is}")).or_default() += 1;
        trial.keep_up(&mut monitor, &[0, 1, 2]).await;
    }
    for (what, times) in &seen {
        println!("virtax-try:   {times} times {what}");
    }
    println!(
        "virtax-try: {rounds} attempts were cut off: {there} are there whole, the others never were, and every word on them was true"
    );
    assert!(there > 0 && there < rounds, "each is to be seen");
    connection.close();
    drop(monitor.program);
}

/// While an attempt is under way nobody gets another save of the machine, other keepers for it, or an end of its protection,
/// and the attempt is none the worse for it. Stopped, the machine is the one before it.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the one before"]
async fn nobody_gets_a_save_while_an_attempt_is_under_way() {
    use machine::attempted::Outcome;
    let (mut trial, mut monitor, connection) = Try::that_attempts(256 << 20).await;
    let another = trial.another();
    runs(&monitor, "echo before > /n").await.unwrap();
    let mut client = monitor.client.clone();
    let coming = &trial.named[another];
    let replace = ReplaceRequest {
        leaving: trial.named[2].name.clone(),
        coming: Some(Keeper {
            name: coming.name.clone(),
            at: coming.at.clone(),
        }),
        give_up: false,
    };
    {
        let asked = attempts(&monitor, "echo one > /n; sleep 2", "asked", 20);
        tokio::pin!(asked);
        let early = tokio::time::timeout(Duration::from_millis(400), &mut asked).await;
        assert!(early.is_err(), "{early:?}");
        let taken = trial.kept_by(&mut client).await.taken;
        let second = attempts(&monitor, "true", "second", 20).await.map(drop);
        for refused in [
            second,
            client.replace(replace).await.map(drop),
            client.hand_over(HandOverRequest {}).await.map(drop),
            client.unprotect(UnprotectRequest {}).await.map(drop),
        ] {
            let refused = refused.expect_err("an attempt is under way");
            assert!(refused.message().contains("attempt"), "{refused}");
        }
        // Another command gets to run, and nobody hears what it says.
        let other = runs(&monitor, "cat /n; echo seen > /other");
        tokio::pin!(other);
        let early = tokio::time::timeout(Duration::from_millis(400), &mut other).await;
        assert!(early.is_err(), "an attempt was heard of early: {early:?}");
        let now = trial.kept_by(&mut client).await;
        assert_eq!(
            (now.taken, now.confirmed),
            (taken, taken),
            "a save was taken"
        );
        let said = asked.await.unwrap();
        assert_eq!(said.outcome(), Outcome::Counts, "{said:?}");
        assert_eq!(other.await.unwrap(), "one");
        assert_eq!(runs(&monitor, "cat /other").await.unwrap(), "seen");
    }
    trial.goes_on("others asked for saves").await;
    connection.goes_on("others asked for saves").await;
    assert_eq!(runs(&monitor, "cat /n").await.unwrap(), "one");
    // A keeper that lost everything gets no copy of what is only attempted: it waits.
    {
        let asked = attempts(&monitor, "echo two > /n; sleep 1; false", "lost", 20);
        tokio::pin!(asked);
        let early = tokio::time::timeout(Duration::from_millis(200), &mut asked).await;
        assert!(early.is_err(), "{early:?}");
        trial.keepers[2] = Program(Command::new("true").spawn().unwrap());
        let home = trial.dir.path().join(&trial.named[2].name);
        std::fs::remove_dir_all(home.join("data")).unwrap();
        trial.keepers[2] = trial.start_keeper(2);
        trial.keeper_is_up(2);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let now = trial.kept_by(&mut client).await;
        assert_eq!(
            now.copying,
            [trial.named[2].name.clone()],
            "it waits for one"
        );
        // A copy that has only begun is in its files already.
        let took = Command::new("du").arg("-sk").arg(&home).output().unwrap();
        let took = String::from_utf8(took.stdout).unwrap();
        let took: u64 = took.split_whitespace().next().unwrap().parse().unwrap();
        println!("virtax-try: the keeper that lost everything has {took} kB");
        assert!(took < 1024, "it gets a copy of what is only attempted");
        let said = asked.await.unwrap();
        assert_eq!(said.outcome(), Outcome::Failed, "{said:?}");
    }
    monitor = trial.goes_back(monitor, 0, "it failed").await;
    trial.goes_on("a keeper lost everything").await;
    trial.keep_up(&mut monitor, &[0, 1, 2]).await;
    assert_eq!(runs(&monitor, "cat /n").await.unwrap(), "one");
    // Stopped, or powered off by itself, it ends with nothing of the attempt.
    let mut client = monitor.client.clone();
    let stopped = {
        let asked = attempts(&monitor, "echo three > /n; sleep 9", "stopped", 20);
        tokio::pin!(asked);
        let early = tokio::time::timeout(Duration::from_millis(300), &mut asked).await;
        assert!(early.is_err(), "{early:?}");
        let stops = client.stop(StopRequest { grace: None });
        tokio::join!(asked, stops)
    };
    if let Ok(said) = &stopped.0 {
        assert_eq!(said.outcome(), Outcome::Failed, "{said:?}");
        assert!(said.why.contains("stopped"), "{said:?}");
    }
    assert!(stopped.1.is_err(), "its monitor says that it ended well");
    monitor = trial.goes_back(monitor, 1, "a stop").await;
    trial.goes_on("a stop").await;
    connection.goes_on("a stop").await;
    assert_eq!(runs(&monitor, "cat /n").await.unwrap(), "one");
    connection.close();
    drop(monitor.program);
}

/// What one save cannot have fails, and says why, instead of being cut in two or waiting for ever. What it can have counts,
/// however large.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "as the one before, and needs 16 GB of memory"]
async fn an_attempt_that_changes_too_much_fails_and_says_why() {
    use machine::attempted::Outcome;
    let (mut trial, mut monitor, connection) = Try::that_attempts(3 << 30).await;
    // Whoever asks a machine that says nothing for a minute asks again only after another one: see `callers`.
    connection.close();
    runs(&monitor, "echo before > /n").await.unwrap();
    let writes = "for by in $(seq 200 | tr '\\n' ' '); do dd if=/dev/zero of=/dev/vda bs=$((by * 4096)) seek=1 count=$((1500 / by)) oflag=direct || exit 9; done";
    for (round, (command, why)) in [
        (
            "dd if=/dev/urandom of=/big bs=1M count=1300",
            "more than one save",
        ),
        (writes, "more than one save"),
        ("dd if=/dev/urandom of=/big bs=1M count=100", ""),
        ("dd if=/dev/urandom of=/big bs=1M count=800", ""),
    ]
    .into_iter()
    .enumerate()
    {
        let command = format!("echo {round} > /n; {command}");
        let began = Instant::now();
        let said = attempts(&monitor, &command, &format!("large-{round}"), 120).await;
        let said = said.unwrap_or_else(|error| panic!("{error}\n{}", trial.logs()));
        println!(
            "virtax-try: {:?} after {:.1?}: {}; {}",
            said.outcome(),
            began.elapsed(),
            said.why,
            String::from_utf8_lossy(&said.errors)
                .lines()
                .last()
                .unwrap_or_default()
        );
        assert!(said.why.contains(why), "{said:?}");
        let there = if why.is_empty() {
            assert_eq!(said.outcome(), Outcome::Counts, "{said:?}");
            let now = trial.kept_by(&mut monitor.client).await;
            println!("virtax-try:   {now:?}");
            monitor.program.dies();
            round.to_string()
        } else {
            assert_eq!(said.outcome(), Outcome::Failed, "{said:?}");
            "before".to_owned()
        };
        monitor = trial.goes_back(monitor, (round + 1) % 3, &command).await;
        trial.goes_on(&command).await;
        assert_eq!(runs(&monitor, "cat /n").await.unwrap(), there);
        trial.keep_up(&mut monitor, &[0, 1, 2]).await;
    }
    drop(monitor.program);
}
