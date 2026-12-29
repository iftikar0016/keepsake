//! The whole way of a protected machine, with the real monitor and three real keepers on this server: it is protected while
//! it runs, its monitor is killed again and again and another one goes on, its guest starts again, it is protected no more,
//! and it ends. The machine is the one of tests/goes_on.rs, which checks itself all the time.

#![cfg(target_arch = "x86_64")]
#![allow(clippy::unwrap_used)]

#[path = "goes_on/parts.rs"]
mod parts;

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
use virtax_keeper::client::{Claimed, Client};
use virtax_keeper::wire;
use virtax_machine::proto as machine;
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
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap_or_else(|error| panic!("{} does not start: {error}", program.display()))
}

struct Program(Child);

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Monitor {
    program: Program,
    client: VmmClient<Channel>,
    typing: mpsc::Sender<ConsoleRequest>,
}

/// A tap as the worker sets one up, gone with the test.
struct Net;

const TAP: &str = "vxkept0";

fn ip(arguments: &str) -> bool {
    let done = Command::new("ip").args(arguments.split(' ')).output();
    done.expect("ip runs").status.success()
}

impl Net {
    fn new() -> Self {
        let _ = ip(&format!("link del {TAP}"));
        let made = ip(&format!(
            "tuntap add dev {TAP} mode tap multi_queue vnet_hdr"
        ));
        assert!(made, "a tap is made by root only");
        assert!(ip(&format!("addr add 10.98.0.1/24 dev {TAP}")));
        assert!(ip(&format!("link set {TAP} up")));
        Self
    }
}

impl Drop for Net {
    fn drop(&mut self) {
        let _ = ip(&format!("link del {TAP}"));
    }
}

/// One connection to the machine, held open through everything: each number sent is answered with the sum of all so far.
struct Connection {
    over: Arc<AtomicBool>,
    asked: Arc<AtomicU64>,
    speaking: std::thread::JoinHandle<Result<Duration, String>>,
}

impl Connection {
    fn open() -> Self {
        let (over, asked) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
        );
        let (ends, asks) = (over.clone(), asked.clone());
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
                asks.store(number, Ordering::SeqCst);
            }
            Ok(longest)
        });
        Self {
            over,
            asked,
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
}

impl Try {
    fn new(memory: u64) -> Self {
        let dir = tempfile::tempdir_in("/dev/shm").unwrap();
        let blocks = Served::serve(dir.path(), &tokio::runtime::Handle::current());
        let keeper = std::env::var_os("VIRTAX_TRY_KEEPER").map_or_else(
            || Path::new(env!("CARGO_BIN_EXE_virtax-vmm")).with_file_name("virtax-keeper"),
            PathBuf::from,
        );
        let mut named = Vec::new();
        let mut keepers = Vec::new();
        for number in 0..3 {
            let name = format!("server-{number}");
            let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let at = free.local_addr().unwrap().to_string();
            drop(free);
            let home = dir.path().join(&name);
            std::fs::create_dir(&home).unwrap();
            let arguments = [
                "serve",
                "--name",
                &name,
                "--listen",
                &at,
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
            keepers.push(Program(start(&keeper, &arguments, &home.join("log"))));
            named.push(wire::Keeper { name, at });
        }
        let trial = Self {
            archive: guest(dir.path()),
            blocks,
            keepers,
            named,
            heard: Arc::default(),
            monitors: 0,
            memory,
            dir,
            net: Net::new(),
        };
        let began = Instant::now();
        for number in 0..3 {
            while let Err(error) = trial.keeper(number).state() {
                let log = trial.dir.path().join(format!("server-{number}/log"));
                assert!(
                    began.elapsed() < WITHIN,
                    "a keeper does not start: {error:#}\n{}",
                    std::fs::read_to_string(log).unwrap()
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        trial
    }

    fn keeper(&self, number: usize) -> Client {
        Client::new(self.dir.path().join(format!("server-{number}/socket")))
    }

    fn kept(&self, claimed: &Claimed, on: usize) -> Kept {
        Kept {
            term: claimed.term,
            on: self.named[on].name.clone(),
            keepers: claimed
                .keepers
                .iter()
                .map(|keeper| Keeper {
                    name: keeper.name.clone(),
                    at: keeper.at.clone(),
                })
                .collect(),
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
        }
    }

    /// Starts a monitor and the machine in it.
    async fn up(&mut self, kept: Option<Kept>) -> Monitor {
        self.monitors += 1;
        let orders = self.dir.path().join(format!("vmm-{}.sock", self.monitors));
        let arguments = [
            "--orders".to_owned(),
            orders.display().to_string(),
            "--storage".to_owned(),
            self.blocks.display().to_string(),
        ];
        let program = start(
            Path::new(env!("CARGO_BIN_EXE_virtax-vmm")),
            &arguments,
            &self.dir.path().join("vmm.log"),
        );
        let program = Program(program);
        while !orders.exists() {
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
        let mut client = VmmClient::new(virtax_program::unix_channel(orders));
        let (typing, typed) = mpsc::channel(4);
        let mut written = client
            .console(ReceiverStream::new(typed))
            .await
            .unwrap()
            .into_inner();
        self.heard.cut_off();
        let heard = self.heard.clone();
        tokio::spawn(async move {
            while let Ok(Some(characters)) = written.message().await {
                heard.takes_in(&characters.bytes);
            }
        });
        let took = client
            .take(TakeRequest {
                machine: Some(machine::Machine {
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
                }),
                fittings: Some(Fittings {
                    boot: Some(fittings::Boot::Kernel(KernelBoot {
                        kernel: kernel(),
                        command_line: COMMAND_LINE.into(),
                        initramfs: Some(self.archive.display().to_string()),
                    })),
                    taps: vec![Tap {
                        net: "eth0".into(),
                        tap: TAP.into(),
                        largest: None,
                    }],
                    kept,
                    ..Default::default()
                }),
            })
            .await;
        took.unwrap_or_else(|error| panic!("{error}\n{}", self.logs()));
        client
            .start(StartRequest::default())
            .await
            .unwrap_or_else(|error| panic!("{error}\n{}", self.logs()));
        Monitor {
            program,
            client,
            typing,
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
        static BEGUN: AtomicU32 = AtomicU32::new(0);
        let begin = wire::Begin {
            token: format!("token-{}", BEGUN.fetch_add(1, Ordering::SeqCst)),
            keepers: self.named.clone(),
        };
        let claimed = self.keeper(on).claim(NAME, Some(begin), WITHIN).unwrap();
        monitor
            .client
            .protect(ProtectRequest {
                kept: Some(self.kept(&claimed, on)),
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
    println!(
        "virtax-try: one connection through all of it, questions answered and the longest wait: {:?}",
        connection.close()
    );
    drop(monitor.program);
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
    println!("virtax-try: protected in {:?}: {now:?}", began.elapsed());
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
        "virtax-try: 30 kills; from the kill to the claim's answer and until the machine runs again: half {:?}, most {:?}",
        gaps[15], gaps[29]
    );
    println!(
        "virtax-try: one connection through all of it, questions answered and the longest wait: {:?}",
        connection.close()
    );

    // Its guest starts again: it stays protected, and what goes on after that is the new run.
    monitor
        .typing
        .send(ConsoleRequest {
            typed: Some(Characters { bytes: b"r".into() }),
        })
        .await
        .unwrap();
    trial.heard.starts_again();
    let began = Instant::now();
    while trial.heard.starting.load(Ordering::SeqCst) {
        let late = began.elapsed() > WITHIN;
        assert!(!late, "its guest does not start again\n{}", trial.logs());
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    println!(
        "virtax-try: its guest is up again after {:?}",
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
    println!("virtax-try: protected no more in {:?}", began.elapsed());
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
    drop((trial.keepers, trial.net));
}
