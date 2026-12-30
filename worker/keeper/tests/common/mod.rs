//! A keeper as a program of its own, and a machine that is not one: some memory and a disk that change at random.
#![allow(dead_code, clippy::unwrap_used)]

use std::io::{Read, Write as _};
use std::net::TcpStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use virtax_keeper::client::Client;
use virtax_keeper::proof::Key;
use virtax_keeper::wire::*;

pub struct Dice(pub u64);

impl Dice {
    pub fn roll(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16
    }
    pub fn below(&mut self, most: usize) -> usize {
        self.roll() as usize % most
    }
}

/// A test's directory. If the test fails, the last words of its keepers are said too.
pub struct Root(tempfile::TempDir);

impl Root {
    pub fn on(disk: impl AsRef<Path>) -> Self {
        Self(tempfile::tempdir_in(disk).unwrap())
    }

    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

impl Default for Root {
    fn default() -> Self {
        Self::on(env!("CARGO_TARGET_TMPDIR"))
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        for name in ["a", "b", "c", "d"] {
            let log = std::fs::read_to_string(self.path().join(name).join("log"));
            let log = log.unwrap_or_default();
            let lines: Vec<_> = log.lines().collect();
            let last = lines[lines.len().saturating_sub(25)..].join("\n");
            println!("--- {name}\n{last}");
        }
    }
}

/// Whoever tries a port or starts a program: one at a time. A program that is just started has all that this one has open for a
/// moment, until it is itself, and so would keep a port that was only tried from the keeper it is for.
static OPENS: Mutex<()> = Mutex::new(());

/// A port that is this test's until its process ends, also while its keeper is down: others test on the same computer, and
/// a keeper of theirs would take part here. Not one that a connection may get as its own.
pub fn free_port() -> u16 {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let _one = OPENS.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        let next = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = 12_000 + ((std::process::id() * 61 + next) % 20_000) as u16;
        let file = std::env::temp_dir().join(format!("virtax-test-port-{port}"));
        let Ok(file) = std::fs::File::create(file) else {
            continue;
        };
        if file.try_lock().is_ok() && std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            std::mem::forget(file);
            return port;
        }
    }
}

/// The cluster's node key, as the keepers find it in their servers' configuration.
pub fn key() -> Key {
    Key::new("a node key").unwrap()
}

/// Connects to a keeper as one of the cluster, and says `first`.
pub fn call(at: &str, first: &[u8]) -> anyhow::Result<TcpStream> {
    let mut stream = TcpStream::connect(at)?;
    stream.set_nodelay(true)?;
    key().call(&mut stream, first)?;
    Ok(stream)
}

/// One server's keeper.
pub struct Server {
    pub name: String,
    pub at: String,
    pub dir: PathBuf,
    pub options: Vec<String>,
    /// Whether it is told where the cluster's node key is.
    pub with_key: bool,
    pub child: Option<Child>,
}

impl Server {
    pub fn new(root: &Path, name: &str, port: u16, options: &[&str]) -> Self {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let configuration = "[common]\nnode_key = \"a node key\"\n";
        std::fs::write(dir.join("worker.toml"), configuration).unwrap();
        Self {
            name: name.into(),
            at: format!("127.0.0.1:{port}"),
            dir,
            options: options.iter().map(|it| (*it).to_owned()).collect(),
            with_key: true,
            child: None,
        }
    }

    pub fn socket(&self) -> PathBuf {
        self.dir.join("sock")
    }

    pub fn client(&self) -> Client {
        Client::new(self.socket())
    }

    pub fn start(&mut self) {
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join("log"))
            .unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_virtax-keeper"));
        // SAFETY: a plain system call between fork and exec. The keeper dies with the test, however that ends.
        unsafe {
            command.pre_exec(|| {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
                Ok(())
            });
        }
        if self.with_key {
            command
                .arg("serve")
                .arg("--node-key-in")
                .arg(self.dir.join("worker.toml"));
        } else {
            command.arg("serve");
        }
        let _one = OPENS.lock().unwrap_or_else(PoisonError::into_inner);
        let child = command
            // However little there is where the tests run, unless a test says otherwise.
            .args(["--room-mb", "0"])
            .args(["--name", &self.name, "--listen", &self.at, "--data"])
            .arg(self.dir.join("data"))
            .arg("--socket")
            .arg(self.socket())
            .args(&self.options)
            .stderr(log)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        self.child = Some(child);
    }

    pub fn wait(&self) {
        let until = Instant::now() + Duration::from_secs(20);
        while self.client().state().is_err() {
            assert!(
                Instant::now() < until,
                "the keeper of {} does not start: see {}",
                self.name,
                self.dir.display()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    pub fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

pub fn receive(from: &mut TcpStream) -> std::io::Result<(Head, Vec<u8>)> {
    let mut head = [0; HEAD];
    from.read_exact(&mut head)?;
    let head = Head::read(&head).map_err(std::io::Error::other)?;
    let mut body = vec![0; head.length as usize];
    from.read_exact(&mut body)?;
    head.holds(&body).map_err(std::io::Error::other)?;
    Ok((head, body))
}

pub fn send(to: &mut TcpStream, bytes: &[u8]) -> std::io::Result<()> {
    to.write_all(bytes)
}

/// Memory and disk of the machine at one moment.
#[derive(Clone, PartialEq, Eq)]
pub struct Image {
    pub memory: Vec<u8>,
    pub disk: Vec<u8>,
    pub map: Vec<u64>,
    pub state: Vec<u8>,
}

impl Image {
    pub fn new(pages: usize, sectors: usize) -> Self {
        Self {
            memory: vec![0; pages * PAGE],
            disk: vec![0; sectors * SECTOR],
            map: vec![0; sectors.div_ceil(64)],
            state: Vec::new(),
        }
    }

    /// Reads the directory of a claim.
    pub fn read(dir: &Path) -> Self {
        Self::reads(dir).unwrap()
    }

    pub fn reads(dir: &Path) -> std::io::Result<Self> {
        let read = |name: &str| std::fs::read(dir.join(name));
        Ok(Self {
            memory: read("memory")?,
            disk: read("disk-0")?,
            map: read("disk-0.map")?
                .as_chunks()
                .0
                .iter()
                .map(|word| u64::from_le_bytes(*word))
                .collect(),
            state: read("state")?,
        })
    }

    pub fn memory_runs(&self) -> Vec<Run> {
        vec![Run {
            at: 0,
            size: self.memory.len() as u64,
        }]
    }

    pub fn disks(&self) -> Vec<Disk> {
        vec![Disk {
            name: "root".into(),
            sectors: (self.disk.len() / SECTOR) as u64,
        }]
    }

    pub fn save(
        &mut self,
        at: At,
        after: At,
        confirmed: u64,
        pages: usize,
        chunks: u32,
        dice: &mut Dice,
    ) -> Vec<u8> {
        self.save_in(
            self.memory.len() / PAGE,
            at,
            after,
            confirmed,
            pages,
            chunks,
            dice,
        )
    }

    /// Changes `pages` of the first `all` pages, `chunks` chunks of each, and makes the frame of the save that says so.
    #[allow(clippy::too_many_arguments)]
    pub fn save_in(
        &mut self,
        all: usize,
        at: At,
        after: At,
        confirmed: u64,
        pages: usize,
        chunks: u32,
        dice: &mut Dice,
    ) -> Vec<u8> {
        let wiped = pages < 20 && dice.below(150) == 0;
        if wiped {
            self.memory.fill(0);
        }
        let mut touched: Vec<usize> = (0..pages).map(|_| dice.below(all)).collect();
        touched.sort_unstable();
        touched.dedup();
        let (mut heads, mut data) = (Vec::new(), Vec::new());
        for page in touched {
            let mask = (u64::MAX >> (64 - chunks)) << dice.below(65 - chunks as usize);
            let from = data.len();
            // Every other page can be packed.
            let word = dice.roll();
            for _ in 0..chunks as usize * CHUNK / 8 {
                let word = if word & 1 == 0 { word } else { dice.roll() };
                data.extend_from_slice(&word.to_le_bytes());
            }
            lay(
                self.memory[page * PAGE..].first_chunk_mut().unwrap(),
                mask,
                &data[from..],
            );
            heads.push(PageHead {
                page: page as u64,
                chunks: mask,
            });
        }
        let count = 1 + dice.below(16);
        let sector = dice.below(self.disk.len() / SECTOR - count);
        let written = vec![dice.roll() as u8; count * SECTOR];
        self.disk[sector * SECTOR..][..written.len()].copy_from_slice(&written);
        for sector in sector..sector + count {
            self.map[sector / 64] |= 1 << (sector % 64);
        }
        self.state = format!("state of {at:?}").into_bytes();
        let head = SaveHead {
            term: at.term,
            after,
            confirmed,
            taken: at.save,
            wiped,
            ..SaveHead::default()
        };
        let writes = [Write {
            disk: 0,
            sector: sector as u64,
            data: written,
        }];
        let packets = [Packet {
            net: 0,
            data: at.save.to_le_bytes().to_vec(),
        }];
        let mut changes = Changes::new(heads, data);
        changes.pack(0);
        save(at.save, &head, &self.state, &[changes], &writes, &packets)
    }

    /// All of it as the runs of a full copy.
    pub fn pieces(
        &self,
        mut to: impl FnMut(Vec<u8>) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        for (first, data) in self.memory.chunks(256 * PAGE).enumerate() {
            let zeros = data.iter().all(|byte| *byte == 0);
            let count = (data.len() / PAGE) as u32;
            to(Piece {
                disk: 0,
                first: first as u64 * 256,
                count,
                data: (!zeros).then_some(data),
            }
            .frame(Kind::Pages))?;
        }
        for sector in 0..self.disk.len() / SECTOR {
            if self.map[sector / 64] >> (sector % 64) & 1 != 0 {
                let data = Some(&self.disk[sector * SECTOR..][..SECTOR]);
                to(Piece {
                    disk: 0,
                    first: sector as u64,
                    count: 1,
                    data,
                }
                .frame(Kind::Blocks))?;
            }
        }
        Ok(())
    }
}
