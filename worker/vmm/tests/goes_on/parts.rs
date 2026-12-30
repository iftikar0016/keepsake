//! What the tests of protected machines share: the guest that checks itself, a storage server for its disk, and an ear for
//! what it says.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tonic::{Request, Response, Status};
use virtax_machine::VolumeName;
use virtax_storage::storage_server::{self, StorageServer};
use virtax_storage::{AttachAnswer, AttachRequest, DetachAnswer, DetachRequest, vhost};

pub const DISK: u64 = 8 << 20;
pub const COMMAND_LINE: &str = "console=ttyS0 quiet panic=-1";
const PORT: u32 = 7000;

/// The kernel that virtax gives its machines.
pub fn kernel() -> String {
    std::env::var("VIRTAX_TRY_KERNEL").unwrap_or_else(|_| "/usr/share/virtax/guest/bzImage".into())
}

/// The guest, compiled and packed in `dir`.
pub fn guest(dir: &Path) -> PathBuf {
    guest_with(dir, &[])
}

/// The same, with our own init in it and a busybox for the commands it runs. `VIRTAX_TRY_INIT` is the directory they were
/// built in: `cargo build --profile quick -p virtax-init`.
pub fn guest_with_init(dir: &Path) -> PathBuf {
    let built = PathBuf::from(std::env::var_os("VIRTAX_TRY_INIT").expect("VIRTAX_TRY_INIT"));
    let run = |program: &str, arguments: &[&str]| {
        let done = std::process::Command::new(program)
            .args(arguments)
            .output()
            .unwrap();
        assert!(done.status.success(), "{program}: {done:?}");
        String::from_utf8(done.stdout).unwrap()
    };
    let mut files: Vec<(String, u32, Vec<u8>)> = Vec::new();
    let mut directories = std::collections::BTreeSet::new();
    let mut linked = std::collections::BTreeSet::new();
    for (name, at) in [
        ("virtax-init", "bin/virtax-init"),
        ("libvirtax_init.so", "assets/init/library.so"),
    ] {
        let (from, to) = (built.join(name), dir.join(name));
        let (from, to) = (from.to_str().unwrap(), to.to_str().unwrap());
        run("strip", &["-o", to, from]);
        files.push((at.to_owned(), 0o100_755, std::fs::read(to).unwrap()));
        let needs = run("ldd", &[from]);
        let words = needs
            .split_whitespace()
            .filter(|word| word.starts_with('/'));
        linked.extend(words.map(str::to_owned));
    }
    for library in linked {
        let data = std::fs::read(&library).unwrap();
        files.push((library[1..].to_owned(), 0o100_755, data));
    }
    let busybox = std::fs::read("/usr/bin/busybox").expect("a static busybox");
    files.push(("bin/busybox".to_owned(), 0o100_755, busybox));
    for name in run("/usr/bin/busybox", &["--list"]).lines() {
        if name != "busybox" {
            files.push((format!("bin/{name}"), 0o120_777, b"busybox".to_vec()));
        }
    }
    for (name, _, _) in &files {
        let above = Path::new(name).ancestors().skip(1);
        directories.extend(above.map(|dir| dir.to_str().unwrap().to_owned()));
    }
    directories.remove("");
    let directories = directories
        .into_iter()
        .map(|name| (name, 0o040_755, Vec::new()));
    guest_with(dir, &directories.chain(files).collect::<Vec<_>>())
}

fn guest_with(dir: &Path, files: &[(String, u32, Vec<u8>)]) -> PathBuf {
    let init = dir.join("init");
    let compiled = std::process::Command::new("cc")
        .args(["-O2", "-mavx2", "-static", "-o"])
        .arg(&init)
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/goes_on/guest.c"
        ))
        .status()
        .expect("a C compiler");
    assert!(compiled.success());
    let archive = dir.join("initramfs");
    std::fs::write(&archive, initramfs(&std::fs::read(&init).unwrap(), files)).unwrap();
    archive
}

impl Served {
    /// Serves a disk of zeros from `dir`: the socket to ask for it.
    pub fn serve(dir: &Path, runtime: &tokio::runtime::Handle) -> PathBuf {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(dir.join("volume"))
            .unwrap();
        file.set_len(DISK).unwrap();
        let vhosts = dir.join("vhost");
        std::fs::create_dir(&vhosts).unwrap();
        let served = Self {
            file: Arc::new(file),
            vhost: vhosts,
            watcher: vhost::Watcher::start(Arc::new(Plenty), vhost::BUDGET).unwrap(),
            listening: Arc::default(),
        };
        let socket = dir.join("blocks.sock");
        let router = tonic::transport::Server::builder().add_service(StorageServer::new(served));
        let listening = socket.clone();
        runtime.spawn(async move {
            virtax_program::serve_unix(router, &listening, Default::default()).await
        });
        while !socket.exists() {
            std::thread::sleep(Duration::from_millis(5));
        }
        socket
    }
}

/// A storage server that serves one volume from a file.
#[derive(Clone)]
pub struct Served {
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
fn initramfs(init: &[u8], files: &[(String, u32, Vec<u8>)]) -> Vec<u8> {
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
    for (name, mode, data) in files {
        add(name, *mode, (0, 0), data);
    }
    add("TRAILER!!!", 0, (0, 0), b"");
    archive
}

/// What was heard of the machine, over all of its runs. Each number must be higher than any heard before: the machine knows
/// of all that it ever said.
#[derive(Default)]
pub struct Heard {
    pub beat: AtomicU64,
    pub counted: AtomicU64,
    /// The time by the machine's own clock, in seconds since 1970.
    pub wall: AtomicU64,
    /// How often a run was heard over vsock.
    pub connected: AtomicU64,
    pub wrong: Mutex<Option<String>>,
    pub text: Mutex<String>,
    pub up: AtomicBool,
    pub starting: AtomicBool,
    pub filled: AtomicBool,
    /// What reads the console of the run there is.
    pub reads: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// How far each of the machine's workers was at the newest beat.
    pub workers: Mutex<BTreeMap<String, u64>>,
}

impl Heard {
    pub fn wrong(&self, what: String) {
        self.wrong.lock().unwrap().get_or_insert(what);
    }

    /// Reads the console of one run until it ends. What the runs write is one text: a run begins right after the last byte
    /// that was let go of the run before.
    pub fn console(
        self: Arc<Self>,
        mut written: virtax_vmm::vm::serial::Written,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            while let Some(bytes) = written.blocking_recv() {
                self.takes_in(&bytes);
            }
        })
    }

    pub fn takes_in(&self, bytes: &[u8]) {
        let mut text = self.text.lock().unwrap();
        text.push_str(&String::from_utf8_lossy(bytes));
        while let Some(end) = text.find('\n') {
            let line: String = text.drain(..=end).collect();
            self.line(line.trim());
        }
    }

    /// What comes next does not follow right after what was heard last: the rest of a line that is cut off is no line.
    pub fn cut_off(&self) {
        self.text.lock().unwrap().clear();
        self.up.store(false, Ordering::SeqCst);
    }

    /// The guest starts anew, and counts from nothing.
    pub fn starts_again(&self) {
        self.starting.store(true, Ordering::SeqCst);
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
            if !self.up.load(Ordering::SeqCst) || self.starting.load(Ordering::SeqCst) {
                return;
            }
            self.wrong(format!(
                "the console has a line that nobody wrote: {line:?}"
            ));
            return;
        };
        self.up.store(true, Ordering::SeqCst);
        if said == "up" && self.starting.swap(false, Ordering::SeqCst) {
            self.beat.store(0, Ordering::SeqCst);
            self.workers.lock().unwrap().clear();
        }
        // As it shuts down, its kernel fails what its disk was still asked.
        if said.starts_with("broken") && !self.starting.load(Ordering::SeqCst) {
            self.wrong(said.to_owned());
        }
        if said.starts_with("filled") {
            self.filled.store(true, Ordering::SeqCst);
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
            if name == "wall" {
                self.wall.store(count.parse().unwrap(), Ordering::SeqCst);
                continue;
            }
            workers.insert(name.to_owned(), count.parse().unwrap());
        }
    }

    pub async fn socket(self: Arc<Self>, connector: virtax_vmm::vm::virtio::vsock::Connector) {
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
