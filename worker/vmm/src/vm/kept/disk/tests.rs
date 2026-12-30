//! A machine of a few threads drives the disk through rings in its memory, and everything it knows is in that memory: so a
//! save of it (its memory, where the rings stand, what is under way, what was written) can be gone on from in another
//! process. The storage server is the real one's vhost-user side over a file.

use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::RwLock;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use tonic::{Request, Response, Status};
use virtax_machine::VolumeName;
use virtax_storage::storage_server::{self, StorageServer};
use virtax_storage::{AttachAnswer, AttachRequest, DetachAnswer, DetachRequest, vhost};
use virtio_queue::Queue;
use vm_memory::{Bytes, GuestAddress};
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::*;
use crate::storage::Storage;
use crate::vm::kept::gate::Write;
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::virtio::vhost_user::VhostUserBlock;
use crate::vm::virtio::{Active, Interrupt, RING_EVENT_IDX, VERSION_1};

const VOLUME: &str = "kept";
const QUEUES: usize = 2;
const SECTORS: u64 = 16384;
const DISK: u64 = QUEUES as u64 * SECTORS * SECTOR;

// ---- the storage server ----

struct FileBlock {
    file: Arc<std::fs::File>,
    slow: bool,
    written: Arc<AtomicU64>,
}

impl vhost::Block for FileBlock {
    type Error = std::io::Error;

    fn size(&self) -> u64 {
        DISK
    }

    fn read(&self, at: u64, into: &mut [u8]) -> std::io::Result<()> {
        if self.slow {
            // So that saves find reads under way, answered in another order than they were asked.
            std::thread::sleep(Duration::from_micros(at / SECTOR % 7 * 150));
        }
        self.file.read_exact_at(into, at)
    }

    fn write(&self, at: u64, data: &[u8]) -> std::io::Result<()> {
        self.written.fetch_add(data.len() as u64, Ordering::SeqCst);
        if self.slow {
            std::thread::sleep(Duration::from_micros(200));
        }
        self.file.write_all_at(data, at)
    }

    fn write_zeroes(&self, at: u64, len: u64) -> std::io::Result<()> {
        self.write(at, &vec![0; len as usize])
    }

    fn discard(&self, at: u64, len: u64) -> std::io::Result<()> {
        self.write_zeroes(at, len)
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

/// As the real one does, it serves one link for each attachment.
#[derive(Clone)]
struct StandIn {
    file: Arc<std::fs::File>,
    socket: PathBuf,
    watcher: Arc<vhost::Watcher>,
    slow: bool,
    written: Arc<AtomicU64>,
    refusing: Arc<AtomicBool>,
    link: Arc<Mutex<Option<UnixStream>>>,
}

#[tonic::async_trait]
impl storage_server::Storage for StandIn {
    async fn attach(
        &self,
        asked: Request<AttachRequest>,
    ) -> Result<Response<AttachAnswer>, Status> {
        if self.refusing.load(Ordering::SeqCst) {
            return Err(Status::unavailable("away"));
        }
        let _ = std::fs::remove_file(&self.socket);
        let listener = UnixListener::bind(&self.socket).unwrap();
        let stand_in = self.clone();
        std::thread::spawn(move || {
            let Ok((stream, _)) = listener.accept() else {
                return;
            };
            *stand_in.link.lock().unwrap() = Some(stream.try_clone().unwrap());
            let block = FileBlock {
                file: stand_in.file.clone(),
                slow: stand_in.slow,
                written: stand_in.written.clone(),
            };
            let around = vhost::Around {
                channel: &vhost::Channel::default(),
                watcher: &stand_in.watcher,
                volume: VOLUME,
                mapped: &Arc::default(),
            };
            let _ = vhost::serve(stream, Arc::new(block), [7; ID_BYTES], 8, around);
        });
        Ok(Response::new(AttachAnswer {
            attached: asked.into_inner().volume,
            attachment: 1,
        }))
    }

    async fn detach(
        &self,
        asked: Request<DetachRequest>,
    ) -> Result<Response<DetachAnswer>, Status> {
        Ok(Response::new(DetachAnswer {
            detached: asked.into_inner().volume,
            ..Default::default()
        }))
    }
}

struct Server {
    stand_in: StandIn,
    blocks: PathBuf,
    runtime: tokio::runtime::Runtime,
    directory: tempfile::TempDir,
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

impl Server {
    fn start(slow: bool) -> Self {
        let directory = match Path::new("/dev/shm").is_dir() {
            true => tempfile::tempdir_in("/dev/shm").unwrap(),
            false => tempfile::tempdir().unwrap(),
        };
        let file = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(directory.path().join("volume"))
            .unwrap();
        for sector in 0..DISK / SECTOR {
            file.write_all_at(&stamp(sector, 0), sector * SECTOR)
                .unwrap();
        }
        let vhost = directory.path().join("vhost");
        std::fs::create_dir(&vhost).unwrap();
        let stand_in = StandIn {
            file: Arc::new(file),
            socket: crate::storage::socket(&vhost, &VolumeName::from(VOLUME)),
            watcher: vhost::Watcher::start(Arc::new(Plenty), vhost::BUDGET).unwrap(),
            slow,
            written: Arc::default(),
            refusing: Arc::default(),
            link: Arc::default(),
        };
        let blocks = directory.path().join("blocks.sock");
        let runtime = runtime();
        let router =
            tonic::transport::Server::builder().add_service(StorageServer::new(stand_in.clone()));
        let at = blocks.clone();
        runtime.spawn(async move {
            virtax_program::serve_unix(router, &at, tokio_util::sync::CancellationToken::new())
                .await
        });
        while !blocks.exists() {
            std::thread::sleep(Duration::from_millis(5));
        }
        Self {
            stand_in,
            blocks,
            runtime,
            directory,
        }
    }

    fn storage(&self) -> Storage {
        Storage::new(&self.blocks, self.runtime.handle().clone())
    }

    fn at(&self, name: &str) -> PathBuf {
        self.directory.path().join(name)
    }

    fn disk(&self, kept: Option<(PathBuf, PathBuf)>) -> Disk {
        disk(&self.storage(), &self.at("scratch"), kept)
    }

    fn sector(&self, sector: u64) -> [u8; 512] {
        let mut read = [0; 512];
        self.stand_in
            .file
            .read_exact_at(&mut read, sector * SECTOR)
            .unwrap();
        read
    }
}

fn disk(storage: &Storage, scratch: &Path, kept: Option<(PathBuf, PathBuf)>) -> Disk {
    ringing(storage, scratch, kept, Bell::default())
}

fn ringing(
    storage: &Storage,
    scratch: &Path,
    kept: Option<(PathBuf, PathBuf)>,
    bell: Bell,
) -> Disk {
    let lease = storage
        .attach(&VolumeName::from(VOLUME), &BlockName::from("data"))
        .unwrap();
    let written = Written {
        scratch: scratch.to_owned(),
        kept,
    };
    Disk::new(lease, BlockName::from("data"), QUEUES as u16, written, bell).unwrap()
}

// ---- the machine ----

const MEMORY: usize = 0x80000 * QUEUES;
const EACH: u64 = 0x80000;
const TABLE: u64 = 0;
const AVAILABLE: u64 = 0x1000;
const USED: u64 = 0x2000;
const HEADERS: u64 = 0x3000;
const STATUSES: u64 = 0x3400;
const RANGES: u64 = 0x3500;
const ASKED: u64 = 0x3800;
const NUMBERS: u64 = 0x3f00;
const DATA: u64 = 0x10000;
const HOLDS: u64 = 0x50000;
const SIZE: u16 = 256;
const SLOTS: u64 = 8;
const MOST: u64 = 64;
/// A sector told to be zero, in the number the machine keeps for it.
const ZERO: u64 = 1 << 63;

fn stamp(sector: u64, number: u64) -> [u8; 512] {
    let mut data = [0; 512];
    if number & ZERO == 0 {
        for pair in data.as_chunks_mut::<16>().0 {
            pair[..8].copy_from_slice(&sector.to_le_bytes());
            pair[8..].copy_from_slice(&number.to_le_bytes());
        }
    }
    data
}

/// A request the machine made, as it remembers it: `kind` is 0 for none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Made {
    kind: u64,
    sector: u64,
    count: u64,
    number: u64,
}

const READ: u64 = 1;
const WRITTEN: u64 = 2;
const FLUSHED: u64 = 3;
const ZEROED: u64 = 4;

/// The part of the machine that uses one queue. All it knows is in the machine's memory.
#[derive(Clone)]
struct User {
    memory: GuestMemoryMmap,
    queue: u64,
}

impl User {
    fn at(&self, at: u64) -> GuestAddress {
        GuestAddress(self.queue * EACH + at)
    }

    fn get(&self, at: u64) -> u64 {
        self.memory.read_obj(self.at(at)).unwrap()
    }

    fn put(&self, at: u64, value: u64) {
        self.memory.write_obj(value, self.at(at)).unwrap();
    }

    fn made(&self, slot: u64) -> Made {
        let at = ASKED + slot * 32;
        Made {
            kind: self.get(at),
            sector: self.get(at + 8),
            count: self.get(at + 16),
            number: self.get(at + 24),
        }
    }

    fn make(&self, slot: u64, made: Made) {
        let at = ASKED + slot * 32;
        for (index, value) in [made.kind, made.sector, made.count, made.number]
            .into_iter()
            .enumerate()
        {
            self.put(at + index as u64 * 8, value);
        }
    }

    fn holds(&self, sector: u64) -> u64 {
        self.get(HOLDS + (sector % SECTORS) * 8)
    }

    fn random(&self) -> u64 {
        let mut x = self.get(NUMBERS + 16) | 1;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.put(NUMBERS + 16, x);
        x >> 8
    }

    /// Looks at one answer, or makes one request: whether there was anything to do, and whether the disk is to be told.
    fn go(&self) -> (bool, bool) {
        let seen = self.get(NUMBERS) as u16;
        let used: u16 = self
            .memory
            .load(self.at(USED + 2), Ordering::Acquire)
            .unwrap();
        if used != seen {
            let place = USED + 4 + 8 * u64::from(seen % SIZE);
            let head: u32 = self.memory.read_obj(self.at(place)).unwrap();
            self.put(NUMBERS, u64::from(seen.wrapping_add(1)));
            self.check(u64::from(head) / 4);
            return (true, false);
        }
        let Some(slot) = (0..SLOTS).find(|slot| self.made(*slot).kind == 0) else {
            // Told at the next answer.
            let event = self.at(AVAILABLE + 4 + 2 * u64::from(SIZE));
            self.memory.store(seen, event, Ordering::SeqCst).unwrap();
            std::sync::atomic::fence(Ordering::SeqCst);
            let again: u16 = self
                .memory
                .load(self.at(USED + 2), Ordering::Acquire)
                .unwrap();
            return (again != seen, false);
        };
        let (kind, spot) = (self.random() % 20, self.random());
        let count = 1 + self.random() % MOST;
        let sector = match spot % 4 {
            0 => 0,
            _ => spot % (SECTORS - MOST),
        } + self.queue * SECTORS;
        let count = if spot % 4 == 0 { 8 } else { count };
        let kind = match kind {
            0..=10 => WRITTEN,
            11..=17 => READ,
            18 => ZEROED,
            _ => FLUSHED,
        };
        let busy = (0..SLOTS).map(|slot| self.made(slot)).any(|other| {
            other.kind != 0 && sector < other.sector + other.count && other.sector < sector + count
        });
        if busy {
            return (true, false);
        }
        let number = self.get(NUMBERS + 8) + 1;
        self.put(NUMBERS + 8, number);
        let number = if kind == ZEROED {
            number | ZERO
        } else {
            number
        };
        self.ask(
            slot,
            Made {
                kind,
                sector,
                count,
                number,
            },
        );
        (true, true)
    }

    fn ask(&self, slot: u64, made: Made) {
        self.make(slot, made);
        let (header, data) = (HEADERS + slot * 16, DATA + slot * MOST * SECTOR);
        let kind = [0u32, request::IN, request::OUT, request::FLUSH, 13][made.kind as usize];
        self.memory.write_obj(kind, self.at(header)).unwrap();
        self.put(header + 8, made.sector);
        let length = made.count as u32 * 512;
        // The data in two parts, cut inside a sector.
        let cut = length / 3;
        let parts: Vec<(u64, u32, u16)> = match made.kind {
            READ => vec![(data, cut, 2), (data + u64::from(cut), length - cut, 2)],
            WRITTEN => {
                for index in 0..made.count {
                    let stamp = stamp(made.sector + index, made.number);
                    self.memory
                        .write_slice(&stamp, self.at(data + index * SECTOR))
                        .unwrap();
                }
                vec![(data, cut, 0), (data + u64::from(cut), length - cut, 0)]
            }
            ZEROED => {
                let range = RANGES + slot * 16;
                self.put(range, made.sector);
                self.put(range + 8, made.count);
                self.put(header + 8, 0);
                vec![(range, 16, 0)]
            }
            _ => Vec::new(),
        };
        let mut chain = vec![(header, 16, 0)];
        chain.extend(parts);
        chain.push((STATUSES + slot, 1, 2));
        self.memory
            .write_obj(0xffu8, self.at(STATUSES + slot))
            .unwrap();
        self.offer(slot as u16 * 4, &chain);
    }

    /// Links the parts (where, how long, flags) from descriptor `head` on and offers them.
    fn offer(&self, head: u16, chain: &[(u64, u32, u16)]) {
        for (index, (at, length, flags)) in chain.iter().enumerate() {
            let last = index + 1 == chain.len();
            let next = head + index as u16 + 1;
            let descriptor = virtio_queue::desc::split::Descriptor::new(
                self.at(*at).0,
                *length,
                flags | u16::from(!last),
                next % SIZE,
            );
            let place = TABLE + 16 * (u64::from(head) + index as u64);
            self.memory.write_obj(descriptor, self.at(place)).unwrap();
        }
        let next: u16 = self.memory.read_obj(self.at(AVAILABLE + 2)).unwrap();
        let place = AVAILABLE + 4 + 2 * u64::from(next % SIZE);
        self.memory.write_obj(head, self.at(place)).unwrap();
        self.memory
            .store(
                next.wrapping_add(1),
                self.at(AVAILABLE + 2),
                Ordering::Release,
            )
            .unwrap();
    }

    fn check(&self, slot: u64) {
        let made = self.made(slot);
        assert_ne!(made.kind, 0, "slot {slot} is answered and was not asked");
        let status: u8 = self.memory.read_obj(self.at(STATUSES + slot)).unwrap();
        assert_eq!(status, 0, "{made:?}");
        for index in 0..made.count {
            let sector = made.sector + index;
            match made.kind {
                READ => {
                    let mut read = [0; 512];
                    let at = DATA + slot * MOST * SECTOR + index * SECTOR;
                    self.memory.read_slice(&mut read, self.at(at)).unwrap();
                    let holds = self.holds(sector);
                    assert!(
                        read == stamp(sector, holds),
                        "sector {sector} reads as {:?} and holds {holds}",
                        &read[..16]
                    );
                }
                WRITTEN | ZEROED => self.put(HOLDS + (sector % SECTORS) * 8, made.number),
                _ => {}
            }
        }
        self.make(
            slot,
            Made {
                kind: 0,
                sector: 0,
                count: 0,
                number: 0,
            },
        );
    }
}

struct Machine {
    memory: GuestMemoryMmap,
    kicks: Vec<EventFd>,
    calls: Vec<EventFd>,
    /// Held for reading by each user as it goes, and for writing while the processors stand still.
    still: RwLock<()>,
    ended: AtomicBool,
    done: AtomicU64,
    late: AtomicU64,
}

impl Machine {
    fn new(memory: Option<&[u8]>) -> Arc<Self> {
        // Of a file, so that the storage server can be given it.
        let file = std::sync::Arc::new(crate::vm::memory::plain(MEMORY as u64).unwrap());
        let mapping = vm_memory::mmap::MmapRegion::from_file(
            vm_memory::FileOffset::from_arc(file, 0),
            MEMORY,
        );
        let region = vm_memory::GuestRegionMmap::new(mapping.unwrap(), GuestAddress(0)).unwrap();
        let guest = GuestMemoryMmap::from_regions(vec![region]).unwrap();
        if let Some(memory) = memory {
            guest.write_slice(memory, GuestAddress(0)).unwrap();
        }
        let events = || {
            (0..QUEUES)
                .map(|_| EventFd::new(EFD_NONBLOCK).unwrap())
                .collect()
        };
        Arc::new(Self {
            memory: guest,
            kicks: events(),
            calls: events(),
            still: RwLock::new(()),
            ended: AtomicBool::new(false),
            done: AtomicU64::new(0),
            late: AtomicU64::new(0),
        })
    }

    fn user(&self, queue: usize) -> User {
        User {
            memory: self.memory.clone(),
            queue: queue as u64,
        }
    }

    fn activation(
        &self,
        activated: Activated,
        positions: &[Option<Position>],
        under_way: &[Vec<u16>],
    ) -> Activation {
        let queues = (0..QUEUES)
            .map(|index| {
                let at = index as u64 * EACH;
                let mut queue = Queue::new(QUEUE_SIZE).unwrap();
                queue
                    .try_set_desc_table_address(GuestAddress(at + TABLE))
                    .unwrap();
                queue
                    .try_set_avail_ring_address(GuestAddress(at + AVAILABLE))
                    .unwrap();
                queue
                    .try_set_used_ring_address(GuestAddress(at + USED))
                    .unwrap();
                queue.set_event_idx(true);
                if let Some(Some(position)) = positions.get(index) {
                    queue.set_next_avail(position.next_avail);
                    queue.set_next_used(position.next_used);
                }
                queue.set_ready(true);
                Some(Active {
                    queue,
                    kick: self.kicks[index].try_clone().unwrap(),
                    interrupt: Interrupt::own(self.calls[index].try_clone().unwrap()),
                    under_way: under_way.get(index).cloned().unwrap_or_default(),
                })
            })
            .collect();
        Activation {
            activated,
            memory: self.memory.clone(),
            features: VERSION_1 | RING_EVENT_IDX,
            queues,
        }
    }

    fn run(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        (0..QUEUES)
            .map(|index| {
                let machine = self.clone();
                std::thread::spawn(move || {
                    let user = machine.user(index);
                    while !machine.ended.load(Ordering::SeqCst) {
                        let (more, tell) = {
                            let _going = machine.still.read().unwrap();
                            user.go()
                        };
                        if tell {
                            machine.kicks[index].write(1).unwrap();
                        }
                        if more {
                            machine.done.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        // Asleep until the interrupt: one that never comes is one the disk forgot.
                        let slept = Instant::now();
                        lane::wait([machine.calls[index].as_raw_fd(), -1, -1]);
                        if slept.elapsed() > Duration::from_millis(990) {
                            machine.late.fetch_add(1, Ordering::SeqCst);
                        }
                        let _ = machine.calls[index].read();
                    }
                })
            })
            .collect()
    }

    fn end(&self, users: Vec<JoinHandle<()>>) {
        self.ended.store(true, Ordering::SeqCst);
        for user in users {
            user.join().unwrap();
        }
    }
}

// ---- the saves ----

/// A save as the test keeps it: the machine's memory, each queue's positions and what was under way, and the writes.
#[derive(Default)]
struct Save {
    memory: Vec<u8>,
    positions: Vec<Option<Position>>,
    under_way: Vec<Vec<u16>>,
    writes: Vec<Write>,
}

fn save(machine: &Machine, kept: &dyn Kept, number: u64) -> Save {
    save_that(false, machine, kept, number)
}

fn save_that(open: bool, machine: &Machine, kept: &dyn Kept, number: u64) -> Save {
    let mut memory = vec![0; MEMORY];
    let _still = machine.still.write().unwrap();
    let mut closed = kept.shut();
    machine
        .memory
        .read_slice(&mut memory, GuestAddress(0))
        .unwrap();
    Save {
        memory,
        positions: closed.positions(),
        under_way: closed.under_way(),
        writes: closed.seal(number, open).writes,
    }
}

impl Save {
    fn bytes(&self) -> Vec<u8> {
        let mut out = vec![0; 8];
        out.extend_from_slice(&self.memory);
        for index in 0..QUEUES {
            let position = self.positions[index].unwrap();
            let under_way = &self.under_way[index];
            for value in [
                position.next_avail,
                position.next_used,
                under_way.len() as u16,
            ] {
                out.extend_from_slice(&value.to_le_bytes());
            }
            under_way
                .iter()
                .for_each(|head| out.extend_from_slice(&head.to_le_bytes()));
        }
        for write in &self.writes {
            out.extend_from_slice(&write.sector.to_le_bytes());
            out.extend_from_slice(&(write.data.len() as u64).to_le_bytes());
            out.extend_from_slice(&write.data);
        }
        let length = out.len() as u64;
        out[..8].copy_from_slice(&length.to_le_bytes());
        out
    }

    /// The first save in `bytes`, and what follows it: none for one cut off.
    fn read(bytes: &[u8]) -> Option<(Self, &[u8])> {
        let length = usize::try_from(u64::from_le_bytes(*bytes.first_chunk()?)).unwrap();
        let (mut save, rest) = bytes.split_at_checked(length)?;
        let mut take = |length: usize| {
            let (part, left) = save.split_at(length);
            save = left;
            part
        };
        take(8);
        let mut read = Self {
            memory: take(MEMORY).to_vec(),
            ..Self::default()
        };
        for _ in 0..QUEUES {
            let mut word = || u16::from_le_bytes(take(2).try_into().unwrap());
            read.positions.push(Some(Position {
                next_avail: word(),
                next_used: word(),
            }));
            let count = word();
            read.under_way.push((0..count).map(|_| word()).collect());
        }
        while !save.is_empty() {
            let (head, left) = save.split_at(16);
            let sector = u64::from_le_bytes(head[..8].try_into().unwrap());
            let (data, left) =
                left.split_at(u64::from_le_bytes(head[8..].try_into().unwrap()) as usize);
            read.writes.push(Write {
                disk: 0,
                sector,
                data: data.to_vec(),
            });
            save = left;
        }
        Some((read, rest))
    }
}

/// What a keeper has of the disk: the written sectors and their map, as files.
struct Copy {
    data: PathBuf,
    map: PathBuf,
}

impl Copy {
    fn new(server: &Server) -> Self {
        let copy = Self {
            data: server.at("disk-0"),
            map: server.at("disk-0.map"),
        };
        std::fs::write(&copy.data, []).unwrap();
        std::fs::write(&copy.map, vec![0; (DISK / SECTOR / 8) as usize]).unwrap();
        copy
    }

    fn apply(&self, writes: &[Write]) {
        let data = std::fs::File::options()
            .write(true)
            .open(&self.data)
            .unwrap();
        let mut map = std::fs::read(&self.map).unwrap();
        for write in writes {
            data.write_all_at(&write.data, write.sector * SECTOR)
                .unwrap();
            for sector in write.sector..write.sector + write.data.len() as u64 / SECTOR {
                map[(sector / 8) as usize] |= 1 << (sector % 8);
            }
        }
        std::fs::write(&self.map, map).unwrap();
    }

    fn sector(&self, server: &Server, map: &[u8], sector: u64) -> [u8; 512] {
        if map[(sector / 8) as usize] >> (sector % 8) & 1 == 0 {
            return server.sector(sector);
        }
        let mut read = [0; 512];
        std::fs::File::open(&self.data)
            .unwrap()
            .read_exact_at(&mut read, sector * SECTOR)
            .unwrap();
        read
    }
}

/// Every sector of `disk` holds exactly what the machine with this memory was told is written. Where a write was asked and
/// not answered it may hold that one too.
fn exact(memory: &[u8], sector: impl Fn(u64) -> [u8; 512]) {
    let machine = Machine::new(Some(memory));
    for queue in 0..QUEUES {
        let user = machine.user(queue);
        let asked: Vec<Made> = (0..SLOTS)
            .map(|slot| user.made(slot))
            .filter(|made| made.kind == WRITTEN || made.kind == ZEROED)
            .collect();
        for at in queue as u64 * SECTORS..(queue as u64 + 1) * SECTORS {
            let read = sector(at);
            let holds = user.holds(at);
            let well = read == stamp(at, holds)
                || asked.iter().any(|made| {
                    (made.sector..made.sector + made.count).contains(&at)
                        && read == stamp(at, made.number)
                });
            assert!(
                well,
                "sector {at} is {:?} and the machine was told {holds}",
                &read[..16]
            );
        }
    }
}

fn view<'a>(server: &'a Server, copy: &'a Copy) -> impl Fn(u64) -> [u8; 512] + 'a {
    let map = std::fs::read(&copy.map).unwrap();
    move |sector| copy.sector(server, &map, sector)
}

fn helper(server: &Server, name: &str) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args([
            &format!("vm::kept::disk::tests::{name}"),
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env("VIRTAX_TRY_KEPT", server.directory.path())
        .stdout(Stdio::null())
        .spawn()
        .unwrap()
}

/// A monitor to be killed: goes on from the save in `state`, if there is one, and writes save after save into `journal`.
#[test]
#[ignore = "run by a_vmm_killed_at_any_time_leaves_exact_saves"]
fn helper_monitor() {
    let Some(at) = std::env::var_os("VIRTAX_TRY_KEPT").map(PathBuf::from) else {
        return; // Not run by that test.
    };
    let runtime = runtime();
    let storage = Storage::new(&at.join("blocks.sock"), runtime.handle().clone());
    let state = std::fs::read(at.join("state")).ok();
    let state = state.as_deref().map(|state| Save::read(state).unwrap().0);
    let kept = Some((at.join("disk-0"), at.join("disk-0.map")));
    let mut disk = disk(&storage, &at.join("scratch"), kept);
    let machine = Machine::new(state.as_ref().map(|state| state.memory.as_slice()));
    let activation = match &state {
        Some(state) => machine.activation(Activated::FromState, &state.positions, &state.under_way),
        None => {
            for queue in 0..QUEUES {
                machine
                    .user(queue)
                    .put(NUMBERS + 16, 0x9e37_79b9_7f4a_7c15 + queue as u64);
            }
            machine.activation(Activated::ByDriver, &[], &[])
        }
    };
    disk.activate(activation).unwrap();
    machine.calls.iter().for_each(|call| call.write(1).unwrap());
    let asked = || -> Vec<Made> {
        (0..QUEUES)
            .flat_map(|queue| (0..SLOTS).map(move |slot| (queue, slot)))
            .map(|(queue, slot)| machine.user(queue).made(slot))
            .filter(|made| made.kind != 0)
            .collect()
    };
    let before = asked();
    let users = machine.run();
    let kept = disk.kept().unwrap();
    let mut journal = std::fs::File::create(at.join("journal")).unwrap();
    for number in 1.. {
        std::thread::sleep(Duration::from_micros(1500));
        let save = save(&machine, &*kept, number);
        std::io::Write::write_all(&mut journal, &save.bytes()).unwrap();
        kept.let_go(number);
        assert!(!users.iter().any(JoinHandle::is_finished));
        if number == 25 {
            let still = asked();
            let left = before.iter().find(|made| still.contains(made));
            assert_eq!(left, None, "asked before the save and never answered");
        }
        assert_eq!(
            machine.late.load(Ordering::SeqCst),
            0,
            "an interrupt was forgotten"
        );
    }
}

#[test]
fn a_vmm_killed_at_any_time_leaves_exact_saves() {
    let rounds: u64 =
        std::env::var("VIRTAX_TRY_ROUNDS").map_or(10, |rounds| rounds.parse().unwrap());
    let server = Server::start(true);
    let copy = Copy::new(&server);
    let (mut saves, mut again) = (0, 0);
    for round in 0..rounds {
        let mut child = helper(&server, "helper_monitor");
        std::thread::sleep(Duration::from_millis(150 + round * 37 % 100));
        assert!(
            child.try_wait().unwrap().is_none(),
            "round {round}: it ended by itself"
        );
        child.kill().unwrap();
        child.wait().unwrap();
        // Any save may be the newest a keeper has.
        let journal = std::fs::read(server.at("journal")).unwrap();
        let mut all = Vec::new();
        let mut rest = journal.as_slice();
        while let Some((save, left)) = Save::read(rest) {
            all.push(save);
            rest = left;
        }
        if all.is_empty() {
            continue;
        }
        let newest = all.len() - 1 - (round as usize * 7 % 5).min(all.len() - 1);
        for save in &all[..=newest] {
            copy.apply(&save.writes);
        }
        let save = &all[newest];
        exact(&save.memory, view(&server, &copy));
        saves += newest + 1;
        again += save.under_way.iter().map(Vec::len).sum::<usize>();
        std::fs::write(server.at("state"), save.bytes()).unwrap();
    }
    eprintln!("{rounds} kills, {saves} saves, {again} requests done again");
    assert!(again > 0 && saves > rounds as usize);
    assert_eq!(
        server.stand_in.written.load(Ordering::SeqCst),
        0,
        "the volume stands still"
    );

    // The way back, cut off again and again.
    let mut cut = 0;
    let written = || server.stand_in.written.load(Ordering::SeqCst) > 0;
    // At least so often, and on a busy server until it was cut off in the middle of its writing.
    for wait in (0..60).take_while(|round| *round < 12 || !written()) {
        let mut child = helper(&server, "helper_settle");
        // From before it can have done anything to long after it is done on a quiet server.
        std::thread::sleep(Duration::from_millis(2 + wait + wait * wait / 8));
        cut += usize::from(child.try_wait().unwrap().is_none());
        child.kill().unwrap();
        child.wait().unwrap();
    }
    assert!(
        written() && cut > 0,
        "{} sectors written, cut off {cut} times",
        server.stand_in.written.load(Ordering::SeqCst)
    );
    let wanted = view(&server, &copy);
    let before: Vec<_> = (0..DISK / SECTOR).map(&wanted).collect();
    assert!(helper(&server, "helper_settle").wait().unwrap().success());
    for (sector, before) in before.iter().enumerate() {
        assert!(
            server.sector(sector as u64) == *before,
            "sector {sector} is not settled"
        );
    }
    let state = std::fs::read(server.at("state")).unwrap();
    exact(&Save::read(&state).unwrap().0.memory, |sector| {
        server.sector(sector)
    });
}

#[test]
#[ignore = "run by a_vmm_killed_at_any_time_leaves_exact_saves"]
fn helper_settle() {
    let Some(at) = std::env::var_os("VIRTAX_TRY_KEPT").map(PathBuf::from) else {
        return; // Not run by that test.
    };
    let runtime = runtime();
    settle(
        Storage::new(&at.join("blocks.sock"), runtime.handle().clone()),
        VolumeName::from(VOLUME),
        BlockName::from("data"),
        &at.join("disk-0"),
        &at.join("disk-0.map"),
    )
    .unwrap();
}

/// A running machine's plain block is swapped for the kept one and back, twice, in the middle of its requests; in between it
/// is saved, its storage server goes away for a while, and the way back begins while it goes on.
#[test]
fn a_running_machine_changes_to_the_kept_disk_and_back() {
    let server = Server::start(false);
    let storage = server.storage();
    let attach = || {
        storage
            .attach(&VolumeName::from(VOLUME), &BlockName::from("data"))
            .unwrap()
    };
    let machine = Machine::new(None);
    for queue in 0..QUEUES {
        machine.user(queue).put(NUMBERS + 16, 77 + queue as u64);
    }
    let mut plain = VhostUserBlock::new(attach(), BlockName::from("data"), QUEUES as u16).unwrap();
    plain
        .activate(machine.activation(Activated::ByDriver, &[], &[]))
        .unwrap();
    let users = machine.run();
    // What is in no save yet has only so much room: `saves` is called while it waits.
    let goes_on = |after: &str, for_ms: u64, saves: &mut dyn FnMut()| {
        let before = machine.done.load(Ordering::SeqCst);
        let done = || machine.done.load(Ordering::SeqCst) - before;
        std::thread::sleep(Duration::from_millis(for_ms));
        // A busy server may not have let it run yet.
        let began = Instant::now();
        while done() <= for_ms {
            assert!(
                began.elapsed() < Duration::from_secs(5),
                "after {after} the machine goes on: {} requests",
                done()
            );
            saves();
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(!users.iter().any(JoinHandle::is_finished));
    };
    for round in 0..2 {
        goes_on("its start", 50, &mut || ());
        let mut disk = {
            let _still = machine.still.write().unwrap();
            let positions = plain.quiesce().unwrap();
            drop(plain);
            let mut disk = server.disk(None);
            assert_eq!(disk.queues(), QUEUES as u16);
            disk.activate(machine.activation(Activated::FromState, &positions, &[]))
                .unwrap();
            disk
        };
        let kept = disk.kept().unwrap();
        let mut number = 0;
        let mut copied = vec![None; (DISK / SECTOR) as usize];
        let take = |copied: &mut Vec<Option<[u8; 512]>>, writes: &[Write]| {
            for write in writes {
                for (index, data) in write.data.as_chunks::<512>().0.iter().enumerate() {
                    copied[write.sector as usize + index] = Some(*data);
                }
            }
        };
        // A full copy while the machine goes on, and the saves after it, as the saver takes them.
        let (mut from, mut run) = (0, Vec::new());
        while let Some(start) = kept.written_from(from, &mut run).unwrap() {
            assert!(!run.is_empty() && run.len() <= 1 << 20);
            let write = Write {
                disk: 0,
                sector: start,
                data: run.clone(),
            };
            take(&mut copied, &[write]);
            from = start + run.len() as u64 / SECTOR;
        }
        // As long as saves are open the volume has all that the machine was told is written, and so have the saves.
        for _ in 0..15 {
            goes_on("an open save", 5, &mut || ());
            number += 1;
            let save = save_that(true, &machine, &*kept, number);
            take(&mut copied, &save.writes);
            let _still = machine.still.write().unwrap();
            let mut memory = vec![0; MEMORY];
            machine
                .memory
                .read_slice(&mut memory, GuestAddress(0))
                .unwrap();
            exact(&memory, |sector| server.sector(sector));
            assert!(!kept.still());
        }
        number += 1;
        let save_of = save(&machine, &*kept, number);
        take(&mut copied, &save_of.writes);
        let began = Instant::now();
        while !kept.still() {
            assert!(began.elapsed() < Duration::from_secs(5), "not answered");
            std::thread::sleep(Duration::from_millis(1));
        }
        // What was under way as it closed reached the volume, or is done again.
        exact(&save_of.memory, |sector| server.sector(sector));
        let written = server.stand_in.written.load(Ordering::SeqCst);
        let mut saved = |copied: &mut Vec<_>| {
            number += 1;
            let save = save(&machine, &*kept, number);
            take(copied, &save.writes);
            kept.let_go(number);
            exact(&save.memory, |sector| {
                copied[sector as usize].unwrap_or_else(|| server.sector(sector))
            });
        };
        for _ in 0..5 {
            goes_on("a save", 10, &mut || saved(&mut copied));
            saved(&mut copied);
        }
        // The storage server goes away in the middle of it.
        server.stand_in.refusing.store(true, Ordering::SeqCst);
        let link = server.stand_in.link.lock().unwrap().take().unwrap();
        link.shutdown(std::net::Shutdown::Both).unwrap();
        std::thread::sleep(Duration::from_millis(150));
        saved(&mut copied);
        server.stand_in.refusing.store(false, Ordering::SeqCst);
        // Saved all the while: what is written and in no save yet has only so much room, and a quick machine fills it.
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(10));
            saved(&mut copied);
        }
        goes_on("the storage server came back", 20, &mut || {
            saved(&mut copied);
        });
        saved(&mut copied);
        assert_eq!(
            server.stand_in.written.load(Ordering::SeqCst),
            written,
            "the volume stands still"
        );
        if round == 1 {
            std::thread::scope(|scope| {
                let ahead = scope.spawn(|| kept.settle_ahead());
                // Nothing goes into the volume that no confirmed save has.
                std::thread::sleep(Duration::from_millis(20));
                save(&machine, &*kept, 1000)
                    .writes
                    .iter()
                    .for_each(|write| {
                        take(&mut copied, std::slice::from_ref(write));
                    });
                std::thread::sleep(Duration::from_millis(50));
                assert_eq!(server.stand_in.written.load(Ordering::SeqCst), written);
                kept.let_go(1000);
                while !ahead.is_finished() {
                    std::thread::sleep(Duration::from_millis(3));
                    saved(&mut copied);
                }
                ahead.join().unwrap().unwrap();
            });
            assert!(server.stand_in.written.load(Ordering::SeqCst) > written);
            goes_on("it is settled ahead", 30, &mut || saved(&mut copied));
            saved(&mut copied);
        }
        plain = {
            let _still = machine.still.write().unwrap();
            let positions = disk.quiesce().unwrap();
            disk.settle().unwrap();
            let mut memory = vec![0; MEMORY];
            machine
                .memory
                .read_slice(&mut memory, GuestAddress(0))
                .unwrap();
            exact(&memory, |sector| server.sector(sector));
            let lease = disk.lease().unwrap();
            let mut plain =
                VhostUserBlock::new(lease, BlockName::from("data"), QUEUES as u16).unwrap();
            plain
                .activate(machine.activation(Activated::FromState, &positions, &[]))
                .unwrap();
            plain
        };
    }
    goes_on("it is kept no more", 50, &mut || ());
    machine.end(users);
    plain.quiesce().unwrap();
    assert_eq!(
        machine.late.load(Ordering::SeqCst),
        0,
        "an interrupt was forgotten"
    );
}

/// A machine that has the disk to itself, and makes one request at a time.
struct Alone {
    server: Server,
    disk: Disk,
    machine: Arc<Machine>,
}

impl Alone {
    fn new() -> Self {
        let server = Server::start(false);
        let mut disk = server.disk(None);
        let machine = Machine::new(None);
        disk.activate(machine.activation(Activated::ByDriver, &[], &[]))
            .unwrap();
        Self {
            server,
            disk,
            machine,
        }
    }

    /// Offers a request with this header and these parts after it: how much was said used, if it was answered.
    fn ask(&self, kind: u32, sector: u64, chain: &[(u64, u32, u16)]) -> Option<u32> {
        let user = self.machine.user(0);
        user.memory.write_obj(kind, user.at(HEADERS)).unwrap();
        user.put(HEADERS + 8, sector);
        user.memory.write_obj(0xffu8, user.at(STATUSES)).unwrap();
        let used = || -> u16 { user.memory.read_obj(user.at(USED + 2)).unwrap() };
        let before = used();
        user.offer(0, chain);
        self.machine.kicks[0].write(1).unwrap();
        let until = Instant::now() + Duration::from_millis(300);
        while used() == before {
            if Instant::now() > until {
                return None;
            }
            std::thread::yield_now();
        }
        let place = USED + 4 + 8 * u64::from(before % SIZE) + 4;
        Some(user.memory.read_obj(user.at(place)).unwrap())
    }

    fn status(&self) -> u8 {
        let user = self.machine.user(0);
        user.memory.read_obj(user.at(STATUSES)).unwrap()
    }
}

#[test]
fn wrong_requests_are_treated_as_the_small_disk_treats_them() {
    let alone = Alone::new();
    let (header, status) = ((HEADERS, 16, 0), (STATUSES, 1, 2));
    let last = DISK / SECTOR - 1;
    /// What it is, the kind, the sector, the parts, how much is said used, and the status.
    type Case<'a> = (&'a str, u32, u64, &'a [(u64, u32, u16)], Option<u32>, u8);
    let cases: [Case<'_>; 14] = [
        (
            "a read of the last sector",
            0,
            last,
            &[header, (DATA, 512, 2), status],
            Some(513),
            0,
        ),
        (
            "a read past the end",
            0,
            last,
            &[header, (DATA, 1024, 2), status],
            Some(1),
            1,
        ),
        (
            "a write past the end",
            1,
            last + 1,
            &[header, (DATA, 512, 0), status],
            Some(1),
            1,
        ),
        (
            "a sector no disk has",
            0,
            u64::MAX,
            &[header, (DATA, 512, 2), status],
            Some(1),
            1,
        ),
        (
            "a read into what is only read",
            0,
            0,
            &[header, (DATA, 512, 0), status],
            Some(1),
            1,
        ),
        (
            "a write from what is written",
            1,
            0,
            &[header, (DATA, 512, 2), status],
            Some(1),
            1,
        ),
        (
            "half a sector",
            1,
            0,
            &[header, (DATA, 256, 0), status],
            Some(1),
            1,
        ),
        (
            "memory that is not there",
            0,
            0,
            &[header, (1 << 40, 512, 2), status],
            Some(1),
            1,
        ),
        (
            "a short header",
            0,
            0,
            &[(HEADERS, 12, 0), status],
            Some(0),
            0xff,
        ),
        ("no status", 0, 0, &[header, (DATA, 512, 0)], Some(0), 0xff),
        (
            "a header to be written",
            0,
            0,
            &[(HEADERS, 16, 2), status],
            Some(0),
            0xff,
        ),
        ("a kind no disk knows", 99, 0, &[header, status], Some(1), 2),
        ("a flush", 4, 0, &[header, status], Some(1), 0),
        (
            "the disk's name",
            8,
            0,
            &[header, (DATA, 20, 2), status],
            Some(21),
            0,
        ),
    ];
    for (name, kind, sector, chain, used, said) in cases {
        assert_eq!(alone.ask(kind, sector, chain), used, "{name}");
        assert_eq!(alone.status(), said, "{name}");
    }
    let user = alone.machine.user(0);
    let mut name = [0; 20];
    user.memory.read_slice(&mut name, user.at(DATA)).unwrap();
    assert_eq!(&name[..5], b"data\0");
    let kept = alone.disk.kept().unwrap();
    assert!(
        kept.shut().seal(1, false).writes.is_empty(),
        "nothing was written"
    );
    // More parts than the queue has places: it takes nothing more until the device is set up again.
    for index in 0..300u16 {
        let part = virtio_queue::desc::split::Descriptor::new(0, 512, 1, index + 1);
        let at = user.at(DATA + u64::from(index) * 16);
        user.memory.write_obj(part, at).unwrap();
    }
    assert_eq!(alone.ask(0, 0, &[(DATA, 300 * 16, 4)]), None);
    assert_eq!(alone.ask(4, 0, &[header, status]), None);
    drop(alone.server);
}

#[test]
fn a_save_has_each_write_once_and_what_the_disk_writes_into_memory_is_marked() {
    use vm_memory::bitmap::Bitmap;
    use vm_memory::{GuestMemoryBackend, GuestMemoryRegion};
    let alone = Alone::new();
    let (header, status) = ((HEADERS, 16, 0), (STATUSES, 1, 2));
    let user = alone.machine.user(0);
    let write = |fill: u8, sector: u64| {
        user.memory
            .write_slice(&[fill; 1024], user.at(DATA))
            .unwrap();
        assert_eq!(
            alone.ask(1, sector, &[header, (DATA, 1024, 0), status]),
            Some(1)
        );
    };
    write(1, 10);
    write(2, 11);
    write(3, 10);
    let kept = alone.disk.kept().unwrap();
    let writes = kept.shut().seal(1, false).writes;
    let short: Vec<_> = writes
        .iter()
        .map(|write| (write.sector, write.data[0], write.data.len()))
        .collect();
    assert_eq!(
        short,
        [(11, 2, 1024), (10, 3, 1024)],
        "the first is covered by the last"
    );
    assert!(kept.shut().seal(2, false).writes.is_empty());

    let region = user.memory.iter().next().unwrap();
    std::ops::Deref::deref(region).bitmap().reset();
    assert_eq!(
        alone.ask(0, 10, &[header, (DATA, 2048, 2), status]),
        Some(2049)
    );
    let mut read = [0; 2048];
    user.memory.read_slice(&mut read, user.at(DATA)).unwrap();
    assert_eq!([read[0], read[1023], read[1024], read[1535]], [3, 3, 2, 2]);
    assert!(read[1536..] == stamp(13, 0), "the volume's own");
    for (at, what) in [(DATA, "data"), (STATUSES, "status"), (USED, "answer")] {
        assert!(
            region.bitmap().dirty_at(at as usize),
            "the {what} is marked"
        );
    }

    // While it is shut nothing is taken, and what waits is taken after.
    let closed = kept.shut();
    assert_eq!(alone.ask(4, 0, &[header, status]), None);
    assert_eq!(alone.status(), 0xff);
    drop(closed);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(alone.status(), 0);
}

/// However much its machine writes and reads, a disk changes only so much for one save. Then it asks for the save, and goes on
/// after that.
#[test]
fn a_disk_changes_only_so_much_for_one_save() {
    let server = Server::start(false);
    let bell = Bell::default();
    let mut disk = ringing(&server.storage(), &server.at("scratch"), None, bell.clone());
    let machine = Machine::new(None);
    disk.activate(machine.activation(Activated::ByDriver, &[], &[]))
        .unwrap();
    let users = machine.run();
    let kept = disk.kept().unwrap();
    save(&machine, &*kept, 1);
    let mut before = 0;
    for number in 2..8 {
        let _ = bell.answered();
        assert!(
            bell.rings(Instant::now() + Duration::from_secs(5)),
            "it never asked for save {number}"
        );
        std::thread::sleep(Duration::from_millis(50));
        let done = machine.done.load(Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(done, machine.done.load(Ordering::SeqCst), "it went on");
        assert!(done > before, "it goes on after a save");
        before = done;
        let writes = save(&machine, &*kept, number).writes;
        let bytes: usize = writes.iter().map(|write| write.data.len()).sum();
        let most = store::CHANGES_MOST + QUEUES * (MOST * SECTOR) as usize;
        assert!(bytes > 0 && bytes <= most, "{bytes} bytes in a save");
    }
    machine.end(users);
}

/// A reboot: the same disk serves another memory, and what was written before and not sealed is in the next save.
#[test]
fn a_disk_started_anew_keeps_what_was_not_saved_yet() {
    let mut alone = Alone::new();
    let (header, status) = ((HEADERS, 16, 0), (STATUSES, 1, 2));
    assert_eq!(alone.ask(1, 5, &[header, (DATA, 512, 0), status]), Some(1));
    let kept = alone.disk.kept().unwrap();
    alone.disk.reset().end();
    assert!(kept.shut().positions().iter().all(Option::is_none));
    alone.machine = Machine::new(None);
    let activation = alone.machine.activation(Activated::ByDriver, &[], &[]);
    alone.disk.activate(activation).unwrap();
    assert_eq!(alone.ask(1, 6, &[header, (DATA, 512, 0), status]), Some(1));
    let writes = kept.shut().seal(1, false).writes;
    let sectors: Vec<_> = writes.iter().map(|write| write.sector).collect();
    assert_eq!(sectors, [5, 6]);
}

/// A machine that went on from a save: some of what a keeper handed over was written again since. Whichever way it is
/// settled, and whoever asks what was written, nothing handed over is left out.
#[test]
fn what_a_keeper_handed_over_is_settled_too() {
    let (header, status) = ((HEADERS, 16, 0), (STATUSES, 1, 2));
    for ahead in [true, false] {
        let server = Server::start(false);
        let copy = Copy::new(&server);
        let handed: Vec<_> = [(100, 300), (SECTORS + 7, 1)]
            .into_iter()
            .map(|(sector, count)| Write {
                disk: 0,
                sector,
                data: (sector..sector + count)
                    .flat_map(|at| stamp(at, 5))
                    .collect(),
            })
            .collect();
        copy.apply(&handed);
        let kept = Some((copy.data.clone(), copy.map.clone()));
        let mut disk = server.disk(kept);
        let machine = Machine::new(None);
        disk.activate(machine.activation(Activated::ByDriver, &[], &[]))
            .unwrap();
        let mut alone = Alone {
            server,
            disk,
            machine,
        };
        let mut wanted: Vec<u64> = (0..DISK / SECTOR)
            .map(|at| match at {
                100..400 | 16391 => 5,
                _ => 0,
            })
            .collect();
        let write = |alone: &Alone, wanted: &mut Vec<u64>, sector: u64, number: u64| {
            let user = alone.machine.user(0);
            let data = [stamp(sector, number), stamp(sector + 1, number)].concat();
            user.memory.write_slice(&data, user.at(DATA)).unwrap();
            let chain = [header, (DATA, 1024, 0), status];
            assert_eq!(alone.ask(1, sector, &chain), Some(1));
            wanted[sector as usize..][..2].fill(number);
        };
        // Over handed-over sectors, over their edge, and where nothing was.
        for (sector, number) in [(200, 6), (399, 7), (5000, 8)] {
            write(&alone, &mut wanted, sector, number);
        }
        let kept = alone.disk.kept().unwrap();

        let (mut from, mut run, mut copied) = (0, Vec::new(), vec![0; wanted.len()]);
        while let Some(start) = kept.written_from(from, &mut run).unwrap() {
            for (index, data) in run.as_chunks::<512>().0.iter().enumerate() {
                let at = start as usize + index;
                assert!(
                    *data == stamp(at as u64, wanted[at]),
                    "sector {at} is copied"
                );
                copied[at] = wanted[at];
            }
            from = start + run.len() as u64 / SECTOR;
        }
        assert!(copied == wanted, "a full copy has all of them");

        if ahead {
            std::thread::scope(|scope| {
                let ahead = scope.spawn(|| kept.settle_ahead());
                let mut number = 0;
                while !ahead.is_finished() {
                    number += 1;
                    drop(kept.shut().seal(number, false));
                    kept.let_go(number);
                    std::thread::sleep(Duration::from_millis(2));
                }
                ahead.join().unwrap().unwrap();
            });
            assert!(alone.server.stand_in.written.load(Ordering::SeqCst) > 0);
        }
        for (sector, number) in [(200, 9), (300, 10), (6000, 11)] {
            write(&alone, &mut wanted, sector, number);
        }
        alone.disk.quiesce().unwrap();
        alone.disk.settle().unwrap();
        for (at, number) in wanted.iter().enumerate() {
            let holds = alone.server.sector(at as u64);
            assert!(
                holds == stamp(at as u64, *number),
                "sector {at}, settled ahead: {ahead}"
            );
        }
        // The same for the worker's way, from what the keeper has alone.
        settle(
            alone.server.storage(),
            VolumeName::from(VOLUME),
            BlockName::from("data"),
            &copy.data,
            &copy.map,
        )
        .unwrap();
        for at in [100, 200, 399, SECTORS + 7] {
            assert!(alone.server.sector(at) == stamp(at, 5), "sector {at}");
        }
    }
}

/// The way back is begun a second time, by one who asks again, and is not through when the disk is settled.
#[test]
fn a_way_back_begun_twice_leaves_nothing_out() {
    let mut alone = Alone::new();
    let (header, status) = ((HEADERS, 16, 0), (STATUSES, 1, 2));
    let user = alone.machine.user(0);
    user.memory
        .write_slice(&stamp(5, 1), user.at(DATA))
        .unwrap();
    assert_eq!(alone.ask(1, 5, &[header, (DATA, 512, 0), status]), Some(1));
    let kept = alone.disk.kept().unwrap();
    std::thread::scope(|scope| {
        let ahead = scope.spawn(|| kept.settle_ahead());
        // No save is confirmed: it waits.
        std::thread::sleep(Duration::from_millis(100));
        alone.disk.quiesce().unwrap();
        alone.disk.settle().unwrap();
        assert!(alone.server.sector(5) == stamp(5, 1), "it is left out");
        drop(kept.shut().seal(1, false));
        kept.let_go(1);
        ahead.join().unwrap().unwrap();
    });
}
