//! A disk that forgets, for one server of the lab: a block device of the kernel's (nbd) whose other end is this program. What
//! was written and not flushed is gone at a cut, or a random part of it, and the disk stops before anybody dies.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use virtax_keeper::disk::Blocks;

use super::Dice;

const SECTOR: usize = 512;
const BLOCK: usize = 4096;
/// Of each disk. Only what is written of it takes room, twice.
pub const SIZE: usize = 768 << 20;

// include/uapi/linux/nbd.h
const SET_SOCK: libc::c_ulong = 0xab00;
const SET_BLKSIZE: libc::c_ulong = 0xab01;
const DO_IT: libc::c_ulong = 0xab03;
const DISCONNECT: libc::c_ulong = 0xab08;
const CLEAR_SOCK: libc::c_ulong = 0xab04;
const SET_SIZE_BLOCKS: libc::c_ulong = 0xab07;
const SET_FLAGS: libc::c_ulong = 0xab0a;
const HAS_FLAGS_FLUSH_AND_FUA: libc::c_ulong = 1 | 4 | 8;
const ASKED: u32 = 0x2560_9513;
const ANSWERED: u32 = 0x6744_6698;
const FUA: u32 = 1 << 16;
const GOODBYE: u32 = 2;
const EIO: u32 = 5;
const EINVAL: u32 = 22;

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Zeros that take no room until they are written.
struct Image(*mut u8);

// SAFETY: a mapping of its own, which lives as long as this.
unsafe impl Send for Image {}

impl Image {
    fn new() -> Self {
        // SAFETY: a new anonymous mapping, with no address asked for.
        let at = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                SIZE,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };
        assert_ne!(at, libc::MAP_FAILED, "no room for a disk");
        // Whoever is started from here does not get it: to prepare that takes 100 ms each time.
        // SAFETY: the mapping just made, of this size.
        assert_eq!(unsafe { libc::madvise(at, SIZE, libc::MADV_DONTFORK) }, 0);
        Self(at.cast())
    }
}

impl std::ops::Deref for Image {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: the whole mapping, borrowed as this is.
        unsafe { std::slice::from_raw_parts(self.0, SIZE) }
    }
}

impl std::ops::DerefMut for Image {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: the whole mapping, borrowed as this is.
        unsafe { std::slice::from_raw_parts_mut(self.0, SIZE) }
    }
}

impl Drop for Image {
    fn drop(&mut self) {
        // SAFETY: the mapping `new` made; nobody has it any more.
        unsafe { libc::munmap(self.0.cast(), SIZE) };
    }
}

/// What is on the disk for good, and what it was told since.
struct Platter {
    now: Image,
    flushed: Image,
    /// Of each block, the sectors in which the two may differ, one bit each, and the blocks that have any.
    differ: Vec<u8>,
    blocks: Vec<usize>,
    flushes: u64,
    /// The power is off: nothing is answered.
    stopped: bool,
    /// What was asked since, by the kernel's numbers.
    unanswered: Vec<[u8; 8]>,
    /// Whoever used it is killed: all that is asked is refused, and nothing gets on the disk any more.
    refuses: bool,
    /// What a keeper was writing as the power went, to be on the disk at once.
    on_the_way: Vec<(usize, Vec<u8>)>,
}

impl Platter {
    /// `through`: it is flushed by itself.
    fn writes(&mut self, at: usize, data: &[u8], through: bool) {
        let all = at..at + data.len();
        self.now[all.clone()].copy_from_slice(data);
        if through {
            self.flushed[all.clone()].copy_from_slice(data);
        }
        for sector in all.start / SECTOR..all.end.div_ceil(SECTOR) {
            let (block, bit) = (sector / 8, 1 << (sector % 8));
            if through {
                self.differ[block] &= !bit;
                continue;
            }
            if self.differ[block] == 0 {
                self.blocks.push(block);
            }
            self.differ[block] |= bit;
        }
    }

    fn flushes(&mut self) {
        self.flushes += 1;
        self.lasts(|_, _| true);
    }

    /// Of what was not flushed, only these sectors stay, by their block and their place in it.
    fn lasts(&mut self, mut stays: impl FnMut(usize, usize) -> bool) {
        for block in self.blocks.drain(..) {
            let differ = std::mem::take(&mut self.differ[block]);
            for sector in (0..8).filter(|sector| differ >> sector & 1 != 0) {
                let at = block * BLOCK + sector * SECTOR;
                let all = at..at + SECTOR;
                if stays(block, sector) {
                    self.flushed[all.clone()].copy_from_slice(&self.now[all]);
                } else {
                    self.now[all.clone()].copy_from_slice(&self.flushed[all]);
                }
            }
        }
    }

    /// What was not flushed is gone. With `survives` a random part of it is not: now a row of many blocks, now single sectors.
    fn forgets(&mut self, survives: Option<&mut Dice>) {
        let Some(dice) = survives else {
            return self.lasts(|_, _| false);
        };
        self.blocks.sort_unstable();
        let (mut how, mut until) = (0, 0);
        self.lasts(|block, _| {
            if block >= until {
                how = dice.below(4);
                let most = 1 << dice.below(12);
                until = block + 1 + dice.below(most) as usize;
            }
            how == 0 || how == 1 && dice.below(2) == 0
        });
    }
}

/// The device it is now, and who works for it.
struct Plugged {
    ours: UnixStream,
    serves: JoinHandle<()>,
    does: JoinHandle<()>,
    /// Held until nothing of this use of the device is left: one that is taken before then has errors of the use before.
    _alone: File,
}

/// What of a disk is there after a cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lasts {
    /// What was flushed, and no more.
    Flushed,
    /// That, and a random part of the rest.
    Part,
}

/// Two blocks of a file, each full of one number. The one is written and flushed right before a cut, the other only written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unflushed {
    /// No flush came after it.
    Gone,
    /// One did, as others flush the same disk.
    There,
    /// One came as it was written.
    Either,
}

struct Canary {
    file: File,
    through: File,
}

#[derive(Debug, Clone, Copy)]
struct Expected {
    flushed: u64,
    before: u64,
    after: u64,
    unflushed: Unflushed,
}

pub struct Disk {
    platter: Arc<Mutex<Platter>>,
    /// How many bytes it takes in a second. 0: as many as come.
    speed: Arc<AtomicU64>,
    plugged: Option<Plugged>,
    canary: Option<Canary>,
    expected: Expected,
    /// The number of its last device: each time it gets another one, because this computer may still remember the content of the
    /// one before.
    device: usize,
    at: PathBuf,
    /// How many writes that were on their way got there in part.
    pub torn: u64,
}

/// A block full of one number, at an address that a disk can read from by itself.
fn full_of(number: u64) -> Blocks {
    let mut block = Blocks::new(BLOCK);
    let words = block.as_chunks_mut::<8>().0.iter_mut();
    words.for_each(|word| *word = number.to_le_bytes());
    block
}

/// What a cut's canaries said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Proven {
    /// The flushed one was there and the other one gone.
    Forgot,
    /// The flushed one was there. The other one was too, or a part of it, as it was to be.
    Kept,
}

impl Disk {
    /// A new disk, with a file system on it, mounted at `at`.
    pub fn new(at: PathBuf, dice: &mut Dice) -> io::Result<Self> {
        std::fs::create_dir_all(&at)?;
        let platter = Platter {
            now: Image::new(),
            flushed: Image::new(),
            differ: vec![0; SIZE / BLOCK],
            blocks: Vec::new(),
            flushes: 0,
            stopped: true,
            unanswered: Vec::new(),
            refuses: false,
            on_the_way: Vec::new(),
        };
        let mut disk = Self {
            platter: Arc::new(Mutex::new(platter)),
            speed: Arc::default(),
            plugged: None,
            canary: None,
            expected: Expected {
                flushed: 0,
                before: 0,
                after: 0,
                unflushed: Unflushed::Gone,
            },
            device: dice.below(16) as usize,
            at,
            torn: 0,
        };
        let mut tries = 0;
        let device = loop {
            match disk.plugs_in() {
                Err(error) if tries < 5 && error.kind() == io::ErrorKind::TimedOut => {
                    tries += 1;
                    disk.goes()?;
                }
                plugged => break plugged?,
            }
        };
        let made = std::process::Command::new("mkfs.ext4")
            .args(["-q", "-F", "-m", "0", "-J", "size=16", "-N", "4096", "-E"])
            .arg("nodiscard,lazy_itable_init=0,lazy_journal_init=0")
            .arg(&device)
            .output()?;
        if !made.status.success() {
            return Err(io::Error::other(format!("no file system: {made:?}")));
        }
        disk.mounts(&device)?;
        let file = File::create(disk.at.join("canary"))?;
        file.write_all_at(&[0; 2 * BLOCK], 0)?;
        file.sync_all()?;
        File::open(&disk.at)?.sync_all()?;
        disk.opens_canary()?;
        Ok(disk)
    }

    /// The content of the disk as it would be read after a cut, for whoever looks for what went wrong.
    pub fn save(&self, to: &Path) -> io::Result<()> {
        let platter = lock(&self.platter);
        let file = File::create(to)?;
        file.set_len(SIZE as u64)?;
        for (number, part) in platter.flushed.chunks(1 << 16).enumerate() {
            if part.iter().any(|byte| *byte != 0) {
                file.write_all_at(part, (number << 16) as u64)?;
            }
        }
        Ok(())
    }

    /// From now on it takes in only so many bytes a second, or as many as come with 0.
    pub fn takes_in(&self, speed: u64) {
        self.speed.store(speed, Ordering::Relaxed);
    }

    /// Writes the canaries: right before the power goes.
    pub fn last_words(&mut self, number: u64) -> io::Result<()> {
        // They would have to wait for all that a slow disk was given.
        self.takes_in(0);
        // One that is not mounted yet still has those of the cut before.
        let Some(canary) = &self.canary else {
            return Ok(());
        };
        // Neither of the two flushes anything else.
        canary.through.write_all_at(&full_of(number), 0)?;
        let flushes = || lock(&self.platter).flushes;
        let before = flushes();
        canary.file.write_all_at(&full_of(number), BLOCK as u64)?;
        let after = flushes();
        self.expected = Expected {
            flushed: number,
            before,
            after,
            unflushed: Unflushed::Either,
        };
        Ok(())
    }

    /// The power is off: from here on nothing is flushed and nothing answered. Whoever waits for the disk goes on waiting.
    pub fn stops(&mut self) {
        let mut platter = lock(&self.platter);
        platter.stopped = true;
        if self.canary.is_some() {
            self.expected.unflushed = match platter.flushes {
                now if now == self.expected.before => Unflushed::Gone,
                now if now > self.expected.after => Unflushed::There,
                _ => Unflushed::Either,
            };
        }
    }

    /// Whether it stopped in the middle of a write that was to be on it at once.
    pub fn is_in_the_middle(&self) -> bool {
        !lock(&self.platter).on_the_way.is_empty()
    }

    /// Refuses all that was asked and will be, so that who waited for the disk can die. They are to be killed before.
    ///
    /// The device itself stays until nobody uses it: a kernel whose device is gone with requests on their way may crash.
    pub fn lets_go(&mut self) {
        if let Some(plugged) = &self.plugged {
            // Held, so that no answer gets into the middle of another one.
            let mut platter = lock(&self.platter);
            platter.refuses = true;
            for number in std::mem::take(&mut platter.unanswered) {
                if (&plugged.ours).write_all(&answers(number, EIO)).is_err() {
                    let _ = plugged.ours.shutdown(std::net::Shutdown::Both);
                }
            }
        }
        self.canary = None;
    }

    /// The power is back: what the canaries said. Everybody who used the disk is dead.
    pub fn comes_back(&mut self, lasts: Lasts, dice: &mut Dice) -> io::Result<Proven> {
        self.goes()?;
        {
            let mut platter = lock(&self.platter);
            platter.forgets((lasts == Lasts::Part).then_some(dice));
            for (at, data) in std::mem::take(&mut platter.on_the_way) {
                let there = platter.now[at..at + data.len()].chunks(SECTOR);
                let same = there.zip(data.chunks(SECTOR)).filter(|(a, b)| a == b);
                let same = same.count();
                self.torn += u64::from(same > 0 && same < data.len() / SECTOR);
            }
        }
        // The kernel may still look for partitions on a device whose use before is just over, and have errors of that in mind:
        // then the next one is taken. The disk itself lost nothing by that.
        let mut tries = 0;
        loop {
            let mounted = self.plugs_in().and_then(|device| self.mounts(&device));
            match mounted {
                Ok(()) => break,
                Err(error)
                    if tries < 5
                        && (error.raw_os_error() == Some(libc::EIO)
                            || error.kind() == io::ErrorKind::TimedOut) =>
                {
                    tries += 1;
                    self.goes()?;
                }
                Err(error) => return Err(error),
            }
        }
        self.opens_canary()?;
        self.is_proven(lasts)
    }

    fn is_proven(&mut self, lasts: Lasts) -> io::Result<Proven> {
        let (mut flushed, mut other) = (full_of(0), full_of(0));
        let canary = self.canary.as_ref().expect("it was just opened");
        canary.file.read_exact_at(&mut flushed, 0)?;
        canary.file.read_exact_at(&mut other, BLOCK as u64)?;
        let expected = self.expected;
        let holds = |block: &Blocks, number: u64| block[..] == full_of(number)[..];
        let wrong = |what: &str| {
            let first = |block: &Blocks| u64::from_le_bytes(*block.first_chunk().unwrap());
            Err(io::Error::other(format!(
                "the lab is wrong: {what}: {:?}, {lasts:?}, but {} and {}",
                expected,
                first(&flushed),
                first(&other)
            )))
        };
        if !holds(&flushed, expected.flushed) {
            return wrong("what was flushed is not there");
        }
        // An older number than the one of this cut: the last one that a flush came after, whichever that was.
        let is_new = holds(&other, expected.flushed);
        // Another cut before the next canaries finds the same.
        self.expected.unflushed = match is_new {
            true => Unflushed::There,
            false => Unflushed::Gone,
        };
        match (expected.unflushed, lasts) {
            (Unflushed::Gone, Lasts::Flushed) if is_new && expected.flushed != 0 => {
                wrong("what was not flushed is there")
            }
            (Unflushed::Gone, Lasts::Flushed) => Ok(Proven::Forgot),
            (Unflushed::There, _) if !is_new => wrong("a flush came after it, and it is gone"),
            _ => Ok(Proven::Kept),
        }
    }

    fn opens_canary(&mut self) -> io::Result<()> {
        let open = |flags: i32| {
            let mut options = OpenOptions::new();
            options.read(true).write(true).custom_flags(flags);
            options.open(self.at.join("canary"))
        };
        self.canary = Some(Canary {
            file: open(libc::O_DIRECT)?,
            through: open(libc::O_DIRECT | libc::O_DSYNC)?,
        });
        Ok(())
    }

    /// Takes the next device that is free, and serves it.
    fn plugs_in(&mut self) -> io::Result<PathBuf> {
        let (ours, theirs) = UnixStream::pair()?;
        for end in [&ours, &theirs] {
            let size: libc::c_int = 4 << 20;
            // SAFETY: the option is one int, which lives across the call.
            unsafe {
                libc::setsockopt(
                    end.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_SNDBUFFORCE,
                    (&raw const size).cast(),
                    size_of::<libc::c_int>() as libc::socklen_t,
                )
            };
        }
        let (platter, stream) = (self.platter.clone(), ours.try_clone()?);
        self.takes_in(0);
        let speed = self.speed.clone();
        {
            let mut platter = lock(&platter);
            platter.stopped = false;
            platter.refuses = false;
            platter.unanswered.clear();
        }
        let serves = std::thread::spawn(move || {
            let _ = serve(&platter, &speed, &stream);
            let _ = stream.shutdown(std::net::Shutdown::Both);
        });
        // Who sets a device up is the one that has it, by thread.
        let (says, hears) = std::sync::mpsc::channel();
        let after = self.device;
        let does = std::thread::spawn(move || does(after, theirs.into(), &says));
        let taken = hears.recv().map_err(io::Error::other)?;
        let (device, alone) = taken?;
        self.device = device;
        self.plugged = Some(Plugged {
            ours,
            serves,
            does,
            _alone: alone,
        });
        let about = PathBuf::from(format!("/sys/block/nbd{}", self.device));
        let began = Instant::now();
        let is_there = || {
            let size = std::fs::read_to_string(about.join("size")).unwrap_or_default();
            about.join("pid").exists() && size.trim() == (SIZE / SECTOR).to_string()
        };
        while !is_there() {
            let is_over = self
                .plugged
                .as_ref()
                .is_some_and(|it| it.does.is_finished());
            if is_over || began.elapsed() > Duration::from_secs(5) {
                let why = format!("the device does not begin, given up by the kernel: {is_over}");
                return Err(io::Error::new(io::ErrorKind::TimedOut, why));
            }
            std::thread::sleep(Duration::from_micros(200));
        }
        // A large write comes in pieces, as to most disks, and a cut may leave the first of them.
        std::fs::write(about.join("queue/max_sectors_kb"), "128")?;
        Ok(format!("/dev/nbd{}", self.device).into())
    }

    fn mounts(&self, device: &Path) -> io::Result<()> {
        let text = |path: &Path| std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        let (device, at) = (text(device), text(&self.at));
        // SAFETY: all of them are strings that end with a zero and live across the call.
        let done = unsafe {
            libc::mount(
                device.as_ptr(),
                at.as_ptr(),
                c"ext4".as_ptr(),
                libc::MS_NOATIME,
                std::ptr::null(),
            )
        };
        if done != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Takes away what is left of the device: nobody reaches it any more.
    fn goes(&mut self) -> io::Result<()> {
        self.lets_go();
        let Some(plugged) = self.plugged.take() else {
            return Ok(());
        };
        let at = std::ffi::CString::new(self.at.as_os_str().as_bytes()).unwrap();
        let began = Instant::now();
        // SAFETY: a string that ends with a zero and lives across the call.
        while unsafe { libc::umount2(at.as_ptr(), 0) } != 0 {
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                // It was not mounted yet.
                Some(libc::EINVAL) => break,
                // Somebody who died is not all gone.
                Some(libc::EBUSY) if began.elapsed() < Duration::from_secs(10) => {
                    std::thread::sleep(Duration::from_micros(500));
                }
                _ => return Err(error),
            }
        }
        // Nothing is on its way now. The kernel says goodbye to `serve`, which ends the connection.
        let device = File::open(format!("/dev/nbd{}", self.device));
        // SAFETY: it takes nothing.
        let is_told =
            device.is_ok_and(|it| unsafe { libc::ioctl(it.as_raw_fd(), DISCONNECT) } == 0);
        if !is_told {
            let _ = plugged.ours.shutdown(std::net::Shutdown::Both);
        }
        let _ = plugged.serves.join();
        let _ = plugged.does.join();
        Ok(())
    }
}

impl Drop for Disk {
    fn drop(&mut self) {
        lock(&self.platter).stopped = true;
        let _ = self.goes();
    }
}

/// Takes the first device after number `after` that nobody has, says which, and is what drives it until its connection ends.
fn does(after: usize, theirs: OwnedFd, says: &std::sync::mpsc::Sender<io::Result<(usize, File)>>) {
    let ioctl = |device: &File, what: libc::c_ulong, with: libc::c_ulong| {
        // SAFETY: each of these takes a number or nothing.
        match unsafe { libc::ioctl(device.as_raw_fd(), what, with) } {
            -1 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        }
    };
    let there = |number: &usize| Path::new(&format!("/sys/block/nbd{number}")).exists();
    let many = (0..).take_while(there).count();
    let began = Instant::now();
    let (number, device, alone) = loop {
        let mut taken = (1..=many)
            .map(|next| (after + next) % many)
            .filter_map(|number| {
                let alone = File::open(format!("/sys/block/nbd{number}")).ok()?;
                alone.try_lock().ok()?;
                let device = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(format!("/dev/nbd{number}"))
                    .ok()?;
                // Refused if somebody else has it.
                ioctl(&device, SET_SOCK, theirs.as_raw_fd() as libc::c_ulong).ok()?;
                Some((number, device, alone))
            });
        if let Some(taken) = taken.next() {
            break taken;
        }
        if began.elapsed() > Duration::from_secs(20) {
            let why = format!("none of the {many} nbd devices is free");
            let _ = says.send(Err(io::Error::other(why)));
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let set = ioctl(&device, SET_BLKSIZE, SECTOR as libc::c_ulong)
        .and_then(|()| ioctl(&device, SET_SIZE_BLOCKS, (SIZE / SECTOR) as libc::c_ulong))
        .and_then(|()| ioctl(&device, SET_FLAGS, HAS_FLAGS_FLUSH_AND_FUA));
    let is_set = set.is_ok();
    let _ = says.send(set.map(|()| (number, alone)));
    if is_set {
        let _ = ioctl(&device, DO_IT, 0);
    }
    let _ = ioctl(&device, CLEAR_SOCK, 0);
}

fn answers(number: [u8; 8], error: u32) -> [u8; 16] {
    let mut answer = [0; 16];
    answer[..4].copy_from_slice(&ANSWERED.to_be_bytes());
    answer[4..8].copy_from_slice(&error.to_be_bytes());
    answer[8..].copy_from_slice(&number);
    answer
}

/// Answers what the kernel asks, one after the other, until it says goodbye.
fn serve(platter: &Mutex<Platter>, speed: &AtomicU64, mut stream: &UnixStream) -> io::Result<()> {
    let mut asked = [0; 28];
    loop {
        stream.read_exact(&mut asked)?;
        let number = |at: usize| u32::from_be_bytes(*asked[at..].first_chunk().unwrap());
        let at = u64::from_be_bytes(*asked[16..].first_chunk().unwrap()) as usize;
        let (what, length) = (number(4), number(24) as usize);
        if number(0) != ASKED {
            return Err(io::Error::other("that is no request"));
        }
        let mut data = vec![0; if what & 0xffff == 1 { length } else { 0 }];
        stream.read_exact(&mut data)?;
        if what & 0xffff == GOODBYE {
            return Ok(());
        }
        let name = *asked[8..].first_chunk().unwrap();

        // A little at a time: it may be a fast one again meanwhile.
        let mut left = data.len() as u64;
        while left > 0 && speed.load(Ordering::Relaxed) > 0 {
            let part = left.min(4096);
            let speed = speed.load(Ordering::Relaxed).max(1);
            std::thread::sleep(Duration::from_micros(part * 1_000_000 / speed));
            left -= part;
        }

        // Held until it is answered: a disk that stopped has answered everything it took in.
        let mut platter = lock(platter);
        if platter.refuses {
            stream.write_all(&answers(name, EIO))?;
            continue;
        }
        if platter.stopped {
            platter.unanswered.push(name);
            // It was on its way as the power went: some of it may have got there, whatever it asked for.
            if what & 0xffff == 1 {
                platter.writes(at, &data, false);
                if what & FUA != 0 && length > BLOCK {
                    platter.on_the_way.push((at, data));
                }
            }
            continue;
        }
        match what & 0xffff {
            0 => {
                stream.write_all(&answers(name, 0))?;
                stream.write_all(&platter.now[at..at + length])?;
                continue;
            }
            1 => platter.writes(at, &data, what & FUA != 0),
            3 => platter.flushes(),
            _ => {
                stream.write_all(&answers(name, EINVAL))?;
                continue;
            }
        }
        stream.write_all(&answers(name, 0))?;
    }
}
