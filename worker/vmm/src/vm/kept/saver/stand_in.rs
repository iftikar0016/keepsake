//! A stand-in for a keeper, for tests: it follows `wire`, keeps the memory it is told in a file and the disks at hand, and can
//! be told to be slow, to close its connection, to forget what it has, or to refuse. It has no journal to go back in.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use anyhow::Context;
use virtax_keeper::proof::{Key, Unproven};
use virtax_keeper::wire::{self, At, HEAD, Head, Kind, PAGE, Piece, SECTOR, Save};

/// The cluster's node key.
pub const KEY: &str = "a node key";

/// Told of each save that a whole copy was brought up to.
pub type Check = Box<dyn Fn(&Save<'_>, &Has) -> Result<(), String> + Send + Sync>;

/// What it has of the machine.
pub struct Has {
    /// All of the machine's memory runs, one after the other.
    pub memory: File,
    /// Each sector it was told, by disk and number.
    pub disks: BTreeMap<(u16, u64), Vec<u8>>,
    pub newest: At,
    /// Nobody goes on from that one.
    pub open: bool,
    pub whole: bool,
    pub promised: u64,
    pub ended: Option<u64>,
    /// How often it was asked to forget the machine, and did.
    pub forgot: u64,
    /// Counts the monitors' connections: only the newest is heard.
    connection: u64,
    /// How often a connection went on without a full copy.
    pub went_on: u64,
    /// What was wrong, if anything was.
    pub wrong: Vec<String>,
}

impl Has {
    pub fn size(&self) -> u64 {
        self.memory.metadata().map_or(0, |file| file.len())
    }

    fn wiped(&self, size: u64) -> std::io::Result<()> {
        self.memory.set_len(0)?;
        self.memory.set_len(size)
    }

    fn told(&mut self, disk: u16, first: u64, data: &[u8]) {
        for (sector, data) in (first..).zip(data.as_chunks::<SECTOR>().0) {
            self.disks.insert((disk, sector), data.to_vec());
        }
    }
}

pub struct StandIn {
    pub at: String,
    has: Mutex<Has>,
    check: Check,
    /// Each save is written here and flushed before it is answered.
    journal: Option<File>,
    pub slow_ms: AtomicU64,
    /// It listens and answers no save, as one whose disk is full.
    pub mute: AtomicBool,
    pub refuses: AtomicBool,
    /// It does not forget the machine.
    pub remembers: AtomicBool,
    /// The longest that it heard nothing on an open connection.
    pub quiet_us: AtomicU64,
    /// The newest save it ever said to have.
    pub said: AtomicU64,
    stream: Mutex<Option<TcpStream>>,
}

fn lock<T>(what: &Mutex<T>) -> MutexGuard<'_, T> {
    what.lock().unwrap_or_else(PoisonError::into_inner)
}

impl StandIn {
    pub fn start(
        at: &str,
        directory: &Path,
        flushes: bool,
        check: Check,
    ) -> anyhow::Result<Arc<Self>> {
        let listener = TcpListener::bind(at)?;
        let at = listener.local_addr()?;
        let open = |name: &str| {
            File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(directory.join(format!("{name}-{}", at.port())))
        };
        let keeper = Arc::new(Self {
            at: at.to_string(),
            has: Mutex::new(Has {
                memory: open("memory")?,
                disks: BTreeMap::new(),
                newest: At::default(),
                open: false,
                whole: false,
                promised: 0,
                ended: None,
                forgot: 0,
                connection: 0,
                went_on: 0,
                wrong: Vec::new(),
            }),
            check,
            journal: flushes.then(|| open("journal")).transpose()?,
            slow_ms: AtomicU64::new(0),
            mute: AtomicBool::new(false),
            refuses: AtomicBool::new(false),
            remembers: AtomicBool::new(false),
            quiet_us: AtomicU64::new(0),
            said: AtomicU64::new(0),
            stream: Mutex::new(None),
        });
        let serving = keeper.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let serving = serving.clone();
                std::thread::spawn(move || {
                    if let Err(error) = serving.serve(stream)
                        && !error.is::<std::io::Error>()
                        // Its vmm ended just then, say.
                        && error.downcast_ref() != Some(&Unproven::Silent)
                    {
                        eprintln!("a stand-in: {error:#}");
                        lock(&serving.has).wrong.push(format!("{error:#}"));
                    }
                });
            }
        });
        Ok(keeper)
    }

    pub fn has(&self) -> MutexGuard<'_, Has> {
        lock(&self.has)
    }

    /// Closes the connection, wherever in a frame it is.
    pub fn cut(&self) {
        let stream = lock(&self.stream).take();
        if let Some(stream) = stream {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    /// Loses all it has, as with a new disk.
    pub fn forget(&self) {
        self.has().whole = false;
        self.cut();
    }

    /// The newest save it has, if it has the machine whole.
    pub fn newest(&self) -> Option<At> {
        let has = self.has();
        has.whole.then_some(has.newest)
    }

    /// Whether somebody could go on from what it has.
    pub fn goes_on(&self) -> bool {
        let has = self.has();
        has.whole && !has.open
    }

    /// Waits until its copy is whole and as new as `save`.
    pub fn waits_for(&self, save: u64, within: Duration) -> bool {
        let until = Instant::now() + within;
        while Instant::now() < until {
            if self.newest().is_some_and(|newest| newest.save >= save) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        false
    }

    fn asked(&self, stream: &mut TcpStream, ask: &wire::Ask) -> anyhow::Result<()> {
        let wire::Ask::Forget { at, .. } = ask else {
            anyhow::bail!("it was asked {ask:?}");
        };
        let promised = self.has().promised;
        let newest = self.newest();
        if promised > at.term {
            return self.refuse(stream);
        }
        let no =
            self.remembers.load(Ordering::Acquire) || newest.is_some_and(|newest| newest > *at);
        let answer = if no {
            wire::Answer::No {
                why: format!("{at:?} is not the last, or a stand-in was told to"),
            }
        } else {
            self.has().forgot += 1;
            self.forget();
            wire::Answer::Dropped
        };
        stream.write_all(&wire::says(Kind::Answer, 0, &answer))?;
        Ok(())
    }

    fn refuse(&self, stream: &mut TcpStream) -> anyhow::Result<()> {
        let term = self.has().promised;
        let refused = wire::Refused {
            why: "a stand-in was told to".into(),
            term,
            to: "elsewhere".into(),
        };
        stream.write_all(&wire::says(Kind::Refused, 0, &refused))?;
        Ok(())
    }

    fn serve(&self, mut stream: TcpStream) -> anyhow::Result<()> {
        stream.set_nodelay(true)?;
        Key::new(KEY)?.ask(&mut stream)?;
        stream.set_read_timeout(None)?;
        let (head, body) = hear(&mut stream)?;
        if head.kind == Kind::Ask {
            return self.asked(&mut stream, &wire::said(&body)?);
        }
        anyhow::ensure!(head.kind == Kind::Open, "it began with {:?}", head.kind);
        let open: wire::Open = wire::said(&body)?;
        let size: u64 = open.memory.iter().map(|run| run.size).sum();
        if self.refuses.load(Ordering::Acquire) || open.term < self.has().promised {
            return self.refuse(&mut stream);
        }
        let (newest, connection) = {
            let mut has = self.has();
            let before = lock(&self.stream).replace(stream.try_clone()?);
            if let Some(before) = before {
                let _ = before.shutdown(Shutdown::Both);
            }
            has.connection += 1;
            has.promised = open.term;
            has.ended = None;
            (has.whole.then_some(has.newest), has.connection)
        };
        self.said
            .fetch_max(newest.map_or(0, |at| at.save), Ordering::AcqRel);
        stream.write_all(&wire::says(Kind::Opened, 0, &wire::Opened { newest }))?;
        let mut began = false;
        // The newest save that came with a full copy that is not whole yet.
        let mut came: Option<At> = None;
        loop {
            let waits = Instant::now();
            let (head, body) = hear(&mut stream)?;
            let quiet = waits.elapsed().as_micros() as u64;
            self.quiet_us.fetch_max(quiet, Ordering::AcqRel);
            if self.refuses.load(Ordering::Acquire) {
                return self.refuse(&mut stream);
            }
            let mut has = self.has();
            if has.connection != connection {
                return Ok(());
            }
            match head.kind {
                Kind::Beat => {}
                Kind::Pages | Kind::Blocks => {
                    let piece = Piece::read(head.kind, &body)?;
                    if !began {
                        anyhow::ensure!(head.kind == Kind::Pages, "a copy began with blocks");
                        // It begins from nothing.
                        began = true;
                        has.whole = false;
                        has.disks.clear();
                        has.wiped(size)?;
                    }
                    anyhow::ensure!(!has.whole, "a piece of a copy after its end");
                    let Some(data) = piece.data else { continue };
                    if head.kind == Kind::Pages {
                        has.memory.write_all_at(data, piece.first * PAGE as u64)?;
                    } else {
                        has.told(piece.disk, piece.first, data);
                    }
                }
                Kind::Save => {
                    let save = Save::read(&body)?;
                    let at = At {
                        term: save.head.term,
                        save: head.number,
                    };
                    if at.term < has.promised {
                        drop(has);
                        return self.refuse(&mut stream);
                    }
                    let before = if has.whole {
                        has.newest
                    } else {
                        anyhow::ensure!(began, "a save where a full copy was due");
                        came.unwrap_or(save.head.after)
                    };
                    anyhow::ensure!(
                        save.head.after == before && at > before,
                        "{at:?} says it comes after {:?}, but {before:?} is the newest",
                        save.head.after
                    );
                    if !began {
                        began = true;
                        has.went_on += 1;
                    }
                    if save.head.wiped {
                        has.wiped(size)?;
                    }
                    let mut page = [0; PAGE];
                    for block in save.blocks() {
                        for (changed, data) in block?.pages() {
                            let at = changed.page * PAGE as u64;
                            anyhow::ensure!(at < size, "there is no page {}", changed.page);
                            if changed.chunks != u64::MAX {
                                has.memory.read_exact_at(&mut page, at)?;
                            }
                            wire::lay(&mut page, changed.chunks, data);
                            has.memory.write_all_at(&page, at)?;
                        }
                    }
                    for (disk, sector, data) in save.writes() {
                        has.told(disk, sector, data);
                    }
                    if let Some(mut journal) = self.journal.as_ref() {
                        if head.number.is_multiple_of(1024) {
                            journal.rewind()?;
                        }
                        journal.write_all(&body)?;
                        journal.sync_data()?;
                    }
                    has.newest = at;
                    has.open = save.head.open;
                    came = Some(at);
                    if has.whole {
                        if let Err(wrong) = (self.check)(&save, &has) {
                            has.wrong.push(format!("at {at:?}: {wrong}"));
                        }
                        drop(has);
                        self.answers(&mut stream, at.save)?;
                    }
                }
                Kind::Whole => {
                    anyhow::ensure!(
                        began && !has.whole && came.is_some_and(|came| came.save == head.number),
                        "a copy is said to be whole that isn't"
                    );
                    has.whole = true;
                    drop(has);
                    self.answers(&mut stream, head.number)?;
                }
                Kind::Set => {
                    let _: wire::Set = wire::said(&body)?;
                    stream.write_all(&wire::frame(Kind::Set, head.number, &[]))?;
                }
                Kind::End => {
                    anyhow::ensure!(
                        has.whole && has.newest.save == head.number,
                        "the last save is said to be one it hasn't"
                    );
                    has.ended = Some(head.number);
                    stream.write_all(&wire::frame(Kind::End, head.number, &[]))?;
                }
                other => anyhow::bail!("it said {other:?}"),
            }
        }
    }

    fn answers(&self, stream: &mut TcpStream, save: u64) -> anyhow::Result<()> {
        let slow = self.slow_ms.load(Ordering::Acquire);
        if slow > 0 {
            std::thread::sleep(Duration::from_millis(slow));
        }
        if !self.mute.load(Ordering::Acquire) {
            self.said.fetch_max(save, Ordering::AcqRel);
            stream.write_all(&wire::frame(Kind::Have, save, &[]))?;
        }
        Ok(())
    }
}

fn hear(stream: &mut TcpStream) -> anyhow::Result<(Head, Vec<u8>)> {
    let mut head = [0; HEAD];
    stream.read_exact(&mut head)?;
    let head = Head::read(&head).context("not a frame's head")?;
    let mut body = vec![0; usize::try_from(head.length)?];
    stream.read_exact(&mut body)?;
    head.holds(&body)?;
    Ok((head, body))
}
