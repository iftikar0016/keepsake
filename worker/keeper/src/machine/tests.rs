//! One machine on a real directory, whose disk fails when it is told to.

#![allow(clippy::unwrap_used)]

use std::io;
use std::net::TcpListener;
use std::path::Path;

use super::*;
use crate::disk::{Dir, File};
use crate::store::About;
use crate::wire::{Changes, MOST, PAGE, PageHead, Run, SaveHead, frame, save};

/// Once it is told to, writes to the memory of the first copy take a while, and fail in this way.
struct Failing(Dir, Arc<AtomicBool>, io::ErrorKind);
struct FailingFile(Arc<dyn File>, Arc<AtomicBool>, io::ErrorKind);

impl Failing {
    fn file(&self, name: &str, file: Arc<dyn File>) -> Arc<dyn File> {
        if name == "memory.1" {
            Arc::new(FailingFile(file, self.1.clone(), self.2))
        } else {
            file
        }
    }
}

impl Place for Failing {
    fn open(&self, name: &str, through: bool) -> io::Result<Option<Arc<dyn File>>> {
        let file = self.0.open(name, through)?;
        Ok(file.map(|file| self.file(name, file)))
    }
    fn create(&self, name: &str, size: u64, through: bool) -> io::Result<Arc<dyn File>> {
        Ok(self.file(name, self.0.create(name, size, through)?))
    }
    fn remove(&self, name: &str) -> io::Result<()> {
        self.0.remove(name)
    }
    fn names(&self) -> io::Result<Vec<String>> {
        self.0.names()
    }
    fn within(&self, name: &str) -> io::Result<Arc<dyn Place>> {
        self.0.within(name)
    }
    fn clear(&self) -> io::Result<()> {
        self.0.clear()
    }
    fn hand_out(
        &self,
        to: &str,
        links: &[(String, String)],
        files: &[(String, Vec<u8>)],
    ) -> io::Result<PathBuf> {
        self.0.hand_out(to, links, files)
    }
}

impl File for FailingFile {
    fn read_at(&self, at: u64, into: &mut [u8]) -> io::Result<()> {
        self.0.read_at(at, into)
    }
    fn write_at(&self, at: u64, data: &[u8]) -> io::Result<()> {
        if self.1.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(500));
            return Err(self.2.into());
        }
        self.0.write_at(at, data)
    }
    fn write_through(&self, at: u64, data: &[u8]) -> io::Result<()> {
        self.0.write_through(at, data)
    }
    fn wipe(&self) -> io::Result<()> {
        self.0.wipe()
    }
    fn ahead(&self, at: u64, length: u64) -> io::Result<()> {
        self.0.ahead(at, length)
    }
    fn sync(&self) -> io::Result<()> {
        self.0.sync()
    }
    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }
    fn copy_to(&self, to: &dyn File, step: &dyn Fn(u64, u64) -> io::Result<()>) -> io::Result<()> {
        self.0.copy_to(to, step)
    }
}

fn shape() -> Shape {
    Shape {
        memory: vec![Run {
            at: 0,
            size: 4 * PAGE as u64,
        }],
        disks: Vec::new(),
    }
}

fn a_machine(dir: &Path, fails: &Arc<AtomicBool>) -> Arc<Machine> {
    a_machine_that_fails(io::ErrorKind::Other, dir, fails)
}

fn a_machine_that_fails(how: io::ErrorKind, dir: &Path, fails: &Arc<AtomicBool>) -> Arc<Machine> {
    let place = Arc::new(Failing(
        Dir::new(dir.to_owned()).unwrap(),
        fails.clone(),
        how,
    ));
    let store = Store::read(place.clone()).unwrap().unwrap_or_else(|| {
        let about = serde_json::json!({
            "machine": "m", "token": "t", "keepers":{"keepers":[]}, "term": 1, "to": "a", "ended": false,
            "said": Shape::default(), "shape": Shape::default(), "turn": 0, "laid": null,
        });
        let about: About = serde_json::from_value(about).unwrap();
        Store::begin(place.clone(), about).unwrap()
    });
    let sizes = Sizes {
        half: 1 << 20,
        past: 4 << 20,
        room: 0,
    };
    Machine::new("m", place, store, sizes)
}

/// A connection of the monitor of term 1.
fn open(machine: &Machine) -> From {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let open = Open {
        machine: "m".into(),
        token: "t".into(),
        term: 1,
        on: "a".into(),
        keepers: Set::default(),
        memory: shape().memory,
        disks: Vec::new(),
    };
    From::Monitor(machine.open(&open, &stream).ok().unwrap().0)
}

fn at(save: u64) -> At {
    At {
        term: u64::from(save > 0),
        save,
    }
}

fn a_save(number: u64) -> Vec<u8> {
    a_save_that(false, number)
}

fn a_save_that(open: bool, number: u64) -> Vec<u8> {
    let head = SaveHead {
        term: 1,
        after: at(number - 1),
        open,
        ..SaveHead::default()
    };
    let changes = Changes::new(vec![PageHead { page: 0, chunks: 1 }], vec![7; 64]);
    save(number, &head, b"state", &[changes], &[], &[])
}

fn take(intake: &mut Intake<'_>, bytes: &[u8]) -> Result<Option<Kind>> {
    let (head, blocks) = read(&mut &*bytes, crate::wire::MOST, || ())?;
    intake.take(&head, blocks)
}

/// A full copy as of this save.
fn copy(intake: &mut Intake<'_>, number: u64) -> Result<Option<Kind>> {
    let piece = Piece {
        disk: 0,
        first: 0,
        count: 4,
        data: Some(&[5; 4 * PAGE]),
    };
    take(intake, &piece.frame(Kind::Pages))?;
    take(intake, &a_save(number))?;
    take(intake, &frame(Kind::Whole, number, &[]))
}

/// The thread that finds out must not wait for the machine while whoever holds it waits for that thread.
#[test]
fn a_disk_that_fails_while_a_copy_gets_whole_holds_nobody_up() {
    let dir = tempfile::tempdir().unwrap();
    let fails = Arc::<AtomicBool>::default();
    let machine = a_machine(dir.path(), &fails);
    let mut intake = Intake::new(&machine, open(&machine), 1, shape());
    copy(&mut intake, 1).unwrap();
    fails.store(true, Ordering::Release);
    take(&mut intake, &a_save(2)).unwrap();
    drop(intake);

    let (tell, told) = channel();
    let of = machine.clone();
    std::thread::spawn(move || {
        let mut intake = Intake::new(&of, open(&of), 1, shape());
        let _ = tell.send(copy(&mut intake, 3).is_err());
    });
    let failed = told.recv_timeout(Duration::from_secs(10));
    assert_eq!(failed, Ok(true), "it waits forever");
    let start = Instant::now();
    while !machine.is_given_up() {
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A disk that is full for a while is no loss: what was saved is in the journal, and is laid once there is room.
#[test]
fn what_is_saved_while_the_disk_is_full_is_there_once_it_has_room() {
    let dir = tempfile::tempdir().unwrap();
    let full = Arc::<AtomicBool>::default();
    let machine = a_machine_that_fails(io::ErrorKind::StorageFull, dir.path(), &full);
    let mut intake = Intake::new(&machine, open(&machine), 1, shape());
    copy(&mut intake, 1).unwrap();
    full.store(true, Ordering::Release);
    for number in 2..10 {
        let answer = take(&mut intake, &a_save(number)).unwrap();
        assert_eq!(answer, Some(Kind::Have));
    }
    drop(intake);
    std::thread::sleep(Duration::from_millis(1200));
    assert!(!machine.is_given_up(), "it counts as lost");
    let given = machine.promise(2, "b", (0, 0), For::Itself).ok().unwrap();
    assert_eq!(given.newest, Some(at(9)), "and is still promised");
    let made = full.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        made.store(false, Ordering::Release);
    });
    let handed = machine.hand_out(2).unwrap();
    let memory = std::fs::read(handed.join("memory")).unwrap();
    assert_eq!(memory[..64], [7; 64], "what was saved meanwhile");
    assert_eq!(memory[64..4 * PAGE], [5; 4 * PAGE - 64], "and before");
}

/// What a claim fetches may be of the very save that this keeper's damaged files were laid up to.
#[test]
fn a_copy_of_the_same_save_takes_the_place_of_damaged_files() {
    let dir = tempfile::tempdir().unwrap();
    let never = Arc::default();
    let machine = a_machine(dir.path(), &never);
    let mut intake = Intake::new(&machine, open(&machine), 1, shape());
    copy(&mut intake, 1).unwrap();
    drop(intake);
    drop(machine);
    let state = dir.path().join("state-0");
    let mut bytes = std::fs::read(&state).unwrap();
    bytes[40] ^= 1;
    std::fs::write(&state, bytes).unwrap();

    let machine = a_machine(dir.path(), &never);
    assert!(machine.is_damaged());
    machine.promise(2, "b", (0, 0), For::Itself).ok().unwrap();
    let mut intake = Intake::new(&machine, From::Claim, 2, shape());
    copy(&mut intake, 1).unwrap();
    machine.hand_out(2).unwrap();
    drop(intake);
    drop(machine);
    assert!(!a_machine(dir.path(), &never).is_damaged());
}

/// A copy whose connection was replaced before it was whole leaves nothing on the disk.
#[test]
fn a_copy_that_is_whole_too_late_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let machine = a_machine(dir.path(), &Arc::default());
    let mut intake = Intake::new(&machine, open(&machine), 1, shape());
    let piece = Piece {
        disk: 0,
        first: 0,
        count: 1,
        data: None,
    };
    take(&mut intake, &piece.frame(Kind::Pages)).unwrap();
    take(&mut intake, &a_save(1)).unwrap();
    open(&machine);
    assert!(take(&mut intake, &frame(Kind::Whole, 1, &[])).is_err());
    drop(intake);
    assert!(!dir.path().join("memory.1").exists());
}

/// Nobody goes on from an open save, nor claims the machine for its server's silence, not even after this keeper started
/// again. The next one that is not open changes that.
#[test]
fn an_open_save_is_nothing_to_go_on_from() {
    let dir = tempfile::tempdir().unwrap();
    let never = Arc::default();
    let says = |machine: &Machine| {
        let state = machine.state();
        assert_eq!(state.whole, machine.follow().is_ok());
        (state.newest, state.whole)
    };
    let machine = a_machine(dir.path(), &never);
    let mut intake = Intake::new(&machine, open(&machine), 1, shape());
    let piece = Piece {
        disk: 0,
        first: 0,
        count: 4,
        data: None,
    };
    take(&mut intake, &piece.frame(Kind::Pages)).unwrap();
    take(&mut intake, &a_save_that(true, 1)).unwrap();
    let have = take(&mut intake, &frame(Kind::Whole, 1, &[])).unwrap();
    assert_eq!(have, Some(Kind::Have), "it counts for its monitor");
    assert_eq!(says(&machine), (Some(at(1)), false));
    drop(intake);
    drop(machine);

    // The files are as of it.
    let machine = a_machine(dir.path(), &never);
    assert_eq!(says(&machine), (Some(at(1)), false));
    let mut intake = Intake::new(&machine, open(&machine), 1, shape());
    take(&mut intake, &a_save_that(true, 2)).unwrap();
    drop(intake);
    drop(machine);

    // It is in the journal.
    let machine = a_machine(dir.path(), &never);
    let given = machine.promise(2, "b", (0, 0), For::Itself).ok().unwrap();
    assert_eq!((given.newest, machine.newest()), (None, Some(at(2))));
    drop(machine);

    let dir = tempfile::tempdir().unwrap();
    let machine = a_machine(dir.path(), &never);
    let mut intake = Intake::new(&machine, open(&machine), 1, shape());
    take(&mut intake, &piece.frame(Kind::Pages)).unwrap();
    take(&mut intake, &a_save_that(true, 1)).unwrap();
    take(&mut intake, &frame(Kind::Whole, 1, &[])).unwrap();
    take(&mut intake, &a_save(2)).unwrap();
    drop(intake);
    assert_eq!(says(&machine), (Some(at(2)), true));
    let given = machine.promise(2, "b", (0, 0), For::Itself).ok().unwrap();
    assert_eq!(given.newest, Some(at(2)));
}

/// Each turn is twice as long as the one before, but not for a server that was gone, or whose claim came to nothing.
#[test]
fn a_server_that_was_gone_makes_no_turn_longer() {
    let dir = tempfile::tempdir().unwrap();
    let machine = a_machine(dir.path(), &Arc::default());
    let times = Times::default();
    let turn_of = |to: &str, term: u64| {
        machine.promise(term, to, (0, 0), For::Itself).ok().unwrap();
        lock(&machine.held).turn.lasts(&times)
    };
    assert_eq!(turn_of("b", 2), times.taken);
    for _ in 0..2 {
        machine.looked("b", now(), false);
    }
    assert_eq!(turn_of("c", 3), times.taken, "b had no turn");
    assert_eq!(turn_of("b", 4), 2 * times.taken, "c had one");
}

/// Another keeper that has more goes first, but only for a while, however often this one asks. That begins anew once the monitor
/// was heard again.
#[test]
fn another_keeper_goes_first_for_a_while() {
    let dir = tempfile::tempdir().unwrap();
    let machine = a_machine(dir.path(), &Arc::default());
    let times = Times {
        silence: Duration::from_millis(30),
        line: Duration::from_millis(10),
        ..Times::default()
    };
    let start = now();
    while machine.gives_way(&times) {
        assert!(now() < start + 10_000);
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(now() >= start + 50, "{} ms", now() - start);
    assert!(!machine.gives_way(&times));
    machine.hears();
    std::thread::sleep(Duration::from_millis(2));
    assert!(machine.gives_way(&times));
}

/// A save may have a gigabyte. To make room for all of that at once takes longer than a server may be silent, and nothing is
/// heard meanwhile.
#[test]
fn room_for_a_large_save_is_made_as_it_comes() {
    struct Comes<'a>(&'a [u8], usize);
    impl Read for Comes<'_> {
        fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
            self.1 = self.1.max(into.len());
            self.0.read(into)
        }
    }
    let body: Vec<u8> = (0..5 << 20).map(|at: u32| (at >> 7) as u8).collect();
    for length in [0, 1, crate::disk::BLOCK - HEAD, AT_ONCE, body.len()] {
        let sent = frame(Kind::Save, 7, &body[..length]);
        let (mut comes, mut heard) = (Comes(&sent, 0), 0);
        let (head, blocks) = read(&mut comes, MOST, || heard += 1).unwrap();
        assert_eq!((head.number, head.length), (7, length as u64));
        assert!(blocks[..sent.len()] == sent, "{length} bytes");
        assert!(blocks.len() >= Frame::room(sent.len()));
        assert!(comes.1 <= AT_ONCE, "{} bytes at once", comes.1);
        assert!(heard > length / AT_ONCE, "heard {heard} times");
    }
}
