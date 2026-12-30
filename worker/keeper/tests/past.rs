//! A keeper keeps the past of a machine that is saved as fast as it goes. Moments of it are asked for meanwhile, and each is
//! compared with what the machine was at that save, byte for byte.

#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Dice, Image, Server, receive, send};
use virtax_keeper::wire::*;

const WITHIN: Duration = Duration::from_secs(20);

/// The machine at each save, as sums of all of it, by when that was taken: in these tests that is the save's number.
type Was = Arc<Mutex<BTreeMap<u64, [u32; 4]>>>;

fn sums(image: &Image) -> [u32; 4] {
    let map: Vec<u8> = image
        .map
        .iter()
        .flat_map(|word| word.to_le_bytes())
        .collect();
    [&image.memory, &image.disk, &map, &image.state].map(|part| crc32c::crc32c(part))
}

struct Runs {
    server: Server,
    stream: std::net::TcpStream,
    image: Image,
    at: At,
    dice: Dice,
    was: Was,
}

impl Runs {
    fn new(root: &std::path::Path, options: &[&str]) -> Self {
        Self::of(root, options, Image::new(1024, 4096))
    }

    fn of(root: &std::path::Path, options: &[&str], image: Image) -> Self {
        let mut server = Server::new(root, "a", common::free_port(), options);
        server.start();
        server.wait();
        let mut it = Self {
            stream: Self::open(&server, 1, &image),
            server,
            image,
            at: At::default(),
            dice: Dice(11),
            was: Was::default(),
        };
        it.copy();
        it
    }

    fn open(server: &Server, term: u64, image: &Image) -> std::net::TcpStream {
        let open = Open {
            machine: "m".into(),
            token: "t".into(),
            term,
            on: "a".into(),
            keepers: Set {
                keepers: vec![Keeper {
                    name: "a".into(),
                    at: server.at.clone(),
                }],
                ..Set::default()
            },
            memory: image.memory_runs(),
            disks: image.disks(),
        };
        let mut stream = common::call(&server.at, &says(Kind::Open, 0, &open)).unwrap();
        assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Opened);
        stream
    }

    fn frame(&mut self) -> Vec<u8> {
        let after = self.at;
        self.at.term = 1;
        self.at.save += 1;
        let (at, dice) = (self.at, &mut self.dice);
        let bytes = self.image.save(at, after, after.save, 40, 8, dice);
        // A large one is not compared with anything.
        if self.image.memory.len() == 1024 * PAGE {
            self.was.lock().unwrap().insert(at.save, sums(&self.image));
        }
        bytes
    }

    fn copy(&mut self) {
        let stream = &mut self.stream;
        self.image.pieces(|frame| send(stream, &frame)).unwrap();
        let bytes = self.frame();
        send(&mut self.stream, &bytes).unwrap();
        send(&mut self.stream, &frame(Kind::Whole, self.at.save, &[])).unwrap();
        self.has();
    }

    fn save(&mut self) {
        let bytes = self.frame();
        send(&mut self.stream, &bytes).unwrap();
        self.has();
    }

    fn has(&mut self) {
        let (head, _) = receive(&mut self.stream).unwrap();
        assert_eq!((head.kind, head.number), (Kind::Have, self.at.save));
    }

    /// Saves until the past is kept, and goes back this many saves.
    fn until_kept(&mut self) {
        let until = Instant::now() + WITHIN;
        while self.server.client().state().unwrap()[0]
            .past_since
            .is_none()
        {
            assert!(Instant::now() < until, "no past is kept");
            self.save();
        }
    }
}

/// Every moment that is asked for at random is what the machine was then. How many there were, and how long each took.
fn looks_back(server: &Server, was: &Was, over: &AtomicBool, seed: u64) -> Vec<Duration> {
    let (client, mut dice, mut took) = (server.client(), Dice(seed), Vec::new());
    while !over.load(Ordering::Acquire) {
        let since = client.state().unwrap()[0].past_since;
        let newest = *was.lock().unwrap().keys().last().unwrap();
        let Some(since) = since else { continue };
        // The newest one may not be with two keepers, as far as this one knows.
        let until = since + dice.below((newest - since).max(1) as usize) as u64;
        let start = Instant::now();
        let (at, taken, dir, held) = match client.moment("m", Some(until), WITHIN) {
            Ok(moment) => moment,
            // It went on meanwhile, and the oldest saves are gone.
            Err(error) if format!("{error:#}").contains("begins later") => continue,
            Err(error) if format!("{error:#}").contains("dropped meanwhile") => continue,
            Err(error) => panic!("{error:#}"),
        };
        took.push(start.elapsed());
        assert_eq!(taken, at.save);
        assert!(
            taken <= until && (taken == until || until >= newest - 1),
            "{taken} for {until}"
        );
        let there = sums(&Image::read(&dir));
        assert!(
            there == was.lock().unwrap()[&at.save],
            "save {at:?} is not what it was"
        );
        drop(held);
        let until = Instant::now() + WITHIN;
        while dir.exists() {
            assert!(Instant::now() < until, "what was handed out stays");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    took
}

/// In memory: this is about what is kept, and not about how long a disk takes.
fn directory() -> tempfile::TempDir {
    tempfile::tempdir_in("/dev/shm").unwrap()
}

#[test]
fn any_save_of_the_past_comes_back_byte_for_byte_while_the_machine_runs_on() {
    let root = directory();
    let options = ["--half-mb", "4", "--past-mb", "24"];
    let mut run = Runs::new(root.path(), &options);
    run.until_kept();
    let over = AtomicBool::new(false);
    let was = run.was.clone();
    let server = Server::new(root.path(), "a", 1, &[]);
    let (first, took) = std::thread::scope(|scope| {
        let looking = scope.spawn(|| looks_back(&server, &was, &over, 5));
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(8) && !looking.is_finished() {
            run.save();
            // Some hundred a second, as a machine is.
            std::thread::sleep(Duration::from_millis(1));
        }
        over.store(true, Ordering::Release);
        let first = run.server.client().state().unwrap()[0].clone();
        (first, looking.join().unwrap())
    });
    println!(
        "{} saves, {} moments of the last {} of them, the longest in {:?}; {} MB are kept, flushes {} / {} us",
        run.at.save,
        took.len(),
        run.at.save - first.past_since.unwrap(),
        took.iter().max().unwrap(),
        first.past_bytes >> 20,
        first.flush_p50_us,
        first.flush_p99_us,
    );
    assert!(took.len() >= 20, "only {}", took.len());
    let log = std::fs::read_to_string(run.server.dir.join("log")).unwrap();
    assert!(!log.contains("its past is dropped"), "{log}");
    assert!(first.past_bytes <= 48 << 20);
    let until = Instant::now() + WITHIN;
    while run.server.client().state().unwrap()[0].past_bytes > 24 << 20 {
        assert!(Instant::now() < until, "it takes more room than it may");
    }

    // Killed and back, it has the machine, and a past that begins anew.
    run.server.kill();
    run.server.start();
    run.server.wait();
    let state = run.server.client().state().unwrap()[0].clone();
    assert_eq!((state.newest, state.past_since), (Some(run.at), None));
    run.stream = Runs::open(&run.server, 1, &run.image);
    run.until_kept();
    run.save();
    let (at, _, dir, _held) = run.server.client().moment("m", None, WITHIN).unwrap();
    assert!(at.save + 1 >= run.at.save);
    assert!(sums(&Image::read(&dir)) == run.was.lock().unwrap()[&at.save]);

    // So it does after a full copy.
    run.copy();
    run.until_kept();
    let (at, ..) = run.server.client().moment("m", None, WITHIN).unwrap();
    assert!(at.save + 2 >= run.at.save);
    assert!(run.server.client().moment("m", Some(1), WITHIN).is_err());
}

/// One moment is made after the other, without a break in between, as several ask for them again and again: the past moves on all
/// the same, so that none of it is dropped, and everybody has their turn.
#[test]
fn the_past_moves_on_however_many_ask_for_moments_of_it() {
    let root = directory();
    let mut run = Runs::new(root.path(), &["--half-mb", "4", "--past-mb", "24"]);
    run.until_kept();
    let over = AtomicBool::new(false);
    let was = run.was.clone();
    let server = Server::new(root.path(), "a", 1, &[]);
    let asks = |seed| looks_back(&server, &was, &over, seed);
    let (first, took) = std::thread::scope(|scope| {
        let asks = &asks;
        let looking: Vec<_> = (1..9).map(|seed| scope.spawn(move || asks(seed))).collect();
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(8) && !looking.iter().any(|it| it.is_finished())
        {
            run.save();
            std::thread::sleep(Duration::from_millis(1));
        }
        over.store(true, Ordering::Release);
        let first = run.server.client().state().unwrap()[0].clone();
        let took: Vec<_> = looking.into_iter().map(|it| it.join().unwrap()).collect();
        (first, took)
    });
    println!(
        "{} saves, {:?} moments of the last {}, the longest in {:?}; {} MB are kept",
        run.at.save,
        took.iter().map(Vec::len).collect::<Vec<_>>(),
        run.at.save - first.past_since.unwrap(),
        took.iter().flatten().max().unwrap(),
        first.past_bytes >> 20,
    );
    let log = std::fs::read_to_string(run.server.dir.join("log")).unwrap();
    assert!(!log.contains("its past is dropped"), "{log}");
    assert!(took.iter().all(|took| took.len() >= 5));
}

/// Whoever gives a machine up waits until its keepers forgot it, and the machine stands still meanwhile: that takes no longer
/// because of what is done for its past at that moment, with rests in between.
#[test]
fn a_machine_is_forgotten_at_once_whatever_is_done_for_its_past() {
    let forgotten_after = |number: u64| {
        let root = directory();
        let mut run = if number.is_multiple_of(2) {
            Runs::new(root.path(), &["--half-mb", "8", "--past-mb", "64"])
        } else {
            // It takes longest to copy this one for its past.
            let mut image = Image::new(96 << 8, 4096);
            for page in image.memory.chunks_mut(PAGE) {
                page[0] = 1;
            }
            Runs::of(root.path(), &["--half-mb", "2", "--past-mb", "16"], image)
        };
        let until = Instant::now() + Duration::from_millis(70 * number);
        while Instant::now() < until {
            run.save();
            std::thread::sleep(Duration::from_millis(1));
        }
        // As the machine's monitor asks for it.
        let ask = Ask::Forget {
            machine: "m".into(),
            token: "t".into(),
            at: run.at,
        };
        let start = Instant::now();
        let mut stream = common::call(&run.server.at, &says(Kind::Ask, 0, &ask)).unwrap();
        let (head, body) = receive(&mut stream).unwrap();
        assert_eq!(head.kind, Kind::Answer);
        assert!(matches!(said(&body).unwrap(), Answer::Dropped));
        start.elapsed()
    };
    let forgotten_after = &forgotten_after;
    let took: Vec<_> = std::thread::scope(|scope| {
        let some = |first: u64| (0..5).map(move |more| forgotten_after(first + 6 * more));
        let all: Vec<_> = (0..6)
            .map(|first| scope.spawn(move || some(first).collect::<Vec<_>>()))
            .collect();
        all.into_iter().flat_map(|it| it.join().unwrap()).collect()
    });
    println!("forgotten after {took:?}");
    let longest = took.iter().max().unwrap();
    assert!(*longest < Duration::from_millis(500), "{longest:?}");
}

#[test]
fn a_keeper_without_room_for_the_past_keeps_the_machine() {
    let root = directory();
    let mut run = Runs::new(root.path(), &["--half-mb", "1", "--past-mb", "0"]);
    for _ in 0..200 {
        run.save();
    }
    let why = run.server.client().moment("m", None, WITHIN).unwrap_err();
    assert!(format!("{why:#}").contains("no past"), "{why:#}");
}

/// On a real file system that somebody else fills up, the past goes, and every save is taken in as before.
#[test]
#[ignore = "needs a file system of some 700 MB to itself, at VIRTAX_TRY_SMALL_DISK"]
fn on_a_disk_that_fills_up_the_past_goes_and_the_machine_is_kept() {
    let disk = std::env::var_os("VIRTAX_TRY_SMALL_DISK").expect("where it is");
    let root = tempfile::tempdir_in(disk).unwrap();
    let options = ["--half-mb", "8", "--past-mb", "100", "--room-mb", "64"];
    let mut run = Runs::new(root.path(), &options);
    let data = run.server.dir.join("data");
    let room = || virtax_keeper::disk::room(&data).unwrap() >> 20;
    let journals = || {
        let names = std::fs::read_dir(data.join("m")).unwrap();
        let names = names.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        names.filter(|name| name.starts_with("journal-")).count()
    };
    run.until_kept();
    while journals() < 8 {
        run.save();
    }
    println!("{} parts are kept, and {} MB are free", journals(), room());
    let others = std::fs::File::create(root.path().join("others")).unwrap();
    let mut size = 0;
    let mut gone = None;
    while room() > 70 {
        // A tenth of a second of a fast disk.
        size += 4 << 20;
        // SAFETY: a plain system call on a file of ours.
        let done = unsafe { libc::fallocate(std::os::fd::AsRawFd::as_raw_fd(&others), 0, 0, size) };
        assert_eq!(done, 0);
        for _ in 0..4 {
            run.save();
        }
        std::thread::sleep(Duration::from_millis(10));
        if gone.is_none() && run.server.client().state().unwrap()[0].past_since.is_none() {
            gone = Some(room());
        }
    }
    let state = run.server.client().state().unwrap()[0].clone();
    println!(
        "the past went with {gone:?} MB free; {} MB are free now",
        room()
    );
    assert!(gone.is_some_and(|left| left > 90), "{gone:?}");
    assert_eq!(
        (state.newest, state.past_since, state.full),
        (Some(run.at), None, false)
    );
    assert!(journals() <= 3, "{} parts stay", journals());
    assert!(!data.join("m/past/memory.0").exists());
}
