//! What stands by for a machine has it exactly: a keeper's follower reads the file of its memory while the keeper writes it,
//! lays every save that comes, is cut off and begins anew, and at each save has what the machine had. And however slow a
//! follower is, its keeper is not.
#![allow(clippy::unwrap_used)]

mod common;

use std::collections::HashMap;
use std::net::TcpStream;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Dice, Image, Server, receive, send};
use virtax_keeper::machine::read;
use virtax_keeper::wire::*;

const PAGES: usize = 1024;

/// The machine's only monitor, which speaks to one keeper.
struct Monitor {
    stream: TcpStream,
    image: Image,
    at: At,
    dice: Dice,
}

impl Monitor {
    /// Connects, and sends a full copy.
    fn new(keeper: &Server) -> Self {
        let mut image = Image::new(PAGES, 1024);
        let mut dice = Dice(7);
        let names = ["a", "b", "c"].map(|name| Keeper {
            name: name.into(),
            at: keeper.at.clone(),
        });
        let open = Open {
            machine: "m".into(),
            token: "t".into(),
            term: 1,
            on: "elsewhere".into(),
            keepers: Set::of(&names),
            memory: image.memory_runs(),
            disks: image.disks(),
        };
        let mut stream = common::call(&keeper.at, &says(Kind::Open, 0, &open)).unwrap();
        assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Opened);
        for page in image.memory.chunks_mut(PAGE) {
            page[..8].copy_from_slice(&dice.roll().to_le_bytes());
        }
        image.pieces(|frame| send(&mut stream, &frame)).unwrap();
        let at = At { term: 1, save: 1 };
        let first = image.save(at, At::default(), 0, 5, 3, &mut dice);
        send(&mut stream, &first).unwrap();
        send(&mut stream, &frame(Kind::Whole, 1, &[])).unwrap();
        assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Have);
        Self {
            stream,
            image,
            at,
            dice,
        }
    }

    /// Takes a save and waits until the keeper has it.
    fn save(&mut self, pages: usize, chunks: u32) {
        let after = self.at;
        self.at.save += 1;
        let frame = self
            .image
            .save(self.at, after, after.save, pages, chunks, &mut self.dice);
        send(&mut self.stream, &frame).unwrap();
        let (head, _) = receive(&mut self.stream).unwrap();
        assert_eq!((head.kind, head.number), (Kind::Have, self.at.save));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Broken {
    Nothing,
    OneLeftOut,
    FramesFirst,
}

fn lay_frame(memory: &mut [u8], body: &[u8]) {
    let save = Save::read(body).unwrap();
    if save.head.wiped {
        memory.fill(0);
    }
    for block in save.blocks() {
        for (page, data) in block.unwrap().pages() {
            let at = page.page as usize * PAGE;
            lay(memory[at..].first_chunk_mut().unwrap(), page.chunks, data);
        }
    }
}

/// Follows until `over`, cut off and begun anew every so often. Whether what it had was ever wrong, and how often it looked.
fn follow(
    keeper: &virtax_keeper::client::Client,
    truth: &Mutex<HashMap<u64, u32>>,
    over: &AtomicBool,
    broken: Broken,
) -> (usize, usize) {
    let (mut wrong, mut looked) = (0, 0);
    let mut dice = Dice(99);
    while !over.load(Ordering::Acquire) {
        let Ok((path, _, mut stream)) = keeper.follow("m") else {
            continue;
        };
        let file = std::fs::File::open(path).unwrap();
        let mut memory = vec![0; PAGES * PAGE];
        // Slowly, so that saves are laid in the file meanwhile.
        for (number, part) in memory.chunks_mut(64 * PAGE).enumerate() {
            file.read_exact_at(part, (number * 64 * PAGE) as u64)
                .unwrap();
            std::thread::sleep(Duration::from_micros(300));
        }
        if broken == Broken::FramesFirst {
            // As one that lays what comes at once, and then what it had read of the file.
            let read_before = memory.clone();
            for _ in 0..30 {
                let (head, blocks) = read(&mut stream, MOST, || ()).unwrap();
                lay_frame(&mut memory, &blocks[HEAD..HEAD + head.length as usize]);
            }
            memory = read_before;
        }
        // The file may have had any part of the saves up to here, so only from there on is it exact.
        let had = truth.lock().unwrap().keys().max().copied().unwrap_or(0) + 1;
        for round in 0..20 + dice.below(150) {
            let Ok((head, blocks)) = read(&mut stream, MOST, || ()) else {
                break;
            };
            if broken == Broken::OneLeftOut && round == 5 {
                continue;
            }
            lay_frame(&mut memory, &blocks[HEAD..HEAD + head.length as usize]);
            if head.number < had {
                continue;
            }
            let until = Instant::now() + Duration::from_secs(5);
            let was = loop {
                if let Some(was) = truth.lock().unwrap().get(&head.number) {
                    break *was;
                }
                assert!(Instant::now() < until, "nobody knows save {}", head.number);
            };
            looked += 1;
            wrong += usize::from(crc32c::crc32c(&memory) != was);
        }
    }
    (wrong, looked)
}

fn keeper(root: &Path, port: u16) -> Server {
    let mut keeper = Server::new(root, "a", port, &["--half-mb", "16"]);
    keeper.start();
    keeper.wait();
    keeper
}

fn free_port() -> u16 {
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    free.local_addr().unwrap().port()
}

#[test]
fn a_follower_has_the_machine_exactly_at_every_save_and_a_broken_one_does_not() {
    let root = tempfile::tempdir().unwrap();
    let keeper = keeper(root.path(), free_port());
    let mut monitor = Monitor::new(&keeper);
    for broken in [Broken::Nothing, Broken::OneLeftOut, Broken::FramesFirst] {
        let truth = Arc::new(Mutex::new(HashMap::new()));
        let over = Arc::new(AtomicBool::new(false));
        let following = {
            let (client, truth, over) = (keeper.client(), truth.clone(), over.clone());
            std::thread::spawn(move || follow(&client, &truth, &over, broken))
        };
        let saves = if broken == Broken::Nothing { 4000 } else { 400 };
        for _ in 0..saves {
            let pages = 1 + monitor.dice.below(60);
            let chunks = 1 + monitor.dice.below(64) as u32;
            monitor.save(pages, chunks);
            let now = crc32c::crc32c(&monitor.image.memory);
            truth.lock().unwrap().insert(monitor.at.save, now);
        }
        over.store(true, Ordering::Release);
        // It may wait for one more.
        monitor.save(1, 1);
        let now = crc32c::crc32c(&monitor.image.memory);
        truth.lock().unwrap().insert(monitor.at.save, now);
        while !following.is_finished() {
            monitor.save(1, 1);
            let now = crc32c::crc32c(&monitor.image.memory);
            truth.lock().unwrap().insert(monitor.at.save, now);
        }
        let (wrong, looked) = following.join().unwrap();
        println!("{broken:?}: {looked} saves looked at, {wrong} wrong");
        assert!(looked > saves / 8);
        assert_eq!(wrong == 0, broken == Broken::Nothing, "{broken:?}");
    }
}

#[test]
fn a_follower_that_does_not_listen_holds_nobody_up_and_is_left() {
    let root = tempfile::tempdir().unwrap();
    let keeper = keeper(root.path(), free_port());
    let mut monitor = Monitor::new(&keeper);
    let mut time = |saves: usize| {
        let mut took: Vec<_> = (0..saves)
            .map(|_| {
                let began = Instant::now();
                monitor.save(PAGES, 64);
                began.elapsed()
            })
            .collect();
        took.sort_unstable();
        took[saves / 2]
    };
    let alone = time(60);
    let (_, _, deaf) = keeper.client().follow("m").unwrap();
    let with = time(400);
    println!(
        "a save of 4 MiB, half of it packed, takes {alone:?} alone and {with:?} beside a follower that does not listen"
    );
    assert!(with < alone * 2, "{alone:?} {with:?}");
    // It gets what was on its way, and then the end.
    let mut deaf = deaf;
    deaf.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut waited = 0;
    while let Ok((head, _)) = read(&mut deaf, MOST, || ()) {
        waited += head.length >> 20;
    }
    assert!(waited < 600, "{waited} MiB waited for it");
}
