//! How long a save takes from its last byte to its `Have`, on a real disk: `cargo test --test speed -- --ignored --nocapture`
//! VIRTAX_TRY_PAST_MB: with so much of a past, 1024 unless said otherwise. VIRTAX_TRY_ONLY: only what has this in its name.
//! VIRTAX_TRY_DISK: a directory on another disk. VIRTAX_TRY_SECONDS: how long each lasts, 15 unless said otherwise.
//! VIRTAX_TRY_MACHINE_MB: how much memory the machine has, 1024 unless said otherwise.

#![allow(clippy::unwrap_used)]

mod common;

use std::time::{Duration, Instant};

use common::{Dice, Image, Server, receive, send};
use virtax_keeper::wire::*;

fn ticks(pid: u32) -> u64 {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let after: Vec<&str> = stat
        .rsplit(')')
        .next()
        .unwrap()
        .split_whitespace()
        .collect();
    after[11].parse::<u64>().unwrap() + after[12].parse::<u64>().unwrap()
}

/// The bytes it had the disks write.
fn written(pid: u32) -> u64 {
    let io = std::fs::read_to_string(format!("/proc/{pid}/io")).unwrap();
    let line = io
        .lines()
        .find_map(|line| line.strip_prefix("write_bytes: "));
    line.unwrap().parse().unwrap()
}

#[test]
#[ignore = "a measurement"]
fn a_save_of_300_kb() {
    let on = std::env::var("VIRTAX_TRY_DISK").unwrap_or(env!("CARGO_TARGET_TMPDIR").into());
    let past = std::env::var("VIRTAX_TRY_PAST_MB").unwrap_or("1024".into());
    let seconds = std::env::var("VIRTAX_TRY_SECONDS").map_or(15, |of| of.parse().unwrap());
    let root = tempfile::tempdir_in(on).unwrap();
    let mut server = Server::new(
        root.path(),
        "a",
        common::free_port(),
        &["--started-ms", "600000", "--past-mb", &past],
    );
    server.start();
    server.wait();
    let memory: usize =
        std::env::var("VIRTAX_TRY_MACHINE_MB").map_or(1024, |of| of.parse().unwrap());
    let pages = (memory << 20) / PAGE;
    let mut image = Image::new(pages, 1 << 16);
    let mut dice = Dice(7);
    let keepers = vec![Keeper {
        name: "a".into(),
        at: server.at.clone(),
    }];
    let open = Open {
        machine: "m".into(),
        token: "t".into(),
        term: 1,
        on: "a".into(),
        keepers: Set::of(&keepers),
        memory: image.memory_runs(),
        disks: image.disks(),
    };
    let mut stream = common::call(&server.at, &says(Kind::Open, 0, &open)).unwrap();
    assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Opened);
    for chunk in image.memory.chunks_mut(8) {
        chunk.copy_from_slice(&dice.roll().to_le_bytes());
    }
    let start = Instant::now();
    image.pieces(|frame| send(&mut stream, &frame)).unwrap();
    let mut at = At { term: 1, save: 1 };
    send(
        &mut stream,
        &image.save(at, At::default(), 0, 600, 8, &mut dice),
    )
    .unwrap();
    send(&mut stream, &frame(Kind::Whole, 1, &[])).unwrap();
    assert_eq!(receive(&mut stream).unwrap().0.number, 1);
    println!(
        "a full copy of {memory} MiB: {:.1} s",
        start.elapsed().as_secs_f64()
    );

    let pid = server.child.as_ref().unwrap().id();
    for (name, every, of) in [
        ("100 a second, in 128 MB of its memory", 10_000, 32 << 10),
        ("100 a second, anywhere in its memory", 10_000, pages),
        ("as fast as it goes, in 128 MB", 0, 32 << 10),
    ] {
        if std::env::var("VIRTAX_TRY_ONLY").is_ok_and(|only| !name.contains(&only)) {
            continue;
        }
        let (before, wrote) = (ticks(pid), written(pid));
        let start = Instant::now();
        let mut took = Vec::new();
        let mut size = 0;
        while start.elapsed() < Duration::from_secs(seconds) {
            let next = start + Duration::from_micros(every * took.len() as u64);
            std::thread::sleep(next.saturating_duration_since(Instant::now()));
            let after = at;
            at.save += 1;
            let bytes = image.save_in(of, at, after, after.save, 600, 8, &mut dice);
            size += bytes.len();
            send(&mut stream, &bytes).unwrap();
            let sent = Instant::now();
            let (head, _) = receive(&mut stream).unwrap();
            assert_eq!((head.kind, head.number), (Kind::Have, at.save));
            took.push(sent.elapsed().as_micros());
        }
        let count = took.len();
        let ran = ticks(pid) - before;
        let wrote = (written(pid) - wrote) as f64 / size as f64;
        let first: Vec<u128> = took.clone();
        took.sort_unstable();
        println!(
            "{name}: {count} saves of {} KB: half within {} us, 99 in 100 within {} us, the longest {} us; {} us of processor each, {wrote:.1} bytes written for each",
            size / count / 1000,
            took[count / 2],
            took[count * 99 / 100],
            took[count - 1],
            ran as usize * 10_000 / count,
        );
        let slow: Vec<_> = first
            .iter()
            .enumerate()
            .filter(|(_, took)| **took > 20_000)
            .take(8)
            .collect();
        println!("  over 20 ms: {slow:?}");
    }
    println!("{:?}", server.client().state().unwrap());
    let kept = server.client().state().unwrap()[0].past_bytes >> 20;
    let start = Instant::now();
    if let Ok((at, ..)) = server.client().moment("m", None, Duration::from_secs(60)) {
        println!(
            "the machine of {memory} MiB as of save {at:?}, from {kept} MB of past: {} ms",
            start.elapsed().as_millis()
        );
    }
    let log = std::fs::read_to_string(server.dir.join("log")).unwrap();
    let past = log.lines().filter(|line| line.contains("its past"));
    past.for_each(|line| println!("  {line}"));
    server.kill();
    let start = Instant::now();
    server.start();
    server.wait();
    println!("read back in {} ms", start.elapsed().as_millis());
    assert_eq!(server.client().state().unwrap()[0].newest, Some(at));
}
