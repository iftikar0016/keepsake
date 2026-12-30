//! Who is heard over the network, and who is not: right, wrong and missing keys, strangers, and a proof said twice.

#![allow(clippy::unwrap_used)]

mod common;

use std::io::Read;
use std::net::TcpStream;
use std::path::Path;
use std::time::{Duration, Instant};

use common::{Server, call, free_port, key, receive, send};
use virtax_keeper::proof::{Key, Unproven};
use virtax_keeper::wire::*;

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

fn a_keeper(root: &Path) -> Server {
    let mut server = Server::new(root, "a", free_port(), &["--started-ms", "600000"]);
    server.start();
    server.wait();
    server
}

/// Any word that a keeper answers.
fn a_word() -> Vec<u8> {
    let ask = Ask::Fetch {
        machine: "m".into(),
        token: "t".into(),
        after: None,
    };
    says(Kind::Ask, 0, &ask)
}

fn is_heard(server: &Server) -> bool {
    let answer = call(&server.at, &a_word()).and_then(|mut stream| Ok(receive(&mut stream)?));
    answer.is_ok_and(|(head, _)| head.kind == Kind::Answer)
}

fn calls_with(key: &Key, server: &Server) -> Option<Unproven> {
    let mut stream = TcpStream::connect(&server.at).unwrap();
    stream.set_read_timeout(Some(ms(2000))).unwrap();
    let called = key.call(&mut stream, &a_word());
    called.err().map(|error| error.downcast().unwrap())
}

fn log(server: &Server) -> String {
    std::fs::read_to_string(server.dir.join("log")).unwrap()
}

/// How often the log has these words, once it has them at all.
fn said(server: &Server, words: &str) -> usize {
    let start = Instant::now();
    loop {
        let times = log(server).matches(words).count();
        if times > 0 || start.elapsed() > ms(5000) {
            return times;
        }
        std::thread::sleep(ms(5));
    }
}

/// Reads until the keeper closes the connection; how many bytes came, and how long that took.
fn until_closed(stream: &mut TcpStream) -> (usize, Duration) {
    let start = Instant::now();
    stream.set_read_timeout(Some(ms(5000))).unwrap();
    let (mut all, mut bytes) = (0, [0; 4096]);
    loop {
        match stream.read(&mut bytes) {
            Ok(0) => break,
            Ok(read) => all += read,
            Err(error) => {
                assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
                break;
            }
        }
    }
    (all, start.elapsed())
}

#[test]
fn only_who_has_the_key_is_heard() {
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let mut server = a_keeper(root.path());
    assert!(is_heard(&server));

    // Told apart by both sides, and written down once.
    let other = Key::new("another key").unwrap();
    for _ in 0..5 {
        assert_eq!(calls_with(&other, &server), Some(Unproven::Refused));
        let mut stream = TcpStream::connect(&server.at).unwrap();
        Key::default().call(&mut stream, &a_word()).unwrap();
        let mut head = [0; HEAD];
        stream.read_exact(&mut head).unwrap();
        assert_eq!(Head::read(&head), Err(Broken::Asks));
    }
    assert_eq!(said(&server, "its node key is another one"), 1);
    assert_eq!(said(&server, "without the cluster's node key"), 1);
    assert!(is_heard(&server));
    assert!(!log(&server).contains("a node key"));

    // Without a key on either side all is as before, and said once. Who has one believes no keeper that has none.
    server.kill();
    let mut open = Server::new(root.path(), "open", free_port(), &[]);
    open.with_key = false;
    open.start();
    open.wait();
    let mut stream = TcpStream::connect(&open.at).unwrap();
    Key::default().call(&mut stream, &a_word()).unwrap();
    assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Answer);
    assert_eq!(said(&open, "no node key was given"), 1);
    assert_eq!(calls_with(&key(), &open), Some(Unproven::NotAsked));

    // One whose key cannot be read does not start.
    std::fs::write(server.dir.join("worker.toml"), "[common]\n").unwrap();
    server.start();
    let ended = server.child.take().unwrap().wait().unwrap();
    assert!(!ended.success());
    assert_eq!(said(&server, "has no node_key in [common]"), 1);
}

#[test]
fn strangers_keep_nobody_out() {
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let server = a_keeper(root.path());
    let connect = || TcpStream::connect(&server.at).unwrap();

    // One that says nothing, and one that says a byte now and then, as if there was always more to come.
    let mut silent = connect();
    let mut slow = connect();
    let mut hand = slow.try_clone().unwrap();
    std::thread::spawn(move || {
        while send(&mut hand, &[1]).is_ok() {
            std::thread::sleep(ms(100));
        }
    });
    for stream in [&mut silent, &mut slow] {
        let (bytes, took) = until_closed(stream);
        assert_eq!(bytes, 36, "nothing but that it asks");
        assert!(took < ms(2000), "{took:?}");
    }

    // Rubbish, however much.
    let mut rubbish = connect();
    let _ = send(&mut rubbish, &vec![0xa5; 4 << 20]);
    assert!(until_closed(&mut rubbish).1 < ms(500));

    // Far more of them than it waits for at once.
    let crowd: Vec<TcpStream> = (0..600).map(|_| connect()).collect();
    let start = Instant::now();
    assert!(is_heard(&server));
    assert!(start.elapsed() < ms(500), "{:?}", start.elapsed());
    let process = server.child.as_ref().unwrap().id();
    let threads = std::fs::read_dir(format!("/proc/{process}/task")).unwrap();
    let threads = threads.count();
    assert!(threads < 300, "{threads} threads");
    drop(crowd);
}

/// The keeper gets to a caller only once that one hung up: it writes down all the same who came without the key.
#[test]
fn who_hung_up_is_told_of_too() {
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let server = a_keeper(root.path());
    let process = server.child.as_ref().unwrap().id().cast_signed();
    // SAFETY: it is the keeper that this test started, and it has not ended.
    assert_eq!(unsafe { libc::kill(process, libc::SIGSTOP) }, 0);
    let mut stream = TcpStream::connect(&server.at).unwrap();
    send(&mut stream, &a_word()).unwrap();
    drop(stream);
    // SAFETY: as above.
    assert_eq!(unsafe { libc::kill(process, libc::SIGCONT) }, 0);
    let told = "127.0.0.1: it was started without the cluster's node key";
    assert_eq!(said(&server, told), 1);
}

/// What proved a caller, or a keeper, on one connection proves nobody on another.
#[test]
fn a_proof_is_good_for_one_connection() {
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let server = a_keeper(root.path());

    // Somebody between a caller and the keeper writes down what both say.
    let between = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = between.local_addr().unwrap().to_string();
    let caller = std::thread::spawn(move || call(&at, &a_word()).map(|_| ()));
    let (mut caller_side, _) = between.accept().unwrap();
    let mut keeper_side = TcpStream::connect(&server.at).unwrap();
    let (mut asks, mut proves) = ([0; 36], vec![0; 64 + a_word().len()]);
    keeper_side.read_exact(&mut asks).unwrap();
    send(&mut caller_side, &asks).unwrap();
    caller_side.read_exact(&mut proves).unwrap();
    send(&mut keeper_side, &proves).unwrap();
    let mut proof = [0; 32];
    keeper_side.read_exact(&mut proof).unwrap();
    send(&mut caller_side, &proof).unwrap();
    caller.join().unwrap().unwrap();
    assert_eq!(receive(&mut keeper_side).unwrap().0.kind, Kind::Answer);

    // The caller's words again.
    let mut again = TcpStream::connect(&server.at).unwrap();
    again.read_exact(&mut asks).unwrap();
    send(&mut again, &proves).unwrap();
    let mut answer = [1; 32];
    again.read_exact(&mut answer).unwrap();
    assert_eq!(answer, [0; 32]);
    assert_eq!(until_closed(&mut again).0, 0);

    // The keeper's words again, and the caller's own ones back.
    for back in [false, true] {
        let at = between.local_addr().unwrap().to_string();
        let caller = std::thread::spawn(move || call(&at, &a_word()).map(|_| ()));
        let (mut side, _) = between.accept().unwrap();
        send(&mut side, &asks).unwrap();
        side.read_exact(&mut proves).unwrap();
        send(&mut side, if back { &proves[32..64] } else { &proof }).unwrap();
        let error = caller.join().unwrap().unwrap_err();
        assert_eq!(error.downcast_ref(), Some(&Unproven::NotTheKeeper));
    }
}

/// What the proof costs: a connection, a word and its answer, with a key and without.
#[test]
#[ignore = "a measurement"]
fn what_a_proof_costs() {
    let root = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let with = a_keeper(root.path());
    let mut without = Server::new(root.path(), "open", free_port(), &[]);
    without.with_key = false;
    without.start();
    without.wait();
    for (what, server, key) in [
        ("with", &with, key()),
        ("without", &without, Key::default()),
    ] {
        let mut took: Vec<Duration> = (0..2000)
            .map(|_| {
                let start = Instant::now();
                let mut stream = TcpStream::connect(&server.at).unwrap();
                stream.set_nodelay(true).unwrap();
                key.call(&mut stream, &a_word()).unwrap();
                receive(&mut stream).unwrap();
                start.elapsed()
            })
            .collect();
        took.sort_unstable();
        println!(
            "{what} a proof: half {:?}, 99 in 100 {:?}",
            took[1000], took[1980]
        );
    }
}
