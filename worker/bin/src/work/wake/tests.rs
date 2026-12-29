#![allow(clippy::unwrap_used)]

use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use super::callers::{
    Caller, Heard, Segment, Woken, checksum, heard, segment, unreachable, wake, who_has,
};

const MACHINE: Ipv4Addr = Ipv4Addr::new(10, 99, 0, 2);
const LISTENS: SocketAddrV4 = SocketAddrV4::new(MACHINE, 7000);
const PUBLIC: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 7), 443);
const CALLER: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 2), 40000);

#[test]
fn a_segment_is_read_back_as_it_was_made() {
    let frame = segment(([1; 6], [2; 6]), CALLER, LISTENS, 0x10);
    assert_eq!(frame.len(), 54);
    assert_eq!((&frame[..6], &frame[6..12]), (&[2; 6][..], &[1; 6][..]));
    // A checksum over what has the right one in it is zero.
    assert_eq!(checksum(&[&frame[14..34]]), [0, 0]);
    let pseudo = [0, 6, 0, 20];
    assert_eq!(checksum(&[&frame[26..34], &pseudo, &frame[34..]]), [0, 0]);
    let read = Segment {
        from: CALLER,
        to: LISTENS,
        acknowledged: 0,
        flags: 0x10,
        data: 0,
    };
    assert_eq!(heard(&frame), Some(Heard::Segment(read)));
    for short in 0..frame.len() - 6 {
        assert_eq!(heard(&frame[..short]), None, "{short} bytes");
    }
}

#[test]
fn the_message_quotes_the_segment_the_caller_waits_for() {
    let message = unreachable(CALLER, PUBLIC, 0x0102_0304);
    assert_eq!(message.len(), 36);
    assert_eq!(&message[..2], &[3, 1]);
    assert_eq!(checksum(&[&message]), [0, 0]);
    let quoted = &message[8..];
    assert_eq!(checksum(&[&quoted[..20]]), [0, 0]);
    assert_eq!(quoted[9], 6);
    assert_eq!(&quoted[12..16], &CALLER.ip().octets());
    assert_eq!(&quoted[16..20], &PUBLIC.ip().octets());
    assert_eq!(&quoted[20..22], &CALLER.port().to_be_bytes());
    assert_eq!(&quoted[22..24], &PUBLIC.port().to_be_bytes());
    assert_eq!(&quoted[24..28], &[1, 2, 3, 4]);
}

#[test]
fn only_an_answer_says_that_the_machine_has_its_address() {
    let mut frame = who_has([1; 6], MACHINE);
    assert_eq!(heard(&frame), None);
    frame[21] = 2;
    frame[28..32].copy_from_slice(&MACHINE.octets());
    assert_eq!(heard(&frame), Some(Heard::Address(MACHINE)));
}

/// Runs `what` in the network namespace `name`. The sockets it makes stay there.
fn inside<T: Send>(name: &str, what: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let there = std::fs::File::open(format!("/run/netns/{name}")).unwrap();
                // SAFETY: a plain system call on an open descriptor, for this thread alone.
                let entered = unsafe { libc::setns(there.as_raw_fd(), libc::CLONE_NEWNET) };
                assert_eq!(entered, 0);
                what()
            })
            .join()
            .unwrap()
    })
}

/// A caller, a machine, and between them a server whose end of the machine's net stands for the tap. Gone with the test.
struct Net {
    caller: String,
    server: String,
    machine: String,
    /// Where the caller finds the machine: a public address, or the machine's own.
    at: SocketAddrV4,
}

impl Net {
    fn new(name: &str, public: bool) -> Self {
        let of = |part: &str| format!("vxwake-{}-{name}-{part}", std::process::id());
        let net = Self {
            caller: of("c"),
            server: of("s"),
            machine: of("m"),
            at: if public { PUBLIC } else { LISTENS },
        };
        let (c, s, m) = (&net.caller, &net.server, &net.machine);
        run(&format!(
            "ip netns add {c}; ip netns add {s}; ip netns add {m}
             ip -n {s} link add card type veth peer name eth0 netns {c}
             ip -n {s} link add tap type veth peer name eth0 address 02:00:0a:63:00:02 netns {m}
             ip -n {s} link set tap address 02:00:0a:63:00:01
             ip -n {c} addr add 198.51.100.2/24 dev eth0; ip -n {c} link set eth0 up
             ip -n {s} addr add 198.51.100.1/24 dev card; ip -n {s} link set card up
             ip -n {s} addr add 10.99.0.1/24 dev tap; ip -n {s} link set tap up
             ip -n {m} addr add 10.99.0.2/24 dev eth0; ip -n {m} link set eth0 up
             ip -n {c} route add default via 198.51.100.1; ip -n {m} route add default via 10.99.0.1
             ip netns exec {s} sysctl -qw net.ipv4.ip_forward=1"
        ));
        // What a protected machine says is held back for about as long as this.
        run(&format!(
            "ip netns exec {m} tc qdisc add dev eth0 root netem delay 10ms"
        ));
        if public {
            net.rules(
                "table ip public { chain in { type nat hook prerouting priority -100; \
                 ip daddr 203.0.113.7 tcp dport 443 dnat to 10.99.0.2:7000; }; }",
            );
        }
        net
    }

    fn rules(&self, rules: &str) {
        run(&format!("ip netns exec {} nft '{rules}'", self.server));
    }

    /// Nothing from the devices named gets through from here on.
    fn cut(&self, from: &str) {
        self.rules(&format!(
            "table ip cut {{ chain through {{ type filter hook forward priority -300; iifname {{ {from} }} drop; }}; }}"
        ));
    }

    fn open(&self) {
        self.rules("delete table ip cut");
    }

    fn listener(&self) -> TcpListener {
        inside(&self.machine, || TcpListener::bind(LISTENS).unwrap())
    }

    /// Opens `count` connections, each used once: the caller's ends, and the machine's in the same order.
    fn connections(&self, count: usize) -> Vec<(TcpStream, TcpStream)> {
        let listener = self.listener();
        (0..count)
            .map(|_| {
                let mut caller = inside(&self.caller, || TcpStream::connect(self.at).unwrap());
                let mut machine = listener.accept().unwrap().0;
                for stream in [&caller, &machine] {
                    stream.set_nodelay(true).unwrap();
                    stream
                        .set_read_timeout(Some(Duration::from_secs(5)))
                        .unwrap();
                }
                ask_and_answer(&mut caller, &mut machine);
                (caller, machine)
            })
            .collect()
    }

    fn wakes(&self, callers: Vec<Caller>) -> Woken {
        inside(&self.server, || wake("tap", MACHINE, callers)).unwrap()
    }

    fn caller(&self, from: SocketAddrV4) -> Caller {
        Caller {
            from,
            port: LISTENS.port(),
            sees: vec![self.at],
        }
    }

    fn callers(&self, connections: &[(TcpStream, TcpStream)]) -> Vec<Caller> {
        connections
            .iter()
            .map(|(caller, _)| match caller.local_addr().unwrap() {
                std::net::SocketAddr::V4(from) => self.caller(from),
                other => panic!("{other} is no IPv4"),
            })
            .collect()
    }
}

impl Drop for Net {
    fn drop(&mut self) {
        for name in [&self.caller, &self.server, &self.machine] {
            let _ = Command::new("ip").args(["netns", "del", name]).status();
        }
    }
}

fn run(script: &str) {
    let done = Command::new("sh").args(["-ec", script]).output().unwrap();
    let said = String::from_utf8_lossy(&done.stderr);
    assert!(done.status.success(), "{script}: {said}");
}

fn ask_and_answer(caller: &mut TcpStream, machine: &mut TcpStream) {
    let mut heard = [0; 4];
    caller.write_all(b"asks").unwrap();
    machine.read_exact(&mut heard).unwrap();
    machine.write_all(&heard).unwrap();
    caller.read_exact(&mut heard).unwrap();
    assert_eq!(&heard, b"asks");
}

/// An outage of seven and a half seconds in which `asking` connections ask something, and `idle` ones do not. How long after its end
/// the machine heard each question, the soonest first.
fn outage(name: &str, public: bool, asking: usize, idle: usize, wakes: bool) -> Vec<Duration> {
    let net = Net::new(name, public);
    let mut connections = net.connections(asking + idle);
    let callers = net.callers(&connections);
    net.cut("card, tap");
    for (caller, machine) in &mut connections[..asking] {
        caller.write_all(b"asks").unwrap();
        machine.set_nonblocking(true).unwrap();
    }
    // The caller tried again after nearly seven, and would again after fourteen.
    std::thread::sleep(Duration::from_millis(7500));
    net.open();
    let opened = Instant::now();
    let mut after = Vec::new();
    std::thread::scope(|scope| {
        if wakes {
            scope.spawn(|| println!("{name}: {:?}", net.wakes(callers)));
        }
        let mut waiting: Vec<_> = connections[..asking].iter_mut().collect();
        while !waiting.is_empty() && opened.elapsed() < Duration::from_secs(15) {
            waiting.retain_mut(|(_, machine)| {
                match machine.read(&mut [0; 4]) {
                    Ok(4) => after.push(opened.elapsed()),
                    Err(error) if error.kind() == ErrorKind::WouldBlock => return true,
                    other => panic!("the question came as {other:?}"),
                }
                false
            });
            std::thread::sleep(Duration::from_micros(200));
        }
    });
    assert_eq!(after.len(), asking, "every question is heard");
    for (caller, machine) in &mut connections {
        machine.set_nonblocking(false).unwrap();
        assert!(caller.take_error().unwrap().is_none());
        ask_and_answer(caller, machine);
    }
    println!("{name}: first {:?}, last {:?}", after[0], after[asking - 1]);
    after
}

#[test]
#[ignore = "needs root, ip and nft; 20 seconds"]
fn who_waits_for_a_machine_sends_again_at_once() {
    std::thread::scope(|scope| {
        let runs = [
            ("plain", false, 1, 1, true),
            ("public", true, 1, 1, true),
            ("many", true, 200, 50, true),
            ("alone", true, 5, 0, false),
        ];
        let runs = runs.map(|(name, public, asking, idle, wakes)| {
            let one = scope.spawn(move || outage(name, public, asking, idle, wakes));
            (name, wakes, one)
        });
        for (name, wakes, one) in runs {
            let after = one.join().unwrap();
            let (first, last) = (after[0], after[after.len() - 1]);
            match wakes {
                true => assert!(last < Duration::from_millis(300), "{name}: {last:?}"),
                false => assert!(first > Duration::from_secs(2), "{name}: {first:?}"),
            }
        }
    });
}

#[test]
#[ignore = "needs root, ip and nft; 5 seconds"]
fn a_connection_that_is_only_being_opened_is_left_alone() {
    let net = Net::new("opening", true);
    let listener = net.listener();
    // The machine has heard of the connection, the caller has not heard of the machine.
    net.cut("tap");
    let connecting = std::thread::scope(|scope| {
        let connecting = scope.spawn(|| {
            inside(&net.caller, || {
                let raw = raw_socket_from(CALLER.port());
                (raw.connect(PUBLIC), raw)
            })
        });
        std::thread::sleep(Duration::from_millis(500));
        net.open();
        let woken = net.wakes(vec![net.caller(CALLER)]);
        assert_eq!((woken.opening, woken.told), (1, 0), "{woken:?}");
        connecting.join().unwrap()
    });
    assert!(connecting.0.is_ok(), "{:?}", connecting.0);
    listener.accept().unwrap();
}

/// A socket of a port of its own, not connected yet.
struct Unconnected(std::os::fd::OwnedFd);

fn raw_socket_from(port: u16) -> Unconnected {
    // SAFETY: socket has no memory preconditions, and the descriptor is owned at once.
    let socket = unsafe {
        std::os::fd::FromRawFd::from_raw_fd(libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0))
    };
    let socket = Unconnected(socket);
    let at = address(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port));
    // SAFETY: bind reads the address of the size it is told, which lives across the call.
    let bound = unsafe { libc::bind(socket.0.as_raw_fd(), (&raw const at).cast(), 16) };
    assert_eq!(bound, 0);
    socket
}

impl Unconnected {
    fn connect(&self, to: SocketAddrV4) -> std::io::Result<()> {
        let at = address(to);
        // SAFETY: connect reads the address of the size it is told, which lives across the call.
        match unsafe { libc::connect(self.0.as_raw_fd(), (&raw const at).cast(), 16) } {
            0 => Ok(()),
            _ => Err(std::io::Error::last_os_error()),
        }
    }
}

fn address(of: SocketAddrV4) -> libc::sockaddr_in {
    libc::sockaddr_in {
        sin_family: libc::AF_INET as u16,
        sin_port: of.port().to_be(),
        sin_addr: libc::in_addr {
            s_addr: u32::from_ne_bytes(of.ip().octets()),
        },
        sin_zero: [0; 8],
    }
}

#[test]
#[ignore = "needs root, ip and nft; 5 seconds"]
fn a_connection_in_use_is_not_disturbed() {
    let net = Net::new("used", true);
    let mut connections = net.connections(2);
    let callers = net.callers(&connections);
    let (mut asker, mut answerer) = connections.pop().unwrap();
    let (mut sender, mut taker) = connections.pop().unwrap();
    let over = AtomicBool::new(false);
    std::thread::scope(|scope| {
        // One asks and is answered all the time, the other sends as much as it can.
        let asking = scope.spawn(|| {
            let mut longest = Duration::ZERO;
            while !over.load(Ordering::SeqCst) {
                let began = Instant::now();
                ask_and_answer(&mut asker, &mut answerer);
                longest = longest.max(began.elapsed());
            }
            longest
        });
        let sending = scope.spawn(|| {
            let mut sent = 0;
            while !over.load(Ordering::SeqCst) {
                sender.write_all(&[7; 65536]).unwrap();
                sent += 65536;
            }
            sender.shutdown(std::net::Shutdown::Write).unwrap();
            sent
        });
        let taking = scope.spawn(|| {
            let (mut all, mut some) = (0, vec![0; 65536]);
            loop {
                match taker.read(&mut some).unwrap() {
                    0 => return all,
                    got => all += got,
                }
            }
        });
        for _ in 0..5 {
            println!("in use: {:?}", net.wakes(callers.clone()));
        }
        over.store(true, Ordering::SeqCst);
        let (longest, sent) = (asking.join().unwrap(), sending.join().unwrap());
        println!("in use: {sent} bytes sent, the longest answer took {longest:?}");
        assert_eq!(taking.join().unwrap(), sent);
        assert!(longest < Duration::from_millis(100), "{longest:?}");
    });
}
