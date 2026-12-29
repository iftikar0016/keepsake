//! Asks a machine at its tap how far each of its connections is, and has the callers send again. See the module above.

use std::collections::{BTreeSet, HashMap};
use std::io;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::time::{Duration, Instant};

/// The longest the machine is waited for until it answers at all.
const ANSWERS_WITHIN: Duration = Duration::from_secs(3);
/// How often it is asked for its address until then.
const ASKED_EVERY: Duration = Duration::from_millis(100);
/// The longest its connections are waited for.
const STANDS_WITHIN: Duration = Duration::from_millis(1500);
/// A connection that said nothing is asked once more after this long: Linux says where one stands twice a second at most.
const ASKED_AGAIN: Duration = Duration::from_millis(600);
/// When the messages go out, counted from the machine's answer, which the caller is to have first. More than once, because
/// a message is ignored while the caller's program is in a call on the socket, and the answer may take the longer way.
const ROUNDS: [Duration; 3] = [
    Duration::from_millis(1),
    Duration::from_millis(20),
    Duration::from_millis(100),
];
/// After the last round each machine's end is asked once more. A connection keeps the message as an error its program finds
/// if it looks for one, until the next acknowledgement: this brings one where nobody says anything. Later than Linux
/// needs between two answers.
const CLEARED: Duration = Duration::from_millis(600);
/// The messages of a round, one for each doubling: Linux gives a connection up after 15.
const DOUBLINGS: usize = 16;
/// So many frames are written to the tap before the machine gets a moment to read them: its queue holds a thousand.
const AT_ONCE: usize = 128;

const FIN: u8 = 0x01;
const SYN: u8 = 0x02;
const RST: u8 = 0x04;
const ACK: u8 = 0x10;

const ETHERNET: usize = 14;
const ARP: [u8; 2] = [0x08, 0x06];
const IPV4: [u8; 2] = [0x08, 0x00];
const IP: usize = 20;
const TCP: usize = 20;

/// Who has a connection open to the machine.
#[derive(Clone, Debug)]
pub struct Caller {
    pub from: SocketAddrV4,
    /// The machine's own port.
    pub port: u16,
    /// Where the caller believes the machine to be: the public address and port, more than one when it isn't known which.
    pub sees: Vec<SocketAddrV4>,
}

/// What came of it, in connections.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Woken {
    /// The caller was told to send again.
    pub told: usize,
    /// Left alone: still being opened, when the message would end them, or their callers were just heard.
    pub opening: usize,
    /// The machine said nothing of them, or does not know them.
    pub silent: usize,
    /// How long it took until the last of them was first told.
    pub within: Duration,
}

/// Has every one of `callers` send again what it waits to send to the machine with `address`, whose net is the tap.
pub fn wake(tap: &str, address: Ipv4Addr, callers: Vec<Caller>) -> io::Result<Woken> {
    let began = Instant::now();
    let tap = Tap::open(tap, address)?;
    let out = icmp()?;
    let mut woken = Woken::default();
    let mut waiting: HashMap<(SocketAddrV4, u16), Waiting> = callers
        .into_iter()
        .map(|caller| ((caller.from, caller.port), Waiting::from(caller)))
        .collect();

    // To a connection still being opened, "host unreachable" is an error its caller's program sees. So these are found
    // first: only they answer a segment without any flag, all others drop it unseen.
    tap.ask_all(&mut waiting, 0);
    waiting.retain(|_, one| one.asked);
    // What the machine says after its answer to these came after its answers to the segments. Two of them, because a machine
    // with several queues may answer the first one a save earlier.
    for _ in 0..2 {
        tap.until_it_answers(|key| {
            if let Some(one) = waiting.get_mut(&key) {
                one.opening = true;
            }
        })?;
    }
    woken.opening = waiting.values().filter(|one| one.opening).count();
    waiting.retain(|_, one| !one.opening);

    tap.ask_all(&mut waiting, ACK);
    let asked = Instant::now();
    let mut again = Some(asked + ASKED_AGAIN);
    let mut due: BTreeSet<(Instant, usize, (SocketAddrV4, u16))> = BTreeSet::new();
    let mut silent = waiting.len();
    loop {
        let now = Instant::now();
        while let Some(&(at, round, key)) = due.first()
            && at <= now
        {
            due.pop_first();
            let Some(one) = waiting.get(&key) else {
                continue;
            };
            let Some((stands, answered)) = one.stands else {
                continue;
            };
            if round == ROUNDS.len() {
                let _ = tap.send(&tap.question(key, ACK));
                continue;
            }
            if round == 0 {
                woken.told += 1;
                woken.within = began.elapsed();
            }
            for sees in &one.sees {
                let message = unreachable(key.0, *sees, stands);
                for _ in 0..DOUBLINGS {
                    // One that is lost is made up for by the next.
                    let _ = send_to(&out, &message, *key.0.ip());
                }
            }
            let after = ROUNDS.get(round + 1).copied().unwrap_or(CLEARED);
            due.insert((answered + after, round + 1, key));
        }
        if due.is_empty() && (silent == 0 || now >= asked + STANDS_WITHIN) {
            break;
        }
        if again.is_some_and(|at| at <= now) {
            again = None;
            let mut quiet: HashMap<_, _> =
                waiting.extract_if(|_, one| one.stands.is_none()).collect();
            tap.ask_all(&mut quiet, ACK);
            waiting.extend(quiet);
        }
        let next = due.first().map(|(at, ..)| *at).into_iter().chain(again);
        let until = next.fold(asked + STANDS_WITHIN, Instant::min);
        // At least a millisecond, or late rounds would keep it from sleeping.
        let wait = until.saturating_duration_since(Instant::now());
        let Some(Heard::Segment(segment)) = tap.hear(wait.max(Duration::from_millis(1)))? else {
            continue;
        };
        let key = segment.of();
        let Some(one) = waiting.get_mut(&key) else {
            continue;
        };
        let known = one.stands.is_some();
        if segment.flags & (RST | SYN) != 0 || segment.flags & ACK == 0 {
            // The machine has no such connection, or it only begins.
            waiting.remove(&key);
            silent -= usize::from(!known);
            woken.silent += usize::from(!known);
        } else if !known {
            let now = Instant::now();
            one.stands = Some((segment.acknowledged, now));
            silent -= 1;
            due.insert((now + ROUNDS[0], 0, key));
        } else if one
            .stands
            .is_some_and(|(stands, _)| stands != segment.acknowledged)
        {
            // Its caller has been heard since: it waits no more.
            waiting.remove(&key);
        }
    }
    woken.silent += silent;
    Ok(woken)
}

struct Waiting {
    sees: Vec<SocketAddrV4>,
    asked: bool,
    opening: bool,
    /// The first byte the machine has not acknowledged, and when it said so.
    stands: Option<(u32, Instant)>,
}

impl From<Caller> for Waiting {
    fn from(caller: Caller) -> Self {
        Self {
            sees: caller.sees,
            asked: false,
            opening: false,
            stands: None,
        }
    }
}

/// What the machine sent.
#[derive(Debug, PartialEq, Eq)]
pub enum Heard {
    /// It has the address asked for.
    Address(Ipv4Addr),
    Segment(Segment),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Segment {
    pub from: SocketAddrV4,
    pub to: SocketAddrV4,
    pub acknowledged: u32,
    pub flags: u8,
    pub data: usize,
}

impl Segment {
    fn of(&self) -> (SocketAddrV4, u16) {
        (self.to, self.from.port())
    }

    /// Whether a connection still being opened may have sent it.
    fn may_be_opening(&self) -> bool {
        self.flags & SYN != 0 || (self.flags & (ACK | FIN | RST) == ACK && self.data == 0)
    }
}

/// The host's end of a machine's net. What is written here the machine gets, and what it sends is heard here before any
/// program of the network's sees it.
struct Tap {
    socket: OwnedFd,
    address: Ipv4Addr,
    machine: [u8; 6],
    gateway: [u8; 6],
}

impl Tap {
    fn open(name: &str, address: Ipv4Addr) -> io::Result<Self> {
        let name = std::ffi::CString::new(name)?;
        // SAFETY: the name is a string that ends with a zero and lives across the call.
        let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
        let index = i32::try_from(index).unwrap_or_default();
        if index == 0 {
            return Err(io::Error::last_os_error());
        }
        // Of no protocol yet, so that nothing comes before the filter is there.
        let socket = socket(libc::AF_PACKET, 0)?;
        set(&socket, libc::SOL_PACKET, libc::PACKET_IGNORE_OUTGOING, &1)?;
        // Straight to the machine, past the queue and the programs that are for what others send.
        set(&socket, libc::SOL_PACKET, libc::PACKET_QDISC_BYPASS, &1)?;
        let mut only = small_segments_and_arp();
        let program = libc::sock_fprog {
            len: only.len() as u16,
            filter: only.as_mut_ptr(),
        };
        set(&socket, libc::SOL_SOCKET, libc::SO_ATTACH_FILTER, &program)?;
        // For the answers of a few thousand connections at once.
        set(&socket, libc::SOL_SOCKET, libc::SO_RCVBUFFORCE, &(4 << 20))?;
        // SAFETY: sockaddr_ll is plain integers, for which zero is a valid value.
        let mut at: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
        at.sll_family = libc::AF_PACKET as u16;
        at.sll_protocol = (libc::ETH_P_ALL as u16).to_be();
        at.sll_ifindex = index;
        let mut length = size_of::<libc::sockaddr_ll>() as libc::socklen_t;
        // SAFETY: both calls get a sockaddr_ll and its size, and it lives across them.
        let bound = unsafe {
            let there = (&raw mut at).cast::<libc::sockaddr>();
            libc::bind(socket.as_raw_fd(), there, length) == 0
                && libc::getsockname(socket.as_raw_fd(), there, &raw mut length) == 0
        };
        if !bound {
            return Err(io::Error::last_os_error());
        }
        let [a, b, c, d] = address.octets();
        let [g0, g1, g2, g3, g4, g5, ..] = at.sll_addr;
        Ok(Self {
            socket,
            address,
            // As the monitor gives it to every machine.
            machine: [0x02, 0x00, a, b, c, d],
            gateway: [g0, g1, g2, g3, g4, g5],
        })
    }

    /// Asks the machine about each connection, with a segment as if from its caller that lies outside of any window. TCP
    /// answers such a one with where it stands (RFC 9293, 3.10.7.4), and takes nothing from it.
    fn ask_all(&self, waiting: &mut HashMap<(SocketAddrV4, u16), Waiting>, flags: u8) {
        for (nth, (key, one)) in waiting.iter_mut().enumerate() {
            if nth % AT_ONCE == AT_ONCE - 1 {
                std::thread::sleep(Duration::from_millis(1));
            }
            let frame = self.question(*key, flags);
            one.asked = (0..5).any(|_| {
                let sent = self.send(&frame).is_ok();
                if !sent {
                    std::thread::sleep(Duration::from_millis(1));
                }
                sent
            });
        }
    }

    fn question(&self, (from, port): (SocketAddrV4, u16), flags: u8) -> Vec<u8> {
        let to = SocketAddrV4::new(self.address, port);
        segment((self.gateway, self.machine), from, to, flags)
    }

    /// Asks the machine for its address until it answers, and tells which connections may still be opening by what it
    /// sent before.
    fn until_it_answers(&self, mut opening: impl FnMut((SocketAddrV4, u16))) -> io::Result<()> {
        let began = Instant::now();
        let mut asked = None;
        while began.elapsed() < ANSWERS_WITHIN {
            if asked.is_none_or(|at: Instant| at.elapsed() >= ASKED_EVERY) {
                asked = Some(Instant::now());
                // One that is lost is asked again.
                let _ = self.send(&who_has(self.gateway, self.address));
            }
            match self.hear(ASKED_EVERY)? {
                Some(Heard::Address(address)) if address == self.address => return Ok(()),
                Some(Heard::Segment(segment)) if segment.may_be_opening() => opening(segment.of()),
                Some(_) | None => {}
            }
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the machine does not answer at its tap",
        ))
    }

    fn send(&self, frame: &[u8]) -> io::Result<()> {
        // SAFETY: send reads the frame's bytes, which live across the call.
        let sent = unsafe {
            libc::send(
                self.socket.as_raw_fd(),
                frame.as_ptr().cast(),
                frame.len(),
                libc::MSG_DONTWAIT,
            )
        };
        done(sent)
    }

    /// The next thing the machine sends within `wait`.
    fn hear(&self, wait: Duration) -> io::Result<Option<Heard>> {
        let mut ready = libc::pollfd {
            fd: self.socket.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let wait = i32::try_from(wait.as_millis()).unwrap_or(i32::MAX);
        // SAFETY: poll gets one pollfd, which lives across the call.
        if unsafe { libc::poll(&raw mut ready, 1, wait) } <= 0 {
            return Ok(None);
        }
        let mut frame = [0; 256];
        // SAFETY: recv writes at most the buffer's length into it, which lives across the call.
        let got = unsafe {
            libc::recv(
                self.socket.as_raw_fd(),
                frame.as_mut_ptr().cast(),
                frame.len(),
                libc::MSG_DONTWAIT,
            )
        };
        match usize::try_from(got) {
            Ok(got) => Ok(frame.get(..got).and_then(heard)),
            Err(_) => match io::Error::last_os_error() {
                error if error.kind() == io::ErrorKind::WouldBlock => Ok(None),
                error if error.kind() == io::ErrorKind::Interrupted => Ok(None),
                error => Err(error),
            },
        }
    }
}

fn done(sent: isize) -> io::Result<()> {
    match sent {
        0.. => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

fn socket(family: i32, protocol: i32) -> io::Result<OwnedFd> {
    // SAFETY: socket has no memory preconditions.
    let raw = unsafe { libc::socket(family, libc::SOCK_RAW | libc::SOCK_CLOEXEC, protocol) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: raw is a descriptor just made and owned by nothing else.
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn set<T>(socket: &OwnedFd, level: i32, option: i32, value: &T) -> io::Result<()> {
    // SAFETY: setsockopt reads the value of the size it is told, which lives across the call.
    let set = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            option,
            std::ptr::from_ref(value).cast(),
            size_of::<T>() as libc::socklen_t,
        )
    };
    done(set as isize)
}

/// A socket for messages from this host. The kernel writes the IP header, with the address this host has toward the caller:
/// any router on the way may send such a message.
fn icmp() -> io::Result<OwnedFd> {
    socket(libc::AF_INET, libc::IPPROTO_ICMP)
}

fn send_to(out: &OwnedFd, message: &[u8], to: Ipv4Addr) -> io::Result<()> {
    // SAFETY: sockaddr_in is plain integers, for which zero is a valid value.
    let mut at: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    at.sin_family = libc::AF_INET as u16;
    at.sin_addr.s_addr = u32::from_ne_bytes(to.octets());
    // SAFETY: sendto reads the message and the address with the sizes it is told, and both live across the call.
    let sent = unsafe {
        libc::sendto(
            out.as_raw_fd(),
            message.as_ptr().cast(),
            message.len(),
            libc::MSG_DONTWAIT,
            (&raw const at).cast(),
            size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
    };
    done(sent)
}

/// Lets through ARP, and TCP without much data: a busy machine's stream is not copied here.
fn small_segments_and_arp() -> [libc::sock_filter; 9] {
    const LOAD_2: u16 = (libc::BPF_LD | libc::BPF_H | libc::BPF_ABS) as u16;
    const LOAD_1: u16 = (libc::BPF_LD | libc::BPF_B | libc::BPF_ABS) as u16;
    const EQUAL: u16 = (libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K) as u16;
    const GREATER: u16 = (libc::BPF_JMP | libc::BPF_JGT | libc::BPF_K) as u16;
    const RETURN: u16 = (libc::BPF_RET | libc::BPF_K) as u16;
    let one = |code, jt, jf, k| libc::sock_filter { code, jt, jf, k };
    [
        one(LOAD_2, 0, 0, 12),
        one(EQUAL, 5, 0, 0x0806),
        one(EQUAL, 0, 5, 0x0800),
        one(LOAD_1, 0, 0, 23),
        one(EQUAL, 0, 3, libc::IPPROTO_TCP as u32),
        one(LOAD_2, 0, 0, 16),
        one(GREATER, 1, 0, 160),
        one(RETURN, 0, 0, 256),
        one(RETURN, 0, 0, 0),
    ]
}

/// The Internet checksum over `parts`, each of an even length.
pub fn checksum(parts: &[&[u8]]) -> [u8; 2] {
    let mut sum: u32 = parts
        .iter()
        .flat_map(|part| part.as_chunks().0)
        .map(|two| u32::from(u16::from_be_bytes(*two)))
        .sum();
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    (!(sum as u16)).to_be_bytes()
}

fn ip_header(from: Ipv4Addr, to: Ipv4Addr) -> [u8; IP] {
    let mut header = [0; IP];
    header[0] = 0x45;
    header[2..4].copy_from_slice(&((IP + TCP) as u16).to_be_bytes());
    // Not to be taken apart, as TCP sends.
    header[6] = 0x40;
    header[8] = 64;
    header[9] = libc::IPPROTO_TCP as u8;
    header[12..16].copy_from_slice(&from.octets());
    header[16..20].copy_from_slice(&to.octets());
    let sum = checksum(&[&header]);
    header[10..12].copy_from_slice(&sum);
    header
}

/// A frame with a TCP segment without data and with `flags`, its numbers all zero.
pub fn segment(
    (gateway, machine): ([u8; 6], [u8; 6]),
    from: SocketAddrV4,
    to: SocketAddrV4,
    flags: u8,
) -> Vec<u8> {
    let mut tcp = [0; TCP];
    tcp[0..2].copy_from_slice(&from.port().to_be_bytes());
    tcp[2..4].copy_from_slice(&to.port().to_be_bytes());
    tcp[12] = ((TCP / 4) as u8) << 4;
    tcp[13] = flags;
    let sum = checksum(&[
        &from.ip().octets(),
        &to.ip().octets(),
        &[0, libc::IPPROTO_TCP as u8, 0, TCP as u8],
        &tcp,
    ]);
    tcp[16..18].copy_from_slice(&sum);
    [
        &machine[..],
        &gateway,
        &IPV4,
        &ip_header(*from.ip(), *to.ip()),
        &tcp,
    ]
    .concat()
}

/// Asks who has `address`, in the name of nobody (RFC 5227), so that the machine learns no wrong neighbour from it.
pub fn who_has(gateway: [u8; 6], address: Ipv4Addr) -> Vec<u8> {
    [
        &[0xff; 6][..],
        &gateway,
        &ARP,
        &[0, 1, 8, 0, 6, 4, 0, 1],
        &gateway,
        &[0; 4],
        &[0; 6],
        &address.octets(),
    ]
    .concat()
}

/// "Host unreachable", about the segment `from` sent to `to` that begins at `sequence`.
pub fn unreachable(from: SocketAddrV4, to: SocketAddrV4, sequence: u32) -> Vec<u8> {
    const UNREACHABLE: u8 = 3;
    const HOST: u8 = 1;
    let mut message = [
        &[UNREACHABLE, HOST, 0, 0, 0, 0, 0, 0][..],
        &ip_header(*from.ip(), *to.ip()),
        &from.port().to_be_bytes(),
        &to.port().to_be_bytes(),
        &sequence.to_be_bytes(),
    ]
    .concat();
    let sum = checksum(&[&message]);
    message[2..4].copy_from_slice(&sum);
    message
}

/// Reads a frame the machine sent; none for what is of no use here, whatever it is.
pub fn heard(frame: &[u8]) -> Option<Heard> {
    let two = |bytes: &[u8], at: usize| Some(u16::from_be_bytes(*bytes.get(at..)?.first_chunk()?));
    let four = |bytes: &[u8], at: usize| bytes.get(at..)?.first_chunk::<4>().copied();
    let inside = frame.get(ETHERNET..)?;
    match *frame.get(12..)?.first_chunk()? {
        ARP => (two(inside, 6)? == 2).then_some(Heard::Address(four(inside, 14)?.into())),
        IPV4 => {
            let header = usize::from(inside.first()? & 0x0f) * 4;
            let fragment = two(inside, 6)? & 0x3fff != 0;
            if header < IP || fragment || i32::from(*inside.get(9)?) != libc::IPPROTO_TCP {
                return None;
            }
            let tcp = inside.get(header..)?;
            let options = usize::from(tcp.get(12)? >> 4) * 4;
            Some(Heard::Segment(Segment {
                from: SocketAddrV4::new(four(inside, 12)?.into(), two(tcp, 0)?),
                to: SocketAddrV4::new(four(inside, 16)?.into(), two(tcp, 2)?),
                acknowledged: u32::from_be_bytes(four(tcp, 8)?),
                flags: *tcp.get(13)?,
                data: usize::from(two(inside, 2)?).checked_sub(header + options)?,
            }))
        }
        _ => None,
    }
}
