//! The device against a driver laid by hand, with a pair of sockets in place of the tap: a read or write there is one packet
//! too.

use std::fs::File;
use std::io::{Read as _, Write as _};
use std::os::fd::FromRawFd;
use std::time::{Duration, Instant};

use virtio_queue::Queue;
use vm_memory::bitmap::Bitmap;
use vm_memory::{GuestAddress, GuestMemoryBackend};

use super::outbox::MOST;
use super::*;
use crate::vm::virtio::Interrupt;

const SIZE: u16 = 16;
/// Where the driver has what it gives: past both queues, a page for each buffer.
const BUFFERS: u64 = 0x10000;
const WRITE: u16 = 2;

/// The tap's side the device has, and the world's.
fn tap() -> (File, File) {
    let mut fds = [0; 2];
    let kind = libc::SOCK_SEQPACKET | libc::SOCK_NONBLOCK;
    // SAFETY: socketpair writes two descriptors into the array, which nothing else owns.
    unsafe {
        assert_eq!(
            libc::socketpair(libc::AF_UNIX, kind, 0, fds.as_mut_ptr()),
            0
        );
        (File::from_raw_fd(fds[0]), File::from_raw_fd(fds[1]))
    }
}

fn read(world: &mut File) -> Option<Vec<u8>> {
    let mut packet = vec![0; LARGEST];
    let length = world.read(&mut packet).ok()?;
    packet.truncate(length);
    Some(packet)
}

/// What a driver has of one queue.
struct Driver {
    memory: GuestMemoryMmap,
    at: u64,
    given: u16,
}

impl Driver {
    fn new(memory: &GuestMemoryMmap, at: u64) -> Self {
        Self {
            memory: memory.clone(),
            at,
            given: 0,
        }
    }

    fn queue(&self) -> Queue {
        let mut queue = Queue::new(SIZE).unwrap();
        queue.set_desc_table_address(Some(self.at as u32), Some(0));
        queue.set_avail_ring_address(Some(self.at as u32 + 0x1000), Some(0));
        queue.set_used_ring_address(Some(self.at as u32 + 0x2000), Some(0));
        queue.set_event_idx(true);
        queue.set_ready(true);
        queue
    }

    /// Gives the device one part of `length` bytes at `place`.
    fn give(&mut self, place: u64, length: u32, flags: u16) {
        let slot = self.given % SIZE;
        let descriptor = u128::from(place) | u128::from(length) << 64 | u128::from(flags) << 96;
        let table = GuestAddress(self.at + 16 * u64::from(slot));
        self.memory.write_obj(descriptor, table).unwrap();
        let place = GuestAddress(self.at + 0x1004 + 2 * u64::from(slot));
        self.memory.write_obj(slot, place).unwrap();
        self.given = self.given.wrapping_add(1);
        let index = GuestAddress(self.at + 0x1002);
        self.memory
            .store(self.given, index, Ordering::Release)
            .unwrap();
    }

    fn used(&self) -> u16 {
        let index = GuestAddress(self.at + 0x2002);
        self.memory.load(index, Ordering::Acquire).unwrap()
    }

    /// The length of the `n`th answer.
    fn answered(&self, n: u16) -> u32 {
        let place = GuestAddress(self.at + 0x2004 + 8 * u64::from(n % SIZE) + 4);
        self.memory.read_obj(place).unwrap()
    }

    fn until_used(&self, count: u16) {
        let until = Instant::now() + Duration::from_secs(5);
        while self.used() != count {
            assert!(Instant::now() < until, "{} used of {count}", self.used());
            std::thread::sleep(Duration::from_micros(100));
        }
    }
}

fn memory() -> GuestMemoryMmap {
    GuestMemoryMmap::from_ranges(&[(GuestAddress(0), 0x80000)]).unwrap()
}

fn packet(number: u32, length: usize) -> Vec<u8> {
    let mut packet = vec![number as u8; length];
    packet[..4].copy_from_slice(&number.to_be_bytes());
    packet
}

fn numbers(world: &mut File) -> Vec<u32> {
    std::iter::from_fn(|| read(world))
        .map(|packet| u32::from_be_bytes(packet[..4].try_into().unwrap()))
        .collect()
}

/// Rule 2: a packet leaves once the save after it is confirmed, never before, and in its order.
#[test]
fn a_packet_waits_for_the_save_that_knows_of_it() {
    let (ours, mut world) = tap();
    let (taps, outbox) = ([ours], Outbox::new(false));
    let write = || outbox.write(&taps, &[]);
    assert!(!outbox.put(0, packet(1, 60)), "nothing is held back yet");
    write();
    assert_eq!(numbers(&mut world), [1]);
    assert!(outbox.seal(7, false).is_empty(), "it is out already");
    assert!(outbox.put(0, packet(2, 60)));
    assert!(outbox.put(0, packet(3, 60)));
    outbox.confirmed(7);
    write();
    assert_eq!(numbers(&mut world), [0; 0], "no save knows of these");
    let sealed = outbox.seal(8, false);
    assert_eq!(sealed.len(), 2);
    assert_eq!(sealed[1].data, packet(3, 60));
    assert!(outbox.put(0, packet(4, 60)));
    let _ = outbox.seal(9, false);
    assert!(outbox.put(0, packet(5, 60)));
    write();
    assert_eq!(
        numbers(&mut world),
        [0; 0],
        "no save after them is confirmed"
    );
    outbox.confirmed(8);
    write();
    assert_eq!(numbers(&mut world), [2, 3]);
    outbox.hold(false);
    write();
    assert_eq!(numbers(&mut world), [4, 5], "protected no more");
    outbox.hold(true);
    assert!(outbox.put(0, packet(6, 60)));
    write();
    assert_eq!(numbers(&mut world), [0; 0]);
}

/// Rule 2 where a machine goes on: the save it goes on from may never have been confirmed. What that save said waits for the
/// first save here, which has it too, and then goes before everything else.
#[test]
fn what_the_save_before_said_goes_out_with_the_first_save_here() {
    let (ours, mut world) = tap();
    let (taps, outbox) = ([ours], Outbox::new(true));
    let write = || outbox.write(&taps, &[]);
    outbox.first(vec![packet(10, 60), packet(11, 60)]);
    assert!(outbox.put(0, packet(1, 60)));
    write();
    assert_eq!(numbers(&mut world), [0; 0], "nothing here is confirmed yet");
    let sealed: Vec<_> = outbox
        .seal(42, false)
        .into_iter()
        .map(|said| said.data)
        .collect();
    assert_eq!(sealed, [packet(10, 60), packet(11, 60), packet(1, 60)]);
    write();
    assert_eq!(numbers(&mut world), [0; 0]);
    outbox.confirmed(42);
    write();
    assert_eq!(numbers(&mut world), [10, 11, 1]);
}

/// A save has all of the packets said since the last, or none.
#[test]
fn more_packets_than_a_save_takes_are_left_out_of_it_whole() {
    let outbox = Outbox::new(true);
    for number in 0..5 {
        outbox.put(0, packet(number, 60_000));
    }
    assert!(outbox.seal(1, false).is_empty());
    outbox.put(0, packet(9, 60_000));
    assert_eq!(
        outbox.seal(2, false).len(),
        1,
        "the next save has its own again"
    );
}

/// A tap that takes no more makes nobody wait, loses nothing and changes no order.
#[test]
fn a_full_tap_is_written_on_once_it_has_room() {
    let (ours, mut world) = tap();
    let (taps, outbox) = ([ours], Outbox::new(true));
    let wakes = [EventFd::new(EFD_NONBLOCK).unwrap()];
    for number in 0..2000 {
        outbox.put(0, packet(number, 1500));
    }
    let _ = outbox.seal(1, false);
    outbox.confirmed(1);
    outbox.write(&taps, &wakes);
    let mut came = Vec::new();
    while outbox.stuck().is_some() {
        assert!(wakes[0].read().is_ok(), "whoever is to go on is woken");
        came.extend(numbers(&mut world));
        outbox.unstuck();
        outbox.write(&taps, &wakes);
    }
    came.extend(numbers(&mut world));
    assert_eq!(came, (0..2000).collect::<Vec<_>>());
}

/// A net on `ours` in place of a tap, both its queues served by its threads, as after a start.
fn serving(
    memory: &GuestMemoryMmap,
    ours: File,
    holding: bool,
) -> (Net, Arc<dyn Kept>, Bell, [EventFd; 2], Driver, Driver) {
    let vm = Arc::new(crate::vm::arch::machine_for_tests());
    let routes = crate::vm::interrupts::Routes::new(vm, Default::default()).expect("routes");
    let msix = crate::vm::interrupts::Msix::new(Arc::new(routes), 4, 0).expect("MSI-X");
    let msix = Arc::new(msix);
    let bell = Bell::default();
    let taps = Arc::new(Queues(vec![ours]));
    let mut net = Net::new([2; 6], 1500, taps, bell.clone(), holding).unwrap();
    let drivers = [Driver::new(memory, 0), Driver::new(memory, 0x8000)];
    let kicks = [(); 2].map(|()| EventFd::new(EFD_NONBLOCK).unwrap());
    for (index, (driver, kick)) in drivers.iter().zip(&kicks).enumerate() {
        let active = Active {
            queue: driver.queue(),
            kick: kick.try_clone().unwrap(),
            interrupt: Interrupt::new(msix.clone(), index as u16),
            under_way: Vec::new(),
        };
        let memory = memory.clone();
        net.start(
            "test",
            index,
            active,
            move |shared, stop, kick| match index {
                0 => receive::serve(shared, 0, &memory, stop, kick, true),
                _ => send::serve(shared, 0, &memory, stop, kick),
            },
        )
        .unwrap();
    }
    let kept = net.kept().unwrap();
    let [receive, send] = drivers;
    (net, kept, bell, kicks, receive, send)
}

/// While the device is shut nothing is taken, answered or received, and each queue stands at its first unanswered request.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_shut_device_leaves_the_machine_alone() {
    let memory = memory();
    let (ours, mut world) = tap();
    let (mut net, kept, bell, kicks, mut receive, mut send) = serving(&memory, ours, true);
    let mut say = |number: u32| {
        let place = BUFFERS + 0x1000 * u64::from(number % 8);
        memory
            .write_slice(&packet(number, 100), GuestAddress(place))
            .unwrap();
        send.give(place, 100, 0);
        kicks[1].write(1).unwrap();
        send.used()
    };
    say(0);
    assert!(bell.rings(Instant::now() + Duration::from_secs(5)));
    // Too few buffers for the largest packet: they are taken a look at, and are still the driver's.
    for buffer in 8..12 {
        receive.give(BUFFERS + 0x1000 * buffer, 4096, WRITE);
    }
    kicks[0].write(1).unwrap();
    std::thread::sleep(Duration::from_millis(20));
    let mut shut = kept.shut();
    assert!(bell.answered());
    let standing = shut.positions();
    assert_eq!(
        standing,
        [Some(Position::settled(0)), Some(Position::settled(1)), None]
    );
    let used = say(1);
    world.write_all(&packet(77, 5000)).unwrap();
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!((send_used(&memory), receive.used()), (used, 0));
    assert_eq!(shut.positions(), standing);
    assert_eq!(shut.seal(1, false).packets.len(), 1);
    assert!(!bell.answered());
    drop(shut);
    receive.until_used(2);
    assert_eq!((receive.answered(0), receive.answered(1)), (4096, 904));
    assert!(bell.rings(Instant::now() + Duration::from_secs(5)));
    assert_eq!(numbers(&mut world), [0; 0], "nothing was let go");
    kept.let_go(1);
    assert_eq!(
        numbers(&mut world),
        [0],
        "the other was said after the save"
    );
    let positions = net.quiesce().unwrap();
    assert_eq!(
        positions,
        [Some(Position::settled(2)), Some(Position::settled(2)), None]
    );
}

fn send_used(memory: &GuestMemoryMmap) -> u16 {
    Driver::new(memory, 0x8000).used()
}

/// With nothing confirmed the device stops taking packets at a limit, and goes on once they are let go.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_full_outbox_has_the_machine_wait() {
    let memory = memory();
    let (ours, mut world) = tap();
    let (_net, kept, _bell, kicks, _receive, mut send) = serving(&memory, ours, true);
    let mut said = 0;
    let mut came = 0;
    let quiet = |send: &Driver, said: u16| {
        let until = Instant::now() + Duration::from_millis(100);
        while send.used() != said && Instant::now() < until {
            std::thread::yield_now();
        }
        send.used() != said
    };
    while !quiet(&send, said) {
        send.give(BUFFERS, 60_000, 0);
        kicks[1].write(1).unwrap();
        said += 1;
        assert!(usize::from(said) * 60_000 < MOST + 200_000, "it stops");
    }
    assert!(
        usize::from(said) * 60_000 >= MOST,
        "and not before the limit"
    );
    let _ = kept.shut().seal(1, false);
    kept.let_go(1);
    let until = Instant::now() + Duration::from_secs(5);
    while came < said - 1 {
        came += u16::from(read(&mut world).is_some());
        assert!(Instant::now() < until, "{came} of {said} came");
    }
    send.until_used(said);
}

/// Buffers and packets of every size, given late or early, all come whole, and each page written is marked.
#[test]
#[ignore = "needs /dev/kvm"]
fn packets_are_put_into_as_many_buffers_as_they_need() {
    let memory = memory();
    let (ours, mut world) = tap();
    let (_net, _kept, _bell, kicks, mut receive, _send) = serving(&memory, ours, false);
    let region = memory.find_region(GuestAddress(0)).unwrap();
    let bitmap = region.bitmap();
    // The buffers in a row, each with what it holds, so that a packet is put together again.
    let (mut next, mut places) = (0u16, Vec::new());
    for (number, length) in [100usize, 4096, 8193, 20_000, 60_012, 1500, 40_000]
        .into_iter()
        .cycle()
        .take(40)
        .enumerate()
    {
        let mut sent: Vec<u8> = (0..length).map(|at| (at * 31 + number) as u8).collect();
        bitmap.reset();
        world.write_all(&sent).unwrap();
        // Buffers for all of it, in pieces: at first too few; at times room for the largest packet.
        let ahead = if number % 3 == 0 {
            15
        } else {
            length.div_ceil(8192)
        };
        while places.len() < usize::from(next) + ahead {
            let place = BUFFERS + 0x2000 * (places.len() % 16) as u64;
            receive.give(place, 8192, WRITE);
            places.push(place);
            kicks[0].write(1).unwrap();
        }
        let count = length.div_ceil(8192) as u16;
        receive.until_used(next + count);
        let mut came = Vec::new();
        for n in next..next + count {
            let mut part = vec![0; receive.answered(n) as usize];
            let place = places[usize::from(n)];
            memory.read_slice(&mut part, GuestAddress(place)).unwrap();
            let last = place as usize + part.len() - 1;
            assert!(
                bitmap.dirty_at(place as usize) && bitmap.dirty_at(last),
                "what was written is marked"
            );
            came.extend(part);
        }
        sent[10..12].copy_from_slice(&count.to_le_bytes());
        assert!(
            came == sent,
            "packet {number} of {length} bytes comes whole"
        );
        next += count;
    }
}
