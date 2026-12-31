//! A small machine is saved to three stand-ins for keepers while everything goes wrong that may: the stand-ins' copies must
//! be the machine's memory, byte for byte.

use std::collections::BTreeMap;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize};

use kvm_ioctls::{Kvm, VcpuFd};
use virtax_keeper::wire::{Run, SECTOR, Save, SaveHead};
use vm_memory::{Bytes, GuestAddress, GuestMemoryBackend, GuestMemoryRegion};

use super::attempt::Counts;
use super::pages::CROWD;
use super::stand_in::{Check, Has, StandIn};
use super::*;
use crate::vm::bus::{Bus, lock};
use crate::vm::kept::gate::{Kept, Sealed, Shut};
use crate::vm::vcpu::{Buses, Gate, Processors, Wanted};
use crate::vm::virtio::{Label, Positions, mem};
use crate::vm::{Backing, memory};

const SIZE: u64 = 64 << 20;
const CODE: u64 = 0x1000;
/// A counter that every processor counts up all the time.
const HOT: u32 = 0x8000;
const FIRST: u32 = 0x10_0000;

/// 32-bit code without paging. It writes random words into a window of 128 KiB, all the time, and every 16,384 words it clears
/// the window's first page and moves the window on by that page, through all of the memory and again from the start.
#[rustfmt::skip]
const PROGRAM: [u8; 73] = [
    0x69, 0xc0, 0x0d, 0x66, 0x19, 0x00, // imul eax, eax, 0x19660d
    0x05, 0x5f, 0xf3, 0x6e, 0x3c,       // add eax, 0x3c6ef35f
    0x89, 0xc3,                         // mov ebx, eax
    0xc1, 0xeb, 0x08,                   // shr ebx, 8
    0x81, 0xe3, 0xfc, 0xff, 0x01, 0x00, // and ebx, 0x1fffc
    0x01, 0xeb,                         // add ebx, ebp
    0x89, 0x03,                         // mov [ebx], eax
    0xff, 0x07,                         // inc dword [edi]
    0x41,                               // inc ecx
    0xf3, 0x90,                         // pause
    0xf7, 0xc1, 0xff, 0x3f, 0x00, 0x00, // test ecx, 0x3fff
    0x75, 0xd9,                         // jnz the start
    0x89, 0xc3,                         // mov ebx, eax
    0x89, 0xef,                         // mov edi, ebp
    0x31, 0xc0,                         // xor eax, eax
    0xb9, 0x00, 0x04, 0x00, 0x00,       // mov ecx, 1024
    0xf3, 0xab,                         // rep stosd
    0x89, 0xd8,                         // mov eax, ebx
    0xbf, 0x00, 0x80, 0x00, 0x00,       // mov edi, HOT
    0x81, 0xc5, 0x00, 0x10, 0x00, 0x00, // add ebp, 0x1000
    0x39, 0xd5,                         // cmp ebp, edx
    0x72, 0xbb,                         // jb the start
    0x89, 0xf5,                         // mov ebp, esi
    0xeb, 0xb7,                         // jmp the start
];

/// Writes one random word somewhere in 4 MiB, waits for some microseconds, and does it again.
#[rustfmt::skip]
const SELDOM: [u8; 38] = [
    0x69, 0xc0, 0x0d, 0x66, 0x19, 0x00, // imul eax, eax, 0x19660d
    0x05, 0x5f, 0xf3, 0x6e, 0x3c,       // add eax, 0x3c6ef35f
    0x89, 0xc3,                         // mov ebx, eax
    0xc1, 0xeb, 0x08,                   // shr ebx, 8
    0x81, 0xe3, 0xfc, 0xff, 0x3f, 0x00, // and ebx, 0x3ffffc
    0x01, 0xeb,                         // add ebx, ebp
    0x89, 0x03,                         // mov [ebx], eax
    0xb9, 0xd0, 0x07, 0x00, 0x00,       // mov ecx, 2000
    0xf3, 0x90,                         // pause
    0x49,                               // dec ecx
    0x75, 0xfb,                         // jnz the pause
    0xeb, 0xda,                         // jmp the start
];

/// Fills one page after the other with new words, some hundred megabytes of them in a second.
#[rustfmt::skip]
const FILLS: [u8; 34] = [
    0x89, 0xef,                         // mov edi, ebp
    0xb9, 0x00, 0x04, 0x00, 0x00,       // mov ecx, 1024
    0x40,                               // inc eax
    0xf3, 0xab,                         // rep stosd
    0xb9, 0x28, 0x00, 0x00, 0x00,       // mov ecx, 40
    0xf3, 0x90,                         // pause
    0x49,                               // dec ecx
    0x75, 0xfb,                         // jnz the pause
    0x81, 0xc5, 0x00, 0x10, 0x00, 0x00, // add ebp, 0x1000
    0x39, 0xd5,                         // cmp ebp, edx
    0x72, 0xe2,                         // jb the start
    0x89, 0xf5,                         // mov ebp, esi
    0xeb, 0xde,                         // jmp the start
];

/// Fills 12 MiB with random words, each processor its own, over and over and as fast as it can.
#[rustfmt::skip]
const REWRITES: [u8; 32] = [
    0x89, 0xee,                         // mov esi, ebp
    0x8d, 0x9e, 0x00, 0x00, 0xc0, 0x00, // lea ebx, [esi + 0xc00000]
    0x89, 0xf7,                         // mov edi, esi
    0x69, 0xc0, 0x0d, 0x66, 0x19, 0x00, // imul eax, eax, 0x19660d
    0x05, 0x5f, 0xf3, 0x6e, 0x3c,       // add eax, 0x3c6ef35f
    0x89, 0x07,                         // mov [edi], eax
    0x83, 0xc7, 0x04,                   // add edi, 4
    0x39, 0xdf,                         // cmp edi, ebx
    0x72, 0xec,                         // jb the next word
    0xeb, 0xe8,                         // jmp to the first
];

struct Machine {
    vm: Arc<VmFd>,
    guest: GuestMemoryMmap,
    processors: Processors,
    gate: Arc<Gate>,
}

fn processor(vm: &VmFd, id: u32) -> VcpuFd {
    let vcpu = vm.create_vcpu(id.into()).expect("a processor");
    let mut sregs = vcpu.get_sregs().expect("its special registers");
    for segment in [
        &mut sregs.cs,
        &mut sregs.ds,
        &mut sregs.es,
        &mut sregs.ss,
        &mut sregs.fs,
        &mut sregs.gs,
    ] {
        (segment.base, segment.limit, segment.g, segment.db) = (0, u32::MAX, 1, 1);
        (segment.selector, segment.type_, segment.s, segment.present) = (16, 3, 1, 1);
    }
    (sregs.cs.selector, sregs.cs.type_) = (8, 11);
    sregs.cr0 |= 1;
    vcpu.set_sregs(&sregs).expect("set");
    let mut regs = vcpu.get_regs().expect("its registers");
    let last = SIZE as u32 - (2 << 20);
    regs.rip = CODE;
    regs.rflags = 2;
    regs.rax = 0x1234_5678 ^ u64::from(id) << 20;
    regs.rcx = 0;
    regs.rdi = HOT.into();
    regs.rsi = FIRST.into();
    regs.rdx = last.into();
    regs.rbp = u64::from(FIRST + id * ((last - FIRST) / 2)) & !0xfff;
    vcpu.set_regs(&regs).expect("set");
    vcpu
}

/// Held until its gate lets it run. Its memory is zeros but for the program, or what `from` has.
fn machine(program: &[u8], from: Option<&std::fs::File>) -> Machine {
    let vm = Arc::new(Kvm::new().expect("KVM").create_vm().expect("a VM"));
    let guest = memory::make(&Backing::Plain, SIZE, mem::BLOCK)
        .expect("memory")
        .guest;
    assert_eq!(
        guest.num_regions(),
        2,
        "a second region, out of the processors' reach"
    );
    memory::register(&vm, &guest).expect("registered");
    if let Some(from) = from {
        // Not marked in the bitmap: the keepers have it.
        let mut at = 0;
        for region in guest.iter() {
            // SAFETY: the region's own mapping, which nothing else touches yet.
            let into =
                unsafe { std::slice::from_raw_parts_mut(region.as_ptr(), region.len() as usize) };
            from.read_exact_at(into, at).expect("read");
            at += region.len();
        }
    } else {
        guest
            .write_slice(program, GuestAddress(CODE))
            .expect("written");
    }
    let vcpus = (0..2).map(|id| processor(&vm, id)).collect();
    let gate = Arc::new(Gate::new(Wanted::Pause, vec![true; 2]));
    let buses = Buses {
        ports: Bus::default(),
        memory: Bus::default(),
        psci: crate::vm::arch::Psci,
        readonly: Vec::new(),
    };
    let (endings, _ended) = tokio::sync::mpsc::unbounded_channel();
    let processors =
        Processors::start(gate.clone(), vcpus, Arc::new(buses), endings).expect("started");
    Machine {
        vm,
        guest,
        processors,
        gate,
    }
}

/// Random enough, and the same each time.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % sides
    }
}

/// What the outside has of the machine: the sectors its disk was told, and the packets that were let go.
#[derive(Default)]
struct Outside {
    sectors: Mutex<BTreeMap<u64, Vec<u8>>>,
    said: AtomicU64,
    heard: Mutex<Vec<u64>>,
    wrong: Mutex<Vec<String>>,
    keepers: Vec<Arc<StandIn>>,
    /// The devices write so many bytes at once besides.
    much: AtomicUsize,
    /// The keeper that was told to forget, until it is whole again.
    forgets: Mutex<Option<usize>>,
}

#[derive(Default)]
struct Busy {
    writes: Vec<Write>,
    packets: Vec<Packet>,
    /// Sealed, and held back until their save is confirmed.
    held: Vec<(u64, Packet)>,
    /// A save that is not open was taken.
    closed: bool,
}

/// A device that writes the machine's memory as a vmm's own device does, and is told to write to a disk or to send packets.
struct Scribbler {
    disk: bool,
    busy: Mutex<Busy>,
    outside: Arc<Outside>,
}

impl Scribbler {
    fn scribble(&self, guest: &GuestMemoryMmap, bell: &Bell, over: &AtomicBool, seed: u64) {
        let mut dice = Dice(seed);
        let regions: Vec<_> = guest
            .iter()
            .map(|region| (region.start_addr().0, region.len()))
            .collect();
        while !over.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_micros(dice.roll(1500)));
            let mut busy = lock(&self.busy);
            for _ in 0..dice.roll(6) {
                let (at, size) = regions[dice.roll(2) as usize];
                let bytes = vec![dice.roll(256) as u8; 1 + dice.roll(6000) as usize];
                let at = at + u64::from(FIRST) + dice.roll(size - 2 * u64::from(FIRST));
                guest
                    .write_slice(&bytes, GuestAddress(at))
                    .expect("written");
            }
            let much = self.outside.much.load(Ordering::Acquire);
            if self.disk && much > 0 {
                let bytes = vec![1 + dice.roll(255) as u8; much];
                let at = GuestAddress(u64::from(FIRST) + dice.roll(8 << 20));
                guest.write_slice(&bytes, at).expect("written");
            }
            if self.disk {
                let (sector, count) = (dice.roll(4000), 1 + dice.roll(8));
                let data = vec![dice.roll(256) as u8; count as usize * SECTOR];
                let mut sectors = lock(&self.outside.sectors);
                for (sector, data) in (sector..).zip(data.as_chunks::<SECTOR>().0) {
                    sectors.insert(sector, data.to_vec());
                }
                busy.writes.push(Write {
                    disk: 0,
                    sector,
                    data,
                });
            } else {
                let said = self.outside.said.fetch_add(1, Ordering::Relaxed);
                if !busy.closed {
                    // Out at once, and in no save: nobody may go on from any that a keeper has.
                    let mut keepers = self.outside.keepers.iter();
                    if keepers.any(|keeper| keeper.goes_on()) {
                        let wrong = format!("{said} goes out at once, and a save does not know it");
                        lock(&self.outside.wrong).push(wrong);
                    }
                    lock(&self.outside.heard).push(said);
                    continue;
                }
                busy.packets.push(Packet {
                    net: 0,
                    data: said.to_le_bytes().to_vec(),
                });
                bell.ring();
            }
        }
    }
}

struct Closed<'a>(std::sync::MutexGuard<'a, Busy>);

impl Shut for Closed<'_> {
    fn positions(&self) -> Positions {
        Positions::default()
    }

    fn seal(&mut self, save: u64, open: bool) -> Sealed {
        let packets = std::mem::take(&mut self.0.packets);
        assert!(
            !open || !self.0.closed,
            "an open save after one that is not"
        );
        self.0.closed = !open;
        self.0
            .held
            .extend(packets.iter().map(|packet| (save, packet.clone())));
        Sealed {
            writes: std::mem::take(&mut self.0.writes),
            packets,
        }
    }
}

impl Kept for Scribbler {
    fn shut(&self) -> Box<dyn Shut + '_> {
        Box::new(Closed(lock(&self.busy)))
    }

    /// Rules 1 and 2, as the outside sees them: what goes out is in a save that two keepers said to have. One of them may have
    /// forgotten it since.
    fn let_go(&self, save: u64) {
        let keepers = &self.outside.keepers;
        let said = |keeper: &&Arc<StandIn>| keeper.said.load(Ordering::Acquire) >= save;
        let have = keepers.iter().filter(said).count();
        if !keepers.is_empty() && have < 2 {
            lock(&self.outside.wrong).push(format!("save {save} is let go, and {have} have it"));
        }
        let mut busy = lock(&self.busy);
        let mut heard = lock(&self.outside.heard);
        busy.held.retain(|(sealed, packet)| {
            if *sealed <= save {
                heard.push(u64::from_le_bytes(packet.data[..8].try_into().expect("8")));
            }
            *sealed > save
        });
    }

    fn written_from(&self, from: u64, into: &mut Vec<u8>) -> std::io::Result<Option<u64>> {
        if !self.disk {
            return Ok(None);
        }
        let sectors = lock(&self.outside.sectors);
        let mut first = None;
        for (&sector, data) in sectors.range(from..) {
            let start = *first.get_or_insert(sector);
            if sector != start + (into.len() / SECTOR) as u64 || into.len() >= 1 << 16 {
                break;
            }
            into.extend_from_slice(data);
        }
        Ok(first)
    }
}

/// A sum of all the memory that every byte and its place count in. Four at a time, as the machine stands still for it.
fn digest(sum: u64, bytes: &[u8]) -> u64 {
    let sums = bytes
        .as_chunks::<32>()
        .0
        .iter()
        .fold([sum; 4], |mut sums, words| {
            for (sum, word) in sums.iter_mut().zip(words.as_chunks::<8>().0) {
                *sum = (*sum ^ u64::from_le_bytes(*word))
                    .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    .rotate_left(29);
            }
            sums
        });
    sums.iter().fold(0, |all, sum| all.rotate_left(7) ^ sum)
}

/// To be read only while nothing writes it: the machine stands still, or is over.
fn memory_of(guest: &GuestMemoryMmap) -> Vec<&[u8]> {
    guest
        .iter()
        // SAFETY: the region's own mapping, which lives as long as `guest`.
        .map(|region| unsafe {
            std::slice::from_raw_parts(region.as_ptr().cast_const(), region.len() as usize)
        })
        .collect()
}

/// Every so many saves the state carries a sum of all the memory.
const EVERY: u64 = 40;

fn check(checked: Arc<AtomicU64>) -> Check {
    Box::new(move |save, has: &Has| {
        let state = saved::State::decode(save.state).map_err(|error| error.to_string())?;
        if state.memory == 0 {
            return Ok(());
        }
        let mut bytes = vec![0; has.size() as usize];
        has.memory
            .read_exact_at(&mut bytes, 0)
            .map_err(|error| error.to_string())?;
        checked.fetch_add(1, Ordering::Relaxed);
        let (first, second) = bytes.split_at(SIZE as usize);
        match digest(digest(1, first), second) == state.memory {
            true => Ok(()),
            false => Err("the copy is not what the machine's memory was".into()),
        }
    })
}

/// A machine that runs, with two devices that are busy.
struct Running {
    machine: Machine,
    devices: Vec<Arc<Scribbler>>,
    bell: Bell,
    over: Arc<AtomicBool>,
    scribbling: Vec<JoinHandle<()>>,
}

impl Running {
    /// `before`: the one whose guest rebooted. Its disk and its net go on.
    fn new(
        from: Option<&std::fs::File>,
        before: Option<&Self>,
        outside: &Arc<Outside>,
        seed: u64,
    ) -> (Self, Subject) {
        Self::with(&PROGRAM, from, before, outside, seed)
    }

    fn with(
        program: &[u8],
        from: Option<&std::fs::File>,
        before: Option<&Self>,
        outside: &Arc<Outside>,
        seed: u64,
    ) -> (Self, Subject) {
        let machine = machine(program, from);
        let (devices, bell) = match before {
            Some(before) => (before.devices.clone(), before.bell.clone()),
            None => {
                let devices = [true, false].map(|disk| {
                    Arc::new(Scribbler {
                        disk,
                        // One that goes on from a save holds everything back from its first word on.
                        busy: Mutex::new(Busy {
                            closed: from.is_some(),
                            ..Busy::default()
                        }),
                        outside: outside.clone(),
                    })
                });
                (devices.to_vec(), Bell::default())
            }
        };
        let over = Arc::new(AtomicBool::new(false));
        let scribbling = devices
            .iter()
            .zip(seed..)
            .map(|(device, seed)| {
                let (device, guest) = (device.clone(), machine.guest.clone());
                let (bell, over) = (bell.clone(), over.clone());
                std::thread::spawn(move || device.scribble(&guest, &bell, &over, seed * 7919 + 1))
            })
            .collect();
        let mut asked = 0;
        let guest = machine.guest.clone();
        let subject = Subject {
            machine: "mch_try".into(),
            vm: machine.vm.clone(),
            guest: machine.guest.clone(),
            stopper: machine.processors.stopper(),
            devices: devices
                .iter()
                .map(|device| Device {
                    label: Label {
                        kind: match device.disk {
                            true => saved::Kind::Block,
                            false => saved::Kind::Net,
                        },
                        name: "one".into(),
                    },
                    part: match device.disk {
                        true => Part::Disk {
                            number: 0,
                            sectors: 5000,
                        },
                        false => Part::Net { number: 0 },
                    },
                    kept: device.clone(),
                })
                .collect(),
            bell: bell.clone(),
            state: Box::new(move |shuts, help| {
                help();
                assert_eq!(shuts.len(), 2);
                asked += 1;
                // Now and then it cannot be read: the next save must make up for that.
                anyhow::ensure!(asked % 97 != 0, "told to fail");
                Ok(saved::State {
                    memory: match asked % EVERY {
                        0 => memory_of(&guest).into_iter().fold(1, digest),
                        _ => 0,
                    },
                    ..saved::State::default()
                })
            }),
        };
        let running = Self {
            machine,
            devices,
            bell,
            over,
            scribbling,
        };
        (running, subject)
    }

    fn goes(&self) {
        self.machine.gate.set(Wanted::Run);
    }

    /// Stops the processors for good, and what the devices do by themselves.
    fn stops(&mut self) {
        let _ = self.machine.processors.pause();
        self.over.store(true, Ordering::Release);
        for thread in self.scribbling.drain(..) {
            thread.join().expect("scribbled");
        }
    }

    /// The pages of `has` that are not what the machine's memory is.
    fn differing(&self, has: &Has) -> Vec<u64> {
        let mut bytes = vec![0; has.size() as usize];
        has.memory.read_exact_at(&mut bytes, 0).expect("read");
        let live = memory_of(&self.machine.guest).concat();
        assert_eq!(live.len(), bytes.len());
        live.as_chunks::<{ wire::PAGE }>()
            .0
            .iter()
            .zip(bytes.as_chunks::<{ wire::PAGE }>().0)
            .zip(0..)
            .filter(|((live, kept), _)| live != kept)
            .map(|(_, page)| page)
            .collect()
    }
}

fn kept(term: u64, goes_on: Option<At>, keepers: &[Arc<StandIn>]) -> proto::Kept {
    proto::Kept {
        term,
        on: "here".into(),
        token: "t".into(),
        keepers: keepers
            .iter()
            .enumerate()
            .map(|(index, keeper)| proto::Keeper {
                name: format!("k{index}"),
                at: keeper.at.clone(),
            })
            .collect(),
        goes_on: goes_on.map(|at| proto::GoesOn {
            term: at.term,
            save: at.save,
            ..proto::GoesOn::default()
        }),
        pace: Some(proto::Pace {
            least_us: 1_000,
            most_us: 20_000,
            still: 500,
        }),
        node_key: Some(super::stand_in::KEY.into()),
        ..proto::Kept::default()
    }
}

/// Everything that may happen to keepers and their connections, one thing after the other. Only one keeper at a time is made
/// to forget: with two, nothing could be kept.
fn trouble(outside: &Outside, time: Duration, dice: &mut Dice) {
    let keepers = &outside.keepers;
    let slow = |keeper: &Arc<StandIn>, ms| keeper.slow_ms.store(ms, Ordering::Release);
    let until = Instant::now() + time;
    while Instant::now() < until {
        std::thread::sleep(Duration::from_millis(20 + dice.roll(80)));
        let which = dice.roll(3) as usize;
        let mut forgets = lock(&outside.forgets);
        if forgets.is_some_and(|which| keepers[which].newest().is_some()) {
            *forgets = None;
        }
        match dice.roll(8) {
            0..4 => keepers[which].cut(),
            4 | 5 if forgets.is_none() => {
                *forgets = Some(which);
                keepers[which].forget();
            }
            6 => slow(&keepers[which], dice.roll(30)),
            7 => {
                // None answers for a while.
                drop(forgets);
                keepers.iter().for_each(|keeper| slow(keeper, 60));
                std::thread::sleep(Duration::from_millis(100));
                keepers.iter().for_each(|keeper| slow(keeper, 0));
            }
            _ => slow(&keepers[which], 0),
        }
    }
    keepers.iter().for_each(|keeper| slow(keeper, 0));
}

fn outside(directory: &std::path::Path, checked: &Arc<AtomicU64>) -> Arc<Outside> {
    outside_with(3, directory, checked)
}

fn outside_with(
    keepers: usize,
    directory: &std::path::Path,
    checked: &Arc<AtomicU64>,
) -> Arc<Outside> {
    let keepers = (0..keepers).map(|_| {
        StandIn::start("127.0.0.1:0", directory, false, check(checked.clone())).expect("a stand-in")
    });
    Arc::new(Outside {
        keepers: keepers.collect(),
        ..Outside::default()
    })
}

fn nothing_wrong(outside: &Outside) {
    for (index, keeper) in outside.keepers.iter().enumerate() {
        assert_eq!(keeper.has().wrong, Vec::<String>::new(), "keeper {index}");
    }
    assert_eq!(*lock(&outside.wrong), Vec::<String>::new());
}

/// The most that anything may take here on a computer that is busy with other tests.
const SOON: Duration = Duration::from_secs(20);

/// Each of these machines writes all the time and has three stand-ins to keep up with it: one at a time, however many tests run.
static ALONE: Mutex<()> = Mutex::new(());

/// The decisive one. A busy machine of two processors and two devices is saved for some seconds while connections are cut,
/// keepers forget and are slow; its guest reboots; its vmm dies and another goes on from the newest save; and it is stopped.
/// Every 40th save a sum of all the memory is held against each whole copy, and at the end every byte.
#[test]
#[ignore = "needs /dev/kvm"]
fn the_keepers_have_what_the_machine_has_whatever_happens_to_them() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let checked = Arc::new(AtomicU64::new(0));
    let outside = outside(directory.path(), &checked);
    let keepers = &outside.keepers;
    let given = |name: &str, usual| {
        let given = std::env::var(name).ok();
        given.and_then(|value| value.parse().ok()).unwrap_or(usual)
    };
    let mut dice = Dice(given("VIRTAX_TRY_SEED", 0x5eed));
    let time = Duration::from_secs(given("VIRTAX_TRY_SECONDS", 4));

    // It runs already as it begins to be protected.
    let (mut running, subject) = Running::new(None, None, &outside, 1);
    running.goes();
    std::thread::sleep(Duration::from_millis(50));
    let mut saver = Saver::start(subject, &kept(1, None, keepers)).expect("it starts");
    saver.protected(SOON).expect("protected");
    trouble(&outside, time, &mut dice);
    nothing_wrong(&outside);
    let copies = saver.copies();
    println!("first: {:?}, {copies} copies", saver.now());
    assert!(copies > 5, "{copies} full copies");

    // The guest reboots.
    running.stops();
    saver.rests();
    let before = saver.now().taken;
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(saver.now().taken, before, "a save while it rests");
    let (next, subject) = Running::new(None, Some(&running), &outside, 11);
    let saver = saver.rebooted(subject).expect("it goes on");
    running = next;
    running.goes();
    for keeper in keepers {
        assert!(keeper.waits_for(before + 3, SOON));
    }
    trouble(&outside, time / 2, &mut dice);
    nothing_wrong(&outside);
    println!("rebooted: {:?}, {} copies", saver.now(), saver.copies());

    // Its vmm dies without a word, and another goes on from the newest save.
    let confirmed = saver.now().confirmed;
    drop(saver);
    running.stops();
    assert!(keepers.iter().all(|keeper| keeper.has().ended.is_none()));
    // As a claim does: none takes a save of the old term any more, not even one that is on its way.
    keepers.iter().for_each(|keeper| keeper.has().promised = 2);
    let newest = keepers
        .iter()
        .max_by_key(|keeper| keeper.newest())
        .expect("three");
    let at = newest.newest().expect("one is whole");
    assert!(at.save >= confirmed, "a confirmed save is lost");
    // What its disk was told after that save never was.
    *lock(&outside.sectors) = sectors(&newest.has());
    let went_on = newest.has().went_on;
    let from = newest.has().memory.try_clone().expect("its memory");
    let (next, subject) = Running::new(Some(&from), None, &outside, 21);
    let saver = Saver::start(subject, &kept(2, Some(at), keepers)).expect("it starts");
    running = next;
    running.goes();
    saver.protected(SOON).expect("protected");
    assert!(newest.waits_for(at.save + 1, SOON));
    assert!(
        newest.has().went_on > went_on,
        "the one it goes on from needs no full copy"
    );
    trouble(&outside, time / 2, &mut dice);
    for keeper in keepers {
        assert!(keeper.waits_for(saver.now().taken, SOON));
    }

    // It is stopped.
    running.stops();
    println!("went on: {:?}, {} copies", saver.now(), saver.copies());
    let begun = Instant::now();
    saver.end().expect("it ends");
    println!("ended in {:?}", begun.elapsed());
    nothing_wrong(&outside);
    let last = keepers[0].has().newest;
    for (index, keeper) in keepers.iter().enumerate() {
        let has = keeper.has();
        assert_eq!((has.newest, has.ended), (last, Some(last.save)), "{index}");
        assert_eq!(running.differing(&has), Vec::<u64>::new(), "keeper {index}");
        assert!(
            sectors(&has) == *lock(&outside.sectors),
            "keeper {index}'s disk"
        );
    }
    let checked = checked.load(Ordering::Relaxed);
    println!("{} saves in all, {checked} copies summed up", last.save);
    assert!(last.save > 100 && checked > 2, "{} {checked}", last.save);
    // Each packet at most once, and in order.
    let heard = lock(&outside.heard);
    assert!(heard.len() > 100 && heard.is_sorted_by(|a, b| a < b));
}

/// While it is busy a machine is saved as seldom as its pace says. What it said before it had nothing more to do does not wait
/// for that.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_machine_that_rests_is_saved_at_once() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside(directory.path(), &Arc::default());
    let (mut running, subject) = Running::new(None, None, &outside, 1);
    let mut kept = kept(1, None, &outside.keepers);
    kept.pace = Some(proto::Pace {
        least_us: 500,
        most_us: 1_000_000,
        still: 1,
    });
    running.goes();
    let saver = Saver::start(subject, &kept).expect("it starts");
    saver.protected(SOON).expect("protected");
    let mut waited = Vec::new();
    for _ in 0..5 {
        running.goes();
        std::thread::sleep(Duration::from_millis(700));
        let busy = saver.now().taken;
        std::thread::sleep(Duration::from_millis(700));
        let taken = saver.now().taken;
        // Four, but for the moments in which this computer had no time for its processors. Hundreds if it did not count.
        let saves = taken - busy;
        assert!(saves < 100, "{saves} saves while it was busy");
        let _ = running.machine.processors.pause();
        let now = Instant::now();
        // The last that it said.
        running.bell.ring();
        while saver.now().taken == taken {
            assert!(now.elapsed() < SOON);
            std::thread::sleep(Duration::from_micros(100));
        }
        waited.push(now.elapsed());
    }
    println!("saved {waited:?} after it came to rest");
    // Otherwise it would be some tenths of a second. This computer may be busy with others.
    waited.sort_unstable();
    assert!(waited[2] < Duration::from_millis(50), "{waited:?}");
    running.stops();
    nothing_wrong(&outside);
}

/// A machine that changes more than its keepers take in is slowed down: its saves do not grow and grow, with whoever hears
/// from it waiting behind them.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_machine_that_changes_too_much_is_slowed_down() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside(directory.path(), &Arc::default());
    let (mut running, subject) = Running::with(&FILLS, None, None, &outside, 1);
    running.goes();
    let saver = Saver::start(subject, &kept(1, None, &outside.keepers)).expect("it starts");
    saver.protected(SOON).expect("protected");
    for keeper in &outside.keepers {
        keeper.slow_ms.store(60, Ordering::Release);
    }
    std::thread::sleep(Duration::from_millis(300));
    let before = saver.now();
    std::thread::sleep(Duration::from_millis(1500));
    let now = saver.now();
    let saves = now.taken - before.taken;
    let each = (now.bytes - before.bytes) / saves.max(1);
    println!("{saves} saves of {} KB", each >> 10);
    // What it changes in a millisecond or two, however long its keepers take, and some more on a busy computer. Otherwise it
    // would be all of its memory.
    assert!(
        saves > 3 && each < SIZE / 2,
        "{each} bytes in each of {saves}"
    );
    running.stops();
    nothing_wrong(&outside);
}

/// A machine that nobody hears from is saved now and then, but whoever hears from it next waits until two keepers have all it
/// changed since. So one that begins to write a lot is saved before that is much.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_machine_that_writes_a_lot_is_saved_soon_though_nobody_waits() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside(directory.path(), &Arc::default());
    let (mut running, subject) = Running::with(&FILLS, None, None, &outside, 1);
    running.over.store(true, Ordering::Release);
    let mut kept = kept(1, None, &outside.keepers);
    kept.pace = Some(proto::Pace {
        most_us: 500_000,
        ..kept.pace.expect("a pace")
    });
    let saver = Saver::start(subject, &kept).expect("it starts");
    saver.protected(SOON).expect("protected");
    let quiet = saver.now().taken;
    std::thread::sleep(Duration::from_millis(1000));
    let before = saver.now().taken;
    assert!(before <= quiet + 3, "it does nothing yet");
    running.goes();
    std::thread::sleep(Duration::from_millis(1000));
    let saves = saver.now().taken - before;
    println!("{saves} saves in a second");
    assert!(saves > 10, "{saves} saves");
    running.stops();
    nothing_wrong(&outside);
}

/// Nothing holds up a program that writes the same memory over and over, once all of it is in every save: a few milliseconds
/// later it changed everything again. Yet its saves stay small, also while nobody waits for one, and no keeper falls behind.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_machine_that_writes_the_same_over_and_over_is_slowed_down_too() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside(directory.path(), &Arc::default());
    let (mut running, subject) = Running::with(&REWRITES, None, None, &outside, 1);
    running.goes();
    let saver = Saver::start(subject, &kept(1, None, &outside.keepers)).expect("it starts");
    saver.protected(SOON).expect("protected");
    for keeper in &outside.keepers {
        keeper.slow_ms.store(30, Ordering::Release);
    }
    for nobody_waits in [false, true] {
        running.over.store(nobody_waits, Ordering::Release);
        std::thread::sleep(Duration::from_millis(500));
        let before = saver.now();
        std::thread::sleep(Duration::from_millis(1500));
        let now = saver.now();
        let saves = now.taken - before.taken;
        let each = (now.bytes - before.bytes) / saves.max(1);
        println!("{saves} saves of {} KB", each >> 10);
        // All of the 24 MiB otherwise.
        assert!(
            saves > 5 && each < 12 << 20,
            "{each} bytes in each of {saves}"
        );
    }
    assert_eq!(saver.copies(), 3, "one for each keeper, as it began");
    // All of its pages were watched again now and then, for there are more than a crowd of them. None was missed.
    running.stops();
    saver.end().expect("it ends");
    nothing_wrong(&outside);
    for (index, keeper) in outside.keepers.iter().enumerate() {
        let missed = running.differing(&keeper.has());
        assert_eq!(missed, Vec::<u64>::new(), "keeper {index}");
    }
}

/// A machine wrote all of its memory, say, and its save takes long. Its links go on speaking, also those with a full copy under
/// way: a keeper that hears nothing for a quarter of a second takes the machine for dead.
#[test]
#[ignore = "needs /dev/kvm"]
fn while_a_save_takes_long_every_keeper_hears_that_the_machine_lives() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside(directory.path(), &Arc::default());
    let (mut running, mut subject) = Running::new(None, None, &outside, 1);
    let (mut state, mut asked) = (subject.state, 0);
    subject.state = Box::new(move |shuts, help| {
        asked += 1;
        if asked <= 4 {
            std::thread::sleep(Duration::from_millis(300));
        }
        state(shuts, help)
    });
    running.goes();
    let saver = Saver::start(subject, &kept(1, None, &outside.keepers)).expect("it starts");
    saver.protected(SOON).expect("protected");
    let quiet = |keeper: &Arc<StandIn>| keeper.quiet_us.load(Ordering::Acquire) / 1000;
    let quiet: Vec<u64> = outside.keepers.iter().map(quiet).collect();
    println!("each keeper heard nothing for at most {quiet:?} ms");
    assert!(quiet.iter().all(|ms| *ms < 150), "{quiet:?}");
    running.stops();
    nothing_wrong(&outside);
}

fn sectors(has: &Has) -> BTreeMap<u64, Vec<u8>> {
    has.disks
        .iter()
        .map(|(&(_, sector), data)| (sector, data.clone()))
        .collect()
}

/// Rule 1 and rule 2: with one keeper of three nothing is let go, and saves don't pile up. With two it goes on.
#[test]
#[ignore = "needs /dev/kvm"]
fn nothing_is_let_go_while_only_one_keeper_answers() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside(directory.path(), &Arc::default());
    let (mut running, subject) = Running::new(None, None, &outside, 31);
    running.goes();
    let saver = Saver::start(subject, &kept(1, None, &outside.keepers)).expect("it starts");
    saver.protected(SOON).expect("protected");
    for keeper in &outside.keepers {
        assert!(keeper.waits_for(1, SOON));
    }
    let slow = |of: std::ops::Range<usize>, ms| {
        outside.keepers[of]
            .iter()
            .for_each(|keeper| keeper.slow_ms.store(ms, Ordering::Release));
    };
    let until = |what: &dyn Fn() -> bool| {
        let until = Instant::now() + 6 * SOON;
        while !what() {
            assert!(Instant::now() < until, "{:?}", saver.now());
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    slow(0..2, 4_000);
    until(&|| saver.now().taken - saver.now().confirmed == 2);
    std::thread::sleep(Duration::from_millis(100));
    let (before, heard) = (saver.now(), lock(&outside.heard).len());
    std::thread::sleep(Duration::from_millis(500));
    let after = saver.now();
    assert_eq!(
        (after.taken, after.confirmed),
        (before.taken, before.confirmed)
    );
    assert!(after.taken - after.confirmed <= 2, "{after:?}");
    assert_eq!(lock(&outside.heard).len(), heard);
    slow(0..1, 0);
    until(&|| saver.now().confirmed > after.taken + 10 && lock(&outside.heard).len() > heard);
    slow(0..2, 0);
    drop(saver);
    running.stops();
    nothing_wrong(&outside);
}

/// Two of the keepers answer no save, or do again and say what they have.
fn away(outside: &Outside, are: bool) {
    for keeper in &outside.keepers[..2] {
        keeper.mute.store(are, Ordering::Release);
        if !are {
            keeper.cut();
        }
    }
}

fn wait_until(saver: &Saver, what: impl Fn() -> bool) {
    let until = Instant::now() + 6 * SOON;
    while !what() {
        assert!(Instant::now() < until, "{:?}", saver.now());
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// With two keepers away no attempt begins. The machine is as if nobody had asked: no save has to have all it does meanwhile,
/// which may be more than one can have, and it is saved again once they are back.
#[test]
#[ignore = "needs /dev/kvm"]
fn an_attempt_that_never_began_leaves_nothing_behind() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside(directory.path(), &Arc::default());
    let (mut running, subject) = Running::with(&FILLS, None, None, &outside, 101);
    running.goes();
    let saver = Saver::start(subject, &kept(1, None, &outside.keepers)).expect("it starts");
    saver.protected(SOON).expect("protected");
    // Each keeper may still get its first copy.
    wait_until(&saver, || saver.now().copying.is_empty());
    away(&outside, true);
    // No other save is taken then, and so none that could hide what is left.
    wait_until(&saver, || saver.now().taken - saver.now().confirmed == 2);
    let attempt = saver.tries().expect("nobody attempts anything");
    assert!(attempt.begins().is_err(), "it began without two keepers");
    assert!(!saver.links.is_whole(), "the next save has to have it all");
    saver.undisturbed().expect("nothing is attempted");
    let taken = saver.now().taken;
    away(&outside, false);
    wait_until(&saver, || saver.now().confirmed > taken + 10);
    drop(saver);
    running.stops();
    nothing_wrong(&outside);
}

/// Until the save of an attempt is out nobody begins another one: whoever waits for the first would take what becomes of the
/// second for its own.
#[test]
#[ignore = "needs /dev/kvm"]
fn an_attempt_waits_until_the_one_before_is_out() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside(directory.path(), &Arc::default());
    let (mut running, subject) = Running::new(None, None, &outside, 111);
    running.goes();
    let saver = Saver::start(subject, &kept(1, None, &outside.keepers)).expect("it starts");
    saver.protected(SOON).expect("protected");
    wait_until(&saver, || saver.now().copying.is_empty());
    let first = saver.tries().and_then(attempt::Attempt::begins);
    // Dropped after a word that is wrong it would end the tests.
    let mut first = std::mem::ManuallyDrop::new(first.expect("it begins"));
    let before = saver.now().taken;
    away(&outside, true);
    let (word, second) = std::thread::scope(|scope| {
        let word = scope.spawn(|| first.counts(Duration::from_secs(5)));
        wait_until(&saver, || saver.now().taken > before);
        let second = saver.tries().map(std::mem::ManuallyDrop::new);
        (word.join().expect("a word"), second)
    });
    assert_eq!(word, Counts::Unknown, "one keeper has its save");
    assert!(second.is_err(), "another one began before it was out");
    away(&outside, false);
    wait_until(&saver, || saver.now().confirmed > before);
    let until = Instant::now() + SOON;
    let third = loop {
        match saver.tries() {
            Ok(third) => break third,
            Err(error) => assert!(Instant::now() < until, "{error:#}"),
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let mut third = third.begins().expect("it begins");
    assert_eq!(third.counts(SOON), Counts::Yes);
    drop(saver);
    running.stops();
    nothing_wrong(&outside);
}

/// However much the machine writes, one that keeps up becomes a keeper. That each save is on its way to it for a moment, and is
/// large, is no sign that it does not.
#[test]
#[ignore = "needs /dev/kvm"]
fn one_that_comes_becomes_a_keeper_of_a_machine_that_writes_much() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside_with(4, directory.path(), &Arc::default());
    let keepers = &outside.keepers;
    let (mut running, subject) = Running::new(None, None, &outside, 67);
    running.goes();
    let saver = Saver::start(subject, &kept(1, None, &keepers[..3])).expect("it starts");
    saver.protected(SOON).expect("protected");
    // A little slower than the others, so that most saves are still on their way to it as those have them.
    keepers[3].slow_ms.store(10, Ordering::Release);
    outside.much.store(6 << 20, Ordering::Release);
    let asked = proto::ReplaceRequest {
        leaving: "k2".into(),
        coming: Some(proto::Keeper {
            name: "k3".into(),
            at: keepers[3].at.clone(),
        }),
        give_up: false,
    };
    saver.replace(asked).expect("it begins");
    let (began, from) = (Instant::now(), saver.now());
    while saver.now().keepers != ["k0", "k1", "k3"] {
        assert!(began.elapsed() < 4 * SOON, "{:?}", saver.now());
        std::thread::sleep(Duration::from_millis(5));
    }
    let now = saver.now();
    println!(
        "{} saves of {} KiB each until it was one, {:?}",
        now.confirmed - from.confirmed,
        (now.bytes - from.bytes) / (now.taken - from.taken).max(1) / 1024,
        began.elapsed()
    );
    drop(saver);
    running.stops();
    nothing_wrong(&outside);
}

/// A keeper that listens and writes nothing down, since its disk is full, has nothing: it never counts as the one that comes, and
/// is said to be behind as one of the three.
#[test]
#[ignore = "needs /dev/kvm"]
fn one_that_only_listens_does_not_follow_and_never_becomes_a_keeper() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let outside = outside_with(4, directory.path(), &Arc::default());
    let keepers = &outside.keepers;
    let (mut running, subject) = Running::new(None, None, &outside, 61);
    running.goes();
    let saver = Saver::start(subject, &kept(1, None, &keepers[..3])).expect("it starts");
    saver.protected(SOON).expect("protected");
    let until = |what: &dyn Fn(&proto::KeptNow) -> bool| {
        let until = Instant::now() + 2 * SOON;
        while !what(&saver.now()) {
            assert!(Instant::now() < until, "{:?}", saver.now());
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    until(&|now| now.follow == ["k0", "k1", "k2"]);
    keepers[2..]
        .iter()
        .for_each(|it| it.mute.store(true, Ordering::Release));
    let coming = Some(proto::Keeper {
        name: "k3".into(),
        at: keepers[3].at.clone(),
    });
    let asked = proto::ReplaceRequest {
        leaving: "k2".into(),
        coming,
        give_up: false,
    };
    saver.replace(asked.clone()).expect("it begins");
    assert!(keepers[3].waits_for(1, SOON), "it got a copy");
    std::thread::sleep(Duration::from_secs(3));
    let now = saver.now();
    assert_eq!(now.keepers, ["k0", "k1", "k2"]);
    assert_eq!(
        (now.coming.as_deref(), &now.follow[..]),
        (Some("k3"), &["k0", "k1"].map(String::from)[..])
    );
    // There is room again.
    keepers[3].mute.store(false, Ordering::Release);
    keepers[3].cut();
    until(&|now| now.keepers == ["k0", "k1", "k3"]);
    // It counts from now on, and the one that left does not.
    keepers[2].mute.store(false, Ordering::Release);
    keepers[0].slow_ms.store(4_000, Ordering::Release);
    let from = saver.now().confirmed;
    until(&|now| now.confirmed > from + 20);
    keepers[3].mute.store(true, Ordering::Release);
    std::thread::sleep(Duration::from_millis(200));
    let from = saver.now().confirmed;
    std::thread::sleep(Duration::from_millis(500));
    assert!(saver.now().confirmed <= from + 2, "k1 alone is not enough");
    keepers[0].slow_ms.store(0, Ordering::Release);
    keepers[3].mute.store(false, Ordering::Release);
    until(&|now| now.confirmed > from + 20);
    drop(saver);
    running.stops();
    nothing_wrong(&outside);
}

/// It has a part of the machine that counts for nothing. Left with that, it would refuse the machine when it is protected again.
#[test]
#[ignore = "needs /dev/kvm"]
fn one_that_only_comes_forgets_the_machine_too_as_its_protection_ends() {
    let _alone = lock(&ALONE);
    for stops in [false, true] {
        let directory = tempfile::tempdir().expect("a directory");
        let outside = outside_with(4, directory.path(), &Arc::default());
        let keepers = &outside.keepers;
        let (mut running, subject) = Running::new(None, None, &outside, 73);
        running.goes();
        let saver = Saver::start(subject, &kept(1, None, &keepers[..3])).expect("it starts");
        saver.protected(SOON).expect("protected");
        keepers[3].mute.store(true, Ordering::Release);
        let asked = proto::ReplaceRequest {
            leaving: "k2".into(),
            coming: Some(proto::Keeper {
                name: "k3".into(),
                at: keepers[3].at.clone(),
            }),
            give_up: false,
        };
        saver.replace(asked).expect("it begins");
        assert!(keepers[3].waits_for(1, SOON), "it got a copy");
        assert_eq!(saver.now().coming.as_deref(), Some("k3"));
        running.stops();
        // It does so only after a while, and nobody waits for that.
        keepers[3].remembers.store(true, Ordering::Release);
        let begun = Instant::now();
        let _saver = match stops {
            true => {
                saver.end().expect("two write down that it ended");
                None
            }
            false => {
                saver.last(LAST).expect("all of it is confirmed");
                saver.forget().expect("two forget it");
                Some(saver)
            }
        };
        assert!(begun.elapsed() < Duration::from_secs(3), "nobody waits");
        assert_eq!(keepers[3].has().forgot, 0);
        keepers[3].remembers.store(false, Ordering::Release);
        let until = Instant::now() + SOON;
        while keepers[3].has().forgot == 0 {
            assert!(Instant::now() < until, "stopped: {stops}: it has it still");
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(300));
        assert!(!keepers[3].has().whole, "it does not begin with it again");
        nothing_wrong(&outside);
    }
}

/// The third keeper may be slow to forget the machine, and claim it meanwhile. It refuses then, and that ends nothing: the
/// machine runs on unprotected. Nor does it if it answers before the second one. This whole program would end.
#[test]
#[ignore = "needs /dev/kvm"]
fn who_refuses_while_two_forget_ends_nothing() {
    let _alone = lock(&ALONE);
    for first in [false, true] {
        let directory = tempfile::tempdir().expect("a directory");
        let outside = outside(directory.path(), &Arc::default());
        let keepers = &outside.keepers;
        let (mut running, subject) = Running::new(None, None, &outside, 74);
        running.goes();
        let saver = Saver::start(subject, &kept(1, None, keepers)).expect("it starts");
        saver.protected(SOON).expect("protected");
        running.stops();
        saver.last(LAST).expect("all of it is confirmed");
        let slow = &keepers[if first { 1 } else { 2 }];
        slow.remembers.store(true, Ordering::Release);
        std::thread::scope(|scope| {
            if first {
                keepers[2].has().promised = 2;
                scope.spawn(|| {
                    std::thread::sleep(Duration::from_millis(500));
                    slow.remembers.store(false, Ordering::Release);
                });
            }
            saver.forget().expect("two forget it");
        });
        drop(saver);
        keepers[2].has().promised = 2;
        std::thread::sleep(Duration::from_secs(1));
        assert_eq!(keepers[2].has().forgot, 0, "it refused, first: {first}");
        nothing_wrong(&outside);
    }
}

/// Where a server is that is out of reach: it takes no connection, and refuses none, for as long as the others are kept.
fn out_of_reach() -> (String, impl Sized) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    // SAFETY: a plain system call on a socket of ours.
    assert_eq!(unsafe { libc::listen(listener.as_raw_fd(), 0) }, 0);
    let at = listener.local_addr().expect("its address");
    let mut waiting = Vec::new();
    let soon = Duration::from_millis(100);
    while let Ok(waits) = std::net::TcpStream::connect_timeout(&at, soon) {
        waiting.push(waits);
    }
    (at.to_string(), (listener, waiting))
}

/// As protection ends the machine stands still until its saver is gone. That waits for no answer of a server that gives none.
#[test]
#[ignore = "needs /dev/kvm"]
fn as_it_ends_nobody_waits_for_a_keeper_out_of_reach() {
    let _alone = lock(&ALONE);
    let (at, _others) = out_of_reach();
    let took: Vec<_> = (0..6)
        .map(|round| {
            let directory = tempfile::tempdir().expect("a directory");
            let outside = outside_with(2, directory.path(), &Arc::default());
            let mut kept = kept(1, None, &outside.keepers);
            kept.keepers.push(proto::Keeper {
                name: "k2".into(),
                at: at.clone(),
            });
            let (mut running, subject) = Running::new(None, None, &outside, 75);
            running.goes();
            let saver = Saver::start(subject, &kept).expect("it starts");
            saver.protected(SOON).expect("protected");
            // Now in the middle of an attempt to reach it, now between two of them.
            std::thread::sleep(Duration::from_millis(110 * round));
            running.stops();
            saver.last(LAST).expect("all of it is confirmed");
            saver.forget().expect("two forget it");
            let begun = Instant::now();
            drop(saver);
            nothing_wrong(&outside);
            begun.elapsed()
        })
        .collect();
    println!("gone after {took:?}");
    let longest = took.iter().max().expect("some");
    assert!(*longest < Duration::from_millis(60), "{longest:?}");
}

/// The end of being kept, as `Vm::unprotect` does it. While two keepers don't forget the machine it goes on protected, and
/// one that did gets all of it again.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_machine_is_protected_until_two_keepers_forgot_it() {
    let _alone = lock(&ALONE);
    let directory = tempfile::tempdir().expect("a directory");
    let checked = Arc::new(AtomicU64::new(0));
    let outside = outside(directory.path(), &checked);
    let keepers = &outside.keepers;
    let (mut running, subject) = Running::new(None, None, &outside, 51);
    running.goes();
    let saver = Saver::start(subject, &kept(1, None, keepers)).expect("it starts");
    saver.protected(SOON).expect("protected");

    // It stands still with nothing of it missing, and goes on.
    running.stops();
    saver.last(LAST).expect("all of it is confirmed");
    let whole = keepers
        .iter()
        .filter(|keeper| {
            let has = keeper.has();
            has.whole
                && running.differing(&has).is_empty()
                && sectors(&has) == *lock(&outside.sectors)
        })
        .count();
    assert!(whole >= 2, "{whole} have all of it");
    running.goes();

    // Only the first forgets it.
    let remember = |all: bool| {
        keepers[1..]
            .iter()
            .for_each(|keeper| keeper.remembers.store(all, Ordering::Release));
    };
    remember(true);
    assert!(saver.forget().is_err());
    let before = saver.now().confirmed;
    assert_eq!(keepers[0].has().forgot, 1);
    assert!(keepers[0].waits_for(before, SOON), "it has all of it again");

    let checks = checked.load(Ordering::Relaxed);
    let until = Instant::now() + SOON;
    while checked.load(Ordering::Relaxed) < checks + 3 {
        assert!(Instant::now() < until, "its copies are held against it");
        std::thread::sleep(Duration::from_millis(10));
    }
    remember(false);
    let _ = running.machine.processors.pause();
    saver.last(LAST).expect("all of it is confirmed");
    let begun = Instant::now();
    saver.forget().expect("two forget it");
    println!("forgotten in {:?}", begun.elapsed());
    running.goes();
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        keepers
            .iter()
            .filter(|keeper| keeper.newest().is_none())
            .count()
            >= 2
    );
    drop(saver);
    running.stops();
    nothing_wrong(&outside);
}

/// With three real keepers: what a claim hands over is the machine as it stood still, another vmm goes on from it, and the
/// keepers write down that it is forgotten, or that it ended.
#[test]
#[ignore = "needs /dev/kvm"]
fn the_real_keepers_hand_over_what_the_machine_was() {
    let _alone = lock(&ALONE);
    use virtax_keeper::client::{Client, Dropped};
    use virtax_keeper::keeper::{Options, serve};
    use virtax_keeper::wire::{Begin, Keeper};

    let directory = tempfile::tempdir().expect("a directory");
    let keepers: Vec<Keeper> = (0..3)
        .map(|index| {
            let free = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
            Keeper {
                name: format!("k{index}"),
                at: free.local_addr().expect("bound").to_string(),
            }
        })
        .collect();
    let clients: Vec<Client> = keepers
        .iter()
        .map(|keeper| {
            let data = directory.path().join(&keeper.name);
            let options = Options {
                name: keeper.name.clone(),
                listen: keeper.at.clone(),
                socket: data.with_extension("sock"),
                data,
                times: virtax_keeper::machine::Times {
                    // Only this test claims.
                    silence: Duration::from_secs(1000),
                    closed: Duration::from_secs(1000),
                    ..Default::default()
                },
                sizes: virtax_keeper::machine::Sizes {
                    half: 64 << 20,
                    past: 0,
                    room: 0,
                },
                key: virtax_keeper::proof::Key::new(super::stand_in::KEY).expect("a key"),
            };
            let client = Client::new(&options.socket);
            std::thread::spawn(move || serve(options));
            client
        })
        .collect();
    std::thread::sleep(Duration::from_millis(200));
    let begin = |token: &str| {
        Some(Begin {
            token: token.into(),
            keepers: keepers.clone(),
        })
    };
    let kept = |on: usize, claimed: &virtax_keeper::client::Claimed| proto::Kept {
        term: claimed.term,
        on: keepers[on].name.clone(),
        token: claimed.token.clone(),
        keepers: keepers
            .iter()
            .map(|keeper| proto::Keeper {
                name: keeper.name.clone(),
                at: keeper.at.clone(),
            })
            .collect(),
        goes_on: (claimed.at != At::default()).then(|| proto::GoesOn {
            term: claimed.at.term,
            save: claimed.at.save,
            ..proto::GoesOn::default()
        }),
        node_key: Some(super::stand_in::KEY.into()),
        ..proto::Kept::default()
    };
    let claims = |on: usize, begin| clients[on].claim("mch_try", begin, 2 * SOON);
    let outside = Arc::new(Outside::default());
    let runs = |from: Option<&std::fs::File>, on, claimed, seed| {
        let (running, subject) = Running::new(from, None, &outside, seed);
        let saver = Saver::start(subject, &kept(on, claimed)).expect("it starts");
        running.goes();
        saver.protected(6 * SOON).expect("protected");
        std::thread::sleep(Duration::from_secs(1));
        (running, saver)
    };

    let first = claims(0, begin("t")).expect("it begins to be kept");
    let (mut running, saver) = runs(None, 0, &first, 61);
    running.stops();
    saver.last(LAST).expect("all of it is confirmed");
    println!("{:?}", saver.now());
    drop(saver);
    let next = claims(1, None).expect("another server goes on");
    let memory = std::fs::File::open(next.dir.join("memory")).expect("its memory");
    let disk = std::fs::File::open(next.dir.join("disk-0")).expect("its disk");
    let mut has = vec![0; memory.metadata().expect("its size").len() as usize];
    memory.read_exact_at(&mut has, 0).expect("read");
    assert!(
        memory_of(&running.machine.guest).concat() == has,
        "the memory is another"
    );
    for (sector, data) in lock(&outside.sectors).iter() {
        let mut has = vec![0; SECTOR];
        disk.read_exact_at(&mut has, sector * SECTOR as u64)
            .expect("read");
        assert!(has == *data, "sector {sector} is another");
    }
    drop(running);

    let (mut running, saver) = runs(Some(&memory), 1, &next, 71);
    running.stops();
    saver.last(LAST).expect("all of it is confirmed");
    saver.forget().expect("two forget it");
    drop(saver);
    let mut none = claims(2, None).expect_err("nobody goes on from it");
    if !none.is::<Dropped>() {
        // The third keeper forgot it just as it claimed it, and that claim came to nothing: a worker asks again then.
        none = claims(2, None).expect_err("nobody goes on from it");
    }
    assert!(none.is::<Dropped>(), "{none:#}");

    let again = claims(0, begin("u")).expect("it begins to be kept again");
    let (mut running, saver) = runs(None, 0, &again, 81);
    running.stops();
    saver.end().expect("two write down that it ended");
}

/// Rule 5: a vmm that a keeper refuses ends at once, with the exit code that says why. So does one whose term another vmm
/// has already saved the machine in, and one that two keepers do not forget, once that is known.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_vmm_that_is_not_the_one_ends_at_once() {
    let _alone = lock(&ALONE);
    const INSIDE: &str = "VIRTAX_TRY_REFUSED";
    if let Ok(how) = std::env::var(INSIDE) {
        // The one outside made it, and removes it: this one is to end without a chance to.
        let directory = std::env::current_dir().expect("a directory");
        let outside = outside(&directory, &Arc::default());
        let (mut running, subject) = Running::new(None, None, &outside, 41);
        running.goes();
        let saver = Saver::start(subject, &kept(1, None, &outside.keepers)).expect("it starts");
        saver.protected(SOON).expect("protected");
        assert!(outside.keepers[1].waits_for(1, SOON));
        if how == "twice" {
            // As if a second vmm had gone on in the same term.
            outside.keepers[1].has().newest = At {
                term: 1,
                save: 1_000_000,
            };
            outside.keepers[1].cut();
        } else if how == "not forgotten" {
            running.stops();
            saver.last(LAST).expect("all of it is confirmed");
            outside.keepers[0].remembers.store(true, Ordering::Release);
            outside.keepers[1].has().promised = 2;
            assert!(saver.forget().is_err());
            running.goes();
        } else {
            outside.keepers[1].refuses.store(true, Ordering::Release);
        }
        std::thread::sleep(SOON);
        std::process::exit(1);
    }
    for how in ["refused", "twice", "not forgotten"] {
        let directory = tempfile::tempdir().expect("a directory");
        let ended = std::process::Command::new(std::env::current_exe().expect("this program"))
            .current_dir(directory.path())
            .args(["--ignored", "--exact"])
            .arg("vm::kept::saver::tests::a_vmm_that_is_not_the_one_ends_at_once")
            .env(INSIDE, how)
            .status()
            .expect("it runs");
        assert_eq!(ended.code(), Some(crate::vm::kept::SUPERSEDED), "{how}");
    }
}

/// A page is watched again while the machine runs. What it writes in just that moment is in no log, and must be found all the
/// same: here the moment is made long, and every save is held against the memory it is of.
#[test]
#[ignore = "needs /dev/kvm"]
fn what_is_written_as_a_page_is_watched_again_is_found() {
    let _alone = lock(&ALONE);
    const LOOKED_AT: usize = 5 << 20;
    let machine = machine(&SELDOM, None);
    let memory = Arc::new(Memory::new(&machine.guest, 0).expect("room"));
    let mut finder = Finder::start(machine.vm.clone(), memory.clone(), 2, true).expect("it starts");
    let stopper = machine.processors.stopper();
    let mut copy = memory_of(&machine.guest).concat();
    machine.gate.set(Wanted::Run);
    let (mut faulted, mut most) = (0, 0);
    for save in 1..=800 {
        let turn = memory.take();
        assert!(stopper.stop());
        finder.copy().expect("asked");
        faulted += finder.faulted;
        most = most.max(finder.compared);
        finder.copied();
        let held = memory_of(&machine.guest)[0][..LOOKED_AT].to_vec();
        // Compared while the machine writes on: none of that is this save's.
        stopper.go();
        let changes = finder.changes();
        let frame = wire::save(save, &SaveHead::default(), b"", &changes, &[], &[]);
        for block in Save::read(&frame[wire::HEAD..]).expect("whole").blocks() {
            for (head, chunks) in block.expect("unpacked").pages() {
                let page = &mut copy.as_chunks_mut::<{ wire::PAGE }>().0[head.page as usize];
                wire::lay(page, head.chunks, chunks);
            }
        }
        assert!(
            copy[..LOOKED_AT] == held,
            "save {save} is not what the machine held"
        );
        drop(turn);
        std::thread::sleep(Duration::from_micros(200));
        finder.watch().expect("watched");
        std::thread::sleep(Duration::from_micros(200));
    }
    assert!(
        faulted > 3_000,
        "only {faulted} pages were watched and written"
    );
    assert!(most > super::pages::COPIED, "at most {most} at once");
}

/// Once a machine has more pages in KVM's log than are worth comparing each time, all of them are watched again, though it wrote
/// them just now.
#[test]
#[ignore = "needs /dev/kvm"]
fn too_many_pages_are_watched_again_at_once() {
    let _alone = lock(&ALONE);
    let machine = machine(&FILLS, None);
    let memory = Arc::new(Memory::new(&machine.guest, 0).expect("room"));
    let mut finder = Finder::start(machine.vm.clone(), memory.clone(), 2, true).expect("it starts");
    let stopper = machine.processors.stopper();
    assert!(stopper.stop());
    machine.gate.set(Wanted::Run);
    // It runs until it wrote so many pages, and stands still from then on.
    let runs = |finder: &mut Finder, pages: usize| {
        stopper.go();
        let since = Instant::now();
        while finder.written().expect("asked") < pages {
            assert!(since.elapsed() < SOON);
            std::thread::sleep(Duration::from_micros(100));
        }
        assert!(stopper.stop());
    };
    let save = |finder: &mut Finder| {
        let _turn = memory.take();
        finder.copy().expect("asked");
        finder.copied();
        finder.changes();
        finder.watch().expect("watched");
        finder.compared
    };
    runs(&mut finder, 100);
    let few = save(&mut finder);
    assert!((100..CROWD).contains(&few), "{few} pages");
    // They stay in the log, for the machine may write them again soon.
    assert_eq!([save(&mut finder), save(&mut finder)], [few; 2]);
    runs(&mut finder, CROWD + 1);
    let many = save(&mut finder);
    assert!(many > CROWD, "{many} pages");
    // Whatever was written as they were about to be watched is found, and then there is nothing left to compare.
    assert_eq!([save(&mut finder), save(&mut finder)], [many, 0]);
    stopper.go();
}

#[test]
fn a_machine_is_held_when_its_next_save_would_be_large() {
    let (heavy, took) = (links::HEAVY, Duration::from_millis(10));
    assert!(!grows(0, 0, 0.0, took));
    assert!(!grows(heavy, MANY, 0.0, took));
    assert!(grows(heavy + 1, 0, 0.0, took), "this one is");
    assert!(grows(0, MANY + 1, 0.0, took), "it writes a lot just now");
    let fast = heavy as f64 / took.as_secs_f64();
    assert!(!grows(0, 0, fast * 0.9, took));
    assert!(grows(0, 0, fast * 1.1, took), "it did of late");
    assert!(!grows(0, 0, fast * 1.1, took / 2), "not for so long");
}

#[test]
fn the_runs_are_the_ones_of_the_memory() {
    let made = memory::make(&Backing::Plain, SIZE, mem::BLOCK).expect("memory");
    let runs = Memory::new(&made.guest, 0).expect("room").runs();
    assert_eq!(runs[0], Run { at: 0, size: SIZE });
    assert_eq!((runs.len(), runs[1].size), (2, mem::BLOCK));
}

/// Whatever becomes of the thread that takes the saves, a machine that is saved no more does not go on in silence, with its
/// keepers told that it lives: its vmm ends, and another one goes on.
#[test]
#[ignore = "needs /dev/kvm"]
fn a_vmm_that_can_save_no_more_ends() {
    let _alone = lock(&ALONE);
    const INSIDE: &str = "VIRTAX_TRY_PANIC";
    if std::env::var_os(INSIDE).is_some() {
        let directory = std::env::current_dir().expect("a directory");
        let outside = outside(&directory, &Arc::default());
        let (running, mut subject) = Running::new(None, None, &outside, 91);
        let (mut state, mut asked) = (subject.state, 0);
        subject.state = Box::new(move |shuts, help| {
            asked += 1;
            assert!(asked < 30, "told to panic");
            state(shuts, help)
        });
        running.goes();
        let _saver = Saver::start(subject, &kept(1, None, &outside.keepers)).expect("it starts");
        std::thread::sleep(SOON);
        std::process::exit(2);
    }
    let directory = tempfile::tempdir().expect("a directory");
    let ended = std::process::Command::new(std::env::current_exe().expect("this program"))
        .current_dir(directory.path())
        .args(["--ignored", "--exact"])
        .arg("vm::kept::saver::tests::a_vmm_that_can_save_no_more_ends")
        .env(INSIDE, "1")
        .status()
        .expect("it runs");
    assert_eq!(ended.code(), Some(1));
}
