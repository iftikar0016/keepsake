//! A protected machine's net device. What the machine sends is copied out of its memory at once and answered, and goes to the
//! tap once the save that knows of it is confirmed. What it receives reaches it at once.
//!
//! The guest sees the same device as `virtio::net`, which has the kernel's vhost-net serve it. This one is served by the
//! vmm's own threads, two for each queue pair and one for the control queue. A thread holds its queue for one small piece of
//! work at a time. Shutting the device is taking every queue from its thread, so a queue then stands exactly at what was
//! answered: a request is taken, carried out and answered in one piece, and nothing is ever under way.

mod outbox;
mod receive;
mod ring;
mod send;
#[cfg(feature = "testing")]
pub mod trial;

use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use virtio_queue::QueueT;
use vm_memory::Bytes;
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use self::outbox::Outbox;
use super::gate::{Bell, Kept, Sealed, Shut};
use crate::proto::saved;
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::virtio::net::{self, Commands, Mac, Used};
use crate::vm::virtio::ring::{Stop, parts, reachable, wrong};
use crate::vm::virtio::tap::Queues;
use crate::vm::virtio::{Activated, Activation, Active, Backend, Ending, Position, Positions};

/// The most bytes a packet has, its header and all: 64 KiB for the tap to cut, and what is put before them.
const LARGEST: usize = (64 << 10) + 128;

/// What the device's threads, its saver and the device itself share. It outlives a start of the device: what the machine said
/// before it was started again still waits for its save.
struct Shared {
    taps: Arc<Queues>,
    /// Each queue while the device runs, the control queue last. A thread that works on one holds it.
    queues: Vec<Mutex<Option<Active>>>,
    /// Somebody wants the device shut: each thread lets go of its queue after the piece it is at, and waits for its turn.
    wanted: AtomicBool,
    turn: Mutex<()>,
    outbox: Outbox,
    bell: Bell,
    /// For each queue but the control queue, wakes its thread: the outbox has room again, or the tap attached the queue.
    wakes: Vec<EventFd>,
    /// The pairs the driver was last told it uses, readable while the control queue's thread is changing them.
    used: AtomicUsize,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    fn wanted(&self) -> bool {
        self.wanted.load(Ordering::Acquire)
    }

    /// Takes queue `index` for one piece of work, after whoever wants the device shut.
    fn enter(&self, index: usize) -> MutexGuard<'_, Option<Active>> {
        if self.wanted() {
            drop(lock(&self.turn));
        }
        lock(&self.queues[index])
    }

    fn write(&self) {
        self.outbox.write(&self.taps.0, &self.wakes);
    }
}

/// The device's turn is taken: dropped, its threads go on.
struct Turn<'a> {
    wanted: &'a AtomicBool,
    _turn: MutexGuard<'a, ()>,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.wanted.store(false, Ordering::Release);
    }
}

struct Closed<'a> {
    // Given back before the turn is.
    queues: Vec<MutexGuard<'a, Option<Active>>>,
    _turn: Turn<'a>,
    outbox: &'a Outbox,
}

impl Kept for Shared {
    fn shut(&self) -> Box<dyn Shut + '_> {
        let turn = lock(&self.turn);
        self.wanted.store(true, Ordering::Release);
        Box::new(Closed {
            queues: self.queues.iter().map(lock).collect(),
            _turn: Turn {
                wanted: &self.wanted,
                _turn: turn,
            },
            outbox: &self.outbox,
        })
    }

    fn let_go(&self, save: u64) {
        self.outbox.confirmed(save);
        self.write();
    }

    fn hold(&self, on: bool) {
        self.outbox.hold(on);
        self.write();
    }

    fn again(&self, packets: Vec<Vec<u8>>) {
        self.outbox.first(packets);
        self.bell.ring();
    }
}

impl Shut for Closed<'_> {
    fn positions(&self) -> Positions {
        self.queues.iter().map(|held| position(held)).collect()
    }

    fn seal(&mut self, save: u64) -> Sealed {
        Sealed {
            packets: self.outbox.seal(save),
            ..Sealed::default()
        }
    }
}

/// Where a queue stands: at its first unanswered request, whatever its thread took a look at beyond that.
fn position(active: &Option<Active>) -> Option<Position> {
    active
        .as_ref()
        .map(|active| Position::settled(active.queue.next_used()))
}

pub struct Net {
    mac: Mac,
    largest: u16,
    shared: Arc<Shared>,
    used: Arc<Mutex<Used>>,
    /// The pairs a state says the driver uses, for the start from it.
    from_state: Option<usize>,
    threads: Vec<(Stop, JoinHandle<()>)>,
}

impl Net {
    /// A net on the open queues of a tap that the device before it hands on. With `holding` nothing the machine says goes out
    /// before the save after it is confirmed; without, everything goes out at once until the first save.
    pub fn new(
        mac: Mac,
        largest: u16,
        taps: Arc<Queues>,
        bell: Bell,
        holding: bool,
    ) -> anyhow::Result<Self> {
        let used = Used::new(Arc::clone(&taps));
        let queues = taps.0.len() * 2;
        Ok(Self {
            mac,
            largest,
            shared: Arc::new(Shared {
                queues: (0..=queues).map(|_| Mutex::new(None)).collect(),
                wanted: AtomicBool::new(false),
                turn: Mutex::new(()),
                outbox: Outbox::new(holding),
                bell,
                wakes: (0..queues)
                    .map(|_| EventFd::new(EFD_NONBLOCK))
                    .collect::<Result<_, _>>()?,
                used: AtomicUsize::new(used.pairs()),
                taps,
            }),
            used: Arc::new(Mutex::new(used)),
            from_state: None,
            threads: Vec::new(),
        })
    }

    fn pairs(&self) -> u16 {
        u16::try_from(self.shared.taps.0.len()).unwrap_or(1)
    }

    /// Hands queue `index` to a thread that runs `serve`.
    fn start(
        &mut self,
        name: &str,
        index: usize,
        active: Active,
        serve: impl FnOnce(&Shared, &Stop, &EventFd) + Send + 'static,
    ) -> anyhow::Result<()> {
        let (stop, kick) = (Stop::new()?, active.kick.try_clone()?);
        *lock(&self.shared.queues[index]) = Some(active);
        let (shared, watching) = (Arc::clone(&self.shared), stop.clone());
        let thread = std::thread::Builder::new()
            .name(name.into())
            .spawn(move || serve(&shared, &watching, &kick))?;
        self.threads.push((stop, thread));
        Ok(())
    }
}

impl Backend for Net {
    fn id(&self) -> u16 {
        1
    }

    fn class(&self) -> u32 {
        0x02_00_00
    }

    fn features(&self) -> u64 {
        net::offered(self.pairs())
    }

    fn queues(&self) -> u16 {
        self.pairs() * 2 + 1
    }

    fn queue_size(&self) -> u16 {
        net::QUEUE_SIZE
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        net::configured(self.mac, self.pairs(), self.largest, offset, data);
    }

    fn adopt(&mut self, saved: &[u8]) -> bool {
        let another = net::another(self.mac, saved);
        self.mac = another.unwrap_or(self.mac);
        another.is_some()
    }

    fn activate(&mut self, activation: Activation) -> anyhow::Result<()> {
        self.reset().end();
        let features = activation.features;
        self.shared.taps.offload(net::offload(features))?;
        let pairs = usize::from(self.pairs());
        let multi = features & net::MQ != 0;
        // As `virtio::net` has it: every pair until the driver says how many it uses.
        let used = match activation.activated {
            _ if !multi => 1,
            Activated::ByDriver => pairs,
            Activated::AfterPause => net::lock(&self.used).pairs(),
            Activated::FromState => self.from_state.take().unwrap_or(pairs),
        };
        let used = used.clamp(1, pairs);
        net::lock(&self.used).only(used)?;
        self.shared.used.store(used, Ordering::Release);
        let mergeable = features & net::MRG_RXBUF != 0;
        let commands = Commands {
            used: Arc::clone(&self.used),
            multi,
        };
        let mut queues = activation.queues;
        if let Some(control) = queues.get_mut(pairs * 2).and_then(Option::take) {
            let memory = activation.memory.clone();
            self.start(
                "virtax-net-control",
                pairs * 2,
                control,
                move |shared, stop, kick| {
                    serve_control(shared, &memory, stop, kick, &commands);
                },
            )?;
        }
        for (index, active) in queues.into_iter().take(pairs * 2).enumerate() {
            let Some(active) = active else {
                continue;
            };
            let (memory, pair) = (activation.memory.clone(), index / 2);
            if index % 2 == 0 {
                self.start("virtax-net-in", index, active, move |shared, stop, kick| {
                    receive::serve(shared, pair, &memory, stop, kick, mergeable);
                })?;
            } else {
                self.start(
                    "virtax-net-out",
                    index,
                    active,
                    move |shared, stop, kick| {
                        send::serve(shared, pair, &memory, stop, kick);
                    },
                )?;
            }
        }
        Ok(())
    }

    fn save_more(&self, device: &mut saved::Device) {
        device.pairs_used = u32::try_from(self.shared.used.load(Ordering::Acquire)).unwrap_or(0);
    }

    fn restore_more(&mut self, device: &saved::Device) -> anyhow::Result<()> {
        self.from_state = usize::try_from(device.pairs_used)
            .ok()
            .filter(|pairs| *pairs != 0);
        Ok(())
    }

    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        let threads = std::mem::take(&mut self.threads);
        threads.iter().for_each(|(stop, _)| stop.set());
        // Every thread is waited for, whatever became of one.
        let failed = threads
            .into_iter()
            .filter_map(|(_, thread)| thread.join().err())
            .count();
        let queues = self.shared.queues.iter();
        let positions = queues.map(|queue| position(&lock(queue).take())).collect();
        anyhow::ensure!(failed == 0, "a thread of the net's panicked");
        Ok(positions)
    }

    fn reset(&mut self) -> Ending {
        let threads = std::mem::take(&mut self.threads);
        threads.iter().for_each(|(stop, _)| stop.set());
        // From here on no thread takes anything from the machine: each finds its queue gone.
        for queue in &self.shared.queues {
            lock(queue).take();
        }
        let mut ending = Ending::default();
        for (_, thread) in threads {
            ending.join(thread);
        }
        ending
    }

    fn taps(&self) -> Option<Arc<Queues>> {
        Some(Arc::clone(&self.shared.taps))
    }

    fn kept(&self) -> Option<Arc<dyn Kept>> {
        Some(Arc::clone(&self.shared) as Arc<dyn Kept>)
    }
}

impl Drop for Net {
    fn drop(&mut self) {
        self.reset().end();
    }
}

/// Serves the control queue. A command can take milliseconds (the tap changes under a lock of the host's), so nothing is held
/// meanwhile: a save taken then has the command unanswered, and it is carried out again after it, which changes nothing.
fn serve_control(
    shared: &Shared,
    memory: &GuestMemoryMmap,
    stop: &Stop,
    kick: &EventFd,
    commands: &Commands,
) {
    let index = shared.queues.len() - 1;
    while !stop.is_set() {
        let taken = {
            let mut held = shared.enter(index);
            let Some(active) = held.as_mut() else {
                return;
            };
            let queue = &mut active.queue;
            if !reachable(queue, memory) {
                None
            } else if let Some(chain) = queue.pop_descriptor_chain(memory) {
                let head = chain.head_index();
                let Some(parts) = parts(chain, queue.size()) else {
                    wrong(
                        queue,
                        "a request links more parts than the queue has places",
                    );
                    continue;
                };
                Some((head, net::command(memory, &parts)))
            } else if queue.enable_notification(memory).unwrap_or(false) {
                continue;
            } else {
                None
            }
        };
        let Some((head, command)) = taken else {
            let [_, kicked, ..] = wait([
                (stop.fd(), libc::POLLIN),
                (std::os::fd::AsRawFd::as_raw_fd(kick), libc::POLLIN),
                (-1, 0),
                (-1, 0),
            ]);
            if kicked {
                let _ = kick.read();
            }
            continue;
        };
        let answer = command.map(|(said, at)| (commands.answer(&said), at));
        shared
            .used
            .store(net::lock(&commands.used).pairs(), Ordering::Release);
        shared.wakes.iter().for_each(|wake| drop(wake.write(1)));
        let mut held = shared.enter(index);
        let Some(active) = held.as_mut() else {
            return;
        };
        let queue = &mut active.queue;
        let before = queue.next_used();
        let written = answer.is_some_and(|(answer, at)| memory.write_obj(answer, at).is_ok());
        if ring::answer(queue, memory, [(head, u32::from(written))]).is_err() {
            wrong(queue, "a request cannot be answered");
        }
        if ring::wanted(queue, memory, before) {
            active.interrupt.trigger();
        }
    }
}

/// Waits until one of these has what is asked of it, and says which have; -1 stands for none.
fn wait(what: [(RawFd, i16); 4]) -> [bool; 4] {
    let mut polled = what.map(|(fd, events)| libc::pollfd {
        fd,
        events,
        revents: 0,
    });
    // SAFETY: polled is a valid array of four pollfd that outlives the call.
    let ready = unsafe { libc::poll(polled.as_mut_ptr(), 4, -1) };
    polled.map(|polled| ready > 0 && polled.revents != 0)
}

#[cfg(test)]
mod tests;
