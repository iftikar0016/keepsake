//! Takes the saves of a protected machine and sends them to its keepers.
//!
//! One thread takes the saves, one for each keeper sends them (`links`), and a few help to compare what was written with what
//! it was before (`pages`). While the machine stands still only what must be is done; the frame is put together and sent
//! while it runs again.

pub mod attempt;
mod links;
mod look;
pub(in crate::vm) mod pages;
#[cfg(all(test, target_arch = "x86_64"))]
mod stand_in;
#[cfg(all(test, target_arch = "x86_64"))]
mod tests;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use kvm_ioctls::VmFd;
use prost::Message;
use virtax_keeper::proof::Key;
use virtax_keeper::wire::{self, At, Changes, Packet, SaveHead, Write};

use super::gate::Bell;
use super::state::Help;
use super::{Device, Part, Shuts};
use crate::proto;
use crate::proto::saved;
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::vcpu::{Stopper, look_again};
use links::{Links, Place};
use look::Look;
use pages::{Finder, Memory};

type State = Box<dyn FnMut(&Shuts<'_>, &Help) -> anyhow::Result<saved::State> + Send>;

/// What the saver needs of a machine.
pub struct Subject {
    pub machine: String,
    pub vm: Arc<VmFd>,
    pub guest: GuestMemoryMmap,
    pub stopper: Stopper,
    pub devices: Vec<Device>,
    pub bell: Bell,
    /// Reads what of the machine is not memory, and helps while it waits. Called with the processors stopped and every device
    /// shut. It only reads: what it wrote into the machine's memory would be missing in the save.
    pub state: State,
}

/// How often the machine is saved.
#[derive(Debug, Clone, Copy)]
struct Pace {
    /// The least and the most time between the starts of two saves.
    least: Duration,
    most: Duration,
    /// At most how many thousandths of the time a busy machine may stand still.
    still: u32,
}

/// What share of the time that a machine's processors have nothing to do may go into saves as well: standing still then costs
/// it nothing, and what it said is let go the sooner. Not all of it, since a save costs its server something too.
const IDLE_SHARE: f64 = 0.35;
/// A save that is larger is taken sooner after the one before.
const SMALL: usize = links::HEAVY / 2;
/// Before it may have changed more than this a machine is saved even if nobody waits for it: whoever hears from it next waits
/// until two keepers have all of that.
const LARGE: usize = 2 * links::HEAVY;
/// A machine is taken to change its memory as fast as it did at its fastest, by so much less with each save since.
const SLOWS: f64 = 0.9;
/// One that wrote so many pages that it had not written for a while writes as fast as it can, and there are more to come.
const MANY: usize = if cfg!(test) {
    1024
} else {
    2 * LARGE / wire::PAGE
};
/// How often that is looked at while nobody waits for a save, unless to look takes longer than a fiftieth of that, or the
/// machine's processors hardly run.
const LOOKS: Duration = Duration::from_millis(10);
/// So long at most a machine stands still because too much is on its way to its keepers. If they are gone, that helps nobody.
const BRAKED: Duration = Duration::from_secs(1);
/// How much the last save counts in how busy the machine is taken to be.
const NEWEST: f64 = 0.2;

impl Pace {
    fn of(pace: Option<proto::Pace>) -> Self {
        let pace = pace.unwrap_or_default();
        let given = |value: u32, usual: u32| if value > 0 { value } else { usual };
        let least = given(pace.least_us, 1_000);
        Self {
            least: Duration::from_micros(least.into()),
            most: Duration::from_micros(given(pace.most_us, 100_000).max(least).into()),
            still: given(pace.still, 50),
        }
    }

    /// How long after the start of a save that held the machine for `held` the next one may start, when its processors are
    /// `busy` for that share of the time.
    fn after(&self, held: Duration, busy: f64) -> Duration {
        let share = f64::from(self.still) / 1000.0 + (1.0 - busy.clamp(0.0, 1.0)) * IDLE_SHARE;
        held.div_f64(share).clamp(self.least, self.most)
    }

    /// As that, for a machine whose save of `bytes` is what it changed as it ran for `went`: sooner if the next one would be
    /// large, since whoever hears from the machine waits as long as a save takes to its keepers.
    fn sooner(&self, pause: Duration, went: Duration, bytes: usize) -> Duration {
        let small = went.mul_f64(SMALL as f64 / bytes.max(1) as f64);
        pause.min(small).max(self.least)
    }

    /// How long after the start of a save the next one is taken even if nobody waits for it, when the machine changes `fast`
    /// bytes in a second.
    fn latest(&self, fast: f64) -> Duration {
        Duration::from_secs_f64(LARGE as f64 / fast.max(1.0)).clamp(self.least, self.most)
    }
}

/// Whether a machine's next save would be large if it went on while this one is looked through. This one is already, as far as
/// is known so far: `found` bytes, and `fresh` pages that it had not written for a while. Or it changes `fast` bytes in a
/// second, and this one is looked through for as long as the last one `looked`.
fn grows(found: usize, fresh: usize, fast: f64, looked: Duration) -> bool {
    fresh > MANY || found as f64 + fast * looked.as_secs_f64() > links::HEAVY as f64
}

/// A machine whose processors did nothing for this long has nothing to do.
const REST: Duration = Duration::from_micros(40);
/// The helpers are woken this long before a save that has much to compare.
const AHEAD: Duration = Duration::from_micros(80);
/// How many pages are much to compare.
const MUCH: usize = 64;
/// A machine that cannot be saved for this long is better off going on from its last save than held back for ever.
const HOPELESS: Duration = Duration::from_secs(10);
/// How long the end of a machine waits for two keepers.
pub const LAST: Duration = Duration::from_secs(10);
/// How long it waits for two of them to write down that they need it no more.
const FORGET: Duration = Duration::from_secs(5);

/// Why an attempt fails that one save cannot have.
const TOO_MUCH: &str = "it changed more than one save can have, which is about 1 GB";

pub struct Saver {
    links: Arc<Links>,
    bell: Bell,
    /// The save the machine goes on from.
    from: u64,
    pace: Pace,
    look: Look,
    /// No more saves are to be taken.
    over: Arc<AtomicBool>,
    taking: Option<JoinHandle<Taker>>,
    /// What that thread had, once it is stopped (`Saver::rests`).
    rests: Option<Taker>,
    sending: Vec<JoinHandle<()>>,
}

impl Saver {
    /// Begins to save the machine, which may be running. With `kept.goes_on` the keepers have what it goes on from; without,
    /// they get a full copy first, and it is protected in two steps. Until two keepers have the copy every save is open: nobody
    /// goes on from it, what the machine says goes out at once, and its disks write to its volumes. The next save closes that,
    /// in one standstill: from then on everything is held back, and the volumes are written no more.
    ///
    /// With `kept.goes_on` the processors must not have run yet: what they wrote before this is in no log. What the vmm wrote
    /// is marked, and goes into the first save.
    pub fn start(subject: Subject, kept: &proto::Kept) -> anyhow::Result<Self> {
        // Rule 1 is about three keepers: the second highest of two would be the lowest.
        anyhow::ensure!(
            kept.keepers.len() == 3 && matches!(kept.next.len(), 0 | 3),
            "a machine is kept by three keepers, not {}",
            kept.keepers.len()
        );
        let keepers = |of: &[proto::Keeper]| -> Vec<wire::Keeper> {
            of.iter()
                .map(|keeper| wire::Keeper {
                    name: keeper.name.clone(),
                    at: keeper.at.clone(),
                })
                .collect()
        };
        let from = kept
            .goes_on
            .as_ref()
            .map(|from| At {
                term: from.term,
                save: from.save,
            })
            .unwrap_or_default();
        let (taker, place) = Taker::new(subject, from.save, false, kept.goes_on.is_none())?;
        if kept.goes_on.is_none() {
            taker.finder.forget_the_vmms();
        }
        let mut disks: Vec<_> = place
            .devices
            .iter()
            .filter_map(|device| match device.part {
                Part::Disk { number, sectors } => Some((number, &device.label.name, sectors)),
                _ => None,
            })
            .collect();
        disks.sort_unstable();
        let open = wire::Open {
            machine: taker.machine.clone(),
            token: kept.token.clone(),
            term: kept.term,
            on: kept.on.clone(),
            keepers: wire::Set {
                keepers: keepers(&kept.keepers),
                next: keepers(&kept.next),
                before: kept.before.clone(),
                term: kept.term,
                number: 0,
            },
            memory: place.memory.runs(),
            disks: disks
                .into_iter()
                .map(|(_, name, sectors)| wire::Disk {
                    name: name.clone(),
                    sectors,
                })
                .collect(),
        };
        let key = kept.node_key.as_deref().map(Key::new);
        let key = key.transpose()?.unwrap_or_default();
        let mut saver = Self {
            bell: place.bell.clone(),
            links: Links::new(open, key, from, place),
            from: from.save,
            pace: Pace::of(kept.pace),
            look: Look::new(kept.looks_at),
            over: Arc::default(),
            taking: None,
            rests: None,
            sending: Vec::new(),
        };
        saver.sending = saver.links.start()?;
        saver.takes(taker)?;
        Ok(saver)
    }

    fn takes(&mut self, mut taker: Taker) -> anyhow::Result<()> {
        let (links, pace, over) = (self.links.clone(), self.pace, self.over.clone());
        let look = self.look.clone();
        self.taking = Some(
            std::thread::Builder::new()
                .name("virtax-saver".into())
                .spawn(move || {
                    let _vital = Vital;
                    // Usually a thread may be woken 50 µs late, so that several are woken at once.
                    // SAFETY: only this thread's own timers.
                    unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, 1_000) };
                    taker.run(&links, pace, look, &over);
                    taker
                })?,
        );
        Ok(())
    }

    /// The guest began anew in another vm, whose memory was all zeros before the vmm wrote the first of it: everything goes
    /// on as it was, and the next save says so. The processors of the old one are stopped for good, those of the new one did
    /// not run yet.
    ///
    /// The disks and nets are the same as before, with all they were told and no save has yet: the next one gets it.
    pub fn rebooted(mut self, subject: Subject) -> anyhow::Result<Self> {
        self.no_more()
            .context("the thread that saves the machine ended")?;
        let (taker, place) = Taker::new(subject, self.links.taken().save, true, false)?;
        self.bell = place.bell.clone();
        self.links.moves(place)?;
        self.over = Arc::default();
        self.takes(taker)?;
        Ok(self)
    }

    /// Fails while the machine attempts something: whoever wants another save, or other keepers, has to wait.
    pub fn undisturbed(&self) -> anyhow::Result<()> {
        self.links.undisturbed()
    }

    /// Whether the machine only begins to be protected.
    pub fn is_open(&self) -> bool {
        self.links.is_open()
    }

    /// Waits until the machine is protected.
    pub fn protected(&self, within: Duration) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.links.safe(self.from + 1, within),
            "two keepers did not have the machine within {within:?}"
        );
        Ok(())
    }

    pub fn now(&self) -> proto::KeptNow {
        proto::KeptNow {
            looked: self.look.looked(),
            ..self.links.now()
        }
    }

    /// Gives the machine another keeper: see `Links::replace`.
    pub fn replace(&self, asked: proto::ReplaceRequest) -> anyhow::Result<()> {
        let coming = asked.coming.context("no keeper is named that comes")?;
        if asked.give_up {
            return self.links.give_up_coming(&coming.name);
        }
        let (name, at) = (coming.name, coming.at);
        self.links
            .replace(&asked.leaving, wire::Keeper { name, at })
    }

    /// How many full copies were begun, for all keepers together.
    pub fn copies(&self) -> u64 {
        self.links.copies()
    }

    /// No more saves are taken once this returns.
    fn no_more(&mut self) -> Option<Taker> {
        if self.rests.is_some() {
            return self.rests.take();
        }
        self.over.store(true, Ordering::Release);
        self.bell.ring();
        self.links.wake();
        self.taking.take()?.join().ok()
    }

    /// Takes no save until the machine's next run (`Saver::rebooted`) or its `end`: its processors are about to go.
    pub fn rests(&mut self) {
        self.gives_way("the machine started again before it was over");
        self.rests = self.no_more();
    }

    /// Gives up a machine that only begins to be protected: nobody can go on with it, and its volumes have all that its disks
    /// were told, but for a flush. Says whether it is given up; if not, everything goes on.
    pub fn gives_up(&mut self) -> bool {
        let given_up = self.links.give_up();
        if given_up {
            self.no_more();
            self.links.let_out();
        }
        given_up
    }

    /// The machine ended by itself or was stopped, and its processors stay stopped: takes a last save, waits until it is
    /// confirmed, and tells every keeper that nobody is to take the machine over. Fails after a while without two keepers that
    /// wrote that down.
    pub fn end(mut self) -> anyhow::Result<()> {
        self.gives_way("the machine was stopped or ended before it was over");
        self.no_more()
            .context("the thread that saves the machine ended")?
            .take(&self.links, true)
            .context("cannot take the machine's last save")?;
        let last = self.links.taken().save;
        anyhow::ensure!(
            self.links.sure(last, LAST),
            "two keepers did not have the machine's last save within {LAST:?}"
        );
        anyhow::ensure!(
            self.links.end(last, FORGET),
            "two keepers did not write down within {FORGET:?} that the machine ended"
        );
        // All of it is confirmed, and this vmm's next run may be one that nobody saves.
        self.links.let_out();
        Ok(())
    }

    /// Takes a save and waits until it is confirmed: then the keepers have all of the machine as it is now, if its processors
    /// are paused. It goes on being saved.
    pub fn last(&self, within: Duration) -> anyhow::Result<()> {
        self.links.undisturbed()?;
        let save = self.links.next();
        self.bell.ring();
        anyhow::ensure!(
            self.links.sure(save, within),
            "two keepers did not have the machine as it is within {within:?}"
        );
        Ok(())
    }

    /// The machine is protected no more, and all its disks were told is in its volumes: has the keepers forget it. `Ok` once
    /// two did: then nobody goes on from what the third may still have, and no more saves are taken. Otherwise the machine
    /// is still protected, and a keeper that did forget it gets a full copy.
    pub fn forget(&self) -> anyhow::Result<()> {
        self.links.undisturbed()?;
        anyhow::ensure!(
            self.links.forget(FORGET),
            "two keepers did not forget the machine within {FORGET:?}"
        );
        self.over.store(true, Ordering::Release);
        self.bell.ring();
        self.links.wake();
        Ok(())
    }
}

impl Drop for Saver {
    /// Without an `end` before it no keeper is told anything: another server is to take the machine over.
    fn drop(&mut self) {
        self.no_more();
        self.links.cut();
        for link in self.sending.drain(..) {
            let _ = link.join();
        }
        self.links.join();
    }
}

/// Held by a thread without which the machine is saved no more. Should it panic, this vmm ends: the keepers would go on
/// hearing that the machine lives, and nobody would hear from it again.
struct Vital;

impl Drop for Vital {
    fn drop(&mut self) {
        if std::thread::panicking() {
            tracing::error!(
                "a thread that saves the machine panicked: it goes on from its last save elsewhere"
            );
            std::process::exit(1);
        }
    }
}

/// What the thread that takes the saves has.
struct Taker {
    machine: String,
    memory: Arc<Memory>,
    finder: Finder,
    /// Copies pages until none is left.
    help: Help,
    devices: Arc<Vec<Device>>,
    stopper: Arc<Stopper>,
    bell: Bell,
    state: State,
    /// The guest began anew since the last save.
    wiped: bool,
    /// How large the last save was.
    bytes: usize,
    /// How long it was looked through once the machine might have gone on.
    looked: Duration,
    /// How many bytes the machine changes in a second, by its large saves of late.
    fast: f64,
}

impl Taker {
    /// KVM's log is on when this returns.
    fn new(subject: Subject, save: u64, wiped: bool, runs: bool) -> anyhow::Result<(Self, Place)> {
        let memory = Arc::new(Memory::new(&subject.guest, save)?);
        // The processors' own threads help too. Where the server has no more cores than they take, another one would only keep
        // them from coming to a stand.
        let cores = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        let spare = cores.saturating_sub(subject.stopper.processors());
        let threads = cores.div_ceil(2).min(spare).clamp(1, 4);
        let finder = Finder::start(subject.vm, memory.clone(), threads, runs)?;
        let devices = Arc::new(subject.devices);
        let place = Place {
            memory: memory.clone(),
            devices: devices.clone(),
            bell: subject.bell.clone(),
        };
        let help = Arc::new(finder.helping());
        let taker = Self {
            machine: subject.machine,
            memory,
            finder,
            help,
            devices,
            stopper: Arc::new(subject.stopper),
            bell: subject.bell,
            state: subject.state,
            wiped,
            bytes: 0,
            looked: Duration::ZERO,
            fast: 0.0,
        };
        Ok((taker, place))
    }

    /// Takes saves until it is over.
    fn run(&mut self, links: &Links, pace: Pace, mut look: Look, over: &AtomicBool) {
        let over = || over.load(Ordering::Acquire);
        let mut last = Instant::now();
        let (mut pause, mut latest) = (Duration::ZERO, pace.most);
        // Since when no save could be taken.
        let mut failing: Option<Instant> = None;
        let (mut busy, mut ran, mut looked) = (1.0, self.stopper.ran(), Instant::now());
        // While the machine stands still its processors' threads work too, but not for it. While it is braked they don't.
        let (mut stood, mut braked) = (Duration::ZERO, Duration::ZERO);
        let processors = self.stopper.processors().max(1) as f64;
        loop {
            links.room(last, over);
            let (next, much) = (last + pause, self.finder.compared >= MUCH);
            let until = if much { next - AHEAD.min(pause) } else { next };
            if !self.said_all(last + pace.least, until) {
                if much {
                    if self.bell.rings(Instant::now()) {
                        self.finder.wake(true);
                    }
                    while Instant::now() < next {
                        look_again();
                    }
                }
                self.waits(last + latest);
            }
            if over() {
                self.finder.wake(false);
                return;
            }
            self.finder.wake(true);
            last = Instant::now();
            let began = last;
            let was_open = links.is_open();
            let taken = self.take(links, false);
            self.finder.wake(false);
            pause = match taken {
                Ok(taken) => {
                    failing = None;
                    let (held, still) = taken.unzip();
                    if held.is_some()
                        && let Err(page) =
                            look.after(links.taken().save, &self.memory, &self.finder)
                    {
                        tracing::error!(machine = %self.machine, page, "a page was written, and the next save did not look at it");
                        std::process::exit(1);
                    }
                    let (now, before) = (self.stopper.ran(), std::mem::replace(&mut looked, began));
                    let stood = std::mem::replace(&mut stood, held.unwrap_or_default());
                    let idle = stood + std::mem::take(&mut braked);
                    let went = began.duration_since(before).saturating_sub(idle);
                    if !went.is_zero() {
                        let ran = now.saturating_sub(ran).as_secs_f64() / processors;
                        let share = (ran - stood.as_secs_f64()) / went.as_secs_f64();
                        busy += (share.clamp(0.0, 1.0) - busy) * NEWEST;
                    }
                    ran = now;
                    if held.is_some() {
                        self.fast *= SLOWS;
                        // A small save says little: what a machine writes over and over is in it once, however long that was.
                        if self.bytes > links::HEAVY && !went.is_zero() {
                            self.fast = self.fast.max(self.bytes as f64 / went.as_secs_f64());
                        }
                    }
                    latest = pace.latest(self.fast);
                    match held {
                        // What was said since is the first that has to wait: not for long.
                        Some(_) if was_open && !links.is_open() => pace.least,
                        Some(held) => {
                            braked = self.brake(links, still.flatten(), last, over);
                            if !braked.is_zero() {
                                last = Instant::now();
                            }
                            pace.sooner(pace.after(held, busy), went, self.bytes)
                                .min(latest)
                        }
                        None => pace.most,
                    }
                }
                Err(error) => {
                    look.forgets();
                    // Usual for a moment, while a guest that reboots is given its new vm.
                    let since = *failing.get_or_insert_with(|| {
                        tracing::warn!(machine = %self.machine, "the machine cannot be saved now, and nobody hears from it until it can: {error:#}");
                        last
                    });
                    if since.elapsed() > HOPELESS {
                        tracing::error!(machine = %self.machine, "the machine could not be saved for {HOPELESS:?}, and goes on from its last save elsewhere: {error:#}");
                        std::process::exit(1);
                    }
                    pace.most
                }
            };
            if let Err(error) = self.finder.watch() {
                tracing::warn!("{error:#}");
            }
        }
    }

    /// A machine that changes more than its keepers take in stands still until they have most of it, and for how long it did.
    /// If it went on its saves would grow and grow, and whoever hears from it would wait for longer and longer behind them.
    /// `still` holds it since its last save, which began at `last`.
    fn brake(
        &self,
        links: &Links,
        still: Option<Still>,
        last: Instant,
        over: impl Fn() -> bool,
    ) -> Duration {
        if still.is_none() && !links.is_heavy() {
            return Duration::ZERO;
        }
        let still = still.unwrap_or_else(|| Still::new(&self.stopper));
        if still.all {
            links.lighter(last, still.since + BRAKED, over);
        }
        still.since.elapsed()
    }

    /// Waits until `until`, or only until the machine has said something and its processors have nothing more to do, but at
    /// least until `from`: whether that was so. Standing still costs a machine nothing then, and whoever it answered waits.
    fn said_all(&self, from: Instant, until: Instant) -> bool {
        sleep_until(from.min(until));
        while self.bell.rings(until) && Instant::now() < until {
            let ran = self.stopper.ran();
            sleep_until((Instant::now() + REST).min(until));
            if self.stopper.ran() == ran {
                return true;
            }
        }
        false
    }

    /// Waits until somebody waits for a save, or until `latest`, or until the machine wrote so much that whoever hears from it
    /// next would wait for long.
    fn waits(&mut self, latest: Instant) {
        let (mut pause, mut ran) = (LOOKS, self.stopper.ran());
        while !self.bell.rings(latest.min(Instant::now() + pause)) && Instant::now() < latest {
            let now = self.stopper.ran();
            if now.saturating_sub(ran) < LOOKS / 2 {
                continue;
            }
            ran = now;
            let began = Instant::now();
            // If it cannot be asked, the save will say so.
            if self.finder.fresh().is_ok_and(|pages| pages > MANY) {
                return;
            }
            pause = LOOKS.max(began.elapsed() * 50);
        }
    }

    /// Takes a save and hands it to the links, and says how long the machine stood still for it, and what still holds it.
    /// `None`: it is no time for one, since the keepers are asked to forget the machine, or a processor ended, and only the
    /// machine's `last` save is left to take. That one is taken even if its state cannot be read: nobody goes on from it, but
    /// its disks' writes count.
    fn take(
        &mut self,
        links: &Links,
        last: bool,
    ) -> anyhow::Result<Option<(Duration, Option<Still>)>> {
        // Until it is handed over.
        let Some((save, _taking)) = links.begins() else {
            return Ok(None);
        };
        let memory = self.memory.clone();
        if links.is_whole() && self.finder.written()? as u64 > wire::MOST / wire::PAGE as u64 {
            links.fails(TOO_MUCH);
            return Ok(None);
        }
        // A full copy that is being read is waited for before the machine stands still, not while it does.
        let mut turn = memory.take();
        let taken = SystemTime::now();
        let began = Instant::now();
        let mut still = Still::new(&self.stopper);
        if !still.all && !last {
            return Ok(None);
        }
        let mut shuts = shut(&self.devices);
        // Before the save, with every device shut: what rings after this is for the next one.
        let _ = self.bell.answered();
        self.finder.copy()?;
        let state = (self.state)(&shuts, &self.help);
        self.finder.copied();
        let state = match state {
            Ok(state) => state,
            Err(error) if last => {
                tracing::warn!("the last save of the machine is without its state: {error:#}");
                saved::State::default()
            }
            Err(error) => {
                let changes = self.finder.changes();
                self.finder.unsent(&changes);
                return Err(error.context("its state cannot be read"));
            }
        };
        let open = !links.closes(save);
        let (writes, packets) = seal(&mut shuts, save, open);
        // Before a device goes on: what a full copy reads of a disk from now on may be in no save up to this one.
        *turn = save;
        drop(shuts);
        // The machine goes on, unless its saves would grow and grow.
        let went_on = Instant::now();
        still.since = went_on;
        let grows = grows(
            self.finder.found(),
            self.finder.faulted,
            self.fast,
            self.looked,
        );
        let still = (!open && grows).then_some(still);
        let held = began.elapsed();
        // Full copies wait until what they read is what this save leaves.
        let changes = self.finder.changes();
        drop(turn);

        let head = SaveHead {
            term: links.term(),
            after: links.taken(),
            confirmed: links.confirmed(),
            taken: taken
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since| since.as_nanos() as u64),
            held_us: held.as_micros() as u32,
            wiped: std::mem::take(&mut self.wiped),
            open,
        };
        let state = state.encode_to_vec();
        let frame = wire::save(save, &head, &state, &changes, &writes, &packets);
        let changed: usize = changes.iter().map(Changes::size).sum();
        self.bytes = frame.len().max(changed / wire::PACKED);
        self.looked = went_on.elapsed();
        links.send(save, frame, self.bytes, began, held);
        Ok(Some((held, still)))
    }
}

/// The machine's processors stand still, until this is dropped.
struct Still {
    stopper: Arc<Stopper>,
    /// Whether all of them do. One whose thread ended does not count: the machine is ending.
    all: bool,
    since: Instant,
}

impl Still {
    fn new(stopper: &Arc<Stopper>) -> Self {
        let mut still = Self {
            stopper: stopper.clone(),
            all: false,
            since: Instant::now(),
        };
        still.all = stopper.stop();
        still
    }
}

impl Drop for Still {
    fn drop(&mut self) {
        self.stopper.go();
    }
}

fn shut(devices: &[Device]) -> Shuts<'_> {
    devices
        .iter()
        .map(|device| (device, device.kept.shut()))
        .collect()
}

/// The devices leave to the saver which of the machine's disks and nets they are.
fn seal(shuts: &mut Shuts<'_>, save: u64, open: bool) -> (Vec<Write>, Vec<Packet>) {
    let (mut writes, mut packets) = (Vec::new(), Vec::new());
    for (device, shut) in shuts {
        let sealed = shut.seal(save, open);
        match device.part {
            Part::Disk { number, .. } => {
                writes.extend(sealed.writes.into_iter().map(|write| Write {
                    disk: number,
                    ..write
                }))
            }
            Part::Net { number } => {
                packets.extend(sealed.packets.into_iter().map(|packet| Packet {
                    net: number,
                    ..packet
                }))
            }
            Part::Other => {}
        }
    }
    (writes, packets)
}

fn sleep_until(until: Instant) {
    let left = until.saturating_duration_since(Instant::now());
    if !left.is_zero() {
        std::thread::sleep(left);
    }
}
