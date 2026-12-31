//! One machine as its keeper has it while it runs: who may speak for it, its newest save, and since when it is silent.

#[cfg(test)]
mod tests;

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};

use crate::disk::{Blocks, Place, is_full};
use crate::rules::{self, Opens};
use crate::store::{
    About, Bygone, Files, Frame, Free, Journal, Known, Moment, Order, Settling, Shape, Shown, Store,
};
use crate::wire::{Ask, At, HEAD, Head, Kept, Kind, Open, Opened, Piece, Refused, Set, said, says};

/// The last saves stay in memory up to this size, for a keeper that is a few behind.
const RECENT: usize = 32 << 20;
/// The most that waits for a monitor that stands by. One further behind is left, and begins anew.
const ROW: usize = 256 << 20;
/// How much of a full copy is written before it is flushed: so the last flush, for which saves wait, is short.
const COPIED: u64 = 64 << 20;
/// What one half of the journal holds is brought to the disk while the other fills, spread out until that one is so full (of a
/// thousand): the disk has room for the next save at any time, and there is some time left when it is slower than thought.
const SPREAD: u64 = 650;
/// And at least one region in so long, also when hardly any saves come.
const SLOWEST: Duration = Duration::from_millis(20);
/// How long a machine whose files failed is left alone.
const FAILED: Duration = Duration::from_secs(5);

pub(crate) fn lock<T>(what: &Mutex<T>) -> MutexGuard<'_, T> {
    what.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How long a keeper waits before it takes a server for dead.
#[derive(Debug, Clone, Copy)]
pub struct Times {
    /// Nothing came on an open connection.
    pub silence: Duration,
    /// So much longer for each keeper that comes before this one.
    pub line: Duration,
    /// The connection was closed without a last word: the machine's own server may start its monitor again.
    pub closed: Duration,
    /// The machine was promised to a server whose monitor has not spoken yet, and its [`Turn`] is the first one. If that
    /// server cannot be reached any more, it is taken for dead after `silence`, as any other.
    pub taken: Duration,
    /// This keeper just started, and the others may have too: a monitor that lives is back with them long before that. If all
    /// servers were down, whichever is back goes on with the machine: its own may take longer.
    pub started: Duration,
}

impl Default for Times {
    fn default() -> Self {
        Self {
            silence: Duration::from_millis(250),
            line: Duration::from_millis(150),
            closed: Duration::from_secs(1),
            taken: Duration::from_secs(10),
            started: Duration::from_secs(3),
        }
    }
}

/// What the thread that lays saves has to know of what else goes on.
#[derive(Default)]
struct Pace {
    /// How full the half is that is written now, of a thousand.
    filled: AtomicU64,
    /// Until this time somebody waits for all saves to be laid.
    hurry: AtomicU64,
}

impl Pace {
    fn hurry(&self, within: Duration) {
        let until = now() + within.as_millis() as u64;
        self.hurry.fetch_max(until, Ordering::AcqRel);
    }

    /// Nobody waits any more.
    fn calm(&self) {
        self.hurry.store(0, Ordering::Release);
    }

    fn is_hurried(&self) -> bool {
        now() < self.hurry.load(Ordering::Acquire)
    }

    /// Returns when `done` of `all` is what is to be done by now of work that has to be over once the half that is written now is
    /// full, or when somebody waits.
    fn waits(&self, done: u64, all: u64) {
        let start = Instant::now();
        while done * 1000 / all.max(1) >= self.filled.load(Ordering::Acquire) * 1000 / SPREAD
            && start.elapsed() < SLOWEST
            && !self.is_hurried()
        {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Returns once nobody waits any more, or it is over, or after a while.
    fn gives_way(&self, is_over: &dyn Fn() -> bool) {
        let start = Instant::now();
        while self.is_hurried() && !is_over() && start.elapsed() < Duration::from_secs(1) {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Brings what was laid to the disk little by little. Nothing is laid meanwhile, so that what is flushed at the end is not
    /// more than this. If somebody waits, all of it is left to that flush.
    fn write_out(&self, files: &mut Files) -> std::io::Result<()> {
        let regions = files.regions();
        for (done, region) in regions.iter().enumerate() {
            self.waits(done as u64, regions.len() as u64);
            if self.is_hurried() {
                break;
            }
            region.write_out()?;
        }
        Ok(())
    }
}

/// Milliseconds since the program started.
pub(crate) fn now() -> u64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_millis() as u64
}

/// From when on the machine is silent.
#[derive(Debug, Clone, Copy)]
enum Since {
    Started(u64),
    Promised(u64),
    Closed(u64),
    Hearing,
}

/// The files of a machine cannot be written.
fn give_up(machine: &Weak<Machine>, free: &Free, error: &anyhow::Error) {
    // First of all nobody waits for these threads any more: who does may hold the machine.
    free.stop();
    if let Some(machine) = machine.upgrade() {
        let mut causes = error.chain().filter_map(|cause| cause.downcast_ref());
        machine.full.store(causes.any(is_full), Ordering::Release);
        machine.fail(&format!("its files cannot be written: {error:#}"));
    }
}

struct Connection {
    number: u64,
    stream: TcpStream,
    /// Whether the monitor of this term spoke, and not only a keeper that passed on what this one lacked.
    spoke: bool,
}

/// A monitor that stands by, as the thread that writes saves down knows it: it never waits for it.
struct Follower {
    to: Sender<Arc<Frame>>,
    /// The bytes that wait for it.
    waiting: Arc<AtomicUsize>,
}

/// The saves that follow, for as long as their row does not break. Then this ends.
pub struct Following {
    /// The file of the machine's memory, with every save up to `at` in it.
    pub memory: PathBuf,
    pub at: At,
    frames: Receiver<Arc<Frame>>,
    waiting: Arc<AtomicUsize>,
}

impl Following {
    /// Hands each save to `pass`, until that fails or the row breaks.
    pub fn each(self, mut pass: impl FnMut(&[u8]) -> std::io::Result<()>) -> std::io::Result<()> {
        for frame in self.frames {
            pass(frame.bytes())?;
            self.waiting
                .fetch_sub(frame.bytes().len(), Ordering::AcqRel);
        }
        Ok(())
    }
}

/// What a claim got.
#[derive(Debug, Clone)]
pub struct Claimed {
    pub term: u64,
    pub at: At,
    pub dir: String,
    /// The server that fell silent, if that is why.
    pub was: Option<String>,
}

/// How often a turn is doubled at the most.
const DOUBLED: u32 = 3;

/// The server that the machine was promised to has some time to get a monitor to speak. Then it is another one's turn.
#[derive(Debug, Clone, Copy, Default)]
struct Turn {
    /// Since the first promise to that server. If it claims the machine again and again it cannot start it, and keeps nobody
    /// who can from it for any longer.
    from: u64,
    /// How many there were since a monitor spoke. Each is twice as long as the one before: where servers have much to do, all of
    /// them may need longer than `taken`, and would take the machine from each other for ever.
    number: u32,
}

impl Turn {
    fn lasts(self, times: &Times) -> Duration {
        times.taken * (1 << self.number.saturating_sub(1).min(DOUBLED))
    }
}

struct Held {
    newest: Option<At>,
    /// That one is open: nobody goes on from it.
    open: bool,
    journal: Option<Journal>,
    recent: VecDeque<Arc<Frame>>,
    recent_size: usize,
    connection: Option<Connection>,
    connections: u64,
    followers: Vec<Follower>,
    /// Claimed for this server, and no monitor has opened it yet.
    claimed: Option<Claimed>,
    /// This server's worker was answered with that one.
    given: bool,
    since: Since,
    turn: Turn,
    /// Since when the server whose monitor has not spoken yet cannot be reached, or does not have the machine, and how often it
    /// was asked.
    missed: Option<(u64, u32)>,
    /// Since when it lets another keeper claim the machine first. Of a time before the monitor was heard last, it counts for
    /// nothing.
    way: Option<u64>,
    damaged: Option<String>,
    /// The disk failed, or the machine is dropped: nothing more is said for it.
    broken: Option<String>,
    flushes: VecDeque<u32>,
    /// Of the last thousand saves: when each was taken, how long the machine stood still for it, and its bytes.
    saves: VecDeque<(u64, u32, usize)>,
}

impl Held {
    /// The machine, promised to the server `was` before, is promised to `to`, or a monitor opens it from there.
    fn is_turn_of(&mut self, to: &str, was: &str) {
        if self.turn.number == 0 || to != was {
            // One that is gone, or came to nothing, had no turn: nobody needs longer for that.
            let another = u32::from(self.gone().is_none());
            self.turn = Turn {
                from: now(),
                number: (self.turn.number + another).max(1),
            };
        }
    }

    /// Since when this waits for the first word of a monitor, which was `heard` last as it opened the machine.
    fn waits(&self, heard: u64) -> Option<u64> {
        match self.since {
            Since::Promised(at) => Some(at),
            Since::Hearing => {
                let spoke = self.connection.as_ref().is_some_and(|it| it.spoke);
                (!spoke).then_some(heard)
            }
            Since::Started(_) | Since::Closed(_) => None,
        }
    }

    /// Since when that monitor's server is gone, or does not have the machine, as far as one can tell from here. One try that
    /// failed says nothing yet.
    fn gone(&self) -> Option<u64> {
        let (since, tries) = self.missed?;
        (tries > 1 && self.waits(0).is_some()).then_some(since)
    }
}

/// Why a promise is wanted.
#[derive(Debug, Clone, Copy)]
pub enum For<'a> {
    /// Another server's worker claims the machine.
    AClaim,
    /// Another keeper heard nothing from the monitor.
    Silence(&'a Times),
    /// This keeper claims it itself, and knows if what it had is lost.
    Itself,
}

/// Who wants something written down.
#[derive(Debug, Clone, Copy)]
pub enum From {
    /// The connection of this number.
    Monitor(u64),
    /// This keeper itself, for the claim it was promised.
    Claim,
}

/// Why a monitor is not heard.
pub enum NotOpened {
    /// It is to end at once.
    Refused(Refused),
    /// It may try again.
    Later(anyhow::Error),
}

/// Why a term is not promised.
pub enum NotPromised {
    /// One at least as high was.
    Promised(Refused),
    No(String),
}

pub struct Machine {
    pub name: String,
    place: Arc<dyn Place>,
    pub known: Arc<Known>,
    free: Arc<Free>,
    /// Until the machine is dropped.
    orders: Mutex<Option<Sender<Order>>>,
    back: Mutex<Option<std::thread::JoinHandle<()>>>,
    past: Arc<Bygone>,
    /// The thread that sees to it.
    keeps_past: Mutex<Option<std::thread::JoinHandle<()>>>,
    held: Mutex<Held>,
    heard: AtomicU64,
    /// A word of its monitor is being written down: it is not silent, however long the disk takes.
    working: AtomicBool,
    /// One claim at a time.
    pub claim: Mutex<()>,
    pub claiming: AtomicBool,
    /// Somebody looks whether the server that it was promised to is still there.
    pub looking: AtomicBool,
    /// Why the last claim failed, or why its monitor is not heard, as it was said last.
    why_not: Mutex<String>,
    /// When it was given up, or tried again last.
    failed: AtomicU64,
    /// Only room was wanting.
    full: AtomicBool,
    pace: Arc<Pace>,
    copies: AtomicU64,
    making: Mutex<()>,
    half: u64,
}

/// How much is kept of one machine.
#[derive(Debug, Clone, Copy)]
pub struct Sizes {
    /// Each half of its journal.
    pub half: u64,
    /// The most of its saves that are kept once they are laid. 0: none.
    pub past: u64,
    /// With less than this free on its disk a keeper takes in no more saves. What it has stays whole, and there is room left to
    /// promise, to hand it out, and to lay what is in the journals. The past makes way long before: see `store/past.rs`.
    pub room: u64,
}

/// What a keeper says with its promise.
#[derive(Debug, Clone)]
pub struct Given {
    pub newest: Option<At>,
    pub forgotten: Option<At>,
    pub keepers: Set,
}

fn given(held: &Held, about: About) -> Given {
    Given {
        newest: rules::has_to_go_on_from(held.newest, held.open),
        forgotten: about.forgotten,
        keepers: about.keepers,
    }
}

/// What a machine is forgotten at when the worker says so: nothing can be newer. The worker speaks for the cluster, and has
/// written everything to the volumes.
pub const FOR_GOOD: At = At::MOST;

impl Machine {
    pub fn new(name: &str, place: Arc<dyn Place>, store: Store, sizes: Sizes) -> Arc<Self> {
        let (orders, work) = channel();
        let Store {
            known,
            mut back,
            journal,
            newest,
            open,
            recent,
            settle: parts,
            damaged,
        } = store;
        if let Some(why) = damaged.as_ref().filter(|_| !known.now().out) {
            crate::say!(
                "{name}: DAMAGED, nothing goes on from here until a monitor sends a full copy: {why}"
            );
        }
        let pace = Arc::<Pace>::default();
        let gives_way = pace.clone();
        let past = Arc::new(Bygone::new(
            name,
            &place,
            known.now().journal,
            (sizes.past, sizes.room),
            Box::new(move |is_over| gives_way.gives_way(is_over)),
        ));
        back.free.keeps_past(past.clone());
        let machine = Arc::new(Self {
            name: name.to_owned(),
            place,
            past,
            keeps_past: Mutex::new(None),
            known,
            free: back.free.clone(),
            orders: Mutex::new(Some(orders)),
            back: Mutex::new(None),
            held: Mutex::new(Held {
                newest,
                open,
                journal,
                recent_size: recent.iter().map(|frame| frame.bytes().len()).sum(),
                recent: recent.into(),
                connection: None,
                connections: 0,
                followers: Vec::new(),
                claimed: None,
                given: false,
                since: Since::Started(now()),
                turn: Turn::default(),
                missed: None,
                way: None,
                damaged,
                broken: None,
                flushes: VecDeque::new(),
                saves: VecDeque::new(),
            }),
            heard: AtomicU64::new(now()),
            working: AtomicBool::new(false),
            claim: Mutex::new(()),
            claiming: AtomicBool::new(false),
            looking: AtomicBool::new(false),
            why_not: Mutex::default(),
            failed: AtomicU64::new(0),
            full: AtomicBool::new(false),
            pace,
            copies: AtomicU64::new(0),
            making: Mutex::new(()),
            half: sizes.half,
        });
        let (past, of) = (machine.past.clone(), Arc::downgrade(&machine));
        let keeps_past = std::thread::spawn(move || {
            past.work(&|| of.upgrade().context("the machine is dropped")?.shown());
        });
        *lock(&machine.keeps_past) = Some(keeps_past);
        // One thread lays, one flushes: laying need not wait for the disk when somebody waits for it.
        let (settle, settling) = channel::<Settling>();
        let of = Arc::downgrade(&machine);
        let free = back.free.clone();
        let settler = std::thread::spawn(move || {
            // What still waits is let go before anything else: whoever waits for that may hold the machine.
            let failed = settling.into_iter().find_map(|it| it.run().err());
            if let Some(error) = failed {
                give_up(&of, &free, &error.into());
            }
        });
        let of = Arc::downgrade(&machine);
        let pace = machine.pace.clone();
        let back = std::thread::spawn(move || {
            let free = back.free.clone();
            let mut follow = move |order| -> Result<()> {
                if let (Order::Settle(_), Some(files)) = (&order, &mut back.files) {
                    pace.write_out(files)?;
                }
                if let Some(settling) = back.follow(order)? {
                    settle.send(settling).ok().context("the disk failed")?;
                }
                Ok(())
            };
            let failed = work.into_iter().find_map(|order| follow(order).err());
            if let Some(error) = failed {
                give_up(&of, &free, &error);
            }
            drop(follow);
            let _ = settler.join();
        });
        *lock(&machine.back) = Some(back);
        // The journal is full until then: at full speed.
        machine.pace.filled.store(1000, Ordering::Release);
        for part in parts {
            let _ = machine.order(Order::Settle(part));
        }
        machine
    }

    /// Nothing more is said for this machine until it is read back from the disk, as lost: see [`Self::may_be_read_again`].
    pub fn fail(&self, why: &str) {
        let mut held = lock(&self.held);
        self.fail_held(&mut held, why);
    }

    fn fail_held(&self, held: &mut Held, why: &str) {
        self.free.stop();
        self.past.stop();
        if held.broken.is_none() {
            crate::say!("{}: given up: {why}", self.name);
            held.broken = Some(why.to_owned());
            self.failed.store(now(), Ordering::Release);
        }
        held.newest = None;
        held.claimed = None;
        held.followers.clear();
        if let Some(connection) = held.connection.take() {
            let _ = connection.stream.shutdown(Shutdown::Both);
        }
    }

    fn change(&self, held: &mut Held, change: impl FnOnce(&mut About)) -> Result<()> {
        self.known.change(change).map_err(|error| {
            // On a full disk what was promised before still stands, and is there.
            if is_full(&error) {
                self.past.makes_way();
            } else {
                self.fail_held(held, &format!("a promise cannot be written: {error}"));
            }
            anyhow!("the disk of this keeper failed: {error}")
        })
    }

    fn order(&self, order: Order) -> Result<()> {
        lock(&self.orders)
            .as_ref()
            .and_then(|orders| orders.send(order).ok())
            .context("the files of this machine are given up")
    }

    pub fn hears(&self) {
        self.heard.store(now(), Ordering::Release);
    }

    pub fn works(&self, on: bool) {
        self.hears();
        self.working.store(on, Ordering::Release);
    }

    /// A monitor wants to be heard.
    pub fn open(&self, open: &Open, stream: &TcpStream) -> Result<(u64, Opened), NotOpened> {
        let later = NotOpened::Later;
        let stream = stream.try_clone().map_err(|error| later(error.into()))?;
        let mut held = lock(&self.held);
        if let Some(why) = &held.broken {
            return Err(later(anyhow!("this machine is given up here: {why}")));
        }
        let about = self.known.now();
        let opens = rules::may_open(&about.promise(), open.term, &open.on);
        // A claim that found it over speaks for its term: in a later one it was asked again, and goes on.
        let over = about
            .forgotten
            .is_some_and(|at| at.save == u64::MAX && at.term >= open.term);
        if opens == Opens::Refused || over {
            return Err(NotOpened::Refused(Refused {
                why: if over {
                    "this machine is protected no more".into()
                } else {
                    format!("term {} was promised to {}", about.term, about.to)
                },
                term: about.term,
                to: about.to,
            }));
        }
        // A word that was sent before the newest one here may come after it.
        let keepers = match open.keepers.date() >= about.keepers.date() {
            true => &open.keepers,
            false => &about.keepers,
        };
        let said = Shape {
            memory: open.memory.clone(),
            disks: open.disks.clone(),
        };
        let same = about.shape == said;
        if opens == Opens::PromiseFirst
            || about.ended
            || about.keepers != *keepers
            || about.out
            || about.said != said
        {
            self.change(&mut held, |about| {
                about.term = open.term;
                about.to.clone_from(&open.on);
                about.keepers.clone_from(keepers);
                about.out = false;
                about.ended = false;
                about.said = said;
            })
            .map_err(later)?;
        }
        if let Some(before) = held.connection.take() {
            let _ = before.stream.shutdown(Shutdown::Both);
        }
        held.connections += 1;
        let number = held.connections;
        held.connection = Some(Connection {
            number,
            stream,
            spoke: false,
        });
        held.claimed = None;
        held.is_turn_of(&open.on, &about.to);
        held.since = Since::Hearing;
        held.missed = None;
        self.works(false);
        let newest = held.newest.filter(|_| same);
        Ok((number, Opened { newest }))
    }

    /// The connection of this number is over.
    pub fn closed(&self, number: u64) {
        let mut held = lock(&self.held);
        if let Some(connection) = held.connection.take_if(|it| it.number == number) {
            self.works(false);
            held.since = if connection.spoke {
                Since::Closed(now())
            } else {
                Since::Promised(held.turn.from)
            };
        }
    }

    /// The monitor of the promised term spoke.
    fn spoke(&self, number: u64) {
        let mut held = lock(&self.held);
        if let Some(connection) = &mut held.connection
            && connection.number == number
        {
            connection.spoke = true;
            held.turn = Turn::default();
        }
    }

    /// The machine ended: nobody takes it over. On the disk once this returns.
    pub fn ended(&self, number: u64) -> Result<()> {
        let mut held = lock(&self.held);
        self.may_write(&held, From::Monitor(number))?;
        self.change(&mut held, |about| about.ended = true)
    }

    /// The monitor says who keeps the machine from now on. On the disk once this returns.
    fn changes(&self, from: From, term: u64, keepers: Set) -> Result<()> {
        let mut held = lock(&self.held);
        self.may_write(&held, from)?;
        let about = self.known.now();
        ensure!(
            rules::may_change(&about.promise(), term, &about.keepers, &keepers),
            "keepers of {:?} do not follow those of {:?}",
            keepers.date(),
            about.keepers.date()
        );
        let names = |of: &[crate::wire::Keeper]| {
            let names: Vec<_> = of.iter().map(|keeper| keeper.name.as_str()).collect();
            names.join(", ")
        };
        crate::say!(
            "{}: kept by {}{}",
            self.name,
            names(&keepers.keepers),
            match keepers.next.is_empty() {
                true => String::new(),
                false => format!(", and by {} soon", names(&keepers.next)),
            }
        );
        self.change(&mut held, |about| about.keepers = keepers)
    }

    /// A claim heard of newer keepers than this one knew.
    pub fn learns(&self, keepers: &Set) -> Result<()> {
        let mut held = lock(&self.held);
        self.may_write(&held, From::Claim)?;
        if keepers.date() <= self.known.now().keepers.date() {
            return Ok(());
        }
        self.change(&mut held, |about| about.keepers.clone_from(keepers))
    }

    /// Rule 3. Promises `term` to the server `to`, which knows the keepers of the date `knows`, and says what the newest save here is. The promise is on the disk before
    /// this returns, and the monitor of a lower term is not heard from then on: what it may still have had answered is part
    /// of what this says.
    pub fn promise(
        &self,
        term: u64,
        to: &str,
        knows: (u64, u64),
        wanted: For<'_>,
    ) -> Result<Given, NotPromised> {
        let mut held = lock(&self.held);
        let about = self.may_promise(&held, term, to, knows, wanted)?;
        self.change(&mut held, |about| {
            about.term = term;
            to.clone_into(&mut about.to);
            about.ended = false;
        })
        .map_err(|error| NotPromised::No(format!("{error:#}")))?;
        if let Some(mut before) = held.connection.take() {
            let refused = Refused {
                why: format!("term {term} was promised to {to}"),
                term,
                to: to.to_owned(),
            };
            let _ = before.stream.write_all(&says(Kind::Refused, 0, &refused));
            let _ = before.stream.shutdown(Shutdown::Both);
        }
        held.claimed = None;
        held.is_turn_of(to, &about.to);
        held.since = Since::Promised(held.turn.from);
        held.missed = None;
        // Somebody goes on from what is here, soon.
        self.pace.hurry(Duration::from_secs(1));
        Ok(given(&held, about))
    }

    /// What it would say if it were to promise that. Nothing changes.
    pub fn would_promise(
        &self,
        term: u64,
        to: &str,
        knows: (u64, u64),
        wanted: For<'_>,
    ) -> Result<Given, NotPromised> {
        let held = lock(&self.held);
        let about = self.may_promise(&held, term, to, knows, wanted)?;
        Ok(given(&held, about))
    }

    fn may_promise(
        &self,
        held: &Held,
        term: u64,
        to: &str,
        knows: (u64, u64),
        wanted: For<'_>,
    ) -> Result<About, NotPromised> {
        let no = |why: String| Err(NotPromised::No(why));
        let lost = |why: &str| no(format!("what this keeper had is lost: {why}"));
        if let Some(why) = &held.broken {
            return lost(why);
        }
        let about = self.known.now();
        // Before everything else: this keeper would refuse the monitor too, whoever promised it that term.
        if !rules::may_promise(&about.promise(), term) {
            return Err(NotPromised::Promised(Refused {
                why: format!("term {} was promised to {}", about.term, about.to),
                term: about.term,
                to: about.to,
            }));
        }
        if let (Some(why), For::AClaim | For::Silence(_)) = (&held.damaged, wanted) {
            return lost(why);
        }
        if let For::Silence(times) = wanted {
            let since = |at: u64| Duration::from_millis(now().saturating_sub(at));
            if about.ended {
                return no("the machine was stopped".into());
            }
            if held.connection.is_some()
                && (self.working.load(Ordering::Acquire)
                    || since(self.heard.load(Ordering::Acquire)) < times.silence / 2)
            {
                return no("its monitor is heard here".into());
            }
            // One that asks again got nowhere with what it was promised. While the keepers change it takes the promises of two
            // others, and each of them would keep it waiting for having promised before the other did.
            if let Since::Promised(at) = held.since
                && about.to != to
                && since(at) < held.turn.lasts(times)
                && held.gone().is_none_or(|at| since(at) < times.silence)
            {
                return no(format!("it was just promised to {}", about.to));
            }
        }
        if !rules::may_ask(&about.keepers, to, knows) {
            return no(format!("{to} is no keeper of this machine any more"));
        }
        Ok(about)
    }

    fn may_write(&self, held: &Held, from: From) -> Result<()> {
        if let Some(why) = &held.broken {
            bail!("this machine is given up here: {why}");
        }
        if let From::Monitor(number) = from {
            let current = held
                .connection
                .as_ref()
                .is_some_and(|it| it.number == number);
            ensure!(current, "another connection took its place");
        }
        Ok(())
    }

    /// Writes a save down. Once this returns, it and all before it are on the disk (rule 1).
    fn save(&self, from: From, term: u64, mut frame: Frame) -> Result<()> {
        loop {
            let mut held = lock(&self.held);
            self.may_write(&held, from)?;
            ensure!(
                rules::follows(
                    &self.known.now().promise(),
                    term,
                    held.newest,
                    frame.after,
                    frame.at
                ),
                "save {:?} after {:?} does not follow {:?}",
                frame.at,
                frame.after,
                held.newest
            );
            let journal = held.journal.as_mut().context("there is no journal")?;
            if let Some(part) = journal.needs(&frame) {
                // Not with the machine held: a promise need not wait for this.
                drop(held);
                ensure!(
                    self.free.wait(part),
                    "the files of this machine are given up"
                );
                continue;
            }
            let start = Instant::now();
            let written = journal.write(&mut frame);
            let (filled, lags) = journal.filled();
            self.pace.filled.store(filled, Ordering::Release);
            let written = match written {
                Ok(written) => written,
                Err(error) => {
                    // A large save has a file of its own, which may find no room. All before it is there.
                    if !is_full(&error) {
                        self.fail_held(
                            &mut held,
                            &format!("its journal cannot be written: {error}"),
                        );
                    }
                    bail!("the disk of this keeper failed: {error}");
                }
            };
            let took = start.elapsed().as_micros() as u32;
            let half = journal.half_size();
            self.past.note(&frame, &written, half);
            if held.flushes.len() == 1000 {
                held.flushes.pop_front();
            }
            held.flushes.push_back(took);
            if let Ok(save) = frame.save() {
                if held.saves.len() == 1000 {
                    held.saves.pop_front();
                }
                let bytes = frame.bytes().len();
                held.saves
                    .push_back((save.head.taken, save.head.held_us, bytes));
                held.open = save.head.open;
            }
            let frame = Arc::new(frame);
            held.newest = Some(frame.at);
            held.recent_size += frame.bytes().len();
            held.recent.push_back(frame.clone());
            while held.recent_size > RECENT && held.recent.len() > 1 {
                if let Some(old) = held.recent.pop_front() {
                    held.recent_size -= old.bytes().len();
                }
            }
            held.followers.retain(|follower| {
                let bytes = frame.bytes().len();
                follower.waiting.fetch_add(bytes, Ordering::AcqRel) + bytes <= ROW
                    && follower.to.send(frame.clone()).is_ok()
            });
            for order in written.orders(&frame) {
                self.order(order)?;
            }
            drop(held);
            if lags && filled > 700 {
                // The disk does not keep up. The monitor hears later of this save and takes fewer of them, each with more
                // changes to the same pages: better than none at all for as long as the other half takes.
                std::thread::sleep(Duration::from_millis((filled - 700).pow(2) / 450));
            }
            return Ok(());
        }
    }

    /// The journal is made while the first full copy comes in, not when the first save waits for it.
    fn make_journal(&self) -> Result<()> {
        let _one = lock(&self.making);
        let mut held = lock(&self.held);
        if held.journal.is_none() {
            if held.damaged.is_some() && !self.known.now().lost {
                // The damage may have been in the journal alone, and a new one shows nothing of it.
                self.change(&mut held, |about| about.lost = true)?;
            }
            drop(held);
            let token = self.known.now().token;
            let numbers = self.known.now().journal;
            let free = self.free.clone();
            let journal = Journal::new(self.place.clone(), numbers, &token, self.half, free)
                .context("the journal cannot be made")?;
            lock(&self.held).journal = Some(journal);
        }
        Ok(())
    }

    fn may_replace(&self, held: &Held, from: From, term: u64, at: At) -> Result<()> {
        self.may_write(held, from)?;
        let about = self.known.now();
        // Where what was here is lost, a claim goes on from what both other keepers have. If a save is not among that, only
        // this keeper had it, so it was never confirmed.
        let newest = match (from, &held.damaged) {
            (From::Claim, Some(_)) => None,
            _ => held.newest.max(about.laid).max(about.forgotten),
        };
        ensure!(
            rules::may_replace(&about.promise(), term, newest, at),
            "a copy of save {at:?} would lead back from {newest:?}"
        );
        Ok(())
    }

    /// A full copy is all there: it takes the place of what was here before.
    fn replace(&self, from: From, term: u64, files: Files) -> Result<()> {
        let synced = files.sync();
        let mut held = lock(&self.held);
        if let Err(error) = synced
            .map_err(Into::into)
            .and_then(|()| self.may_replace(&held, from, term, files.at))
        {
            let _ = files.remove(&*self.place);
            return Err(error);
        }
        let (at, open) = (files.at, files.open);
        let (done, wait) = channel();
        self.pace.hurry(Duration::from_secs(5));
        self.order(Order::Whole(Box::new(files), done))?;
        wait.recv()
            .context("the files of this machine are given up")?;
        self.pace.calm();
        held.newest = Some(at);
        held.open = open;
        held.damaged = None;
        held.recent.clear();
        held.recent_size = 0;
        // Other files hold the machine now, and no save leads to them from the one before.
        held.followers.clear();
        (self.past).breaks("a full copy took the place of what was here");
        Ok(())
    }

    /// The machine's files as they are now, with every save written down before this in them.
    fn shown(&self) -> Result<Shown> {
        let (done, wait) = channel();
        self.order(Order::Show(done))?;
        Ok(wait.recv().context("the files are given up")??)
    }

    /// The machine as of the newest save that two keepers have, and that was taken at `until` or before.
    pub fn moment(&self, until: Option<u64>) -> Result<Moment> {
        self.past.moment(until)
    }

    /// The disk has little room left: what is kept of its past goes.
    pub fn makes_way(&self) {
        self.past.makes_way();
    }

    /// Its monitor says that two keepers have this save.
    pub fn is_confirmed(&self, save: u64) {
        self.past.confirmed(save);
    }

    /// For a monitor that stands by: the machine's memory, and every save after it.
    pub fn follow(&self) -> Result<Following> {
        let (to, frames) = channel();
        let waiting = Arc::<AtomicUsize>::default();
        let at = {
            let mut held = lock(&self.held);
            let at = rules::has_to_go_on_from(held.newest, held.open);
            let at = at.context("there is nothing here that the machine could go on from")?;
            let waiting = waiting.clone();
            held.followers.push(Follower { to, waiting });
            at
        };
        // On the list first: what is laid from here on may be in the file or not, and comes as a frame in any case. What came
        // before is laid once this is answered.
        let (done, wait) = channel();
        self.order(Order::Memory(done))?;
        let memory = wait.recv().context("the files are given up")??;
        Ok(Following {
            memory,
            at,
            frames,
            waiting,
        })
    }

    #[must_use]
    pub fn newest(&self) -> Option<At> {
        lock(&self.held).newest
    }

    /// The saves after `after`, if they are still at hand.
    #[must_use]
    pub fn since(&self, after: Option<At>) -> Option<Vec<Arc<Frame>>> {
        let held = lock(&self.held);
        if after == held.newest {
            return Some(Vec::new());
        }
        let first = held
            .recent
            .iter()
            .position(|frame| Some(frame.after) == after)?;
        Some(held.recent.iter().skip(first).cloned().collect())
    }

    pub fn copy_to(&self, to: &TcpStream) -> Result<()> {
        let (done, wait) = channel();
        self.pace.hurry(Duration::from_secs(5));
        self.order(Order::Copy(to.try_clone()?, done))?;
        let sent = wait.recv().context("the files are given up")?;
        self.pace.calm();
        Ok(sent?)
    }

    /// Makes the directory of a claim, as of the newest save.
    pub fn hand_out(&self, term: u64) -> Result<PathBuf> {
        let (done, wait) = channel();
        self.pace.hurry(Duration::from_secs(5));
        self.order(Order::HandOut(term.to_string(), done))?;
        let made = wait.recv().context("the files are given up")?;
        self.pace.calm();
        made.context("the directory of the claim cannot be made")
    }

    /// Whether what it had is lost: its promise says nothing of what was confirmed.
    #[must_use]
    pub fn is_damaged(&self) -> bool {
        lock(&self.held).damaged.is_some()
    }

    #[must_use]
    pub fn is_connected(&self) -> bool {
        lock(&self.held).connection.is_some()
    }

    #[must_use]
    pub fn claimed(&self) -> Option<Claimed> {
        lock(&self.held).claimed.clone()
    }

    /// The claim that is there for this server's worker, which gets it once. A monitor of that term may have had saves confirmed
    /// by the two other keepers since, and died before this one heard of it: asked again, a claim asks them again.
    pub fn gives_claimed(&self) -> Option<Claimed> {
        let mut held = lock(&self.held);
        let given = std::mem::replace(&mut held.given, true);
        held.claimed.clone().filter(|_| !given)
    }

    /// Whether this is another reason than the one before it.
    pub fn is_news(&self, why: &str) -> bool {
        let mut said = lock(&self.why_not);
        let new = *said != why;
        why.clone_into(&mut said);
        new
    }

    /// Notes what a claim got, unless somebody else was promised a higher term meanwhile.
    pub fn claims(&self, me: &str, claimed: &Claimed) -> Result<()> {
        let mut held = lock(&self.held);
        self.may_write(&held, From::Claim)?;
        let about = self.known.now();
        ensure!(
            (about.term, about.to.as_str()) == (claimed.term, me),
            "term {} was promised to {} meanwhile",
            about.term,
            about.to
        );
        held.since = Since::Promised(held.turn.from);
        held.claimed = Some(claimed.clone());
        held.given = false;
        lock(&self.why_not).clear();
        Ok(())
    }

    /// The server that this machine was promised to, if its monitor takes longer than usual to say its first word. Somebody
    /// looks then whether it is still there.
    #[must_use]
    pub fn awaited(&self, me: &str, times: &Times) -> Option<crate::wire::Keeper> {
        let held = self.held.try_lock().ok()?;
        let about = self.known.now();
        let over = held.broken.is_some() || about.forgotten.is_some() || about.ended;
        // Also while there is nothing to go on from here: another keeper that has something needs this one's promise.
        if over || about.to == me {
            return None;
        }
        let since = held.waits(self.heard.load(Ordering::Acquire))?;
        if now() < since + times.silence.as_millis() as u64 {
            return None;
        }
        let server = about.keepers.all().find(|it| it.name == about.to);
        server.cloned()
    }

    /// That `server` was asked, from `start` on, and is there and `has_it`, or not.
    pub fn looked(&self, server: &str, start: u64, has_it: bool) {
        let mut held = lock(&self.held);
        if self.known.now().to == server {
            let (since, tries) = held.missed.unwrap_or((start, 0));
            held.missed = (!has_it).then_some((since, tries + 1));
        }
    }

    /// The server this machine runs on, if it is silent for so long that this keeper, on the server `me`, takes it for dead.
    #[must_use]
    pub fn silent(&self, me: &str, times: &Times) -> Option<String> {
        // Whoever holds it is at work on what the monitor said.
        let held = self.held.try_lock().ok()?;
        let about = self.known.now();
        if held.broken.is_some()
            || about.forgotten.is_some()
            || about.ended
            // It has nothing to go on from: the machine only begins to be protected, or another keeper has it and claims it.
            || held.newest.is_none()
            || held.open
            || about.to == me
            || self.working.load(Ordering::Acquire)
        {
            return None;
        }
        let line = about.keepers.all().map(|keeper| &keeper.name);
        let line = line
            .filter(|name| **name != about.to && about.keepers.stays(name))
            .position(|name| name == me)?;
        let (since, wait) = match held.since {
            Since::Started(at) => (at, times.started),
            Since::Promised(at) => (at, held.turn.lasts(times)),
            Since::Closed(at) => (at, times.closed),
            Since::Hearing => {
                // A monitor that opened and has not spoken is still getting ready.
                let spoke = held.connection.as_ref().is_some_and(|it| it.spoke);
                let wait = match spoke {
                    true => times.silence,
                    false => held.turn.lasts(times),
                };
                (self.heard.load(Ordering::Acquire), wait)
            }
        };
        let after =
            |at: u64, wait: Duration| at + (wait + times.line * line as u32).as_millis() as u64;
        let mut until = after(since, wait);
        if let Some(gone) = held.gone() {
            until = until.min(after(gone, times.silence));
        }
        (now() >= until).then_some(about.to)
    }

    /// Whether another keeper, which has more of the machine, may claim it first. Not for long: it may have no worker that
    /// listens.
    pub fn gives_way(&self, times: &Times) -> bool {
        let mut held = lock(&self.held);
        let heard = self.heard.load(Ordering::Acquire);
        let since = held.way.filter(|way| *way > heard).unwrap_or_else(now);
        held.way = Some(since);
        now() < since + (times.silence + times.line * 2).as_millis() as u64
    }

    /// Whether a machine that was given up may be read back now. Its threads are done then, and nothing is made or removed in its
    /// directory through this `Machine` any more. Not at once, and not often: a full copy follows each time.
    pub fn may_be_read_again(&self) -> bool {
        if now() < self.failed.load(Ordering::Acquire) + FAILED.as_millis() as u64 {
            return false;
        }
        self.pace.hurry(FAILED);
        lock(&self.orders).take();
        // Never waited for: a disk that fails may take its time.
        let goes_on = |thread: &Mutex<Option<std::thread::JoinHandle<()>>>| {
            lock(thread).as_ref().is_some_and(|it| !it.is_finished())
        };
        if goes_on(&self.back) || goes_on(&self.keeps_past) {
            return false;
        }
        self.failed.store(now(), Ordering::Release);
        self.place.close();
        true
    }

    /// Whether it was given up for want of room alone: then nothing of what it had is lost.
    #[must_use]
    pub fn was_full(&self) -> bool {
        self.full.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn is_given_up(&self) -> bool {
        lock(&self.held).broken.is_some()
    }

    /// Everything up to `at` is in the volumes: nothing goes on with this machine from here on, and what is kept of it may be
    /// removed once this returns. That it is over is on the disk then. This `Machine` is of no more use.
    pub fn forget(&self, at: At, left: Vec<String>) -> Result<(), NotPromised> {
        let failed = |error: std::io::Error| NotPromised::No(format!("the disk failed: {error}"));
        {
            let mut held = lock(&self.held);
            if let Some(why) = &held.broken {
                return Err(NotPromised::No(why.clone()));
            }
            let about = self.known.now();
            if !rules::may_forget(&about.promise(), held.newest, at) {
                if at.term < about.term {
                    return Err(NotPromised::Promised(Refused {
                        why: format!("term {} was promised to {}", about.term, about.to),
                        term: about.term,
                        to: about.to,
                    }));
                }
                return Err(NotPromised::No(format!("save {:?} is newer", held.newest)));
            }
            // From here on nothing is promised, taken in or answered.
            self.fail_held(&mut held, "it is protected no more");
        }
        self.empties(|about| {
            about.lost = false;
            about.out = false;
            // A late word of less changes nothing about who is still to be told.
            if about.forgotten < Some(at) {
                about.forgotten = Some(at);
                about.left = left;
            }
        })
        .map_err(failed)
    }

    /// Other keepers have the machine now, and it goes on being protected: what is kept of it here may be removed once this
    /// returns. What was promised still holds, and nothing is said of what was here. This `Machine` is of no more use.
    pub fn leave(&self) -> Result<()> {
        {
            let mut held = lock(&self.held);
            if let Some(why) = &held.broken {
                bail!("{why}");
            }
            self.fail_held(&mut held, "other keepers have it");
        }
        Ok(self.empties(|about| (about.lost, about.out) = (true, true))?)
    }

    /// Nothing that is kept counts any more, and that is written down with the `change`.
    fn empties(&self, change: impl FnOnce(&mut About)) -> std::io::Result<()> {
        // The threads may still be writing down how far the files are. That has to be over first.
        self.pace.hurry(Duration::from_hours(1));
        lock(&self.orders).take();
        let back = lock(&self.back).take();
        if let Some(back) = back {
            let _ = back.join();
        }
        self.past.ends();
        let keeps_past = lock(&self.keeps_past).take();
        if let Some(keeps_past) = keeps_past {
            let _ = keeps_past.join();
        }
        self.known.change(|about| {
            about.laid = None;
            change(about);
        })?;
        self.place.close();
        Ok(())
    }

    /// The keeper at `keeper` noted what it was asked to: it need not be told again.
    pub fn told(&self, ask: Ask, keeper: &str) {
        let Ask::Forget { token, at, .. } = ask else {
            return;
        };
        let mut held = lock(&self.held);
        if held.broken.is_some() {
            return;
        }
        // Not if this is no longer what the keepers are told.
        let _ = self.change(&mut held, |about| {
            if about.token == token && about.forgotten == Some(at) {
                about.left.retain(|left| left != keeper);
            }
            for past in about.past.iter_mut().filter(|past| past.token == token) {
                past.left.retain(|left| left != keeper);
            }
        });
    }

    /// A machine that was forgotten, or was kept elsewhere at last, begins to be kept again, under another token.
    pub fn begin_again(&self, token: &str, keepers: &Set) -> Result<()> {
        let mut held = lock(&self.held);
        self.may_write(&held, From::Claim)?;
        let about = self.known.now();
        ensure!(
            about.forgotten.is_some() || about.out,
            "it is still kept under another token"
        );
        self.change(&mut held, |about| about.begin_again(token, keepers))?;
        if let Some(before) = held.connection.take() {
            let _ = before.stream.shutdown(Shutdown::Both);
        }
        // A journal that was made for the old token is not read with the new one.
        held.journal = None;
        held.damaged = None;
        held.followers.clear();
        held.turn = Turn::default();
        held.since = Since::Promised(now());
        Ok(())
    }

    #[must_use]
    pub fn state(&self) -> Kept {
        let held = lock(&self.held);
        let about = self.known.now();
        let share = |of: &mut dyn Iterator<Item = u32>, percent: usize| {
            let mut of: Vec<u32> = of.collect();
            of.sort_unstable();
            u64::from(of.get(of.len() * percent / 100).copied().unwrap_or(0))
        };
        let flushed = |percent| share(&mut held.flushes.iter().copied(), percent);
        let still = |percent| share(&mut held.saves.iter().map(|save| save.1), percent);
        let spans = held.saves.front().zip(held.saves.back());
        let nanos = spans.map_or(0, |(first, last)| last.0.saturating_sub(first.0));
        let bytes: usize = held.saves.iter().map(|save| save.2).sum();
        let past = self.past.since();
        Kept {
            machine: self.name.clone(),
            on: about.to.clone(),
            promised: about.term,
            promised_to: about.to,
            newest: held.newest,
            whole: rules::has_to_go_on_from(held.newest, held.open).is_some(),
            connected: held.connection.is_some(),
            silent_ms: now().saturating_sub(self.heard.load(Ordering::Acquire)),
            journal_bytes: held.journal.as_ref().map_or(0, Journal::used),
            flush_p50_us: flushed(50),
            flush_p99_us: flushed(99),
            saves_a_second: (held.saves.len() as u64 * 1_000_000_000)
                .checked_div(nanos)
                .unwrap_or(0),
            bytes_each: (bytes / held.saves.len().max(1)) as u64,
            still_p50_us: still(50),
            still_p99_us: still(99),
            past_since: past.map(|(since, _)| since),
            past_bytes: past.map_or(0, |(_, bytes)| bytes),
            full: false,
            known_as: crate::wire::known_as(&about.token),
        }
    }
}

/// Room for so many bytes of a frame is made at once. All of it takes longer for a very large save than a server may be silent.
const AT_ONCE: usize = 1 << 20;

/// Reads a frame, its head and body in one piece. `heard` is called for every part that arrives: a large save on a slow link
/// is not silence.
pub fn read(from: &mut impl Read, most: u64, mut heard: impl FnMut()) -> Result<(Head, Blocks)> {
    let mut head = [0; HEAD];
    from.read_exact(&mut head)?;
    heard();
    let said = Head::read(&head)?;
    ensure!(
        said.length <= most,
        "a frame of {} bytes, before anything is known of who sends it",
        said.length
    );
    let length = HEAD + said.length as usize;
    let mut blocks = Blocks::with_room(Frame::room(length));
    blocks.reaches(length.min(AT_ONCE));
    blocks[..HEAD].copy_from_slice(&head);
    let mut at = HEAD;
    while at < length {
        if at == blocks.len() {
            blocks.reaches(length.min(at + AT_ONCE));
        }
        let end = length.min(blocks.len());
        match from.read(&mut blocks[at..end]) {
            Ok(0) => bail!("the connection ended in the middle of a frame"),
            Ok(read) => at += read,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
        heard();
    }
    blocks.reaches(Frame::room(length));
    Ok((said, blocks))
}

struct Copying {
    files: Files,
    last: Option<At>,
    written: u64,
}

/// Takes in what a monitor sends, or another keeper on a fetch: saves, and full copies with saves in between.
pub struct Intake<'a> {
    machine: &'a Machine,
    from: From,
    term: u64,
    shape: Shape,
    copying: Option<Copying>,
}

impl<'a> Intake<'a> {
    #[must_use]
    pub fn new(machine: &'a Machine, from: From, term: u64, shape: Shape) -> Self {
        Self {
            machine,
            from,
            term,
            shape,
            copying: None,
        }
    }

    /// Takes one frame. What is to be answered, if anything: `Have` with the number of the save up to which all is on the disk
    /// now, or `End` or `Set` as it came.
    pub fn take(&mut self, head: &Head, blocks: Blocks) -> Result<Option<Kind>> {
        let taken = self.take_in(head, blocks);
        if let Err(error) = &taken
            && error
                .chain()
                .filter_map(|cause| cause.downcast_ref())
                .any(is_full)
        {
            // A full copy found no room, say. It is sent again.
            self.machine.makes_way();
        }
        taken
    }

    fn take_in(&mut self, head: &Head, blocks: Blocks) -> Result<Option<Kind>> {
        let have = match head.kind {
            Kind::Save => {
                let frame = Frame::new(blocks)?;
                let save = frame.save()?;
                self.shape.takes(&save)?;
                if frame.at.term == self.term {
                    self.speaks();
                }
                let Some(copying) = &mut self.copying else {
                    self.machine.save(self.from, self.term, frame)?;
                    return Ok(Some(Kind::Have));
                };
                ensure!(
                    frame.at.term <= self.term
                        && copying.last.is_none_or(|last| last == frame.after),
                    "save {:?} after {:?} does not follow {:?} in a full copy",
                    frame.at,
                    frame.after,
                    copying.last
                );
                copying.files.lay(frame.at, &save)?;
                copying.last = Some(frame.at);
                copying.wrote(head.length)?;
                None
            }
            Kind::Pages | Kind::Blocks => {
                let body = &blocks[HEAD..HEAD + head.length as usize];
                head.holds(body)?;
                let piece = Piece::read(head.kind, body)?;
                let copying = self.copying()?;
                copying.files.piece(head.kind, &piece)?;
                copying.wrote(head.length)?;
                None
            }
            Kind::Whole => {
                let copying = self
                    .copying
                    .take_if(|it| it.last.is_some_and(|last| last.save == head.number));
                let copying = copying.context("a copy is said to be whole that is not")?;
                self.machine.replace(self.from, self.term, copying.files)?;
                self.speaks();
                crate::say!(
                    "{}: a full copy is whole, as of save {}",
                    self.machine.name,
                    head.number
                );
                Some(Kind::Have)
            }
            Kind::Beat => {
                self.speaks();
                self.machine.is_confirmed(head.number);
                None
            }
            Kind::End => {
                let From::Monitor(number) = self.from else {
                    bail!("an end belongs to no fetch");
                };
                self.machine.ended(number)?;
                crate::say!("{}: it ended with save {}", self.machine.name, head.number);
                Some(Kind::End)
            }
            Kind::Set => {
                let body = &blocks[HEAD..HEAD + head.length as usize];
                head.holds(body)?;
                self.machine.changes(self.from, self.term, said(body)?)?;
                Some(Kind::Set)
            }
            kind => bail!("a {kind:?} is nothing a monitor says"),
        };
        Ok(have)
    }

    pub fn speaks(&self) {
        if let From::Monitor(number) = self.from {
            self.machine.spoke(number);
        }
    }

    fn copying(&mut self) -> Result<&mut Copying> {
        if self.copying.is_none() {
            let machine = self.machine;
            crate::say!("{}: a full copy begins", machine.name);
            machine.make_journal()?;
            let turn = machine.known.now().turn + 1 + machine.copies.fetch_add(1, Ordering::AcqRel);
            let files = Files::create(&*machine.place, turn, self.shape.clone())
                .context("there is no room for a full copy")?;
            self.copying = Some(Copying {
                files,
                last: None,
                written: 0,
            });
        }
        self.copying.as_mut().context("no copy")
    }
}

impl Drop for Intake<'_> {
    fn drop(&mut self) {
        if let Some(copying) = &self.copying {
            crate::say!("{}: a full copy was left unfinished", self.machine.name);
            let _ = copying.files.remove(&*self.machine.place);
        }
    }
}

impl Copying {
    fn wrote(&mut self, bytes: u64) -> Result<()> {
        self.written += bytes;
        if self.written >= COPIED {
            self.written = 0;
            self.files.sync()?;
        }
        Ok(())
    }
}

/// Sends the saves after `after` to `to`, or all of it as a full copy.
pub fn send_since(machine: &Machine, after: Option<At>, to: &mut TcpStream) -> Result<()> {
    if let Some(frames) = machine.since(after) {
        for frame in frames {
            to.write_all(frame.bytes())?;
        }
        return Ok(());
    }
    machine.copy_to(to)
}
