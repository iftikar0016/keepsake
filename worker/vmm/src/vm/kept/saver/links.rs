//! Speaks with the keepers: sends each its saves, or first a full copy, hears what each of them has, and lets go what two of
//! them have.

use std::collections::VecDeque;
use std::io::{Read, Write as _};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::Context;
use virtax_keeper::proof::Key;
use virtax_keeper::rules;
use virtax_keeper::wire::{self, At, HEAD, Head, Keeper, Kind, PAGE, Piece, SECTOR, Set};

use super::Vital;
use super::pages::{Memory, SLICE};
use crate::vm::bus::lock;
use crate::vm::kept::gate::Bell;
use crate::vm::kept::{Device, Part, SUPERSEDED};

/// The recent saves kept at hand, for a keeper that lost its connection for a moment or is slow.
const RECENT: usize = if cfg!(test) { 8 << 20 } else { 64 << 20 };
/// So many of them however large they are. Two may be unconfirmed, and one more as a full copy ends: without one of those at
/// hand every keeper might need a full copy, and nothing would be confirmed until two have it.
const ALWAYS: usize = 3;
/// While a full copy is under way, saves are taken only as long as no keeper is further behind than this.
const BEHIND: usize = 8 << 20;
/// How much may be on its way to two keepers while the machine runs.
pub const HEAVY: usize = 4 << 20;
/// A keeper hears something at least this often.
const BEAT: Duration = Duration::from_millis(20);
/// Until a full copy is tried to go on with, while a save is being taken.
const SHORTLY: Duration = Duration::from_micros(50);
/// Between two attempts to reach a keeper.
const PAUSE: Duration = Duration::from_millis(100);
/// So long after it is over at most, nobody waits any more for a server that is out of reach.
const LETS_BE: Duration = Duration::from_millis(5);
/// How long the third keeper is waited for once two know that the machine ended.
const THIRD: Duration = Duration::from_millis(300);
/// For an answer, and for what was sent to be taken.
const PATIENCE: Duration = Duration::from_secs(2);
/// For so long a keeper that comes has to follow the machine as well as others before its word may count.
const FOLLOWS: Duration = Duration::from_secs(1);
/// One that has less than the others and says nothing new for so long does not follow: its disk is full, say, and it only
/// listens.
const STUCK: Duration = Duration::from_secs(1);
/// How many of the last saves the figures are about.
const LAST: usize = 1000;

struct Frame {
    number: u64,
    after: At,
    bytes: Arc<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Down,
    /// A full copy is under way.
    Copying,
    /// The full copy is all there but for a save newer than this one.
    Closing(u64),
    Whole,
}

struct Link {
    keeper: Keeper,
    /// It is no keeper any more, or was to become one and is not: nothing more is said to it.
    left: bool,
    /// The newest word on who the keepers are that it was sent, and that it wrote down, each by its date.
    told: (u64, u64),
    wrote: (u64, u64),
    stage: Stage,
    /// The newest save the keeper said it has on its disk, and when it said so.
    have: Option<u64>,
    said: Instant,
    /// The next save to send.
    next: u64,
    /// The connection, to cut it when it is over.
    stream: Option<TcpStream>,
    /// It wrote down that the machine ended.
    ended: bool,
}

impl Link {
    fn new(keeper: Keeper) -> Self {
        Self {
            keeper,
            left: false,
            told: (0, 0),
            wrote: (0, 0),
            stage: Stage::Down,
            have: None,
            said: Instant::now(),
            next: 0,
            stream: None,
            ended: false,
        }
    }

    fn leaves(&mut self) {
        self.left = true;
        if let Some(stream) = &self.stream {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

/// A keeper that gets its copy, to take the place of another one.
struct Coming {
    keeper: Keeper,
    leaving: String,
    /// Since when it follows the machine.
    follows: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Over {
    Not,
    /// This was the last save: each keeper is told, once it has it.
    Ended(u64),
    Gone,
}

/// A save that takes longer than this is told of, once in a while.
const SLOW: Duration = Duration::from_millis(200);
const TOLD_AGAIN: Duration = Duration::from_secs(1);

/// A save two keepers do not have yet.
struct Waits {
    save: u64,
    began: Instant,
    still: Duration,
    bytes: usize,
}

/// An attempt is in one save or in none. While one is under way no save begins, whoever asks for it: this alone says so, and
/// every save's number is given by `Links::begins`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Trying {
    Not,
    /// It is under way.
    On,
    /// It is to count: the next save has all of it.
    Closes,
    /// It does not count, and why. No save is taken by this vmm any more.
    Failed(String),
}

/// What is refused while an attempt is under way.
const MEANWHILE: &str = "an attempt is under way in the machine: ask again once it is over";

struct Talk {
    recent: VecDeque<Frame>,
    held: usize,
    taken: At,
    /// The newest save that enough keepers have, at its highest.
    confirmed: u64,
    /// The machine's keepers, whose word counts.
    keepers: Set,
    /// Those that count for good: enough of them wrote down that they do.
    settled: Vec<String>,
    coming: Option<Coming>,
    /// One for each keeper, and for others that were or are to be one. Each stays at its place.
    links: Vec<Link>,
    over: Over,
    /// The first save that is not open, of a machine that begins to be protected. None: every save up to now is open.
    closing: Option<u64>,
    /// The keepers are asked to forget the machine: until it is known whether they did, no save is taken and no connection
    /// opened. It stays so once two did.
    forgetting: bool,
    /// Whether what the machine does now is an attempt.
    trying: Trying,
    /// The save that the last attempt counts by.
    closed: u64,
    /// When each unconfirmed save was taken.
    waiting: VecDeque<Waits>,
    /// When a slow save was last told of.
    told: Option<Instant>,
    still: VecDeque<u32>,
    safe: VecDeque<u32>,
    bytes: u64,
    /// How many full copies were begun.
    copies: u64,
}

impl Talk {
    fn link(&self, name: &str) -> Option<&Link> {
        let mut links = self.links.iter().filter(|link| !link.left);
        links.find(|link| link.keeper.name == name)
    }

    /// Whether it has the machine whole, and each save soon after it was taken. That it was sent them is not enough.
    fn follows(&self, link: &Link) -> bool {
        let newest = |have| have >= self.confirmed || link.said.elapsed() < STUCK;
        link.stage == Stage::Whole && link.have.is_some_and(newest)
    }

    /// The save that this keeper has.
    fn have(&self, name: &str) -> u64 {
        self.link(name).and_then(|link| link.have).unwrap_or(0)
    }

    /// Rule 1: a save is confirmed once two of the three keepers have it.
    fn two_have(&self) -> u64 {
        rules::confirmed(&self.keepers, |name| self.have(name))
    }

    /// Takes the next step to other keepers, if it is time for one, and says whether it did. From then on others count.
    fn changes(&mut self, is_protected: impl Fn(&Self) -> bool) -> bool {
        if self.forgetting || self.over != Over::Not {
            return false;
        }
        let date = self.keepers.date();
        let wrote = |name: &str| self.link(name).is_some_and(|link| link.wrote >= date);
        if !self.keepers.next.is_empty() {
            let have = |name: &str| self.have(name);
            if !rules::may_count_alone(&self.keepers, wrote, have, self.confirmed) {
                return false;
            }
            self.keepers = self.keepers.changed();
            tracing::info!(keepers = ?names(&self.keepers.keepers), "the machine has other keepers from now on");
            for link in &mut self.links {
                if !self.keepers.stays(&link.keeper.name) {
                    link.leaves();
                }
            }
            return true;
        }
        if rules::enough(&self.keepers, wrote) && self.coming.is_none() {
            self.settled = names(&self.keepers.keepers);
        }
        let comes = self.coming.as_ref();
        let link = comes.and_then(|coming| self.link(&coming.keeper.name));
        let follows = link.is_some_and(|link| self.follows(link));
        // Each save is on its way to it for a moment, and a large one is no sign that it does not follow: this counts now only.
        let behind = link.is_some_and(|link| self.behind(link) > HEAVY);
        let Some(coming) = &mut self.coming else {
            return false;
        };
        if !follows {
            coming.follows = None;
            return false;
        }
        let since = *coming.follows.get_or_insert_with(Instant::now);
        if since.elapsed() < FOLLOWS || behind || !is_protected(self) {
            return false;
        }
        let Some(coming) = self.coming.take() else {
            return false;
        };
        let changing = self.keepers.changing(&coming.leaving, &coming.keeper);
        let changes = changing.is_some();
        if let Some(changing) = changing {
            self.keepers = changing;
        }
        changes
    }

    fn gives_up_coming(&mut self) {
        if let Some(coming) = self.coming.take() {
            let mut links = self.links.iter_mut();
            let link = links.find(|link| !link.left && link.keeper.name == coming.keeper.name);
            link.into_iter().for_each(Link::leaves);
        }
    }

    fn behind(&self, link: &Link) -> usize {
        self.recent
            .iter()
            .rev()
            .take_while(|frame| frame.number >= link.next)
            .map(|frame| frame.bytes.len())
            .sum()
    }

    /// Whether another save may be taken now.
    fn room(&self, last: Instant) -> bool {
        !matches!(self.trying, Trying::On | Trying::Failed(_)) && self.takes_in(last)
    }

    /// Whether the keepers take in one more than those on their way. At most two are unconfirmed, so that nothing piles up while
    /// keepers are slow or missing. A full copy needs one after its end, whatever is unconfirmed. And while one is under way
    /// saves go on, now and then, so that the one at its end isn't huge.
    fn takes_in(&self, last: Instant) -> bool {
        let closes =
            |link: &Link| matches!(link.stage, Stage::Closing(at) if at >= self.taken.save);
        let copies = |link: &Link| matches!(link.stage, Stage::Copying | Stage::Closing(_));
        self.taken.save.saturating_sub(self.confirmed) < 2
            || self.links.iter().any(closes)
            || self.links.iter().filter(|link| !link.left).any(copies)
                && last.elapsed() >= Duration::from_millis(50)
                && self
                    .links
                    .iter()
                    .filter(|link| !link.left)
                    .all(|link| link.stage == Stage::Down || self.behind(link) < BEHIND)
    }
}

fn keep(all: &mut VecDeque<u32>, value: u32) {
    if all.len() == LAST {
        all.pop_front();
    }
    all.push_back(value);
}

/// The values that half of them, and 99 in 100 of them, do not exceed.
fn shares(all: &VecDeque<u32>) -> (u32, u32) {
    let mut all: Vec<u32> = all.iter().copied().collect();
    all.sort_unstable();
    let at = |share: usize| all.get(all.len() * share / 100).copied().unwrap_or(0);
    (at(50), at(99))
}

fn names(keepers: &[Keeper]) -> Vec<String> {
    keepers.iter().map(|keeper| keeper.name.clone()).collect()
}

fn micros(time: Duration) -> u32 {
    u32::try_from(time.as_micros()).unwrap_or(u32::MAX)
}

/// What a full copy is read from, and who is told of confirmed saves: another after the guest rebooted.
pub struct Place {
    pub memory: Arc<Memory>,
    pub devices: Arc<Vec<Device>>,
    pub bell: Bell,
}

pub struct Links {
    talk: Mutex<Talk>,
    /// Something is to be sent, or it is over.
    news: Condvar,
    /// A save was confirmed, there may be room for another, or it is over.
    moved: Condvar,
    /// The newest save the devices were told of.
    let_go: Mutex<u64>,
    /// Held while a save is taken and handed over.
    taking: Mutex<()>,
    /// The number of the newest save that was begun.
    begun: AtomicU64,
    /// The save the machine goes on from.
    from: u64,
    /// What each connection begins with, but for its keepers: they are the ones of that time.
    open: wire::Open,
    /// The threads of those that came later.
    later: Mutex<Vec<JoinHandle<()>>>,
    /// What this vmm and its keepers prove to each other to have.
    key: Key,
    place: Mutex<Arc<Place>>,
}

impl Links {
    pub fn new(open: wire::Open, key: Key, from: At, place: Place) -> Arc<Self> {
        let links = open.keepers.all().cloned().map(Link::new).collect();
        Arc::new(Self {
            talk: Mutex::new(Talk {
                recent: VecDeque::new(),
                held: 0,
                taken: from,
                // It counts as confirmed by keepers that change only once enough of all of them have it.
                confirmed: from.save,
                keepers: open.keepers.clone(),
                settled: Vec::new(),
                coming: None,
                links,
                over: Over::Not,
                closing: None,
                forgetting: false,
                trying: Trying::Not,
                closed: 0,
                waiting: VecDeque::new(),
                told: None,
                still: VecDeque::new(),
                safe: VecDeque::new(),
                bytes: 0,
                copies: 0,
            }),
            news: Condvar::new(),
            moved: Condvar::new(),
            let_go: Mutex::new(from.save),
            taking: Mutex::new(()),
            begun: AtomicU64::new(from.save),
            from: from.save,
            open,
            later: Mutex::default(),
            key,
            place: Mutex::new(Arc::new(place)),
        })
    }

    pub fn start(self: &Arc<Self>) -> std::io::Result<Vec<JoinHandle<()>>> {
        let links = lock(&self.talk).links.len();
        (0..links).map(|index| self.speaks(index)).collect()
    }

    fn speaks(self: &Arc<Self>, index: usize) -> std::io::Result<JoinHandle<()>> {
        let links = self.clone();
        std::thread::Builder::new()
            .name(format!("virtax-keeper-{index}"))
            .spawn(move || {
                let _vital = Vital;
                links.keep_up(index);
            })
    }

    /// Waits for the threads of the keepers that came later. It is over.
    pub fn join(&self) {
        let later = std::mem::take(&mut *lock(&self.later));
        for link in later {
            let _ = link.join();
        }
    }

    /// Has `coming` get a copy of the machine, and take the place of `leaving` once it follows. Nothing changes for the machine
    /// until then, and it counts for nothing. `Ok` also if it is at that already.
    pub fn replace(self: &Arc<Self>, leaving: &str, coming: Keeper) -> anyhow::Result<()> {
        let mut talk = lock(&self.talk);
        anyhow::ensure!(
            talk.over == Over::Not && !talk.forgetting,
            "the machine ends, or is about to be protected no more"
        );
        anyhow::ensure!(talk.trying == Trying::Not, MEANWHILE);
        let same = |of: &Coming| of.keeper == coming && of.leaving == leaving;
        if talk.coming.as_ref().is_some_and(same) || talk.keepers.stays(&coming.name) {
            return Ok(());
        }
        anyhow::ensure!(
            leaving != self.open.on,
            "the machine runs on {leaving}, whose keeper stays"
        );
        anyhow::ensure!(
            talk.keepers.changing(leaving, &coming).is_some(),
            "{leaving} is none of its keepers, or they change already"
        );
        talk.gives_up_coming();
        tracing::info!(%leaving, coming = %coming.name, "the machine gets another keeper");
        talk.links.push(Link::new(coming.clone()));
        talk.coming = Some(Coming {
            keeper: coming,
            leaving: leaving.to_owned(),
            follows: None,
        });
        let index = talk.links.len() - 1;
        drop(talk);
        let mut later = lock(&self.later);
        later.retain(|link| !link.is_finished());
        later.push(self.speaks(index)?);
        Ok(())
    }

    /// The one that comes is to become no keeper after all. Too late once its word may count.
    pub fn give_up_coming(&self, coming: &str) -> anyhow::Result<()> {
        let mut talk = lock(&self.talk);
        anyhow::ensure!(
            talk.keepers.all().all(|keeper| keeper.name != coming),
            "{coming} counts as one of its keepers already"
        );
        if talk
            .coming
            .as_ref()
            .is_some_and(|it| it.keeper.name == coming)
        {
            talk.gives_up_coming();
        }
        drop(talk);
        self.wake();
        Ok(())
    }

    pub fn devices(&self) -> Arc<Vec<Device>> {
        self.place().devices.clone()
    }

    fn place(&self) -> Arc<Place> {
        lock(&self.place).clone()
    }

    /// The guest began anew, in another memory with other devices. A full copy that is under way goes on with that: what it
    /// has of the old memory is wiped by the next save, which it gets before it is whole.
    pub fn moves(&self, place: Place) -> anyhow::Result<()> {
        anyhow::ensure!(
            place.memory.runs() == self.open.memory,
            "the machine's memory is not what its keepers were told"
        );
        *lock(&self.place) = Arc::new(place);
        Ok(())
    }

    pub fn term(&self) -> u64 {
        self.open.term
    }

    pub fn confirmed(&self) -> u64 {
        lock(&self.talk).confirmed
    }

    pub fn taken(&self) -> At {
        lock(&self.talk).taken
    }

    /// Waits until another save may be taken, or until `over` says to stop waiting.
    pub fn room(&self, last: Instant, over: impl Fn() -> bool) {
        let mut talk = lock(&self.talk);
        while !over() && !talk.room(last) {
            // Not woken for each frame that is sent: it looks again by itself.
            talk = self.wait(&self.moved, talk, Duration::from_millis(5));
        }
    }

    /// Whether more is on its way to two keepers than may be while the machine runs. Nobody waits for an open save.
    fn too_much(&self, talk: &Talk) -> bool {
        let open = self.from == 0 && talk.closing.is_none();
        !open && talk.waiting.iter().map(|save| save.bytes).sum::<usize>() > HEAVY
    }

    pub fn is_heavy(&self) -> bool {
        self.too_much(&lock(&self.talk))
    }

    /// Waits until two keepers have so much that the machine may run, and another save may follow the one that began at `last`,
    /// until `until`, or until `over` says to stop waiting.
    pub fn lighter(&self, last: Instant, until: Instant, over: impl Fn() -> bool) {
        let mut talk = lock(&self.talk);
        while !over() && (self.too_much(&talk) || !talk.takes_in(last)) && Instant::now() < until {
            talk = self.wait(&self.moved, talk, Duration::from_millis(5));
        }
    }

    pub fn wake(&self) {
        self.news.notify_all();
        self.moved.notify_all();
    }

    fn wait<'a>(
        &self,
        on: &Condvar,
        talk: MutexGuard<'a, Talk>,
        most: Duration,
    ) -> MutexGuard<'a, Talk> {
        on.wait_timeout(talk, most)
            .unwrap_or_else(PoisonError::into_inner)
            .0
    }

    /// Hands a save over to be sent, which is as much work as `bytes` say. One larger than any frame may be isn't: whoever lacks it
    /// gets a full copy.
    pub fn send(&self, save: u64, frame: Vec<u8>, bytes: usize, began: Instant, still: Duration) {
        let mut talk = lock(&self.talk);
        if talk.trying != Trying::Not {
            // An attempt is never in two saves, nor in none that a keeper then gets in pieces.
            if talk.trying == Trying::Closes && (frame.len() - HEAD) as u64 > wire::MOST {
                talk.trying = Trying::Failed(super::TOO_MUCH.to_owned());
            }
            // It failed as this was taken: nobody is ever told of it.
            if talk.trying != Trying::Closes {
                return;
            }
            talk.trying = Trying::Not;
            talk.closed = save;
        }
        let after = talk.taken;
        talk.taken = At {
            term: self.open.term,
            save,
        };
        talk.bytes += frame.len() as u64;
        talk.waiting.push_back(Waits {
            save,
            began,
            still,
            bytes,
        });
        keep(&mut talk.still, micros(still));
        let mut gone = VecDeque::new();
        if (frame.len() - HEAD) as u64 <= wire::MOST {
            talk.held += frame.len();
            talk.recent.push_back(Frame {
                number: save,
                after,
                bytes: Arc::new(frame),
            });
        } else {
            gone = std::mem::take(&mut talk.recent);
            talk.held = 0;
        }
        while talk.held > RECENT
            && talk.recent.len() > ALWAYS
            && let Some(first) = talk.recent.pop_front()
        {
            talk.held -= first.bytes.len();
            gone.push_back(first);
        }
        drop(talk);
        self.news.notify_all();
        // Not before: the room of a large one takes a while to give back, and every keeper waits for a word meanwhile.
        drop(gone);
    }

    /// A save is about to be taken, of this number, and is handed over before what this returns is dropped. `None`: not now.
    pub fn begins(&self) -> Option<(u64, MutexGuard<'_, ()>)> {
        let taking = lock(&self.taking);
        let talk = lock(&self.talk);
        if talk.forgetting || matches!(talk.trying, Trying::On | Trying::Failed(_)) {
            return None;
        }
        let save = talk.taken.save + 1;
        self.begun.store(save, Ordering::Release);
        Some((save, taking))
    }

    /// Fails while an attempt is under way.
    pub fn undisturbed(&self) -> anyhow::Result<()> {
        anyhow::ensure!(lock(&self.talk).trying == Trying::Not, MEANWHILE);
        Ok(())
    }

    /// From here on the machine attempts something. Returns the save it goes back to, which may not be confirmed yet.
    pub fn tries(&self) -> anyhow::Result<u64> {
        let let_go = *lock(&self.let_go);
        // No save is under way.
        let _taking = lock(&self.taking);
        let mut talk = lock(&self.talk);
        // Whoever attempted something before asks what became of it until its save is out, and would take this one for that.
        anyhow::ensure!(
            talk.trying == Trying::Not && let_go >= talk.closed,
            MEANWHILE
        );
        anyhow::ensure!(
            talk.over == Over::Not && !talk.forgetting,
            "the machine ends, or is about to be protected no more"
        );
        anyhow::ensure!(
            self.protected(&talk) != 0,
            "the machine only begins to be protected"
        );
        let copies = |link: &Link| matches!(link.stage, Stage::Copying | Stage::Closing(_));
        anyhow::ensure!(
            talk.coming.is_none()
                && talk.keepers.next.is_empty()
                && !talk.links.iter().any(|link| !link.left && copies(link)),
            "one of the machine's keepers gets a full copy: ask again once it has it"
        );
        talk.trying = Trying::On;
        Ok(talk.taken.save)
    }

    /// The attempt is to count: the next save has all of it. Returns that save. Or why it can count no more.
    pub fn counts(&self) -> Result<u64, String> {
        let mut talk = lock(&self.talk);
        if let Trying::Failed(why) = &talk.trying {
            return Err(why.clone());
        }
        talk.trying = Trying::Closes;
        let save = talk.taken.save + 1;
        drop(talk);
        self.moved.notify_all();
        Ok(save)
    }

    /// Nothing was attempted: saves are taken again as if nobody had asked, unless none can be any more. Whether they are.
    pub fn never_tried(&self) -> bool {
        let mut talk = lock(&self.talk);
        if talk.trying == Trying::On {
            talk.trying = Trying::Not;
        }
        let goes_on = talk.trying == Trying::Not;
        drop(talk);
        self.moved.notify_all();
        goes_on
    }

    /// The attempt can count no more, unless its save is on its way already: whether it can't. The first reason stays.
    pub fn fails(&self, why: &str) -> bool {
        let mut talk = lock(&self.talk);
        match talk.trying {
            Trying::Not => return false,
            Trying::On | Trying::Closes => talk.trying = Trying::Failed(why.to_owned()),
            Trying::Failed(_) => {}
        }
        drop(talk);
        self.moved.notify_all();
        true
    }

    /// Why the attempt can count no more, if so.
    pub fn failed(&self) -> Option<String> {
        match &lock(&self.talk).trying {
            Trying::Failed(why) => Some(why.clone()),
            _ => None,
        }
    }

    /// Whether the save that is about to be taken is one that an attempt is to count by.
    pub fn is_whole(&self) -> bool {
        lock(&self.talk).trying == Trying::Closes
    }

    /// Waits until the devices were told that `save` is confirmed, and thus until all it has was let go. Not if the attempt
    /// fails meanwhile.
    pub fn is_out(&self, save: u64, within: Duration) -> bool {
        let until = Instant::now() + within;
        while *lock(&self.let_go) < save {
            if Instant::now() >= until || self.failed().is_some() {
                return false;
            }
            std::thread::sleep(Duration::from_micros(200));
        }
        true
    }

    /// The first save that has everything that is so now.
    pub fn next(&self) -> u64 {
        self.begun.load(Ordering::Acquire) + 1
    }

    /// Waits until `save` is confirmed.
    pub fn sure(&self, save: u64, within: Duration) -> bool {
        let until = Instant::now() + within;
        let mut talk = lock(&self.talk);
        while talk.confirmed < save {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() || talk.over == Over::Gone {
                return false;
            }
            talk = self.wait(&self.moved, talk, left);
        }
        true
    }

    /// Tells every keeper that `save` was the last, and waits until two have that written down.
    pub fn end(self: &Arc<Self>, save: u64, within: Duration) -> bool {
        lock(&self.talk).over = Over::Ended(save);
        self.tells_coming(within);
        self.wake();
        let until = Instant::now() + within;
        let mut talk = lock(&self.talk);
        let mut third = None;
        loop {
            let ended = |name: &str| talk.link(name).is_some_and(|link| link.ended);
            let enough = rules::enough(&talk.keepers, ended);
            let all = talk.keepers.all().all(|keeper| ended(&keeper.name));
            if enough {
                third.get_or_insert_with(|| Instant::now() + THIRD);
            }
            let left = third
                .unwrap_or(until)
                .saturating_duration_since(Instant::now());
            if all || left.is_zero() {
                return enough;
            }
            talk = self.wait(&self.moved, talk, left);
        }
    }

    /// Has the keepers forget the machine, and says whether two did. If not, they are kept up to date again.
    pub fn forget(self: &Arc<Self>, within: Duration) -> bool {
        // No save is taken after this one until it is known: a keeper with a newer one would not forget the machine.
        // Nor do its keepers change.
        let (at, keepers) = {
            let _taking = lock(&self.taking);
            let mut talk = lock(&self.talk);
            talk.forgetting = true;
            (talk.taken, talk.keepers.clone())
        };
        let until = Instant::now() + within;
        let (tell, told) = channel();
        for keeper in keepers.all().cloned() {
            let (links, tell) = (self.clone(), tell.clone());
            // Not waited for: whichever two are first will do.
            std::thread::spawn(move || {
                loop {
                    match links.ask_to_forget(&keeper, at, true) {
                        Ok(()) => return tell.send(keeper.name),
                        Err(error) if Instant::now() + PAUSE >= until => {
                            tracing::warn!(keeper = %keeper.name, "a keeper does not forget the machine: {error:#}");
                            return Ok(());
                        }
                        Err(_) => std::thread::sleep(PAUSE),
                    }
                }
            });
        }
        drop(tell);
        let left = || until.saturating_duration_since(Instant::now());
        let mut forgot = Vec::new();
        let enough = |forgot: &[String]| {
            rules::enough(&keepers, |name| forgot.iter().any(|forgot| forgot == name))
        };
        while !enough(&forgot)
            && let Ok(keeper) = told.recv_timeout(left())
        {
            forgot.push(keeper);
        }
        let two = enough(&forgot);
        if two {
            self.tells_coming(within);
            self.cut();
        } else {
            lock(&self.talk).forgetting = false;
            self.wake();
        }
        two
    }

    /// It is over, and the one that was to become a keeper has some of the machine too. Left with that, it would refuse the
    /// machine when it is protected again. It counts for nothing: nobody waits for it, and what it answers changes nothing.
    fn tells_coming(self: &Arc<Self>, within: Duration) {
        let (keeper, at) = {
            let mut talk = lock(&self.talk);
            let Some(coming) = talk.coming.as_ref().map(|coming| coming.keeper.clone()) else {
                return;
            };
            // Nothing is sent to it from here on: it would begin to keep the machine again.
            talk.gives_up_coming();
            (coming, talk.taken)
        };
        self.wake();
        let (links, until) = (self.clone(), Instant::now() + within);
        std::thread::spawn(move || {
            while let Err(error) = links.ask_to_forget(&keeper, at, false) {
                if Instant::now() + PAUSE >= until {
                    tracing::warn!(keeper = %keeper.name, "the worker that was to keep the machine too does not forget it: {error:#}");
                    return;
                }
                std::thread::sleep(PAUSE);
            }
        });
    }

    /// `counts`: it is one of the machine's keepers, whose refusal ends this vmm.
    fn ask_to_forget(&self, keeper: &Keeper, at: At, counts: bool) -> anyhow::Result<()> {
        let mut stream = Self::connects(keeper)?;
        let ask = wire::Ask::Forget {
            machine: self.open.machine.clone(),
            token: self.open.token.clone(),
            at,
        };
        self.key
            .call(&mut stream, &wire::says(Kind::Ask, 0, &ask))?;
        let (head, body) = hear(&mut stream).context("no answer")?;
        if head.kind == Kind::Refused && counts {
            return Err(self.refused(&keeper.name, &body));
        }
        anyhow::ensure!(head.kind == Kind::Answer, "it answered {:?}", head.kind);
        match wire::said(&body)? {
            wire::Answer::Dropped => Ok(()),
            other => anyhow::bail!("it answered {other:?}"),
        }
    }

    /// Rule 5: another vmm runs the machine now, or will, and this one ends. But not while its keepers are asked to forget it.
    /// Once two did, it runs on unprotected, or protected anew, whatever the third one promised since; and the third may be
    /// the first to answer. If two did not, whoever refused does so again as soon as there is a connection to it.
    fn refused(&self, keeper: &str, body: &[u8]) -> anyhow::Error {
        let why = wire::said::<wire::Refused>(body).map_or_else(
            |error| error.to_string(),
            |it| format!("term {} is {}'s: {}", it.term, it.to, it.why),
        );
        if !lock(&self.talk).forgetting {
            superseded(keeper, &why);
        }
        anyhow::anyhow!("it refused: {why}")
    }

    /// Whether the machine only begins to be protected: every save of it is open.
    pub fn is_open(&self) -> bool {
        self.from == 0 && lock(&self.talk).closing.is_none()
    }

    /// Whether `save`, which is being taken with every device shut, is one that somebody may go on from. The first such one
    /// is taken once two keepers have the machine whole. From then on what it says is held back, so this waits for them, and
    /// callers wait for no more than a few saves.
    pub fn closes(&self, save: u64) -> bool {
        let mut talk = lock(&self.talk);
        if self.from != 0 || talk.closing.is_some() {
            return true;
        }
        if talk.confirmed == 0 || talk.over != Over::Not {
            return false;
        }
        talk.closing = Some(save);
        true
    }

    /// The newest save that is confirmed, once the machine is protected; 0 before.
    fn protected(&self, talk: &Talk) -> u64 {
        let closed = self.from != 0
            || talk.closing.is_some_and(|save| talk.confirmed >= save)
                && self.place().devices.iter().all(|it| it.kept.still());
        if closed { talk.confirmed } else { 0 }
    }

    /// Waits until the machine is protected and `save` confirmed.
    pub fn safe(&self, save: u64, within: Duration) -> bool {
        let until = Instant::now() + within;
        let mut talk = lock(&self.talk);
        while self.protected(&talk) < save.max(1) {
            if Instant::now() >= until || talk.over == Over::Gone {
                return false;
            }
            // Not woken as the last write reaches a volume: it looks again by itself.
            talk = self.wait(&self.moved, talk, Duration::from_millis(5));
        }
        true
    }

    /// Ends it all, if the machine only begins to be protected: nobody can go on with it, now or later. Says whether it did.
    pub fn give_up(&self) -> bool {
        {
            let mut talk = lock(&self.talk);
            if self.from != 0 || talk.closing.is_some() {
                return false;
            }
            talk.over = Over::Gone;
        }
        self.cut();
        true
    }

    /// Nothing the machine says is held back any more.
    pub fn let_out(&self) {
        for device in self.place().devices.iter() {
            device.kept.hold(false);
        }
    }

    /// Cuts every connection: the links' threads end.
    pub fn cut(&self) {
        let mut talk = lock(&self.talk);
        talk.over = Over::Gone;
        for link in &talk.links {
            if let Some(stream) = &link.stream {
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
        drop(talk);
        self.wake();
    }

    pub fn now(&self) -> crate::proto::KeptNow {
        let talk = lock(&self.talk);
        let (still_p50_us, still_p99_us) = shares(&talk.still);
        let (safe_p50_us, safe_p99_us) = shares(&talk.safe);
        let those = |is: &dyn Fn(&Link) -> bool| -> Vec<String> {
            let links = talk.links.iter().filter(|link| !link.left && is(link));
            links.map(|link| link.keeper.name.clone()).collect()
        };
        let mut next = talk.keepers.next.iter();
        let coming = next
            .find(|new| talk.keepers.keepers.iter().all(|it| it.name != new.name))
            .or(talk.coming.as_ref().map(|coming| &coming.keeper));
        crate::proto::KeptNow {
            term: self.open.term,
            taken: talk.taken.save,
            confirmed: self.protected(&talk),
            whole: those(&|link| link.have.is_some_and(|have| have >= talk.confirmed)),
            still_p50_us,
            still_p99_us,
            safe_p50_us,
            safe_p99_us,
            bytes: talk.bytes,
            follow: those(&|link| talk.follows(link)),
            keepers: talk.settled.clone(),
            coming: coming.map(|keeper| keeper.name.clone()),
            looked: 0,
            copying: those(&|link| matches!(link.stage, Stage::Copying | Stage::Closing(_))),
        }
    }

    /// How many full copies were begun, for all keepers together.
    pub fn copies(&self) -> u64 {
        lock(&self.talk).copies
    }

    /// Keeper `index` has every save up to `save` on its disk.
    fn has(&self, index: usize, save: u64) {
        let mut talk = lock(&self.talk);
        let link = &mut talk.links[index];
        (link.have, link.said) = (Some(save), Instant::now());
        self.moves_on(talk);
    }

    /// A keeper has more, or wrote down who the keepers are: confirms what enough of them have now, and has others count when it
    /// is time for that.
    fn moves_on(&self, mut talk: MutexGuard<'_, Talk>) {
        let before = talk.confirmed;
        // Until then its saves wait for a full copy.
        let is_protected = |talk: &Talk| self.protected(talk) != 0;
        let mut protected = None;
        let mut changed = false;
        loop {
            let confirmed = talk.two_have();
            if confirmed > talk.confirmed {
                protected.get_or_insert_with(|| is_protected(&talk));
                talk.confirmed = confirmed;
            }
            if !talk.changes(is_protected) {
                break;
            }
            changed = true;
        }
        if changed {
            self.news.notify_all();
        }
        let confirmed = talk.confirmed;
        if confirmed == before {
            return;
        }
        let protected = protected == Some(true);
        while let Some(waits) = talk.waiting.pop_front_if(|waits| waits.save <= confirmed) {
            let took = waits.began.elapsed();
            if protected {
                keep(&mut talk.safe, micros(took));
            }
            if took > SLOW && talk.told.is_none_or(|told| told.elapsed() > TOLD_AGAIN) {
                talk.told = Some(Instant::now());
                tracing::info!(
                    save = waits.save,
                    bytes = waits.bytes,
                    still_us = waits.still.as_micros(),
                    took_ms = took.as_millis(),
                    "a save took long until two keepers had it"
                );
            }
        }
        let closes = self.from == 0 && talk.closing.is_none();
        drop(talk);
        self.moved.notify_all();
        if closes {
            self.place().bell.ring();
        }
        // One at a time, and never back: another keeper's word may have come further meanwhile.
        let mut let_go = lock(&self.let_go);
        let confirmed = self.confirmed();
        if confirmed > *let_go {
            *let_go = confirmed;
            for device in self.place().devices.iter() {
                device.kept.let_go(confirmed);
            }
        }
    }

    /// Keeps one keeper up to date for as long as the machine lives. Ends at once when it is over, wherever it is: the machine
    /// may stand still until then.
    fn keep_up(&self, index: usize) {
        let keeper = lock(&self.talk).links[index].keeper.clone();
        let mut said = String::new();
        loop {
            {
                let mut talk = lock(&self.talk);
                while talk.forgetting && talk.over != Over::Gone {
                    talk = self.wait(&self.news, talk, PAUSE);
                }
            }
            let ended = match self.connection(index, &keeper) {
                Ok(()) => return,
                Err(error) => format!("{error:#}"),
            };
            {
                let mut talk = lock(&self.talk);
                talk.links[index].stage = Stage::Down;
                talk.links[index].stream = None;
                if talk.over == Over::Gone || talk.links[index].left {
                    return;
                }
            }
            self.moved.notify_all();
            // Said once, not ten times a second for as long as a server is down.
            if ended != said {
                tracing::warn!(keeper = %keeper.name, "a keeper is not kept up to date: {ended}");
                said = ended;
            }
            let again = Instant::now() + PAUSE;
            let mut talk = lock(&self.talk);
            while talk.over != Over::Gone {
                let left = again.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    break;
                }
                talk = self.wait(&self.news, talk, left);
            }
        }
    }

    /// As `connects`, for as long as it is not over. A server that is out of reach says neither yes nor no.
    fn reaches(&self, keeper: &Keeper) -> anyhow::Result<TcpStream> {
        let (tell, told) = channel();
        let there = keeper.clone();
        // Left behind if need be: it has nothing of the machine.
        std::thread::Builder::new().spawn(move || tell.send(Self::connects(&there)))?;
        loop {
            match told.recv_timeout(LETS_BE) {
                Ok(connected) => return connected,
                Err(RecvTimeoutError::Timeout) if lock(&self.talk).over != Over::Gone => {}
                Err(_) => anyhow::bail!("no connection, and none is needed any more"),
            }
        }
    }

    fn connects(keeper: &Keeper) -> anyhow::Result<TcpStream> {
        let at = keeper
            .at
            .to_socket_addrs()
            .ok()
            .and_then(|mut found| found.next())
            .with_context(|| format!("no such address: {}", keeper.at))?;
        let stream =
            TcpStream::connect_timeout(&at, Duration::from_millis(500)).context("no connection")?;
        stream.set_nodelay(true)?;
        // A server whose plug was pulled says nothing more: what it doesn't take within this ends the connection.
        gives_up_after(&stream, PATIENCE)?;
        stream.set_read_timeout(Some(PATIENCE))?;
        Ok(stream)
    }

    /// One connection, until it ends. `Ok` when nothing is left to say to the keeper.
    fn connection(&self, index: usize, keeper: &Keeper) -> anyhow::Result<()> {
        let mut stream = self.reaches(keeper)?;
        let open = {
            let mut talk = lock(&self.talk);
            if talk.over == Over::Gone || talk.links[index].left {
                return Ok(());
            }
            talk.links[index].stream = Some(stream.try_clone()?);
            talk.links[index].told = talk.keepers.date();
            wire::Open {
                keepers: talk.keepers.clone(),
                ..self.open.clone()
            }
        };
        self.key
            .call(&mut stream, &wire::says(Kind::Open, 0, &open))?;
        let (head, body) = hear(&mut stream).context("no answer")?;
        let newest = match head.kind {
            Kind::Opened => wire::said::<wire::Opened>(&body)?.newest,
            Kind::Refused => return Err(self.refused(&keeper.name, &body)),
            other => anyhow::bail!("it answered {other:?}"),
        };
        lock(&self.talk).links[index].wrote = open.keepers.date();
        stream.set_read_timeout(None)?;
        let copy = self.goes_on(index, newest);
        let mut heard = stream.try_clone()?;
        let lost = &AtomicBool::new(false);
        std::thread::scope(|scope| {
            let hearing = scope.spawn(move || {
                let ended = self.hear(index, &keeper.name, &mut heard);
                lost.store(true, Ordering::Release);
                let _ = heard.shutdown(Shutdown::Both);
                self.news.notify_all();
                ended
            });
            let sent = self.say(index, &mut stream, copy, lost);
            let _ = stream.shutdown(Shutdown::Both);
            let heard = hearing.join();
            match (sent, heard) {
                // What it said that makes no sense is why, not that the connection was shut for it.
                (Err(_), Ok(Err(heard))) if !heard.is::<std::io::Error>() => Err(heard),
                (sent, _) => sent,
            }
        })
    }

    /// Where the keeper goes on: with the save right after its newest, if that is at hand, or else with a full copy.
    fn goes_on(&self, index: usize, newest: Option<At>) -> Option<Copying> {
        let mut talk = lock(&self.talk);
        if let Some(newest) = newest
            && newest.term == self.open.term
            && !(self.from + 1..=talk.taken.save).contains(&newest.save)
        {
            // Rule 3: this term was for one vmm, and another one was started for it.
            superseded(
                &talk.links[index].keeper.name,
                &format!("a save {newest:?} that it never took is in its own term"),
            );
        }
        let next = newest.and_then(|newest| {
            if newest == talk.taken {
                return Some(newest.save + 1);
            }
            talk.recent
                .iter()
                .find(|frame| frame.after == newest)
                .map(|frame| frame.number)
        });
        if let (Some(next), Some(newest)) = (next, newest) {
            let link = &mut talk.links[index];
            link.next = next;
            link.stage = Stage::Whole;
            drop(talk);
            // The answers to what it was sent last may be lost: that it has it counts as `Have` does.
            self.has(index, newest.save);
            return None;
        }
        // What it has does not count until the copy is whole.
        let link = &mut talk.links[index];
        link.have = None;
        link.next = u64::MAX;
        link.stage = Stage::Copying;
        talk.copies += 1;
        self.moves_on(talk);
        Some(Copying::default())
    }

    /// Hears a keeper until its connection ends.
    fn hear(&self, index: usize, keeper: &str, stream: &mut TcpStream) -> anyhow::Result<()> {
        loop {
            let (head, body) = hear(stream)?;
            match head.kind {
                Kind::Have => self.has(index, head.number),
                Kind::Refused => return Err(self.refused(keeper, &body)),
                Kind::Set => {
                    let mut talk = lock(&self.talk);
                    let wrote = &mut talk.links[index].wrote;
                    *wrote = (*wrote).max((self.open.term, head.number));
                    self.moves_on(talk);
                }
                Kind::End => {
                    lock(&self.talk).links[index].ended = true;
                    self.moved.notify_all();
                    self.news.notify_all();
                }
                other => anyhow::bail!("it said {other:?}"),
            }
        }
    }

    /// Sends a keeper all it is to have, until nothing is left to say.
    fn say(
        &self,
        index: usize,
        stream: &mut TcpStream,
        mut copy: Option<Copying>,
        lost: &AtomicBool,
    ) -> anyhow::Result<()> {
        let mut told: Option<Instant> = None;
        enum Next {
            Save(u64, Arc<Vec<u8>>),
            Keepers(Set),
            Copy,
            Beat(u64),
            End(u64),
        }
        let mut slice = Box::new([0; SLICE * PAGE]);
        let mut spoke = Instant::now();
        loop {
            let next = {
                let mut talk = lock(&self.talk);
                loop {
                    if talk.over == Over::Gone || talk.links[index].left {
                        return Ok(());
                    }
                    anyhow::ensure!(!lost.load(Ordering::Acquire), "the connection ended");
                    let link = &talk.links[index];
                    let counts = talk.keepers.all().any(|keeper| *keeper == link.keeper);
                    if counts && link.told < talk.keepers.date() {
                        let keepers = talk.keepers.clone();
                        talk.links[index].told = keepers.date();
                        break Next::Keepers(keepers);
                    }
                    if link.next <= talk.taken.save {
                        let first = talk.recent.front().map_or(u64::MAX, |frame| frame.number);
                        let frame = link
                            .next
                            .checked_sub(first)
                            .and_then(|at| talk.recent.get(usize::try_from(at).ok()?))
                            .context("it is too far behind, and gets a full copy")?;
                        break Next::Save(frame.number, frame.bytes.clone());
                    }
                    // A full copy has what the machine's memory is now, and an attempt is nobody's to know: it waits.
                    if copy.as_ref().is_some_and(|copy| !copy.read) && talk.trying == Trying::Not {
                        // A long run of zeros is looked through and never sent: the keeper would take the machine for dead.
                        break match spoke.elapsed() < BEAT {
                            true => Next::Copy,
                            false => Next::Beat(talk.confirmed),
                        };
                    }
                    if link.ended {
                        return Ok(());
                    }
                    if let Over::Ended(save) = talk.over
                        && link.stage == Stage::Whole
                        && link.next > save
                        && told.is_none()
                    {
                        break Next::End(save);
                    }
                    // Told again on a new connection: this one may be dead.
                    anyhow::ensure!(
                        told.is_none_or(|told| told.elapsed() < PATIENCE),
                        "no answer to the end"
                    );
                    let left = BEAT.saturating_sub(spoke.elapsed());
                    if left.is_zero() {
                        break Next::Beat(talk.confirmed);
                    }
                    talk = self.wait(&self.news, talk, left);
                }
            };
            let mut speaks = true;
            match next {
                Next::Save(save, frame) => {
                    stream.write_all(&frame)?;
                    let mut talk = lock(&self.talk);
                    let link = &mut talk.links[index];
                    link.next = save + 1;
                    if matches!(link.stage, Stage::Closing(at) if save > at) {
                        link.stage = Stage::Whole;
                        copy = None;
                        drop(talk);
                        stream.write_all(&wire::frame(Kind::Whole, save, &[]))?;
                    }
                }
                Next::Keepers(keepers) => {
                    stream.write_all(&wire::says(Kind::Set, keepers.number, &keepers))?;
                }
                Next::Copy => {
                    if let Some(copy) = &mut copy {
                        speaks = self.copy(index, stream, copy, &mut slice)?;
                    }
                }
                Next::Beat(confirmed) => {
                    stream.write_all(&wire::frame(Kind::Beat, confirmed, &[]))?;
                }
                Next::End(save) => {
                    stream.write_all(&wire::frame(Kind::End, save, &[]))?;
                    told = Some(Instant::now());
                }
            }
            if speaks {
                spoke = Instant::now();
            }
        }
    }

    /// Sends the next slice of a full copy, and says whether there was anything to send. The first frame of a copy is always
    /// one of its own kinds, which tells the keeper that the saves after it belong to a copy.
    fn copy(
        &self,
        index: usize,
        stream: &mut TcpStream,
        copy: &mut Copying,
        slice: &mut [u8; SLICE * PAGE],
    ) -> anyhow::Result<bool> {
        let place = self.place();
        let mut speaks = false;
        if !copy
            .disks_of
            .as_ref()
            .is_some_and(|devices| Arc::ptr_eq(devices, &place.devices))
        {
            copy.disks_of = Some(place.devices.clone());
            (copy.device, copy.sector) = (0, 0);
        }
        let Some((count, newest)) = place.memory.slice(copy.page, slice) else {
            std::thread::sleep(SHORTLY);
            return Ok(false);
        };
        if copy.page == 0 {
            // From here on it gets every save: the newest one's changes are in what was just read.
            lock(&self.talk).links[index].next = newest + 1;
            let begins = Piece {
                disk: 0,
                first: 0,
                count: 1,
                data: None,
            };
            stream.write_all(&begins.frame(Kind::Pages))?;
            speaks = true;
        }
        if count > 0 {
            let mut left = &slice[..count * PAGE];
            let mut first = copy.page;
            copy.page += count as u64;
            // Pages of zeros aren't sent: a copy starts as zeros, and the changes since then bring them there as well.
            while !left.is_empty() {
                let zeros = run(left, true);
                let data = run(&left[zeros..], false);
                if data > 0 {
                    let piece = Piece {
                        disk: 0,
                        first: first + (zeros / PAGE) as u64,
                        count: (data / PAGE) as u32,
                        data: Some(&left[zeros..zeros + data]),
                    };
                    stream.write_all(&piece.frame(Kind::Pages))?;
                    speaks = true;
                }
                first += ((zeros + data) / PAGE) as u64;
                left = &left[zeros + data..];
            }
            return Ok(speaks);
        }
        while let Some(device) = place.devices.get(copy.device) {
            if let Part::Disk { number, .. } = device.part {
                let mut data = Vec::new();
                if let Some(first) = device
                    .kept
                    .written_from(copy.sector, &mut data)
                    .context("cannot read what a disk was told to write")?
                {
                    let count = data.len() / SECTOR;
                    copy.sector = first + count as u64;
                    let piece = Piece {
                        disk: number,
                        first,
                        count: u32::try_from(count)?,
                        data: Some(&data),
                    };
                    stream.write_all(&piece.frame(Kind::Blocks))?;
                    return Ok(true);
                }
            }
            copy.device += 1;
            copy.sector = 0;
        }
        // A page may have been read half written, and a disk with writes that no save has yet. A save taken after all that
        // was read has them.
        let Some(newest) = place.memory.newest() else {
            std::thread::sleep(SHORTLY);
            return Ok(speaks);
        };
        copy.read = true;
        lock(&self.talk).links[index].stage = Stage::Closing(newest);
        self.moved.notify_all();
        place.bell.ring();
        Ok(speaks)
    }
}

/// How far a full copy is.
#[derive(Default)]
struct Copying {
    page: u64,
    /// Whose disks the next two are about: a guest that reboots has new ones.
    disks_of: Option<Arc<Vec<Device>>>,
    device: usize,
    sector: u64,
    /// All of it was read and sent.
    read: bool,
}

/// How many bytes of whole pages from the start on are zeros, or aren't.
fn run(pages: &[u8], zeros: bool) -> usize {
    static ZEROS: [u8; PAGE] = [0; PAGE];
    pages
        .as_chunks::<PAGE>()
        .0
        .iter()
        .take_while(|page| (**page == ZEROS) == zeros)
        .count()
        * PAGE
}

fn hear(stream: &mut TcpStream) -> anyhow::Result<(Head, Vec<u8>)> {
    let mut head = [0; HEAD];
    stream.read_exact(&mut head)?;
    let head = Head::read(&head)?;
    // A keeper has little to say.
    anyhow::ensure!(head.length <= 1 << 20, "it said {} bytes", head.length);
    let mut body = vec![0; head.length as usize];
    stream.read_exact(&mut body)?;
    head.holds(&body)?;
    Ok((head, body))
}

fn gives_up_after(stream: &TcpStream, time: Duration) -> std::io::Result<()> {
    let millis = libc::c_uint::try_from(time.as_millis()).unwrap_or(libc::c_uint::MAX);
    // SAFETY: the option takes a c_uint, which outlives the call.
    let set = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_USER_TIMEOUT,
            (&raw const millis).cast(),
            size_of::<libc::c_uint>() as libc::socklen_t,
        )
    };
    match set {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

/// Rule 5: this vmm ends here and now. Nothing more is let go or written down,
/// and nothing that a normal end would still do is done.
fn superseded(keeper: &str, why: &str) -> ! {
    tracing::error!(%keeper, "this machine is no longer run here: {why}");
    // SAFETY: ends the process; nothing of it runs any more.
    unsafe { libc::_exit(SUPERSEDED) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vm::virtio::mem;
    use crate::vm::{Backing, memory};

    /// Those of a machine that goes on from its fifth save, with nobody at their other ends.
    fn links() -> Arc<Links> {
        let from = At { term: 1, save: 5 };
        let open = wire::Open {
            machine: "mch_try".into(),
            token: String::new(),
            term: 2,
            on: "a".into(),
            keepers: Set::default(),
            memory: Vec::new(),
            disks: Vec::new(),
        };
        let guest = memory::make(&Backing::Plain, 64 << 20, mem::BLOCK).expect("memory");
        let place = Place {
            memory: Arc::new(Memory::new(&guest.guest, from.save).expect("room")),
            devices: Arc::default(),
            bell: Bell::default(),
        };
        Links::new(open, Key::default(), from, place)
    }

    fn sends(links: &Links, save: u64, bytes: usize) {
        let frame = wire::frame(Kind::Save, save, &vec![0; bytes]);
        links.send(save, frame, bytes, Instant::now(), Duration::ZERO);
    }

    /// Each is more than is kept at hand otherwise.
    #[test]
    fn the_newest_saves_are_at_hand_however_large_they_are() {
        let links = links();
        let at_hand = || -> Vec<u64> {
            let talk = lock(&links.talk);
            let held: usize = talk.recent.iter().map(|it| it.bytes.len()).sum();
            assert_eq!(talk.held, held);
            talk.recent.iter().map(|it| it.number).collect()
        };
        (6..=9).for_each(|save| sends(&links, save, RECENT));
        assert_eq!(at_hand(), [7, 8, 9]);
        // Small ones make up for it, for as long as there is room.
        (10..=12).for_each(|save| sends(&links, save, 10));
        assert_eq!(at_hand(), [10, 11, 12]);
        (13..=20).for_each(|save| sends(&links, save, 10));
        assert_eq!(at_hand(), (10..=20).collect::<Vec<_>>());
    }

    /// Else it would change its memory for as long as nothing could be saved.
    #[test]
    fn a_machine_that_is_held_goes_on_once_another_save_may_follow() {
        let links = links();
        let waits = || {
            let began = Instant::now();
            links.lighter(began, began + Duration::from_millis(100), || false);
            began.elapsed() >= Duration::from_millis(100)
        };
        sends(&links, 6, 10);
        assert!(!waits());
        sends(&links, 7, 10);
        assert!(waits(), "two are on their way");
        lock(&links.talk).confirmed = 6;
        assert!(!waits());
        lock(&links.talk).trying = Trying::On;
        assert!(!waits(), "no save follows, but the machine is to run");
    }
}
