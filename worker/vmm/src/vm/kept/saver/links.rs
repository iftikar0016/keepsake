//! Speaks with the keepers: sends each its saves, or first a full copy, hears what each of them has, and lets go what two of
//! them have.

use std::collections::VecDeque;
use std::io::{Read, Write as _};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use anyhow::Context;
use virtax_keeper::proof::Key;
use virtax_keeper::wire::{self, At, HEAD, Head, Kind, PAGE, Piece, SECTOR};

use super::Vital;
use super::pages::{Memory, SLICE};
use crate::vm::bus::lock;
use crate::vm::kept::gate::Bell;
use crate::vm::kept::{Device, Part, SUPERSEDED};

/// The recent saves kept at hand, for a keeper that lost its connection for a moment or is slow.
const RECENT: usize = 64 << 20;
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
/// How long the third keeper is waited for once two know that the machine ended.
const THIRD: Duration = Duration::from_millis(300);
/// For an answer, and for what was sent to be taken.
const PATIENCE: Duration = Duration::from_secs(2);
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
    stage: Stage,
    /// The newest save the keeper said it has on its disk.
    have: Option<u64>,
    /// The next save to send.
    next: u64,
    /// The connection, to cut it when it is over.
    stream: Option<TcpStream>,
    /// It wrote down that the machine ended.
    ended: bool,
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

struct Talk {
    recent: VecDeque<Frame>,
    held: usize,
    taken: At,
    /// The second highest `have` of the three, at its highest.
    confirmed: u64,
    links: Vec<Link>,
    over: Over,
    /// The first save that is not open, of a machine that begins to be protected. None: every save up to now is open.
    closing: Option<u64>,
    /// The keepers are asked to forget the machine: until it is known whether they did, no save is taken and no connection
    /// opened.
    forgetting: bool,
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
    /// Rule 1: a save is confirmed once two of the three keepers have it.
    fn two_have(&self) -> u64 {
        let mut have: Vec<u64> = self
            .links
            .iter()
            .map(|link| link.have.unwrap_or(0))
            .collect();
        have.sort_unstable_by(|a, b| b.cmp(a));
        have.get(1).copied().unwrap_or(0)
    }

    fn behind(&self, link: &Link) -> usize {
        self.recent
            .iter()
            .rev()
            .take_while(|frame| frame.number >= link.next)
            .map(|frame| frame.bytes.len())
            .sum()
    }

    /// Whether another save may be taken now. At most two are unconfirmed, so that nothing piles up while keepers are slow
    /// or missing. A full copy needs one after its end, whatever is unconfirmed. And while one is under way saves go on, now
    /// and then, so that the one at its end isn't huge.
    fn room(&self, last: Instant) -> bool {
        let closes =
            |link: &Link| matches!(link.stage, Stage::Closing(at) if at >= self.taken.save);
        let copies = |link: &Link| matches!(link.stage, Stage::Copying | Stage::Closing(_));
        self.taken.save.saturating_sub(self.confirmed) < 2
            || self.links.iter().any(closes)
            || self.links.iter().any(copies)
                && last.elapsed() >= Duration::from_millis(50)
                && self
                    .links
                    .iter()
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
    /// What each connection begins with. Its `keepers` are the three.
    open: wire::Open,
    /// What this vmm and its keepers prove to each other to have.
    key: Key,
    place: Mutex<Arc<Place>>,
}

impl Links {
    pub fn new(open: wire::Open, key: Key, from: At, place: Place) -> Arc<Self> {
        let links = open
            .keepers
            .iter()
            .map(|_| Link {
                stage: Stage::Down,
                have: None,
                next: 0,
                stream: None,
                ended: false,
            })
            .collect();
        Arc::new(Self {
            talk: Mutex::new(Talk {
                recent: VecDeque::new(),
                held: 0,
                taken: from,
                confirmed: from.save,
                links,
                over: Over::Not,
                closing: None,
                forgetting: false,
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
            key,
            place: Mutex::new(Arc::new(place)),
        })
    }

    pub fn start(self: &Arc<Self>) -> std::io::Result<Vec<std::thread::JoinHandle<()>>> {
        (0..self.open.keepers.len())
            .map(|index| {
                let links = self.clone();
                std::thread::Builder::new()
                    .name(format!("virtax-keeper-{index}"))
                    .spawn(move || {
                        let _vital = Vital;
                        links.keep_up(index);
                    })
            })
            .collect()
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

    /// Waits until two keepers have so much that the machine may run, until `until`, or until `over` says to stop waiting.
    pub fn lighter(&self, until: Instant, over: impl Fn() -> bool) {
        let mut talk = lock(&self.talk);
        while !over() && self.too_much(&talk) && Instant::now() < until {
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

    /// Hands a save over to be sent. One larger than any frame may be isn't: whoever lacks it gets a full copy.
    pub fn send(&self, save: u64, frame: Vec<u8>, began: Instant, still: Duration) {
        let mut talk = lock(&self.talk);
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
            bytes: frame.len(),
        });
        keep(&mut talk.still, micros(still));
        if (frame.len() - HEAD) as u64 <= wire::MOST {
            talk.held += frame.len();
            talk.recent.push_back(Frame {
                number: save,
                after,
                bytes: Arc::new(frame),
            });
        } else {
            talk.recent.clear();
            talk.held = 0;
        }
        while talk.held > RECENT && talk.recent.len() > 1 {
            let gone = talk.recent.pop_front().map_or(0, |gone| gone.bytes.len());
            talk.held -= gone;
        }
        drop(talk);
        self.news.notify_all();
    }

    /// A save is about to be taken, of this number, and is handed over before what this returns is dropped. `None`: not now.
    pub fn begins(&self) -> Option<(u64, MutexGuard<'_, ()>)> {
        let taking = lock(&self.taking);
        let talk = lock(&self.talk);
        if talk.forgetting {
            return None;
        }
        let save = talk.taken.save + 1;
        self.begun.store(save, Ordering::Release);
        Some((save, taking))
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
    pub fn end(&self, save: u64, within: Duration) -> bool {
        lock(&self.talk).over = Over::Ended(save);
        self.wake();
        let until = Instant::now() + within;
        let mut talk = lock(&self.talk);
        let mut third = None;
        loop {
            let ended = talk.links.iter().filter(|link| link.ended).count();
            if ended >= 2 {
                third.get_or_insert_with(|| Instant::now() + THIRD);
            }
            let left = third
                .unwrap_or(until)
                .saturating_duration_since(Instant::now());
            if ended == talk.links.len() || left.is_zero() {
                return ended >= 2;
            }
            talk = self.wait(&self.moved, talk, left);
        }
    }

    /// Has the keepers forget the machine, and says whether two did. If not, they are kept up to date again.
    pub fn forget(self: &Arc<Self>, within: Duration) -> bool {
        // No save is taken after this one until it is known: a keeper with a newer one would not forget the machine.
        let at = {
            let _taking = lock(&self.taking);
            let mut talk = lock(&self.talk);
            talk.forgetting = true;
            talk.taken
        };
        let until = Instant::now() + within;
        let (tell, told) = std::sync::mpsc::channel();
        for index in 0..self.open.keepers.len() {
            let (links, tell) = (self.clone(), tell.clone());
            // Not waited for: whichever two are first will do.
            std::thread::spawn(move || {
                loop {
                    match links.ask_to_forget(index, at) {
                        Ok(()) => return tell.send(()),
                        Err(error) if Instant::now() + PAUSE >= until => {
                            tracing::warn!(keeper = %links.open.keepers[index].name, "a keeper does not forget the machine: {error:#}");
                            return Ok(());
                        }
                        Err(_) => std::thread::sleep(PAUSE),
                    }
                }
            });
        }
        drop(tell);
        let left = || until.saturating_duration_since(Instant::now());
        let two = (0..2).all(|_| told.recv_timeout(left()).is_ok());
        if two {
            self.cut();
        } else {
            lock(&self.talk).forgetting = false;
            self.wake();
        }
        two
    }

    fn ask_to_forget(&self, index: usize, at: At) -> anyhow::Result<()> {
        let mut stream = self.connects(index)?;
        let ask = wire::Ask::Forget {
            machine: self.open.machine.clone(),
            token: self.open.token.clone(),
            at,
        };
        self.key
            .call(&mut stream, &wire::says(Kind::Ask, 0, &ask))?;
        let (head, body) = hear(&mut stream).context("no answer")?;
        if head.kind == Kind::Refused {
            self.refused(index, &body);
        }
        anyhow::ensure!(head.kind == Kind::Answer, "it answered {:?}", head.kind);
        match wire::said(&body)? {
            wire::Answer::Dropped => Ok(()),
            other => anyhow::bail!("it answered {other:?}"),
        }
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
        crate::proto::KeptNow {
            term: self.open.term,
            taken: talk.taken.save,
            confirmed: self.protected(&talk),
            whole: self
                .open
                .keepers
                .iter()
                .zip(&talk.links)
                .filter(|(_, link)| link.have.is_some_and(|have| have >= talk.confirmed))
                .map(|(keeper, _)| keeper.name.clone())
                .collect(),
            still_p50_us,
            still_p99_us,
            safe_p50_us,
            safe_p99_us,
            bytes: talk.bytes,
            follow: self
                .open
                .keepers
                .iter()
                .zip(&talk.links)
                .filter(|(_, link)| link.stage == Stage::Whole)
                .map(|(keeper, _)| keeper.name.clone())
                .collect(),
        }
    }

    /// How many full copies were begun, for all keepers together.
    pub fn copies(&self) -> u64 {
        lock(&self.talk).copies
    }

    /// Keeper `index` has every save up to `save` on its disk.
    fn has(&self, index: usize, save: u64) {
        let mut talk = lock(&self.talk);
        talk.links[index].have = Some(save);
        let confirmed = talk.two_have();
        if confirmed <= talk.confirmed {
            return;
        }
        // Until then its saves wait for a full copy.
        let protected = self.protected(&talk) != 0;
        talk.confirmed = confirmed;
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

    /// Keeps one keeper up to date for as long as the machine lives.
    fn keep_up(&self, index: usize) {
        let keeper = &self.open.keepers[index];
        let mut said = String::new();
        loop {
            {
                let mut talk = lock(&self.talk);
                while talk.forgetting && talk.over != Over::Gone {
                    talk = self.wait(&self.news, talk, PAUSE);
                }
            }
            let ended = match self.connection(index) {
                Ok(()) => return,
                Err(error) => format!("{error:#}"),
            };
            {
                let mut talk = lock(&self.talk);
                talk.links[index].stage = Stage::Down;
                talk.links[index].stream = None;
                if talk.over == Over::Gone {
                    return;
                }
            }
            self.moved.notify_all();
            // Said once, not ten times a second for as long as a server is down.
            if ended != said {
                tracing::warn!(keeper = %keeper.name, "a keeper is not kept up to date: {ended}");
                said = ended;
            }
            std::thread::sleep(PAUSE);
        }
    }

    fn connects(&self, index: usize) -> anyhow::Result<TcpStream> {
        let keeper = &self.open.keepers[index];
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
    fn connection(&self, index: usize) -> anyhow::Result<()> {
        let mut stream = self.connects(index)?;
        {
            let mut talk = lock(&self.talk);
            if talk.over == Over::Gone {
                return Ok(());
            }
            talk.links[index].stream = Some(stream.try_clone()?);
        }
        self.key
            .call(&mut stream, &wire::says(Kind::Open, 0, &self.open))?;
        let (head, body) = hear(&mut stream).context("no answer")?;
        let newest = match head.kind {
            Kind::Opened => wire::said::<wire::Opened>(&body)?.newest,
            Kind::Refused => self.refused(index, &body),
            other => anyhow::bail!("it answered {other:?}"),
        };
        stream.set_read_timeout(None)?;
        let copy = self.goes_on(index, newest);
        let mut heard = stream.try_clone()?;
        let lost = &AtomicBool::new(false);
        std::thread::scope(|scope| {
            let hearing = scope.spawn(move || {
                let ended = self.hear(index, &mut heard);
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

    /// Rule 5: another vmm runs the machine now, or will.
    fn refused(&self, index: usize, body: &[u8]) -> ! {
        let why = wire::said::<wire::Refused>(body).map_or_else(
            |error| error.to_string(),
            |it| format!("term {} is {}'s: {}", it.term, it.to, it.why),
        );
        superseded(&self.open.keepers[index].name, &why)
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
                &self.open.keepers[index].name,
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
        Some(Copying::default())
    }

    /// Hears a keeper until its connection ends.
    fn hear(&self, index: usize, stream: &mut TcpStream) -> anyhow::Result<()> {
        loop {
            let (head, body) = hear(stream)?;
            match head.kind {
                Kind::Have => self.has(index, head.number),
                Kind::Refused => self.refused(index, &body),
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
                    if talk.over == Over::Gone {
                        return Ok(());
                    }
                    anyhow::ensure!(!lost.load(Ordering::Acquire), "the connection ended");
                    let link = &talk.links[index];
                    if link.next <= talk.taken.save {
                        let first = talk.recent.front().map_or(u64::MAX, |frame| frame.number);
                        let frame = link
                            .next
                            .checked_sub(first)
                            .and_then(|at| talk.recent.get(usize::try_from(at).ok()?))
                            .context("it is too far behind, and gets a full copy")?;
                        break Next::Save(frame.number, frame.bytes.clone());
                    }
                    if copy.as_ref().is_some_and(|copy| !copy.read) {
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
