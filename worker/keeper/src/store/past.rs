//! The past of a machine: every save of the last while, so that the machine can be had as it was at any of them.
//!
//! A part of the journal that is laid is not written over, but kept: it is the past already. Another file takes its place. The
//! oldest saves are laid into a copy of the machine's files that lags behind (`base`), and the file they were in is the next one
//! to take a place in the journal. So the machine as of a save of the past is `base` with every save up to that one laid on it.
//!
//! None of it is needed by the machine that runs. Whatever goes wrong here, all of the past is dropped and begins anew, and
//! nobody who writes the journal ever waits for it. For the same reason none of it is flushed: a keeper that starts removes it.

use std::collections::VecDeque;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};

use super::files::{Files, Shape, Shown};
use super::journal::{Frame, LARGE, Written, blank, name_of};
use crate::disk::{Blocks, File, Place};
use crate::wire::At;

/// So much of the journal is read in one go.
const READ: u64 = 4 << 20;
/// The most that is in memory of what was read and is not laid yet.
const WAITING: u64 = 128 << 20;
/// How long the past is left alone after it was dropped: twice as long after each time, up to the second.
const AGAIN: [Duration; 2] = match cfg!(test) {
    true => [Duration::ZERO; 2],
    false => [Duration::from_secs(2), Duration::from_secs(300)],
};
/// One that lasted this long begins anew as soon as the first.
const LASTED: Duration = Duration::from_secs(60);
/// How soon it is looked again whether nobody makes a moment of it any more.
const BUSY: Duration = Duration::from_millis(5);
/// While a half of the journal is written, the work that has to be done for each of them is spread over this share of the time:
/// done at once, it would make those wait who wait for a save. How long a half takes is known from the last one, within bounds.
const SPREAD: f64 = 0.6;
const HALF_TAKES: [Duration; 2] = match cfg!(test) {
    true => [Duration::ZERO; 2],
    false => [Duration::from_millis(100), Duration::from_secs(10)],
};
/// So many bytes a second a machine is supposed to be saved with, until it is known.
const SUPPOSED: f64 = (64 << 20) as f64;
/// The first copy of the machine takes no more of the disk than this, in bytes a second, or than half of what the machine is
/// saved with: the disk is the machine's first of all. Unless so much is saved meanwhile that it would never be through.
const COPYING: u64 = 24 << 20;
/// So many files wait to take the place of a part that is kept. One more than is needed: while it takes its time to make the
/// next, the journal goes on.
const SPARES: usize = 2;
/// With less than this left on its disk the past makes way, where a keeper takes in no more saves with less than `room`.
#[must_use]
pub fn least_room(room: u64) -> u64 {
    room.saturating_mul(2)
}

/// Returns once nobody waits for the machine's files, who need the disk more, or once what it is given says that it is over.
pub type GivesWay = Box<dyn Fn(&dyn Fn() -> bool) + Send + Sync>;

/// Where a save is, and what is asked of it.
#[derive(Debug, Clone, Copy)]
struct Entry {
    at: At,
    after: At,
    taken: u64,
    /// Nobody goes on from it: the machine's disks wrote to its volumes then too.
    open: bool,
    file: u64,
    offset: u64,
    length: u64,
}

/// A part of the journal that is kept.
struct Part {
    number: u64,
    size: u64,
    file: Arc<dyn File>,
    /// The last save that is in it.
    last: At,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// There is none. The first save after this time that is not open begins one.
    None(Option<Instant>),
    /// That save came.
    Wanted,
    /// `base` is being copied while saves are noted.
    Begins,
    /// Since then.
    Kept(Instant),
}

struct Noted {
    stage: Stage,
    /// Counts how often the past was dropped: who reads it finds out that it is another one now.
    turn: u64,
    /// The saves after `base`, each after the one before it.
    saves: VecDeque<Entry>,
    /// The save after which the first of `saves` came, or the last of them.
    newest: Option<At>,
    /// The newest save known to be with two keepers.
    confirmed: u64,
    parts: Vec<Part>,
    /// Those that the word on the disk still names as the journal's.
    leaving: Vec<Part>,
    /// The parts the journal writes now, and that hold saves of the past.
    current: Vec<(u64, Arc<dyn File>)>,
    /// What takes the place of the next parts that are kept.
    spares: Vec<(u64, Arc<dyn File>)>,
    /// The size of a half of the journal, once it is known.
    half: u64,
    next: u64,
    /// Files that nobody needs any more.
    gone: Vec<u64>,
    /// `base` as of its save, and when that was taken. None of an earlier save can be had.
    base: Option<(At, u64)>,
    pause: Duration,
    /// When the last half was kept, and how long it was since the one before.
    kept_at: Option<Instant>,
    takes: Duration,
    /// Who waits for a moment of it or makes it, as they came, and the save each of them is to have.
    asked: VecDeque<(u64, At)>,
    stopped: bool,
    /// Why there is none, if it was dropped.
    why: String,
}

/// A file that stands in the place of a part of the journal that is kept: none for the one that saves larger than a half are in,
/// which is made when it is needed.
pub struct Instead {
    pub number: u64,
    pub file: Option<Arc<dyn File>>,
    /// The number of the file it stands for.
    of: u64,
}

/// The machine as it was at one save, in a directory as that of a claim. It goes with this.
pub struct Moment {
    pub at: At,
    /// When it was taken, in nanoseconds since 1970 by its server's clock.
    pub taken: u64,
    pub dir: PathBuf,
    place: Arc<dyn Place>,
}

impl Drop for Moment {
    fn drop(&mut self) {
        let _ = self.place.clear();
    }
}

/// Whoever asked for a moment has it, or is told why not, once this goes.
struct Asks<'a> {
    past: &'a Past,
    number: u64,
}

impl Drop for Asks<'_> {
    fn drop(&mut self) {
        let asked = &mut lock(&self.past.noted).asked;
        asked.retain(|(number, _)| *number != self.number);
        self.past.news.notify_all();
    }
}

pub struct Past {
    name: String,
    place: Arc<dyn Place>,
    /// The most that is kept, in bytes. Less than the journal itself has: no past.
    most: u64,
    /// See [`least_room`].
    room: u64,
    noted: Mutex<Noted>,
    news: Condvar,
    /// The copy that lags behind. Whoever has it keeps it from moving on, and the parts of the journal that are kept too.
    base: Mutex<Option<Files>>,
    /// What the machine is made of.
    shape: Mutex<Shape>,
    gives_way: GivesWay,
    /// A rule broken on purpose: some saves are not laid.
    #[cfg(test)]
    pub leaves_out: std::sync::atomic::AtomicBool,
}

/// Each moment has a directory of its own, whatever became of the past it is of.
static MADE: AtomicU64 = AtomicU64::new(0);

fn lock<T>(what: &Mutex<T>) -> MutexGuard<'_, T> {
    what.lock().unwrap_or_else(PoisonError::into_inner)
}

fn time(nanos: u64) -> String {
    format!("{}.{:03}", nanos / 1_000_000_000, nanos / 1_000_000 % 1000)
}

impl Noted {
    fn kept(&self) -> u64 {
        let parts = self.parts.iter().chain(&self.leaving);
        parts.map(|part| part.size).sum()
    }

    fn has_work(&self, most: u64) -> bool {
        !self.gone.is_empty()
            || match self.stage {
                Stage::None(_) => false,
                Stage::Wanted => true,
                Stage::Begins | Stage::Kept(_) => self.spares.len() < SPARES || self.kept() > most,
            }
    }

    /// Whether the oldest half may be laid: nobody is to have a save of before its end. Unless so much is kept already that
    /// all of it would soon be dropped otherwise.
    fn may_move_on(&self, most: u64) -> bool {
        let oldest = self.parts.iter().find(|part| part.size == self.half);
        let end = oldest.map_or_else(At::default, |part| part.last);
        self.asked.iter().all(|(_, at)| *at >= end)
            || self.kept().saturating_add(2 * self.half) > most.saturating_mul(2)
    }

    /// Whether it is this one's turn to make its moment. They come one after the other, and in between the past moves on, if
    /// more is kept than should be: it cannot while a moment is made of it.
    fn is_next(&self, number: u64, most: u64) -> bool {
        let is_first = self
            .asked
            .front()
            .is_some_and(|(first, _)| *first == number);
        is_first && !(self.kept() > most && self.may_move_on(most))
    }
}

impl Past {
    /// None is kept yet, and whatever an earlier run of this keeper kept is removed. `journal`: the numbers of its files.
    pub fn new(
        name: &str,
        place: &Arc<dyn Place>,
        journal: [u64; 3],
        (most, room): (u64, u64),
        gives_way: GivesWay,
    ) -> Self {
        let cleared = place.within("past").and_then(|own| own.clear());
        let most = match cleared {
            Ok(()) => most,
            Err(error) => {
                crate::say!("{name}: no past is kept of it: {error}");
                0
            }
        };
        Self {
            name: name.to_owned(),
            place: place.clone(),
            most,
            room,
            noted: Mutex::new(Noted {
                stage: Stage::None(None),
                turn: 0,
                saves: VecDeque::new(),
                newest: None,
                confirmed: 0,
                parts: Vec::new(),
                leaving: Vec::new(),
                current: Vec::new(),
                spares: Vec::new(),
                half: 0,
                next: journal.into_iter().max().unwrap_or(0) + 1,
                gone: Vec::new(),
                base: None,
                pause: AGAIN[0],
                kept_at: None,
                takes: Duration::ZERO,
                asked: VecDeque::new(),
                stopped: false,
                why: "nothing of it was kept yet".into(),
            }),
            news: Condvar::new(),
            base: Mutex::new(None),
            shape: Mutex::default(),
            gives_way,
            #[cfg(test)]
            leaves_out: false.into(),
        }
    }

    // What the machine that runs says. Nothing here waits for a disk, or for anybody who does.

    /// A save is in the journal, whose halves have this size.
    pub fn note(&self, frame: &Frame, written: &Written, half: u64) {
        let Written {
            file,
            number,
            offset,
            ..
        } = written;
        let Ok(save) = frame.save() else { return };
        let mut noted = lock(&self.noted);
        noted.confirmed = noted.confirmed.max(save.head.confirmed);
        noted.half = half;
        match noted.stage {
            _ if self.most < 2 * half => return,
            Stage::None(from) => {
                if !save.head.open && from.is_none_or(|from| Instant::now() >= from) {
                    noted.stage = Stage::Wanted;
                    self.news.notify_all();
                }
                return;
            }
            Stage::Wanted => return,
            Stage::Begins | Stage::Kept(_) => {}
        }
        if noted.newest.is_some_and(|newest| newest != frame.after) {
            self.drop_all(&mut noted, "a full copy took the place of what was kept");
            return;
        }
        noted.newest = Some(frame.at);
        noted.saves.push_back(Entry {
            at: frame.at,
            after: frame.after,
            taken: save.head.taken,
            open: save.head.open,
            file: *number,
            offset: *offset,
            length: frame.on_disk(),
        });
        if noted.current.iter().all(|(known, _)| known != number) {
            noted.current.push((*number, file.clone()));
        }
    }

    /// The monitor says that this save is with two keepers.
    pub fn confirmed(&self, save: u64) {
        let mut noted = lock(&self.noted);
        noted.confirmed = noted.confirmed.max(save);
    }

    /// Everything in this part of the journal is laid for good. Keeps it, if there is something to take its place: that is
    /// answered, and the part is not to be written again. Otherwise it will be, and the past that needs it is dropped.
    #[must_use]
    pub fn keeps(&self, part: usize, number: u64) -> Option<Instead> {
        // One for large saves is not taken from what there is, but made: keeping it takes more of the disk.
        let is_too_much =
            part == LARGE && !self.has_room_for(0, &lock(&self.shape)).unwrap_or(false);
        let mut noted = lock(&self.noted);
        let at = noted.current.iter().position(|(of, _)| *of == number)?;
        if is_too_much {
            self.drop_all(&mut noted, "the disk has little room left");
            return None;
        }
        let mut instead = if part == LARGE {
            noted.next += 1;
            let number = noted.next - 1;
            Instead {
                number,
                file: None,
                of: 0,
            }
        } else if let Some((number, file)) = noted.spares.pop() {
            if let Some(before) = noted.kept_at.replace(Instant::now()) {
                noted.takes = before.elapsed();
            }
            Instead {
                number,
                file: Some(file),
                of: 0,
            }
        } else {
            self.drop_all(&mut noted, "the disk does not keep up with it");
            return None;
        };
        let (number, file) = noted.current.swap_remove(at);
        let size = file.size().unwrap_or(noted.half);
        let last = noted.saves.iter().rfind(|save| save.file == number);
        let last = last.map_or_else(At::default, |save| save.at);
        noted.leaving.push(Part {
            number,
            size,
            file,
            last,
        });
        instead.of = number;
        self.news.notify_all();
        Some(instead)
    }

    /// The word is on the disk that names `instead` as the journal's: the part it stands for is the past's alone. Not before,
    /// since a past that is dropped takes its files with it.
    pub fn has(&self, instead: &Instead) {
        let mut noted = lock(&self.noted);
        let at = noted
            .leaving
            .iter()
            .position(|part| part.number == instead.of);
        let Some(at) = at else { return };
        let part = noted.leaving.remove(at);
        if noted.saves.iter().any(|save| save.file == part.number) {
            noted.parts.push(part);
        } else {
            // It was dropped meanwhile.
            noted.gone.push(part.number);
        }
        self.news.notify_all();
    }

    /// The disk has little room left, or none.
    pub fn makes_way(&self) {
        let mut noted = lock(&self.noted);
        let has_files = !noted.spares.is_empty() || !noted.parts.is_empty();
        if has_files || matches!(noted.stage, Stage::Begins | Stage::Kept(_)) {
            self.drop_all(&mut noted, "the disk has little room left");
        }
    }

    /// The saves that come follow no save that is known here.
    pub fn breaks(&self, why: &str) {
        let mut noted = lock(&self.noted);
        if matches!(noted.stage, Stage::Begins | Stage::Kept(_)) {
            self.drop_all(&mut noted, why);
            // For no fault of its own: at once.
            (noted.stage, noted.pause) = (Stage::None(None), AGAIN[0]);
        }
    }

    fn drop_all(&self, noted: &mut Noted, why: &str) {
        if let Stage::Kept(since) = noted.stage
            && since.elapsed() > LASTED
        {
            noted.pause = AGAIN[0];
        }
        if noted.why != why {
            crate::say!("{}: its past is dropped: {why}", self.name);
        }
        noted.stage = Stage::None(Some(Instant::now() + noted.pause));
        noted.pause = (noted.pause * 2).min(AGAIN[1]);
        noted.turn += 1;
        noted.saves.clear();
        noted.newest = None;
        noted.base = None;
        // What the journal has now stays its own.
        noted.current.clear();
        let parts = std::mem::take(&mut noted.parts).into_iter();
        let spares = std::mem::take(&mut noted.spares).into_iter();
        let gone = parts.map(|part| part.number).chain(spares.map(|it| it.0));
        noted.gone.extend(gone);
        why.clone_into(&mut noted.why);
        self.news.notify_all();
    }

    /// Nothing more is kept. Whoever still reads the past, or works on it, finds out soon.
    pub fn stop(&self) {
        let mut noted = lock(&self.noted);
        if matches!(noted.stage, Stage::Begins | Stage::Kept(_)) {
            self.drop_all(&mut noted, "the machine is given up here");
        }
        noted.stopped = true;
        self.news.notify_all();
    }

    /// Returns once nothing here touches a file any more, but for the thread in [`Self::work`].
    pub fn ends(&self) {
        self.stop();
        lock(&self.base).take();
    }

    /// From when on the machine can be had, in nanoseconds since 1970, and how much is kept.
    #[must_use]
    pub fn since(&self) -> Option<(u64, u64)> {
        let noted = lock(&self.noted);
        let (_, taken) = noted
            .base
            .filter(|_| matches!(noted.stage, Stage::Kept(_)))?;
        Some((taken, noted.kept()))
    }

    // What goes on in the background, on a thread of its own.

    /// Keeps the past until it is stopped. `shown` has the machine's files, as the thread that lays saves into them has them at
    /// that moment.
    pub fn work(&self, shown: &dyn Fn() -> Result<Shown>) {
        loop {
            {
                let mut noted = lock(&self.noted);
                while !noted.stopped && !noted.has_work(self.most) {
                    let waited = self.news.wait(noted);
                    noted = waited.unwrap_or_else(PoisonError::into_inner);
                }
                if noted.stopped {
                    return;
                }
            }
            self.step(shown);
        }
    }

    /// Does the next thing there is to do, if any.
    pub fn step(&self, shown: &dyn Fn() -> Result<Shown>) {
        let (turn, stage) = {
            let noted = lock(&self.noted);
            (noted.turn, noted.stage)
        };
        let done = self.tidy().and_then(|()| match stage {
            Stage::None(_) => Ok(()),
            Stage::Wanted => self.begin(turn, shown),
            Stage::Begins | Stage::Kept(_) => self.makes_room(turn),
        });
        if let Err(error) = done {
            let mut noted = lock(&self.noted);
            if noted.turn == turn && !noted.stopped {
                self.drop_all(&mut noted, &format!("{error:#}"));
            }
        }
    }

    /// How long the work for one half may take.
    fn within(&self) -> Duration {
        let noted = lock(&self.noted);
        let takes = match noted.kept_at {
            // It is not known yet.
            None => Duration::from_secs_f64(noted.half as f64 / SUPPOSED),
            Some(_) => noted.takes,
        };
        takes.clamp(HALF_TAKES[0], HALF_TAKES[1]).mul_f64(SPREAD)
    }

    /// Returns when `done` of `all` is what is to be done by now of work that began then and may take so long. At once if
    /// somebody waits for a moment of the past, or the journal has nothing left to go on with once its next part is full. An
    /// error if this past is over.
    fn paces(
        &self,
        turn: u64,
        (began, within): (Instant, Duration),
        done: u64,
        all: u64,
    ) -> Result<()> {
        if lock(&self.noted).asked.is_empty() {
            (self.gives_way)(&|| self.is_over(turn));
            let due = began + within.mul_f64(done as f64 / all.max(1) as f64);
            self.rests(turn, due, |noted| {
                noted.asked.is_empty() && !noted.spares.is_empty()
            });
        }
        ensure!(!self.is_over(turn), "it was dropped");
        Ok(())
    }

    /// Returns then, or as soon as `may` says no, or this past is over: whoever gives the machine up here waits for that, and the
    /// machine may stand still meanwhile.
    fn rests(&self, turn: u64, until: Instant, may: impl Fn(&Noted) -> bool) {
        let mut noted = lock(&self.noted);
        while !noted.stopped && noted.turn == turn && may(&noted) {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return;
            }
            let waited = self.news.wait_timeout(noted, left);
            noted = waited.unwrap_or_else(PoisonError::into_inner).0;
        }
    }

    /// Removes what nobody needs. The past that was dropped goes first of all: another one may need its room.
    fn tidy(&self) -> Result<()> {
        let gone = std::mem::take(&mut lock(&self.noted).gone);
        for number in gone {
            self.place.remove(&name_of(number))?;
        }
        if matches!(lock(&self.noted).stage, Stage::None(_) | Stage::Wanted) {
            lock(&self.base).take();
            // Not the moments handed out: they are in directories of their own.
            let own = self.place.within("past")?;
            own.empty_but("-")?;
        }
        Ok(())
    }

    fn is_over(&self, turn: u64) -> bool {
        let noted = lock(&self.noted);
        noted.stopped || noted.turn != turn
    }

    /// Another file of the size of a half, all its blocks written once.
    fn another(&self, turn: u64, within: Duration) -> Result<(u64, Arc<dyn File>)> {
        let (number, half) = {
            let mut noted = lock(&self.noted);
            noted.next += 1;
            (noted.next - 1, noted.half)
        };
        let began = Instant::now();
        let made = blank(&*self.place, &name_of(number), half, |done| {
            let paced = self.paces(turn, (began, within), done, half);
            paced.map_err(io::Error::other)
        });
        if made.is_err() {
            let _ = self.place.remove(&name_of(number));
        }
        Ok((number, made?))
    }

    fn has_room_for(&self, bytes: u64, shape: &Shape) -> io::Result<bool> {
        // Twice as much as when it makes way, and another full copy of the machine finds room too.
        let left = least_room(self.room).saturating_mul(2);
        let wanted = left.saturating_add(shape.size()).saturating_add(bytes);
        Ok(self.place.room()? >= wanted)
    }

    /// Copies the machine's files while saves go on being laid into them. A save lays content at places, and never a difference:
    /// what the copy has of later saves already is laid again. So once every save up to the last one that was laid before the
    /// copy was through is laid on it, it is that save exactly.
    fn begin(&self, turn: u64, shown: &dyn Fn() -> Result<Shown>) -> Result<()> {
        let first = shown()?;
        let half = lock(&self.noted).half;
        let size = first.size()?;
        ensure!(
            self.has_room_for(size + 2 * half, &first.shape)?,
            "the disk has too little room for it"
        );
        for _ in 0..SPARES {
            self.grows(turn, u64::MAX, &first.shape, self.within())?;
        }
        {
            let mut noted = lock(&self.noted);
            if noted.stopped || noted.turn != turn {
                return Ok(());
            }
            noted.stage = Stage::Begins;
        }
        // From here on saves are noted. All that are laid after this are among them, but for one that was written down before
        // it could be noted: that one is laid once this is answered.
        shown()?;
        let first = shown()?;
        let own = self.place.within("past")?;
        let copied = Mutex::new((Instant::now(), 0u64));
        let mut files = Files::copy_of(&*own, &first, &|file, at, length| {
            // To the disk at once, and with a rest: what waits to be written there makes others wait.
            if length > 0 {
                file.ahead(at, length)?;
            }
            let mut copied = lock(&copied);
            copied.1 += length;
            // The journal goes on meanwhile, and needs its next files more than this needs to be through.
            self.grows(turn, 2 * self.most, &first.shape, self.within() / 2)
                .map_err(io::Error::other)?;
            let (kept, rests, saved) = {
                let noted = lock(&self.noted);
                let takes = noted.takes.max(HALF_TAKES[0]).as_secs_f64();
                let saved = match noted.takes {
                    Duration::ZERO => 0.0,
                    _ => noted.half as f64 / takes,
                };
                (noted.kept(), noted.spares.len() >= SPARES, saved)
            };
            // As much of it is to be there as there is of what may be kept meanwhile.
            if rests && copied.1 as f64 / size as f64 > kept as f64 / self.most as f64 {
                let due = copied.1 as f64 / (saved / 2.0).max(COPYING as f64);
                let due = copied.0 + Duration::from_secs_f64(due);
                self.rests(turn, due, |noted| noted.spares.len() >= SPARES);
            }
            if self.is_over(turn) {
                return Err(io::Error::other("it was dropped"));
            }
            Ok(())
        })?;
        let last = shown()?;
        ensure!(first.turn == last.turn, "a full copy took its place");
        let saves: Vec<Entry> = {
            let mut noted = lock(&self.noted);
            ensure!(noted.turn == turn, "it is dropped");
            let known = noted.saves.iter().take_while(|save| save.at <= first.at);
            let known = known.count();
            noted.saves.drain(..known);
            let saves = noted.saves.iter().take_while(|save| save.at <= last.at);
            saves.copied().collect()
        };
        ensure!(
            saves.first().map_or(first.at, |save| save.after) == first.at
                && saves.last().map_or(first.at, |save| save.at) == last.at,
            "a save was missed as it began"
        );
        // The journal goes on meanwhile here too.
        let mut rest = &saves[..];
        while !rest.is_empty() {
            let mut size = 0;
            let some = rest.iter().take_while(|save| {
                size += save.length;
                size <= half / 4
            });
            let (some, later) = rest.split_at(some.count().max(1));
            self.lay(turn, &mut files, some, last.at, false)?;
            self.grows(turn, 2 * self.most, &first.shape, self.within() / 2)?;
            rest = later;
        }
        let base = (files.at, files.taken);
        lock(&self.shape).clone_from(&files.shape);
        *lock(&self.base) = Some(files);
        let mut noted = lock(&self.noted);
        ensure!(noted.turn == turn, "it is dropped");
        noted.saves.drain(..saves.len());
        // The next one follows it, if none was noted yet.
        noted.newest = Some(noted.saves.back().map_or(last.at, |save| save.at));
        noted.base = Some(base);
        noted.stage = Stage::Kept(Instant::now());
        drop(noted);
        crate::say!("{}: its past is kept from save {:?} on", self.name, last.at);
        Ok(())
    }

    /// Makes a new file to take the place of the next part that is kept, where there is none, and no more than `most` is kept
    /// with it.
    fn grows(&self, turn: u64, most: u64, shape: &Shape, within: Duration) -> Result<()> {
        let half = {
            let noted = lock(&self.noted);
            if noted.spares.len() >= SPARES || noted.kept().saturating_add(noted.half) > most {
                return Ok(());
            }
            noted.half
        };
        if !self.has_room_for(half, shape)? {
            return Ok(());
        }
        let spare = self.another(turn, within)?;
        let mut noted = lock(&self.noted);
        if noted.stopped || noted.turn != turn {
            noted.gone.push(spare.0);
        } else {
            noted.spares.push(spare);
        }
        Ok(())
    }

    /// Makes the file that takes the place of the next part that is kept: a new one, or the oldest part, once its saves are laid.
    fn makes_room(&self, turn: u64) -> Result<()> {
        let shape = self.shape.lock().map(|shape| shape.clone());
        let shape = shape.unwrap_or_else(|held| held.into_inner().clone());
        // With nothing left for the journal to go on with, the oldest saves could not be laid in time. Until they are, the past
        // may take more than it should: rather that than all of it dropped because the disk was slow for a moment.
        let has_none = lock(&self.noted).spares.is_empty();
        let most = match has_none {
            true => 2 * self.most,
            false => self.most,
        };
        self.grows(turn, most, &shape, self.within())?;
        let may_move_on = {
            let noted = lock(&self.noted);
            if !noted.has_work(self.most) {
                return Ok(());
            }
            noted.may_move_on(self.most)
        };
        // While somebody makes a moment of it the past stays as it is. It may take more room then than it should for long.
        let base = may_move_on.then(|| self.base.try_lock().ok()).flatten();
        let Some(mut base) = base else {
            self.grows(turn, 2 * self.most, &shape, self.within())?;
            std::thread::sleep(BUSY);
            return Ok(());
        };
        let files = base.as_mut().context("it is dropped")?;
        let spare = self.lay_oldest(turn, files)?;
        let mut noted = lock(&self.noted);
        if noted.turn == turn && noted.spares.len() < SPARES {
            noted.spares.push(spare);
        } else {
            noted.gone.push(spare.0);
        }
        // Whoever waits for a moment may be next.
        self.news.notify_all();
        Ok(())
    }

    /// Lays the saves of the oldest half that is kept, and those before and between them.
    fn lay_oldest(&self, turn: u64, files: &mut Files) -> Result<(u64, Arc<dyn File>)> {
        let (saves, number) = {
            let noted = lock(&self.noted);
            let oldest = noted.parts.iter().find(|part| part.size == noted.half);
            let number = oldest.context("there is too little room for it")?.number;
            let last = noted.saves.iter().rposition(|save| save.file == number);
            let saves = noted.saves.iter().take(last.map_or(0, |last| last + 1));
            (saves.copied().collect::<Vec<_>>(), number)
        };
        self.lay(turn, files, &saves, At::MOST, true)?;
        let mut noted = lock(&self.noted);
        ensure!(noted.turn == turn, "it is dropped");
        noted.saves.drain(..saves.len());
        noted.base = Some((files.at, files.taken));
        let oldest = noted.parts.iter().position(|part| part.number == number);
        let oldest = noted
            .parts
            .remove(oldest.context("its oldest part is gone")?);
        // The files of saves larger than a half that were laid with it.
        let (parts, saves) = (std::mem::take(&mut noted.parts), &noted.saves);
        let (stay, gone): (Vec<_>, Vec<_>) = parts
            .into_iter()
            .partition(|part| saves.iter().any(|save| save.file == part.number));
        noted.parts = stay;
        noted.gone.extend(gone.into_iter().map(|part| part.number));
        Ok((oldest.number, oldest.file))
    }

    /// Lays these saves, up to `last`. `paced`: with rests, as there is time. Then they are read bit by bit, but laid at once: most
    /// pages are in many of the saves, and the system would write them out again and again meanwhile.
    fn lay(
        &self,
        turn: u64,
        files: &mut Files,
        saves: &[Entry],
        last: At,
        paced: bool,
    ) -> Result<()> {
        let all: u64 = saves.iter().map(|save| save.length).sum::<u64>().max(1);
        let (mut done, mut from) = (0, 0);
        let spread = (Instant::now(), self.within());
        let mut waiting: Vec<(&[Entry], Blocks)> = Vec::new();
        let mut size = 0;
        while from < saves.len() && saves[from].at <= last {
            // Those that lie one after the other in one file.
            let first = saves[from];
            let mut until = from + 1;
            let mut end = first.offset + first.length;
            while let Some(next) = saves.get(until)
                && (next.file, next.offset) == (first.file, end)
                && next.at <= last
                && end + next.length <= first.offset + READ
            {
                end += next.length;
                until += 1;
            }
            let file = {
                let noted = lock(&self.noted);
                ensure!(!noted.stopped && noted.turn == turn, "it was dropped");
                let mut parts = noted.parts.iter().chain(&noted.leaving);
                let kept = parts.find(|part| part.number == first.file);
                let current = noted.current.iter().find(|(of, _)| *of == first.file);
                let kept = kept.map(|part| &part.file);
                let file = kept.or(current.map(|(_, file)| file));
                file.cloned()
                    .ok_or_else(|| anyhow!("a part of it is not there"))?
            };
            let mut read = Blocks::new((end - first.offset) as usize);
            file.read_at(first.offset, &mut read)?;
            waiting.push((&saves[from..until], read));
            size += end - first.offset;
            done += end - first.offset;
            from = until;
            if paced {
                // Read is half of the work.
                self.paces(turn, spread, done, 2 * all)?;
            }
            let is_last = saves.get(from).is_none_or(|save| save.at > last);
            if !paced || is_last || size >= WAITING {
                for (saves, read) in waiting.drain(..) {
                    ensure!(!self.is_over(turn), "it was dropped");
                    self.lay_read(files, saves, &read)?;
                }
                size = 0;
            }
        }
        if paced {
            let regions = files.regions();
            let count = regions.len() as u64;
            for (at, region) in regions.into_iter().enumerate() {
                self.paces(turn, spread, count + at as u64, 2 * count)?;
                region.write_out()?;
            }
            ensure!(!self.is_over(turn), "it was dropped");
        }
        Ok(())
    }

    /// Lays saves that lie one after the other in what was read.
    fn lay_read(&self, files: &mut Files, saves: &[Entry], read: &[u8]) -> Result<()> {
        let first = saves.first().map_or(0, |save| save.offset);
        for save in saves {
            let start = (save.offset - first) as usize;
            let (at, said, _) = Frame::read(&read[start..][..save.length as usize])?;
            ensure!(
                at == save.at,
                "where save {:?} was there is {at:?}",
                save.at
            );
            #[cfg(test)]
            if self.leaves_out.load(Ordering::Relaxed) && at.save % 7 == 0 {
                files.say(at, &said);
                continue;
            }
            files.lay(at, &said)?;
        }
        Ok(())
    }

    // What is asked of it.

    /// The machine as of the newest save that is with two keepers, and was taken at `until` or before.
    pub fn moment(&self, until: Option<u64>) -> Result<Moment> {
        let number = MADE.fetch_add(1, Ordering::AcqRel);
        // Which save it is is settled before anything else: whoever asks for the newest one means now.
        let (turn, wanted) = {
            let mut noted = lock(&self.noted);
            let found = self.find(&noted, until)?;
            noted.asked.push_back((number, found.1.at));
            // Whoever rests works faster now.
            self.news.notify_all();
            found
        };
        let asks = Asks { past: self, number };
        let mut noted = lock(&self.noted);
        while noted.turn == turn && !noted.stopped && !noted.is_next(number, self.most) {
            let waited = self.news.wait(noted);
            noted = waited.unwrap_or_else(PoisonError::into_inner);
        }
        drop(noted);
        let made = self.make_of(turn, wanted, number);
        drop(asks);
        let (mut moment, files) = made?;
        moment.dir = files.hand_out(&*moment.place, "moment")?;
        Ok(moment)
    }

    /// The same at once, in files that nobody else has.
    #[cfg(test)]
    pub fn make(&self, until: Option<u64>) -> Result<(Moment, Files)> {
        let (turn, wanted) = self.find(&lock(&self.noted), until)?;
        self.make_of(turn, wanted, MADE.fetch_add(1, Ordering::AcqRel))
    }

    /// The save that is meant, and which past it is of.
    fn find(&self, noted: &Noted, until: Option<u64>) -> Result<(u64, Entry)> {
        ensure!(self.most > 0, "this keeper was started to keep no past");
        let Some((base, first)) = noted.base else {
            let why = match noted.stage {
                Stage::None(_) => noted.why.as_str(),
                _ => "it only begins to be kept",
            };
            bail!("the machine's past cannot be had now: {why}");
        };
        let fits = |at: At, taken: u64, open: bool| {
            !open && at.save <= noted.confirmed && until.is_none_or(|until| taken <= until)
        };
        let save = noted.saves.iter().rev();
        let mut save = save.filter(|save| fits(save.at, save.taken, save.open));
        if let Some(save) = save.next() {
            return Ok((noted.turn, *save));
        }
        ensure!(
            fits(base, first, false),
            "what is kept of the machine's past begins later, at {} seconds since 1970",
            time(first)
        );
        let base = Entry {
            at: base,
            after: base,
            taken: first,
            open: false,
            file: 0,
            offset: 0,
            length: 0,
        };
        Ok((noted.turn, base))
    }

    fn make_of(&self, asked: u64, wanted: Entry, number: u64) -> Result<(Moment, Files)> {
        let held = lock(&self.base);
        let (turn, saves) = {
            let noted = lock(&self.noted);
            let base = noted.base.map(|(at, _)| at);
            ensure!(
                noted.turn == asked && base.is_some_and(|base| base <= wanted.at),
                "what was asked of the machine's past was dropped meanwhile"
            );
            let saves = noted.saves.iter().take_while(|save| save.at <= wanted.at);
            (noted.turn, saves.copied().collect::<Vec<_>>())
        };
        let base = held.as_ref().context("the machine's past was dropped")?;
        let shown = base.shown();
        ensure!(
            self.has_room_for(shown.size()?, &shown.shape)?,
            "the disk of this keeper has too little room for it"
        );
        let place = self.place.within("past")?.within(&number.to_string())?;
        // From here on it is removed, whatever happens.
        let moment = Moment {
            at: wanted.at,
            taken: wanted.taken,
            dir: PathBuf::new(),
            place: place.clone(),
        };
        let mut files = Files::copy_of(&*place, &shown, &|_, _, _| match self.is_over(turn) {
            true => Err(io::Error::other("the machine's past was dropped")),
            false => Ok(()),
        })?;
        self.lay(turn, &mut files, &saves, wanted.at, false)?;
        // Nothing it was made of was written over meanwhile.
        ensure!(!self.is_over(turn), "the machine's past was dropped");
        ensure!(files.at == wanted.at, "it is save {:?}", files.at);
        Ok((moment, files))
    }
}
