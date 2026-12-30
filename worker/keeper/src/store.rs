//! What a keeper has of one machine on its disk, and how it is read back after a power cut.
//!
//! - `about-0`, `about-1`: the promise, which files count, and up to which save they are laid. Written in turn, so that a
//!   write that is cut off leaves the one before.
//! - `state-0`, `state-1`: the state and the last packets of the save the files are laid up to, in turn too.
//! - `journal-0`, `journal-1` and so on: the saves after it, in the three of them that `about` names, and the past.
//! - `past/`: what else the machine's past needs, and what is handed out of it. A keeper that starts removes it.
//! - `memory.N`, `disk-N.N`, `map-N.N`: the machine as of that save, and any part of the saves after it.
//!
//! Nothing here waits or starts a thread: what is to be done in the background is an [`Order`] for the [`Back`].

pub mod files;
pub mod journal;
pub mod past;

#[cfg(test)]
mod cuts;

use std::io;
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, PoisonError};

use serde::{Deserialize, Serialize};

use crate::disk::{Blocks, File, Place};
use crate::rules::Promise;
use crate::wire::{At, HEAD, Head, Kind, Save, Set, frame, said, says};
pub use files::{Files, Shape, Shown};
pub use journal::{Frame, Free, Journal, Written};
pub use past::{Moment, Past as Bygone};

/// Two files written in turn. Past the page cache, as the journal: what cannot be written is not found there afterwards as if it
/// was on the disk.
struct Slots {
    place: Arc<dyn Place>,
    names: [String; 2],
    files: [Option<Arc<dyn File>>; 2],
    /// The one that is written next. The other holds what counts.
    next: usize,
}

impl Slots {
    fn open(place: &Arc<dyn Place>, name: &str) -> io::Result<Self> {
        let names = [format!("{name}-0"), format!("{name}-1")];
        Ok(Self {
            files: [place.open(&names[0], true)?, place.open(&names[1], true)?],
            place: place.clone(),
            names,
            next: 0,
        })
    }

    /// The whole frame in one of them, if there is one.
    fn read(&self, slot: usize) -> io::Result<Option<(Head, Vec<u8>)>> {
        let Some(file) = &self.files[slot] else {
            return Ok(None);
        };
        let mut all = Blocks::new(file.size()? as usize);
        file.read_at(0, &mut all)?;
        let Some(Ok(head)) = all.first_chunk().map(Head::read) else {
            return Ok(None);
        };
        let body = all[HEAD..].get(..head.length as usize);
        let body = body.filter(|body| head.holds(body).is_ok());
        Ok(body.map(|body| (head, body.to_vec())))
    }

    fn is_empty(&self, slot: usize) -> io::Result<bool> {
        self.files[slot]
            .as_ref()
            .map_or(Ok(true), |file| Ok(file.size()? == 0))
    }

    /// Writes and flushes the next one. It counts from `turn` on.
    fn write(&mut self, frame: &[u8]) -> io::Result<()> {
        let file = match &self.files[self.next] {
            Some(file) => file.clone(),
            None => self.place.create(&self.names[self.next], 0, true)?,
        };
        self.files[self.next] = Some(file.clone());
        let mut blocks = Blocks::new(frame.len());
        blocks[..frame.len()].copy_from_slice(frame);
        file.write_through(0, &blocks)
    }

    fn turn(&mut self) {
        self.next = 1 - self.next;
    }
}

/// What is known of a machine besides its content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct About {
    pub machine: String,
    pub token: String,
    /// All of the machine's keepers; none until its first monitor said them.
    pub keepers: Set,
    pub term: u64,
    /// The server the term was promised to: the one the machine runs on.
    pub to: String,
    /// The machine ended by itself or was stopped: nobody takes it over.
    pub ended: bool,
    /// What the machine is made of, as its last monitor said.
    pub said: Shape,
    /// The same for the files that count.
    pub shape: Shape,
    /// Which files count: see [`Files::turn`].
    pub turn: u64,
    /// The save they are laid up to. None: there never was a whole copy.
    pub laid: Option<At>,
    /// The numbers of the journal's files that have the saves after it, or will: see [`Journal`].
    #[serde(default = "first")]
    pub journal: [u64; 3],
    /// The machine was forgotten, and there was no whole copy since: everything up to this save is in its volumes.
    #[serde(default)]
    pub forgotten: Option<At>,
    /// What this keeper had of the machine is lost, or may be: until there is a whole copy it says nothing of what it has.
    #[serde(default)]
    pub lost: bool,
    /// Other keepers have the machine, and what was kept of it here is gone. What was promised still holds.
    #[serde(default)]
    pub out: bool,
    /// Where the keepers listen that are still to be told so.
    #[serde(default)]
    pub left: Vec<String>,
    /// From when the machine was protected before.
    #[serde(default)]
    pub past: Vec<Past>,
}

fn first() -> [u64; 3] {
    journal::FIRST
}

/// A token that opens nothing any more: all that was kept under it is in the volumes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Past {
    pub token: String,
    pub left: Vec<String>,
}

/// How many of them are remembered.
const PASTS: usize = 16;

impl Past {
    /// Notes one more, and lets old ones go. Two keepers noted every token that was ever in use, so that nothing goes on
    /// under one that this keeper no longer knows. What is still needed is what a keeper that is away has to be told before it
    /// can join again: that the token it has is over. That is the oldest one it was not told of, since it got none after it.
    fn note(all: &mut Vec<Self>, one: Self) {
        all.push(one);
        while all.len() > PASTS {
            let told_before = |at: usize| {
                let left = &all[at].left;
                left.iter()
                    .all(|to| all[..at].iter().any(|before| before.left.contains(to)))
            };
            let Some(at) = (0..all.len()).find(|at| told_before(*at)) else {
                break;
            };
            all.remove(at);
        }
    }
}

impl About {
    /// The machine begins to be kept again, under another token.
    pub fn begin_again(&mut self, token: &str, keepers: &Set) {
        let token = std::mem::replace(&mut self.token, token.to_owned());
        let left = std::mem::take(&mut self.left);
        Past::note(&mut self.past, Past { token, left });
        self.keepers.clone_from(keepers);
        (self.lost, self.out) = (false, false);
        (self.term, self.to) = (0, String::new());
        self.ended = false;
        self.forgotten = None;
    }

    #[must_use]
    pub fn promise(&self) -> Promise {
        Promise {
            term: self.term,
            to: self.to.clone(),
        }
    }
}

/// [`About`], and the disk it is on.
pub struct Known(Mutex<(About, u64, Slots)>);

impl Known {
    fn new(about: About, slots: Slots) -> io::Result<Self> {
        let known = Self(Mutex::new((about, 0, slots)));
        known.change(|_| ())?;
        Ok(known)
    }

    fn read(mut slots: Slots) -> anyhow::Result<Option<Self>> {
        let mut found: Option<(u64, About, usize)> = None;
        for slot in 0..2 {
            if let Some((head, body)) = slots.read(slot)?
                && found
                    .as_ref()
                    .is_none_or(|(number, ..)| head.number > *number)
            {
                found = Some((head.number, said(&body)?, slot));
            }
        }
        let Some((number, about, slot)) = found else {
            // The very first one, cut off: nobody was ever told anything.
            anyhow::ensure!(
                slots.is_empty(0)? || slots.is_empty(1)?,
                "neither of its files about-0 and about-1 can be read, so what it promised is not known"
            );
            return Ok(None);
        };
        slots.next = 1 - slot;
        Ok(Some(Self(Mutex::new((about, number, slots)))))
    }

    #[must_use]
    pub fn now(&self) -> About {
        let held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.0.clone()
    }

    /// Changes it, on the disk before anybody can see it.
    pub fn change(&self, change: impl FnOnce(&mut About)) -> io::Result<()> {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (about, number, slots) = &mut *held;
        let mut new = about.clone();
        change(&mut new);
        slots.write(&says(Kind::Answer, *number + 1, &new))?;
        slots.turn();
        *number += 1;
        *about = new;
        Ok(())
    }
}

/// Work on the files, done one after the other in the background.
pub enum Order {
    /// Lays a save that is in the journal.
    Lay(Arc<Frame>),
    /// Makes sure that everything laid so far is there for good. Then this part of the journal is free.
    Settle(usize),
    /// A full copy is all there, and takes the place of the files so far. Answered once that is for good.
    Whole(Box<Files>, Sender<()>),
    /// Makes the directory of a claim of this name.
    HandOut(String, Sender<io::Result<PathBuf>>),
    /// Says where the memory is. Answered once every save ordered before is laid in it.
    Memory(Sender<io::Result<PathBuf>>),
    /// Shows the files as they are once every save ordered before is laid in them.
    Show(Sender<io::Result<Shown>>),
    /// Sends everything as a full copy. Nothing is laid meanwhile.
    Copy(TcpStream, Sender<io::Result<()>>),
}

/// What makes a save the one that the files are as of. More saves may be laid while it runs: they are in the journal, and are
/// laid again if it comes to that.
pub struct Settling {
    place: Arc<dyn Place>,
    known: Arc<Known>,
    states: Arc<Mutex<Slots>>,
    free: Arc<Free>,
    files: Vec<Arc<dyn File>>,
    at: At,
    turn: u64,
    shape: Shape,
    /// The state and the last packets.
    state: Vec<u8>,
    then: Then,
}

enum Then {
    Free(usize),
    Whole(Sender<()>),
}

impl Settling {
    /// The files first, then the state, then the word that both are as of this save. One after the other, in the order in
    /// which they were made.
    pub fn run(self) -> io::Result<()> {
        let known = self.known.now();
        let is_known = (known.laid, known.turn) == (Some(self.at), self.turn);
        let mut states = self.states.lock().unwrap_or_else(PoisonError::into_inner);
        if !is_known {
            self.files.iter().try_for_each(|file| file.sync())?;
            self.free.once_there_is_room(|| states.write(&self.state))?;
        }
        // Nothing in it is needed by the machine that runs any more: it becomes a part of its past, and the same word that says
        // so names the file that takes its place.
        let past = self.free.past();
        let instead = match (&self.then, &past) {
            (Then::Free(part), Some(past)) => past.keeps(*part, known.journal[*part]),
            _ => None,
        };
        if !is_known || instead.is_some() {
            self.free.once_there_is_room(|| {
                self.known.change(|about| {
                    if let (Then::Free(part), Some(instead)) = (&self.then, &instead) {
                        about.journal[*part] = instead.number;
                    }
                    about.laid = Some(self.at);
                    about.turn = self.turn;
                    about.shape.clone_from(&self.shape);
                    about.forgotten = None;
                    about.lost = false;
                    about.left.clear();
                })
            })?;
        }
        if !is_known {
            states.turn();
        }
        if let (Some(past), Some(instead)) = (past, &instead) {
            past.has(instead);
        }
        drop(states);
        match self.then {
            Then::Free(part) => self.free.free(part, instead),
            Then::Whole(done) => {
                tidy(&*self.place, &self.known)?;
                let _ = done.send(());
            }
        }
        Ok(())
    }
}

/// Removes the files of copies that no longer count, or never did.
fn tidy(place: &dyn Place, known: &Known) -> io::Result<()> {
    let turn = known.now().turn;
    for name in place.names()? {
        if Files::of_another(&name, turn) {
            place.remove(&name)?;
        }
    }
    Ok(())
}

pub struct Back {
    place: Arc<dyn Place>,
    known: Arc<Known>,
    states: Arc<Mutex<Slots>>,
    pub files: Option<Files>,
    pub free: Arc<Free>,
}

impl Back {
    /// Does one thing, and says what is to be run for it, after all that was said before. After an error the machine is not
    /// to be touched again before it was read back from the disk.
    pub fn follow(&mut self, order: Order) -> anyhow::Result<Option<Settling>> {
        match order {
            Order::Lay(frame) => {
                let files = self.files.as_mut();
                let files = files.ok_or_else(|| anyhow::anyhow!("a save came before a copy"))?;
                let save = frame.save()?;
                self.free
                    .once_there_is_room(|| files.lay(frame.at, &save))?;
            }
            Order::Settle(part) => return Ok(self.settling(Then::Free(part))),
            Order::Whole(files, done) => {
                self.files = Some(*files);
                return Ok(self.settling(Then::Whole(done)));
            }
            Order::HandOut(name, done) => {
                let _ = done.send(match &self.files {
                    Some(files) => files.hand_out(&*self.place, &name),
                    None => Err(io::Error::other("there is no whole copy")),
                });
            }
            Order::Memory(done) => {
                let _ = done.send(match &self.files {
                    Some(files) => Ok(files.memory_at(&*self.place)),
                    None => Err(io::Error::other("there is no whole copy")),
                });
            }
            Order::Show(done) => {
                let _ = done.send(match &self.files {
                    Some(files) => Ok(files.shown()),
                    None => Err(io::Error::other("there is no whole copy")),
                });
            }
            Order::Copy(mut to, done) => {
                let _ = done.send(match &self.files {
                    Some(files) => files.copy(|frame| io::Write::write_all(&mut to, frame)),
                    None => Err(io::Error::other("there is no whole copy")),
                });
            }
        }
        Ok(None)
    }

    fn settling(&self, then: Then) -> Option<Settling> {
        let files = self.files.as_ref()?;
        Some(Settling {
            place: self.place.clone(),
            known: self.known.clone(),
            states: self.states.clone(),
            free: self.free.clone(),
            files: files.all_files(),
            at: files.at,
            turn: files.turn,
            shape: files.shape.clone(),
            state: files.as_save(),
            then,
        })
    }
}

/// All of it, as it is when a machine begins to be kept or was read back.
pub struct Store {
    pub known: Arc<Known>,
    pub back: Back,
    /// There once there was a whole copy.
    pub journal: Option<Journal>,
    pub newest: Option<At>,
    /// The newest one is open.
    pub open: bool,
    /// The saves that were read back, oldest first.
    pub recent: Vec<Arc<Frame>>,
    /// The parts of the journal to be settled, now that these saves are laid.
    pub settle: Vec<usize>,
    /// Why there is no whole copy although there was one. What was promised still holds, but nothing goes on from here.
    pub damaged: Option<String>,
}

impl Store {
    /// A machine this keeper has nothing of yet.
    pub fn begin(place: Arc<dyn Place>, about: About) -> io::Result<Self> {
        let known = Known::new(about, Slots::open(&place, "about")?)?;
        Self::empty(place, known)
    }

    fn empty(place: Arc<dyn Place>, known: Known) -> io::Result<Self> {
        if known.now().laid.is_none() {
            // Nothing of it counts: a machine that was forgotten, or a first copy that never was whole.
            place.empty_but("about-")?;
        }
        let known = Arc::new(known);
        let lost = known.now().lost;
        let back = Back {
            states: Arc::new(Mutex::new(Slots::open(&place, "state")?)),
            place,
            known: known.clone(),
            files: None,
            free: Arc::new(Free::default()),
        };
        tidy(&*back.place, &back.known)?;
        let journal = known.now().journal;
        for name in back.place.names()? {
            // The past is not looked for again: see `past.rs`.
            if journal::number_of(&name).is_some_and(|number| !journal.contains(&number)) {
                back.place.remove(&name)?;
            }
        }
        Ok(Self {
            known,
            back,
            journal: None,
            newest: None,
            open: false,
            recent: Vec::new(),
            settle: Vec::new(),
            damaged: lost
                .then(|| "there was no whole copy since it was lost, or may have been".into()),
        })
    }

    /// Reads a machine back. `None`: nothing was ever promised or said here.
    pub fn read(place: Arc<dyn Place>) -> anyhow::Result<Option<Self>> {
        let Some(known) = Known::read(Slots::open(&place, "about")?)? else {
            return Ok(None);
        };
        let mut store = Self::empty(place, known)?;
        let about = store.known.now();
        if let Some(laid) = about.laid
            && !about.lost
            && let Err(error) = store.read_back(&about, laid)
        {
            store.back.files = None;
            store.damaged = Some(format!("{error:#}"));
        }
        Ok(Some(store))
    }

    /// Reads a machine back whose files failed. What is in them does not count until there is a whole copy: that is written down
    /// first, so a disk that takes nothing is found out here.
    pub fn read_lost(place: Arc<dyn Place>) -> anyhow::Result<Self> {
        let known = Known::read(Slots::open(&place, "about")?)?;
        let known = known.ok_or_else(|| anyhow::anyhow!("nothing is known of it"))?;
        known.change(|about| about.lost = true)?;
        Self::read(place)?.ok_or_else(|| anyhow::anyhow!("it cannot be read back"))
    }

    fn read_back(&mut self, about: &About, laid: At) -> anyhow::Result<()> {
        let mut files = Files::open(&*self.back.place, about.turn, about.shape.clone())?;
        let mut state = None;
        let mut states = self
            .back
            .states
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for slot in 0..2 {
            if let Some((head, body)) = states.read(slot)?
                && head.kind == Kind::Save
                && let Ok(save) = Save::read(&body)
                && (save.head.term, head.number) == (laid.term, laid.save)
            {
                files.say(laid, &save);
                state = Some(slot);
            }
        }
        let slot = state.ok_or_else(|| {
            anyhow::anyhow!(
                "the state of save {} is damaged in state-0 and state-1",
                laid.save
            )
        })?;
        states.next = 1 - slot;
        drop(states);
        let mut journal = Journal::open(
            self.back.place.clone(),
            about.journal,
            &about.token,
            self.back.free.clone(),
        )?
        .ok_or_else(|| anyhow::anyhow!("its journal is not there"))?;
        let (row, settle) = journal.read(laid)?;
        self.back.files = Some(files);
        for frame in row {
            let frame = Arc::new(frame);
            self.back.follow(Order::Lay(frame.clone()))?;
            self.recent.push(frame);
        }
        self.settle = settle;
        self.newest = self.back.files.as_ref().map(|files| files.at);
        self.open = self.back.files.as_ref().is_some_and(|files| files.open);
        self.journal = Some(journal);
        Ok(())
    }
}

/// The frame of a word without a body.
#[must_use]
pub fn word(kind: Kind, number: u64) -> Vec<u8> {
    frame(kind, number, &[])
}

#[cfg(test)]
mod tests {
    use super::Past;

    #[test]
    fn what_a_keeper_that_is_away_has_to_be_told_is_never_let_go() {
        let mut all = Vec::new();
        for number in 0..1000 {
            let left = match number {
                0..10 => vec![],
                10..50 => vec!["b".to_owned()],
                50..60 => vec!["b".to_owned(), "c".to_owned()],
                _ => vec!["c".to_owned()],
            };
            let token = number.to_string();
            Past::note(&mut all, Past { token, left });
            assert!(all.len() <= 16);
        }
        let first = |of: &str| {
            let mut left = all
                .iter()
                .filter(|past| past.left.iter().any(|to| to == of));
            left.next().map(|past| past.token.as_str())
        };
        assert_eq!((first("b"), first("c")), (Some("10"), Some("50")));
    }
}
