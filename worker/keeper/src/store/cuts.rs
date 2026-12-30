//! Power cuts, simulated: a disk that keeps apart what was not flushed. At a cut each sector, or each page, that was
//! written since the last flush is found as it was after any of those writes, or before all of them.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::mpsc::channel;

use super::files::All;
use super::*;
use crate::wire::{
    CHUNK, Changes, Disk, PACKED, PAGE, Packet, PageHead, Piece, Run, SECTOR, SaveHead, Write, lay,
    save,
};

/// Numbers that look random, the same ones again for the same seed.
struct Dice(u64);

impl Dice {
    fn roll(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16
    }
    fn below(&mut self, most: usize) -> usize {
        self.roll() as usize % most
    }
    fn one_in(&mut self, many: usize) -> bool {
        self.below(many) == 0
    }
}

/// A rule broken on purpose, to see that the test notices.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Break {
    Nothing,
    /// The journal is written but not flushed before the keeper answers.
    AnswerBeforeFlush,
    /// The memory is not flushed before the journal is free again.
    SettleWithoutFlush,
    /// The journal is written over before what it holds is laid.
    FreeEarly,
    /// Which files the journal is in is written down, but not flushed before they are written.
    WordWithoutFlush,
    /// One save of the past is not laid.
    LeaveOneOut,
}

enum Change {
    Data(usize, Vec<u8>),
    Wipe,
}

#[derive(Default)]
struct Content {
    safe: Vec<u8>,
    now: Vec<u8>,
    waiting: Vec<Change>,
}

fn apply(content: &mut Vec<u8>, change: &Change, from: usize, until: usize) {
    match change {
        Change::Data(at, data) => {
            let (from, until) = (from.max(*at), until.min(at + data.len()));
            if from < until {
                if content.len() < until {
                    content.resize(until, 0);
                }
                content[from..until].copy_from_slice(&data[from - at..until - at]);
            }
        }
        Change::Wipe => {
            let until = until.min(content.len());
            if from < until {
                content[from..until].fill(0);
            }
        }
    }
}

struct Inside {
    names: BTreeMap<String, usize>,
    files: Vec<Content>,
    /// Works this many more times, then the power is gone.
    left: usize,
    broken: Break,
    /// The bytes it has room for, somebody else's among them.
    size: u64,
    others: u64,
    /// This past is dropped, and tidied away, just before the word on what counts is written the next time.
    drops: Option<Arc<Bygone>>,
}

impl Inside {
    fn room(&self) -> u64 {
        let ours = self
            .names
            .values()
            .map(|file| self.files[*file].now.len() as u64);
        self.size.saturating_sub(self.others + ours.sum::<u64>())
    }
    fn takes(&self, more: usize) -> io::Result<()> {
        if self.room() < more as u64 {
            return Err(io::ErrorKind::StorageFull.into());
        }
        Ok(())
    }

    fn step(&mut self) -> io::Result<()> {
        if self.left == 0 {
            return Err(io::Error::other("the power is gone"));
        }
        self.left -= 1;
        Ok(())
    }
}

/// With what the names in this place begin.
#[derive(Clone)]
struct Sim(Arc<Mutex<Inside>>, String);
struct SimFile(Sim, usize);

impl Sim {
    fn with<T>(&self, run: impl FnOnce(&mut Inside) -> T) -> T {
        run(&mut self.0.lock().unwrap())
    }

    /// The power comes back.
    fn cut(&self, dice: &mut Dice) {
        self.with(|inside| {
            let named: BTreeSet<usize> = inside.names.values().copied().collect();
            for (number, file) in inside.files.iter_mut().enumerate() {
                let waiting = std::mem::take(&mut file.waiting);
                if !named.contains(&number) {
                    *file = Content::default();
                    continue;
                }
                let size = file.now.len();
                let mut at = 0;
                while at < size && !waiting.is_empty() {
                    let piece = if dice.one_in(2) {
                        4096 - at % 4096
                    } else {
                        SECTOR
                    };
                    let end = (at + piece).min(size);
                    let reached = match dice.below(3) {
                        0 => 0,
                        1 => waiting.len(),
                        _ => dice.below(waiting.len() + 1),
                    };
                    for change in &waiting[..reached] {
                        apply(&mut file.safe, change, at, end);
                    }
                    at = end;
                }
                file.now = file.safe.clone();
            }
        });
    }
}

impl Place for Sim {
    fn within(&self, name: &str) -> io::Result<Arc<dyn Place>> {
        Ok(Arc::new(Self(self.0.clone(), format!("{}{name}/", self.1))))
    }
    fn clear(&self) -> io::Result<()> {
        self.with(|inside| {
            inside.step()?;
            inside.names.retain(|name, _| !name.starts_with(&self.1));
            Ok(())
        })
    }
    fn open(&self, name: &str, _: bool) -> io::Result<Option<Arc<dyn File>>> {
        let name = format!("{}{name}", self.1);
        let found = self.with(|inside| inside.names.get(&name).copied());
        Ok(found.map(|file| Arc::new(SimFile(self.clone(), file)) as Arc<dyn File>))
    }
    fn create(&self, name: &str, size: u64, _: bool) -> io::Result<Arc<dyn File>> {
        self.with(|inside| {
            inside.step()?;
            inside.takes(size as usize)?;
            inside.files.push(Content {
                safe: vec![0; size as usize],
                now: vec![0; size as usize],
                waiting: Vec::new(),
            });
            let file = inside.files.len() - 1;
            inside.names.insert(format!("{}{name}", self.1), file);
            Ok(Arc::new(SimFile(self.clone(), file)) as Arc<dyn File>)
        })
    }
    fn remove(&self, name: &str) -> io::Result<()> {
        self.with(|inside| {
            inside.step()?;
            inside.names.remove(&format!("{}{name}", self.1));
            Ok(())
        })
    }
    fn room(&self) -> io::Result<u64> {
        Ok(self.with(|inside| inside.room()))
    }
    fn names(&self) -> io::Result<Vec<String>> {
        let own = |name: &String| {
            let name = name.strip_prefix(&self.1)?;
            (!name.contains('/')).then(|| name.to_owned())
        };
        Ok(self.with(|inside| inside.names.keys().filter_map(own).collect()))
    }
    fn hand_out(
        &self,
        _: &str,
        _: &[(String, String)],
        _: &[(String, Vec<u8>)],
    ) -> io::Result<PathBuf> {
        Err(io::Error::other("not here"))
    }
}

impl File for SimFile {
    fn read_at(&self, at: u64, into: &mut [u8]) -> io::Result<()> {
        self.0.with(|inside| {
            into.fill(0);
            if let Some(there) = inside.files[self.1].now.get(at as usize..) {
                let length = there.len().min(into.len());
                into[..length].copy_from_slice(&there[..length]);
            }
            Ok(())
        })
    }
    fn write_at(&self, at: u64, data: &[u8]) -> io::Result<()> {
        self.0.with(|inside| {
            inside.step()?;
            let grows = (at as usize + data.len()).saturating_sub(inside.files[self.1].now.len());
            inside.takes(grows)?;
            let file = &mut inside.files[self.1];
            let change = Change::Data(at as usize, data.to_vec());
            apply(&mut file.now, &change, 0, usize::MAX);
            file.waiting.push(change);
            Ok(())
        })
    }
    fn write_through(&self, at: u64, data: &[u8]) -> io::Result<()> {
        assert!(at.is_multiple_of(4096) && data.len().is_multiple_of(4096));
        let drops = self.0.with(|inside| {
            let about =
                |(name, file): (&String, &usize)| *file == self.1 && name.starts_with("about");
            let is_about = inside.names.iter().any(about);
            is_about.then(|| inside.drops.take()).flatten()
        });
        if let Some(past) = drops {
            past.breaks("it is dropped as the word is written");
            past.step(&|| anyhow::bail!("nothing is shown"));
        }
        self.write_at(at, data)?;
        self.0.with(|inside| {
            if inside.broken == Break::AnswerBeforeFlush {
                return Ok(());
            }
            inside.step()?;
            let word =
                |(name, file): (&String, &usize)| *file == self.1 && name.starts_with("about");
            if inside.broken == Break::WordWithoutFlush && inside.names.iter().any(word) {
                return Ok(());
            }
            let file = &mut inside.files[self.1];
            file.waiting.clear();
            file.safe = file.now.clone();
            Ok(())
        })
    }
    fn copy_to(&self, to: &dyn File, step: &dyn Fn(u64, u64) -> io::Result<()>) -> io::Result<()> {
        crate::disk::copy_by_pieces(self, to, step)
    }
    fn wipe(&self) -> io::Result<()> {
        self.0.with(|inside| {
            inside.step()?;
            let file = &mut inside.files[self.1];
            file.now.fill(0);
            file.waiting.push(Change::Wipe);
            Ok(())
        })
    }
    fn ahead(&self, _: u64, _: u64) -> io::Result<()> {
        self.0.with(Inside::step)
    }
    fn sync(&self) -> io::Result<()> {
        self.0.with(|inside| {
            inside.step()?;
            let memory = inside
                .names
                .iter()
                .any(|(name, file)| *file == self.1 && name.starts_with("memory"));
            if !memory || inside.broken != Break::SettleWithoutFlush {
                let file = &mut inside.files[self.1];
                file.waiting.clear();
                file.safe = file.now.clone();
            }
            Ok(())
        })
    }
    fn size(&self) -> io::Result<u64> {
        Ok(self.0.with(|inside| inside.files[self.1].now.len() as u64))
    }
}

fn sim(broken: Break) -> Sim {
    let inside = Inside {
        names: BTreeMap::new(),
        files: Vec::new(),
        left: usize::MAX,
        broken,
        size: u64::MAX,
        others: 0,
        drops: None,
    };
    Sim(Arc::new(Mutex::new(inside)), String::new())
}

const PAGES: usize = 40;
const SECTORS: [usize; 2] = [130, 64];
const HALF: u64 = 64 << 10;

fn shape() -> Shape {
    let run = |at, pages: usize| Run {
        at,
        size: (pages * PAGE) as u64,
    };
    Shape {
        memory: vec![run(0, 8), run(1 << 32, PAGES - 8)],
        disks: SECTORS
            .iter()
            .map(|sectors| Disk {
                name: "d".into(),
                sectors: *sectors as u64,
            })
            .collect(),
    }
}

/// The machine, what it was at each save, and the frames of those saves.
struct Subject {
    now: All,
    at: At,
    was: HashMap<At, (All, Vec<u8>)>,
}

impl Subject {
    fn new() -> Self {
        let now = All {
            memory: vec![0; PAGES * PAGE],
            disks: SECTORS
                .iter()
                .map(|sectors| (vec![0; sectors * SECTOR], vec![0; sectors.div_ceil(64)]))
                .collect(),
            state: Vec::new(),
        };
        Self {
            now,
            at: At::default(),
            was: HashMap::new(),
        }
    }

    /// Runs on a little, and is saved.
    fn save(&mut self, term: u64, dice: &mut Dice) -> Vec<u8> {
        let wiped = dice.one_in(12);
        if wiped {
            self.now.memory.fill(0);
        }
        let many = match dice.below(12) {
            0 => PAGES, // More than a half holds.
            1 => 0,
            _ => 1 + dice.below(5),
        };
        let mut touched = BTreeMap::new();
        for _ in 0..many {
            let page = if many == PAGES {
                touched.len()
            } else {
                dice.below(PAGES)
            };
            let chunks = if dice.one_in(2) || many == PAGES {
                u64::MAX
            } else {
                dice.roll() | 1
            };
            touched.insert(page, chunks);
        }
        let (mut heads, mut data) = (Vec::new(), Vec::new());
        for (page, chunks) in touched {
            let from = data.len();
            // Every other page can be packed.
            let same = dice.one_in(2).then(|| dice.roll());
            data.extend(
                (0..chunks.count_ones() as usize * CHUNK / 8)
                    .flat_map(|_| same.unwrap_or_else(|| dice.roll()).to_le_bytes()),
            );
            lay(
                self.now.memory[page * PAGE..].first_chunk_mut().unwrap(),
                chunks,
                &data[from..],
            );
            heads.push(PageHead {
                page: page as u64,
                chunks,
            });
        }
        let mut writes = Vec::new();
        for _ in 0..dice.below(4) {
            let disk = dice.below(2);
            let sector = dice.below(SECTORS[disk]);
            let count = 1 + dice.below((SECTORS[disk] - sector).min(9));
            let data = vec![dice.roll() as u8; count * SECTOR];
            self.now.disks[disk].0[sector * SECTOR..][..data.len()].copy_from_slice(&data);
            for sector in sector..sector + count {
                self.now.disks[disk].1[sector / 64] |= 1 << (sector % 64);
            }
            writes.push(Write {
                disk: disk as u16,
                sector: sector as u64,
                data,
            });
        }
        let after = self.at;
        self.at = At {
            term,
            save: after.save + 1,
        };
        self.now.state = format!("the state at {:?}", self.at).into_bytes();
        let head = SaveHead {
            term,
            after,
            confirmed: after.save.saturating_sub(1),
            taken: self.at.save,
            wiped,
            ..SaveHead::default()
        };
        let packets = [Packet {
            net: 0,
            data: self.at.save.to_le_bytes().to_vec(),
        }];
        let mut changes = Changes::new(heads, data);
        changes.pack(if dice.one_in(4) { usize::MAX } else { 0 });
        let frame = save(
            self.at.save,
            &head,
            &self.now.state,
            &[changes],
            &writes,
            &packets,
        );
        self.was.insert(self.at, (self.now.clone(), frame.clone()));
        frame
    }
}

struct Trial {
    dice: Dice,
    disk: Sim,
    store: Store,
    orders: VecDeque<Order>,
    settling: VecDeque<Settling>,
    subject: Subject,
    term: u64,
    /// The newest save it answered for, and the highest promise it gave.
    had: Option<At>,
    promised: u64,
    broken: Break,
    turns: u64,
    /// How many moments of the past were compared.
    moments: usize,
}

const MOST: u64 = 6 * HALF;
/// What a keeper leaves free: more than the largest save takes.
const LEAST: u64 = 3 * HALF;

/// The store, with its past.
fn with_past(store: Store, broken: Break) -> Store {
    let journal = store.known.now().journal;
    let past = Bygone::new(
        "m",
        &store.back.place,
        journal,
        (MOST, LEAST),
        Box::new(|_| ()),
    );
    past.leaves_out
        .store(broken == Break::LeaveOneOut, Ordering::Relaxed);
    store.back.free.keeps_past(Arc::new(past));
    store
}

impl Trial {
    fn past(&self) -> Arc<Bygone> {
        self.store.back.free.past().unwrap()
    }

    /// What the thread that keeps the past does. Nothing is laid meanwhile here.
    fn keep(&mut self) -> anyhow::Result<()> {
        while !self.orders.is_empty() {
            self.lay()?;
        }
        let files = &self.store.back.files;
        let shown = || Ok(files.as_ref().ok_or(io::Error::other("none"))?.shown());
        self.past().step(&shown);
        self.disk.with(|inside| {
            anyhow::ensure!(inside.left > 0, "the power is gone");
            Ok(())
        })
    }

    /// Any moment of the past is what the machine was then.
    fn look_back(&mut self) -> anyhow::Result<()> {
        let until = self
            .subject
            .at
            .save
            .saturating_sub(self.dice.below(16) as u64);
        // Mostly without a cut: none of it is needed after one.
        let whole = !self.dice.one_in(4);
        let left = self.disk.with(|inside| inside.left);
        if whole {
            self.disk.with(|inside| inside.left = usize::MAX);
        }
        let made = self.past().make(Some(until));
        let Ok((moment, files)) = made else {
            self.disk.with(|inside| inside.left = left.min(inside.left));
            return Ok(());
        };
        anyhow::ensure!(moment.taken <= until, "it is later than what was asked");
        let (was, _) = &self.subject.was[&moment.at];
        let all = files.all()?;
        anyhow::ensure!(
            all == *was,
            "it is not what the machine was at {:?}",
            moment.at
        );
        self.moments += 1;
        drop(moment);
        self.disk.with(|inside| inside.left = left.min(inside.left));
        Ok(())
    }

    /// One step of what goes on in the background: laying, and settling at the same time.
    fn back(&mut self) -> anyhow::Result<()> {
        if self.orders.is_empty() || self.dice.one_in(3) {
            if let Some(settling) = self.settling.pop_front() {
                if self.dice.one_in(8) {
                    let past = Some(self.past());
                    self.disk.with(|inside| inside.drops = past);
                }
                settling.run()?;
            }
        } else {
            self.lay()?;
        }
        Ok(())
    }

    fn lay(&mut self) -> anyhow::Result<()> {
        if let Some(order) = self.orders.pop_front() {
            if let (Order::Settle(_), Some(files)) = (&order, &mut self.store.back.files) {
                for region in files.regions() {
                    region.write_out()?;
                }
            }
            self.settling.extend(self.store.back.follow(order)?);
        }
        Ok(())
    }

    fn put(&mut self, bytes: &[u8]) -> anyhow::Result<()> {
        let mut frame = Frame::of(bytes)?;
        while self.store.journal.as_ref().unwrap().needs(&frame).is_some() {
            anyhow::ensure!(
                !self.orders.is_empty() || !self.settling.is_empty(),
                "nothing will free the journal"
            );
            self.back()?;
        }
        let journal = self.store.journal.as_mut().unwrap();
        let free = self.store.back.free.clone();
        let half = journal.half_size();
        let written = journal.write(&mut frame)?;
        self.past().note(&frame, &written, half);
        self.had = Some(frame.at);
        for order in written.orders(&Arc::new(frame)) {
            if let (Order::Settle(part), Break::FreeEarly) = (&order, self.broken) {
                free.free(*part, None);
            }
            self.orders.push_back(order);
        }
        Ok(())
    }

    /// The machine runs on while all of it is copied.
    fn copy(&mut self) -> anyhow::Result<()> {
        self.turns += 1;
        let turn = self.store.known.now().turn + self.turns;
        let place = self.store.back.place.clone();
        let mut files = Files::create(&*place, turn, shape())?;
        let mut first = 0;
        while first < PAGES {
            let count = (1 + self.dice.below(8)).min(PAGES - first);
            let data = &self.subject.now.memory[first * PAGE..][..count * PAGE];
            let zeros = data.iter().all(|byte| *byte == 0);
            let piece = Piece {
                disk: 0,
                first: first as u64,
                count: count as u32,
                data: (!zeros).then_some(data),
            };
            files.piece(Kind::Pages, &piece)?;
            first += count;
            if self.dice.one_in(3) {
                let frame = Frame::of(&self.subject.save(self.term, &mut self.dice))?;
                files.lay(frame.at, &frame.save()?)?;
            }
            if self.dice.one_in(3) {
                self.back()?;
            }
        }
        for (disk, (data, bits)) in self.subject.now.disks.iter().enumerate() {
            for sector in
                (0..SECTORS[disk]).filter(|sector| bits[sector / 64] >> (sector % 64) & 1 != 0)
            {
                let data = &data[sector * SECTOR..][..SECTOR];
                files.piece(
                    Kind::Blocks,
                    &Piece {
                        disk: disk as u16,
                        first: sector as u64,
                        count: 1,
                        data: Some(data),
                    },
                )?;
            }
        }
        let frame = Frame::of(&self.subject.save(self.term, &mut self.dice))?;
        files.lay(frame.at, &frame.save()?)?;
        if self.store.journal.is_none() {
            let numbers = self.store.known.now().journal;
            let free = self.store.back.free.clone();
            let journal = Journal::new(place, numbers, "token", HALF, free)?;
            self.store.journal = Some(journal);
        }
        let (done, _answer) = channel();
        self.orders.push_back(Order::Whole(Box::new(files), done));
        while !self.orders.is_empty() || !self.settling.is_empty() {
            self.back()?;
        }
        self.store.newest = Some(self.subject.at);
        self.had = Some(self.subject.at);
        Ok(())
    }

    /// Goes on until the power is cut.
    fn run(&mut self) -> anyhow::Result<()> {
        // A monitor sends again what the keeper does not have, or another one goes on from there in a new term.
        let newest = self.store.newest;
        self.orders
            .extend(self.store.settle.drain(..).map(Order::Settle));
        if let Some(newest) = newest {
            if self.dice.one_in(2) {
                self.term += 1;
                let term = self.term;
                self.store.known.change(|about| about.term = term)?;
                self.promised = term;
                self.subject.now = self.subject.was[&newest].0.clone();
                self.subject.at = newest;
            } else {
                for save in newest.save + 1..=self.subject.at.save {
                    // Those before the last copy may be of a lower term.
                    let Some(frame) = (0..=self.term)
                        .rev()
                        .find_map(|term| self.subject.was.get(&At { term, save }))
                    else {
                        break;
                    };
                    let frame = frame.1.clone();
                    if Frame::of(&frame)?.after != self.had.unwrap() {
                        break;
                    }
                    self.put(&frame)?;
                }
                if self.had != Some(self.subject.at) {
                    self.copy()?;
                }
            }
        } else {
            self.copy()?;
        }
        loop {
            self.goes_on()?;
        }
    }

    /// The same without a cut: so many things happen.
    fn run_for(&mut self, steps: usize) -> anyhow::Result<()> {
        if self.store.newest.is_none() {
            self.copy()?;
        }
        (0..steps).try_for_each(|_| self.goes_on())
    }

    fn goes_on(&mut self) -> anyhow::Result<()> {
        {
            match self.dice.below(60) {
                0 if self.disk.with(|inside| inside.others) == 0 => self.copy()?,
                1..30 => self.back()?,
                30..36 => self.keep()?,
                36..38 => self.look_back()?,
                _ => {
                    let frame = self.subject.save(self.term, &mut self.dice);
                    self.put(&frame)?;
                }
            }
        }
        Ok(())
    }

    /// Reads back what is left, and compares.
    fn check(&mut self) -> Result<(), String> {
        self.orders.clear();
        self.settling.clear();
        self.disk.cut(&mut self.dice);
        // Sometimes the power goes again while the journal is read.
        while self.dice.one_in(3) {
            let left = self.dice.below(60);
            self.disk.with(|inside| inside.left = left);
            let _ = Store::read(Arc::new(self.disk.clone()));
            self.disk.cut(&mut self.dice);
        }
        self.disk
            .with(|inside| (inside.left, inside.drops) = (usize::MAX, None));
        let store = Store::read(Arc::new(self.disk.clone()));
        let store = store.map_err(|error| format!("{error:#}"))?;
        let store = store.ok_or("nothing is there")?;
        if let Some(why) = store.damaged {
            return Err(why);
        }
        if store.known.now().term < self.promised {
            return Err("a promise is forgotten".into());
        }
        if store.newest < self.had {
            return Err(format!(
                "it answered for {:?} and has {:?}",
                self.had, store.newest
            ));
        }
        if let Some(newest) = store.newest {
            let files = store.back.files.as_ref().unwrap();
            let all = files.all().unwrap();
            let (was, frame) = self.subject.was.get(&newest).ok_or("a save nobody took")?;
            if all != *was {
                return Err(format!("what it has is not save {newest:?}"));
            }
            let packets = |bytes: &[u8]| -> Vec<Vec<u8>> {
                let save = Save::read(&bytes[HEAD..]).unwrap();
                save.packets().map(|(_, data)| data.to_vec()).collect()
            };
            if packets(&files.as_save()).last() != packets(frame).last() {
                return Err("its last packet is lost".into());
            }
        }
        let journal = store.known.now().journal;
        let names = store.back.place.names().unwrap();
        let mut parts = names.iter().filter_map(|name| journal::number_of(name));
        if let Some(left) = parts.find(|number| !journal.contains(number)) {
            return Err(format!("journal-{left} is left of a past that is gone"));
        }
        self.had = store.newest;
        self.store = with_past(store, self.broken);
        Ok(())
    }
}

fn new_trial(seed: u64, disk: Sim, broken: Break) -> Trial {
    let about = About {
        machine: "m".into(),
        token: "token".into(),
        keepers: crate::wire::Set::default(),
        term: 1,
        to: "a".into(),
        ended: false,
        said: Shape::default(),
        shape: Shape::default(),
        turn: 0,
        laid: None,
        journal: journal::FIRST,
        forgotten: None,
        lost: false,
        out: false,
        left: Vec::new(),
        past: Vec::new(),
    };
    Trial {
        dice: Dice(seed * 2 + 1),
        store: with_past(Store::begin(Arc::new(disk.clone()), about).unwrap(), broken),
        disk,
        orders: VecDeque::new(),
        settling: VecDeque::new(),
        subject: Subject::new(),
        term: 1,
        had: None,
        promised: 1,
        broken,
        turns: 0,
        moments: 0,
    }
}

fn trial(seed: u64, cuts: usize, broken: Break) -> Result<usize, String> {
    let mut trial = new_trial(seed, sim(broken), broken);
    for cut in 0..cuts {
        let left = trial.dice.below(1 << (4 + cut % 8));
        trial.disk.with(|inside| inside.left = left);
        let ended = trial.run().unwrap_err().to_string();
        if ended != "the power is gone" {
            return Err(ended);
        }
        trial
            .check()
            .map_err(|why| format!("seed {seed}, cut {cut}: {why}"))?;
    }
    Ok(trial.moments)
}

#[test]
fn after_any_power_cut_exactly_a_save_is_there_and_none_it_answered_for_is_lost() {
    let moments: usize = std::thread::scope(|scope| {
        let part = |part: u64| {
            move || {
                (0..32)
                    .map(|seed| trial(part * 32 + seed, 40, Break::Nothing).unwrap())
                    .sum::<usize>()
            }
        };
        let parts: Vec<_> = (0..8).map(|number| scope.spawn(part(number))).collect();
        parts.into_iter().map(|part| part.join().unwrap()).sum()
    });
    println!("{moments} moments of the past were what the machine was");
    assert!(moments > 1000, "only {moments}");
}

#[test]
fn a_broken_rule_is_noticed() {
    for broken in [
        Break::AnswerBeforeFlush,
        Break::SettleWithoutFlush,
        Break::FreeEarly,
        Break::WordWithoutFlush,
        Break::LeaveOneOut,
    ] {
        let found = (0..20).find_map(|seed| trial(seed, 40, broken).err());
        println!("{broken:?}: {}", found.expect("nobody noticed"));
    }
}

/// Somebody else fills the disk that a machine and its past are on, until hardly more is left than a keeper needs to go on.
/// `makes_way`: the past is told as a keeper tells it.
fn fills_up(seed: u64, makes_way: bool) -> Result<(), String> {
    let disk = sim(Break::Nothing);
    let mut trial = new_trial(seed, disk.clone(), Break::Nothing);
    let past = trial.past();
    let files = || {
        let names = disk.with(|inside| inside.names.keys().cloned().collect::<Vec<_>>());
        let journals = |name: &&String| journal::number_of(name).is_some();
        (
            names.iter().filter(journals).count(),
            names.iter().any(|name| name.starts_with("past/")),
        )
    };
    let kept = |trial: &mut Trial| -> Result<(), String> {
        for _ in 0..200 {
            trial.run_for(20).map_err(|error| error.to_string())?;
            if past.since().is_some() && files().0 > 5 {
                return Ok(());
            }
        }
        Err("no past is kept".into())
    };
    kept(&mut trial)?;
    // A full copy finds no room there, and none is made.
    let more = 8 * LEAST;
    let taken = disk.with(|inside| inside.size - inside.room());
    disk.with(|inside| inside.size = taken + more);
    let (mut gone, mut most) = (false, None);
    while disk.with(|inside| inside.others) < more + taken {
        disk.with(|inside| inside.others += HALF);
        let room = disk.with(|inside| inside.room());
        if makes_way && room < super::past::least_room(LEAST) {
            past.makes_way();
            trial.keep().map_err(|error| error.to_string())?;
            if !gone {
                assert_eq!(
                    files(),
                    (3.min(files().0), false),
                    "it left something behind"
                );
            }
            gone = true;
        }
        if room < super::past::least_room(LEAST) && files().0 > 3 {
            return Err(format!(
                "{} files of the past stay with {room} bytes free",
                files().0 - 3
            ));
        }
        trial
            .run_for(4)
            .map_err(|error| format!("{error}, with {room} bytes free"))?;
        if room < 4 * LEAST {
            // One more may be the journal's own, for a large save.
            let most = *most.get_or_insert(files().0 + 1);
            assert!(
                files().0 <= most,
                "it goes on growing with {room} bytes free"
            );
        }
        // From here on a keeper takes in no more.
        if room < LEAST {
            break;
        }
    }
    // There is room again: another one is kept.
    disk.with(|inside| inside.others = 0);
    kept(&mut trial)
}

#[test]
fn the_past_makes_way_before_the_machine_lacks_room() {
    (0..20).for_each(|seed| fills_up(seed, true).unwrap());
    let why = (0..20).find_map(|seed| fills_up(seed, false).err());
    let why = why.expect("nobody noticed that the past stayed");
    println!("where it does not make way: {why}");
}

/// However well they are packed, what a half's saves change is never more than four times its size: all of it has to be laid
/// before the half is free again, and after a power cut before the machine goes on.
#[test]
fn changes_that_pack_to_nothing_fill_a_half_too() {
    let place: Arc<dyn Place> = Arc::new(sim(Break::Nothing));
    let journal = &mut Journal::new(place, journal::FIRST, "token", HALF, Arc::default()).unwrap();
    let pages = HALF as usize * PACKED / 10 / PAGE;
    let (mut at, mut changed) = (At::default(), 0);
    loop {
        let head = SaveHead {
            term: 1,
            after: at,
            ..SaveHead::default()
        };
        at = At {
            term: 1,
            save: at.save + 1,
        };
        let page = |page: usize| PageHead {
            page: page as u64,
            chunks: u64::MAX,
        };
        let mut changes = Changes::new((0..pages).map(page).collect(), vec![0; pages * PAGE]);
        changes.pack(0);
        let mut frame = Frame::of(&save(at.save, &head, b"", &[changes], &[], &[])).unwrap();
        let written = journal.write(&mut frame).unwrap();
        if written.left.is_some() {
            break;
        }
        changed += pages * PAGE;
        assert!(changed <= HALF as usize * PACKED, "{changed} bytes to lay");
    }
    assert!(
        changed > HALF as usize * PACKED * 8 / 10,
        "full with only {changed} bytes"
    );
    assert!(journal.filled().0 < 200, "the other half begins empty");
}

/// Bytes that rot in the middle of the journal are said, and what is left is not used.
#[test]
fn damage_is_refused_in_plain_words() {
    let disk = sim(Break::Nothing);
    let place: Arc<dyn Place> = Arc::new(disk.clone());
    let journal =
        &mut Journal::new(place.clone(), journal::FIRST, "token", HALF, Arc::default()).unwrap();
    let mut subject = Subject::new();
    let mut ends = Vec::new();
    for _ in 0..3 {
        let head = SaveHead {
            term: 1,
            after: subject.at,
            ..SaveHead::default()
        };
        subject.at = At {
            term: 1,
            save: subject.at.save + 1,
        };
        let mut frame =
            Frame::of(&save(subject.at.save, &head, &[7; 5000], &[], &[], &[])).unwrap();
        journal.write(&mut frame).unwrap();
        ends.push(journal.used());
    }
    assert_eq!(journal.read(At::default()).unwrap().0.len(), 3);
    // Another machine's token opens none of it.
    let mut other = Journal::open(place, journal::FIRST, "another", Arc::default())
        .unwrap()
        .unwrap();
    assert_eq!(other.read(At::default()).unwrap().0.len(), 0);
    let rot =
        |at: u64| disk.with(|inside| inside.files[inside.names["journal-0"]].now[at as usize] ^= 1);
    rot(ends[1] + 100); // The last one: as if it was cut off.
    assert_eq!(journal.read(At::default()).unwrap().0.len(), 2);
    rot(ends[1] + 100);
    rot(ends[0] + 100);
    let why = journal.read(At::default()).err().unwrap().to_string();
    assert!(why.contains("damaged"), "{why}");
}
