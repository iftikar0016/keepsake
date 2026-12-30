//! The journal: every save as the frame it came in, on the disk before anybody is told that the keeper has it.
//!
//! Two halves are used in turn. While one fills, what the other holds is brought into the machine's files, and then it is
//! free again, or kept as a part of the machine's past (`past.rs`), and another file takes its place. A save larger than a half has a file of its own. Each save begins at a block of its own, so that the blocks
//! of one that was confirmed are never written again while they count.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use sha2::{Digest, Sha256};

use super::Order;
use super::past::{Instead, Past};
use crate::disk::{BLOCK, Blocks, File, Place, is_full};
use crate::wire::{At, Broken, HEAD, Head, Kind, Save};

/// The place in [`Free`] of the file for saves larger than a half.
pub const LARGE: usize = 2;
/// The numbers of its files as it begins: of the halves, and of the one for larger saves. `About` has those that count.
pub const FIRST: [u64; 3] = [0, 1, 2];
/// After each frame, at the end of its last block.
const SEAL: usize = 16;
/// A half is full too once what its saves unpack to is this many times its size, however well they were packed: it is free again
/// only when all of that is in the files, and whoever reads it back after a power cut has to lay all of it.
const UNPACKED: u64 = 4;

/// A save as it came, in memory that can be written to the disk as it is.
pub struct Frame {
    blocks: Blocks,
    length: usize,
    /// How many bytes its save changes in memory.
    unpacked: u64,
    pub at: At,
    pub after: At,
}

impl Frame {
    /// The memory for a frame of `length` bytes, to be filled and given to [`Frame::new`].
    #[must_use]
    pub fn room(length: usize) -> Blocks {
        Blocks::new(length + SEAL)
    }

    /// What `blocks` begins with, if it is a whole save.
    pub fn new(blocks: Blocks) -> Result<Self, Broken> {
        let (at, save, length) = Self::read(&blocks)?;
        // All of it, before anybody is told that it is here: it will be laid.
        save.blocks().try_for_each(|block| block.map(drop))?;
        Ok(Self {
            at,
            after: save.head.after,
            unpacked: save.page_heads().map(|page| page.size() as u64).sum(),
            blocks,
            length,
        })
    }

    /// The save that `blocks`, as they are on the disk, begin with, and the length of its frame.
    pub fn read(blocks: &[u8]) -> Result<(At, Save<'_>, usize), Broken> {
        let head = head(blocks)?;
        let length = HEAD + usize::try_from(head.length).map_err(|_| Broken::Body)?;
        if head.kind != Kind::Save || length + SEAL > blocks.len() {
            return Err(Broken::NoFrame);
        }
        head.holds(&blocks[HEAD..length])?;
        let save = Save::read(&blocks[HEAD..length])?;
        let at = At {
            term: save.head.term,
            save: head.number,
        };
        Ok((at, save, length))
    }

    /// How many bytes it takes on the disk.
    #[must_use]
    pub fn on_disk(&self) -> u64 {
        self.blocks.len() as u64
    }

    pub fn of(bytes: &[u8]) -> Result<Self, Broken> {
        let mut blocks = Self::room(bytes.len());
        blocks[..bytes.len()].copy_from_slice(bytes);
        Self::new(blocks)
    }

    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        &self.blocks[..self.length]
    }

    pub fn save(&self) -> Result<Save<'_>, Broken> {
        Save::read(&self.blocks[HEAD..self.length])
    }
}

fn head(bytes: &[u8]) -> Result<Head, Broken> {
    match bytes.first_chunk() {
        Some(head) => Head::read(head),
        None => Err(Broken::NoFrame),
    }
}

/// Which parts of the journal hold saves that the files do not have for good yet.
pub struct Free(Mutex<Parts>, Condvar);

struct Parts {
    held: [bool; 3],
    /// Files that take the place of a part, from when it is written next.
    instead: [Option<Instead>; 3],
    stopped: bool,
    /// Keeps what is laid.
    past: Option<Arc<Past>>,
}

impl Default for Free {
    fn default() -> Self {
        let parts = Parts {
            held: [true, false, false],
            instead: [const { None }; 3],
            stopped: false,
            past: None,
        };
        Self(Mutex::new(parts), Condvar::new())
    }
}

impl Free {
    fn held(&self) -> MutexGuard<'_, Parts> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The part may be written again, or what is there `instead` of it.
    pub fn free(&self, part: usize, instead: Option<Instead>) {
        let mut parts = self.held();
        parts.held[part] = false;
        if instead.is_some() {
            parts.instead[part] = instead;
        }
        self.1.notify_all();
    }

    pub fn keeps_past(&self, past: Arc<Past>) {
        self.held().past = Some(past);
    }

    #[must_use]
    pub fn past(&self) -> Option<Arc<Past>> {
        self.held().past.clone()
    }

    /// A write failed for want of room: nobody needs the past as much.
    fn wants_room(&self) {
        if let Some(past) = self.past() {
            past.makes_way();
        }
    }

    /// Nothing will ever be free again: the disk failed, or the machine is dropped.
    pub fn stop(&self) {
        self.held().stopped = true;
        self.1.notify_all();
    }

    /// Does `what`. Where only room is wanting it does it again until there is some: until then what it would have written is
    /// in the journal, and no part of that is freed.
    pub fn once_there_is_room(&self, mut what: impl FnMut() -> io::Result<()>) -> io::Result<()> {
        let mut said = false;
        loop {
            match what() {
                Err(error) if is_full(&error) && !self.held().stopped => {
                    self.wants_room();
                    if !std::mem::replace(&mut said, true) {
                        crate::say!("the disk is full, and what was saved stays in the journal");
                    }
                    std::thread::sleep(Duration::from_millis(200));
                }
                done => return done,
            }
        }
    }

    /// Waits until `part` is free; whether it is.
    #[must_use]
    pub fn wait(&self, part: usize) -> bool {
        let mut held = self.held();
        while held.held[part] && !held.stopped {
            held = self.1.wait(held).unwrap_or_else(PoisonError::into_inner);
        }
        !held.stopped
    }
}

/// What is to be laid into the files for good, around the save that was just written.
#[derive(Clone)]
pub struct Written {
    /// The file that has it, its number, and where it begins there.
    pub file: Arc<dyn File>,
    pub number: u64,
    pub offset: u64,
    /// The part that was left before it.
    pub left: Option<usize>,
    /// The part that holds this save alone.
    pub alone: Option<usize>,
}

impl Written {
    /// What follows from having written `frame`, in this order.
    pub fn orders(&self, frame: &Arc<Frame>) -> impl Iterator<Item = Order> {
        let left = self.left.map(Order::Settle);
        let lay = Order::Lay(frame.clone());
        left.into_iter()
            .chain([lay])
            .chain(self.alone.map(Order::Settle))
    }
}

pub struct Journal {
    place: Arc<dyn Place>,
    key: Vec<u8>,
    /// The numbers of its files.
    numbers: [u64; 3],
    halves: [Arc<dyn File>; 2],
    large: Option<Arc<dyn File>>,
    size: u64,
    half: usize,
    at: u64,
    /// What the saves in this half unpack to.
    unpacked: u64,
    free: Arc<Free>,
}

/// The name of a journal's file.
#[must_use]
pub fn name_of(number: u64) -> String {
    format!("journal-{number}")
}

/// The number of a journal's file of this name.
#[must_use]
pub fn number_of(name: &str) -> Option<u64> {
    name.strip_prefix("journal-")?.parse().ok()
}

/// A new file for half a journal. All its blocks are written once now, so that no save waits for the file system to find room
/// for it. `step` is told how many there are so far, and may end it.
pub fn blank(
    place: &dyn Place,
    name: &str,
    size: u64,
    step: impl Fn(u64) -> io::Result<()>,
) -> io::Result<Arc<dyn File>> {
    let zeros = Blocks::new((1 << 20).min(size as usize));
    let file = place.create(name, 0, true)?;
    let mut at = 0;
    while at < size {
        let part = (size - at).min(zeros.len() as u64);
        file.write_through(at, &zeros[..part as usize])?;
        at += part;
        step(at)?;
    }
    Ok(file)
}

impl Journal {
    /// A new journal, in files of these numbers.
    pub fn new(
        place: Arc<dyn Place>,
        numbers: [u64; 3],
        key: &str,
        size: u64,
        free: Arc<Free>,
    ) -> io::Result<Self> {
        let size = size.next_multiple_of(BLOCK as u64).max(BLOCK as u64);
        place.remove(&name_of(numbers[LARGE]))?;
        for number in &numbers[..2] {
            blank(&*place, &name_of(*number), size, |_| Ok(()))?;
        }
        Self::open(place, numbers, key, free)?
            .ok_or_else(|| io::Error::other("the new journal is not there"))
    }

    pub fn open(
        place: Arc<dyn Place>,
        numbers: [u64; 3],
        key: &str,
        free: Arc<Free>,
    ) -> io::Result<Option<Self>> {
        let open = |part: usize| place.open(&name_of(numbers[part]), true);
        let (Some(first), Some(second)) = (open(0)?, open(1)?) else {
            return Ok(None);
        };
        let size = first.size()?.min(second.size()?);
        Ok(Some(Self {
            large: open(LARGE)?,
            numbers,
            place,
            key: key.as_bytes().to_vec(),
            halves: [first, second],
            size,
            half: 0,
            at: 0,
            unpacked: 0,
            free,
        }))
    }

    /// Whether `frame` belongs into the other half. One that has a half for itself always finds room there.
    fn is_full_for(&self, frame: &Frame) -> bool {
        self.at + frame.blocks.len() as u64 > self.size
            || self.at > 0 && self.unpacked + frame.unpacked > self.size * UNPACKED
    }

    /// The part that has to be free before `frame` can be written.
    #[must_use]
    pub fn needs(&self, frame: &Frame) -> Option<usize> {
        let length = frame.blocks.len() as u64;
        let part = if length > self.size {
            LARGE
        } else if self.is_full_for(frame) {
            1 - self.half
        } else {
            return None;
        };
        self.free.held().held[part].then_some(part)
    }

    #[must_use]
    pub fn half_size(&self) -> u64 {
        self.size
    }

    /// From here on this part of the journal is written, in the file that is its own by now.
    fn begin_part(&mut self, part: usize) {
        let mut parts = self.free.held();
        parts.held[part] = true;
        let Some(Instead { number, file, .. }) = parts.instead[part].take() else {
            return;
        };
        self.numbers[part] = number;
        match file {
            Some(file) if part != LARGE => self.halves[part] = file,
            file => self.large = file,
        }
    }

    /// Writes a save down: once this returns, no power cut loses it. What it `needs` is free.
    pub fn write(&mut self, frame: &mut Frame) -> io::Result<Written> {
        let length = frame.blocks.len() as u64;
        let (mut left, mut alone) = (None, None);
        let (file, part, offset) = if length > self.size {
            self.begin_part(LARGE);
            let file = match &self.large {
                Some(file) => file.clone(),
                None => {
                    let made = self.place.create(&name_of(self.numbers[LARGE]), 0, true);
                    made.inspect_err(|_| self.free.free(LARGE, None))?
                }
            };
            self.large = Some(file.clone());
            alone = Some(LARGE);
            (file, LARGE, 0)
        } else {
            if self.is_full_for(frame) {
                left = Some(self.half);
                self.half = 1 - self.half;
                (self.at, self.unpacked) = (0, 0);
                self.begin_part(self.half);
            }
            let at = self.at;
            self.at += length;
            self.unpacked += frame.unpacked;
            (self.halves[self.half].clone(), self.half, at)
        };
        let number = self.numbers[part];
        let seal = self.seal(number, offset, &frame.blocks[..HEAD]);
        let end = frame.blocks.len();
        frame.blocks[end - SEAL..].copy_from_slice(&seal);
        if let Err(error) = file.write_through(offset, &frame.blocks) {
            if part == LARGE {
                // Nothing there counts, and nothing will be laid from it.
                self.free.free(LARGE, None);
            }
            if is_full(&error) {
                self.free.wants_room();
            }
            return Err(error);
        }
        Ok(Written {
            file,
            number,
            offset,
            left,
            alone,
        })
    }

    /// Old bytes lie behind the newest save, and among them what a guest had in its memory. The seal is made with the
    /// machine's token, which no guest knows: what a guest wrote is never read back as a save.
    fn seal(&self, number: u64, at: u64, head: &[u8]) -> [u8; SEAL] {
        let mut hash = Sha256::new();
        hash.update((self.key.len() as u64).to_le_bytes());
        hash.update(&self.key);
        hash.update(number.to_le_bytes());
        hash.update(at.to_le_bytes());
        hash.update(head);
        let mut seal = [0; SEAL];
        seal.copy_from_slice(&hash.finalize()[..SEAL]);
        seal
    }

    /// The saves in an unbroken row after `laid`, oldest first. The journal goes on after them: the parts that hold any are not
    /// free. `parts` names those that nothing else will free: once these saves are in the files for good, they are.
    pub fn read(&mut self, laid: At) -> anyhow::Result<(Vec<Frame>, Vec<usize>)> {
        let mut found = HashMap::new();
        let mut last = laid;
        for (part, file) in self.halves.iter().chain(&self.large).enumerate() {
            // What is found is said to be there for good, and a keeper that was killed may have left it on its way.
            file.sync()?;
            let size = file.size()? as usize / BLOCK * BLOCK;
            let mut all = Blocks::new(size);
            file.read_at(0, &mut all)?;
            let mut at = 0;
            while at < size {
                let Some(frame) = self.whole(part, at, &all) else {
                    at += BLOCK;
                    continue;
                };
                at += frame.blocks.len();
                last = last.max(frame.at);
                if frame.at > laid {
                    found.insert(frame.after, (part, frame));
                }
            }
        }
        let mut row = Vec::new();
        let mut newest = laid;
        let mut parts = Vec::new();
        let mut half = None;
        while let Some((part, frame)) = found.remove(&newest) {
            newest = frame.at;
            if part != LARGE {
                half = Some(part);
            }
            if !parts.contains(&part) {
                parts.push(part);
            }
            row.push(frame);
        }
        // A save is written only once the one before it is on the disk. So a power cut leaves none behind a gap: this is
        // damage, and what the gap held may have been confirmed.
        anyhow::ensure!(
            newest == last,
            "its journal has save {} of term {}, but the row of saves ends at {} of term {}: one between them is damaged",
            last.save,
            last.term,
            newest.save,
            newest.term
        );
        self.free.held().held = [false; 3];
        for part in &parts {
            self.free.held().held[*part] = true;
        }
        // The half with the last save is taken as full: the next one goes into the other, once that is free.
        (self.half, self.at) = half.map_or((0, 0), |half| (half, self.size));
        self.free.held().held[self.half] = true;
        parts.retain(|part| Some(*part) != half);
        Ok((row, parts))
    }

    fn whole(&self, part: usize, at: usize, all: &[u8]) -> Option<Frame> {
        let head = head(&all[at..]).ok()?;
        let length = HEAD.checked_add(usize::try_from(head.length).ok()?)?;
        let blocks = (length + SEAL).next_multiple_of(BLOCK);
        let bytes = all.get(at..at.checked_add(blocks)?)?;
        if bytes[blocks - SEAL..] != self.seal(self.numbers[part], at as u64, &bytes[..HEAD]) {
            return None;
        }
        Frame::of(&bytes[..length]).ok()
    }

    /// How full the half is that is written now, of a thousand, and whether the other one still waits to be free.
    #[must_use]
    pub fn filled(&self) -> (u64, bool) {
        let unpacked = self.unpacked * 1000 / (self.size * UNPACKED);
        (
            (self.at * 1000 / self.size).max(unpacked).min(1000),
            self.free.held().held[1 - self.half],
        )
    }

    /// How much of it holds saves that the files do not have for good yet.
    #[must_use]
    pub fn used(&self) -> u64 {
        let other = self.free.held().held[1 - self.half];
        self.at + if other { self.size } else { 0 }
    }
}
