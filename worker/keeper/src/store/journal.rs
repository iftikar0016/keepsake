//! The journal: every save as the frame it came in, on the disk before anybody is told that the keeper has it.
//!
//! Two halves are used in turn. While one fills, what the other holds is brought into the machine's files, and then it is
//! free again. A save larger than a half has a file of its own. Each save begins at a block of its own, so that the blocks
//! of one that was confirmed are never written again while they count.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use sha2::{Digest, Sha256};

use super::Order;
use crate::disk::{BLOCK, Blocks, File, Place, is_full};
use crate::wire::{At, Broken, HEAD, Head, Kind, Save};

/// The place in [`Free`] of the file for saves larger than a half.
const LARGE: usize = 2;
const NAMES: [&str; 3] = ["journal-0", "journal-1", "journal-large"];
/// After each frame, at the end of its last block.
const SEAL: usize = 16;

/// A save as it came, in memory that can be written to the disk as it is.
pub struct Frame {
    blocks: Blocks,
    length: usize,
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
        let head = head(&blocks)?;
        let length = HEAD + usize::try_from(head.length).map_err(|_| Broken::Body)?;
        if head.kind != Kind::Save || length + SEAL > blocks.len() {
            return Err(Broken::NoFrame);
        }
        head.holds(&blocks[HEAD..length])?;
        let said = Save::read(&blocks[HEAD..length])?.head;
        Ok(Self {
            at: At {
                term: said.term,
                save: head.number,
            },
            after: said.after,
            blocks,
            length,
        })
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
pub struct Free(Mutex<([bool; 3], bool)>, Condvar);

impl Default for Free {
    fn default() -> Self {
        Self(Mutex::new(([true, false, false], false)), Condvar::new())
    }
}

impl Free {
    fn held(&self) -> MutexGuard<'_, ([bool; 3], bool)> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn free(&self, part: usize) {
        self.held().0[part] = false;
        self.1.notify_all();
    }

    /// Nothing will ever be free again: the disk failed, or the machine is dropped.
    pub fn stop(&self) {
        self.held().1 = true;
        self.1.notify_all();
    }

    /// Does `what`. Where only room is wanting it does it again until there is some: until then what it would have written is
    /// in the journal, and no part of that is freed.
    pub fn once_there_is_room(&self, mut what: impl FnMut() -> io::Result<()>) -> io::Result<()> {
        let mut said = false;
        loop {
            match what() {
                Err(error) if is_full(&error) && !self.held().1 => {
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
        while held.0[part] && !held.1 {
            held = self.1.wait(held).unwrap_or_else(PoisonError::into_inner);
        }
        !held.1
    }
}

/// What is to be laid into the files for good, around the save that was just written.
#[derive(Debug, Clone, Copy, Default)]
pub struct Written {
    /// The part that was left before it.
    pub left: Option<usize>,
    /// The part that holds this save alone.
    pub alone: Option<usize>,
}

impl Written {
    /// What follows from having written `frame`, in this order.
    pub fn orders(self, frame: &Arc<Frame>) -> impl Iterator<Item = Order> {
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
    halves: [Arc<dyn File>; 2],
    large: Option<Arc<dyn File>>,
    size: u64,
    half: usize,
    at: u64,
    free: Arc<Free>,
}

impl Journal {
    /// A new journal. All its blocks are written once now, so that no save waits for the file system to find room for it.
    pub fn new(place: Arc<dyn Place>, key: &str, size: u64, free: Arc<Free>) -> io::Result<Self> {
        let size = size.next_multiple_of(BLOCK as u64).max(BLOCK as u64);
        let zeros = Blocks::new((1 << 20).min(size as usize));
        place.remove(NAMES[LARGE])?;
        for name in &NAMES[..2] {
            let file = place.create(name, 0, true)?;
            let mut at = 0;
            while at < size {
                let part = (size - at).min(zeros.len() as u64);
                file.write_through(at, &zeros[..part as usize])?;
                at += part;
            }
        }
        Self::open(place, key, free)?
            .ok_or_else(|| io::Error::other("the new journal is not there"))
    }

    pub fn open(place: Arc<dyn Place>, key: &str, free: Arc<Free>) -> io::Result<Option<Self>> {
        let (Some(first), Some(second)) =
            (place.open(NAMES[0], true)?, place.open(NAMES[1], true)?)
        else {
            return Ok(None);
        };
        let size = first.size()?.min(second.size()?);
        Ok(Some(Self {
            large: place.open(NAMES[LARGE], true)?,
            place,
            key: key.as_bytes().to_vec(),
            halves: [first, second],
            size,
            half: 0,
            at: 0,
            free,
        }))
    }

    /// The part that has to be free before `frame` can be written.
    #[must_use]
    pub fn needs(&self, frame: &Frame) -> Option<usize> {
        let length = frame.blocks.len() as u64;
        let part = if length > self.size {
            LARGE
        } else if self.at + length > self.size {
            1 - self.half
        } else {
            return None;
        };
        self.free.held().0[part].then_some(part)
    }

    /// Writes a save down: once this returns, no power cut loses it. What it `needs` is free.
    pub fn write(&mut self, frame: &mut Frame) -> io::Result<Written> {
        let length = frame.blocks.len() as u64;
        let mut written = Written::default();
        let (file, part, at) = if length > self.size {
            let file = match &self.large {
                Some(file) => file.clone(),
                None => self.place.create(NAMES[LARGE], 0, true)?,
            };
            self.large = Some(file.clone());
            self.free.held().0[LARGE] = true;
            written.alone = Some(LARGE);
            (file, LARGE, 0)
        } else {
            if self.at + length > self.size {
                written.left = Some(self.half);
                self.half = 1 - self.half;
                self.at = 0;
                self.free.held().0[self.half] = true;
            }
            let at = self.at;
            self.at += length;
            (self.halves[self.half].clone(), self.half, at)
        };
        let seal = self.seal(part, at, &frame.blocks[..HEAD]);
        let end = frame.blocks.len();
        frame.blocks[end - SEAL..].copy_from_slice(&seal);
        if let Err(error) = file.write_through(at, &frame.blocks) {
            if part == LARGE {
                // Nothing there counts, and nothing will be laid from it.
                self.free.free(LARGE);
            }
            return Err(error);
        }
        Ok(written)
    }

    /// Old bytes lie behind the newest save, and among them what a guest had in its memory. The seal is made with the
    /// machine's token, which no guest knows: what a guest wrote is never read back as a save.
    fn seal(&self, part: usize, at: u64, head: &[u8]) -> [u8; SEAL] {
        let mut hash = Sha256::new();
        hash.update((self.key.len() as u64).to_le_bytes());
        hash.update(&self.key);
        hash.update([part as u8]);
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
        self.free.held().0 = [false; 3];
        for part in &parts {
            self.free.held().0[*part] = true;
        }
        // The half with the last save is taken as full: the next one goes into the other, once that is free.
        (self.half, self.at) = half.map_or((0, 0), |half| (half, self.size));
        self.free.held().0[self.half] = true;
        parts.retain(|part| Some(*part) != half);
        Ok((row, parts))
    }

    fn whole(&self, part: usize, at: usize, all: &[u8]) -> Option<Frame> {
        let head = head(&all[at..]).ok()?;
        let length = HEAD.checked_add(usize::try_from(head.length).ok()?)?;
        let blocks = (length + SEAL).next_multiple_of(BLOCK);
        let bytes = all.get(at..at.checked_add(blocks)?)?;
        if bytes[blocks - SEAL..] != self.seal(part, at as u64, &bytes[..HEAD]) {
            return None;
        }
        Frame::of(&bytes[..length]).ok()
    }

    /// How full the half is that is written now, of a thousand, and whether the other one still waits to be free.
    #[must_use]
    pub fn filled(&self) -> (u64, bool) {
        (
            self.at * 1000 / self.size,
            self.free.held().0[1 - self.half],
        )
    }

    /// How much of it holds saves that the files do not have for good yet.
    #[must_use]
    pub fn used(&self) -> u64 {
        let other = self.free.held().0[1 - self.half];
        self.at + if other { self.size } else { 0 }
    }
}
