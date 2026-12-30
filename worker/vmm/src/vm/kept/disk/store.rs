//! What a protected machine wrote since it began to be kept: here in a file of this vmm's own, and, for one that goes on
//! from a save, in what a keeper handed over.

use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::Context;

use super::map::Map;
use super::{SECTOR, Written};
use crate::vm::kept::gate::Write;

/// How much a disk may change for one save, by what is written to it and by what is read from it into the machine's memory:
/// past that its requests wait for the save after. So a save stays small however much a program moves, and whoever hears from
/// another one does not wait long behind it.
pub const CHANGES_MOST: usize = 1 << 20;
/// The same while the machine only begins to be protected, and nobody waits for a save.
const OPEN_MOST: usize = 256 << 20;
/// How much may be written while the machine attempts something, which no save has until it is over. What it writes is in its
/// memory too as a rule, and one save has to have both (`wire::MOST`). What it reads is only in its memory.
const ATTEMPT_MOST: usize = 512 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    Scratch,
    Kept,
    Volume,
}

pub struct Store {
    pub sectors: u64,
    scratch: File,
    /// The sectors that are in `scratch`.
    map: Map,
    kept: Option<(File, Map)>,
    told: Mutex<Told>,
    changed: Condvar,
    /// The runs of sectors being written into `scratch` now: two writes of the same sectors go in there one after the other,
    /// in the order the save has them.
    laying: Mutex<Vec<(u64, u64)>>,
    laid: Condvar,
}

#[derive(Default)]
struct Told {
    /// For the next save, oldest first. One that a later one covers whole is empty.
    writes: Vec<Write>,
    places: HashMap<(u64, usize), usize>,
    /// How much was written since the last save, and how much was read.
    bytes: usize,
    read: usize,
    /// The machine attempts something.
    attempts: bool,
    confirmed: u64,
    back: Option<Back>,
    /// How many ways back were begun.
    backs: u64,
}

/// The way back into the volume, begun while the machine goes on.
struct Back {
    number: u64,
    /// All that was written before it began is in the volume.
    through: bool,
    /// The sectors written since it began.
    since: Map,
    /// The first save sealed since: it and those before it have all that was written before.
    first: Option<u64>,
}

/// A run of sectors that is in the scratch and in no save yet. Dropped, it is told to the next save, whatever became of the
/// request: what the machine can read here must be what a keeper has.
pub struct Laid<'a> {
    store: &'a Store,
    sector: u64,
    end: u64,
    data: Vec<u8>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn handed_over(data: &Path, map: &Path, sectors: u64) -> anyhow::Result<(File, Map)> {
    let open =
        |path: &Path| File::open(path).with_context(|| format!("cannot open {}", path.display()));
    Ok((open(data)?, Map::read(&open(map)?, sectors)?))
}

impl Store {
    pub fn open(written: &Written, sectors: u64) -> anyhow::Result<Self> {
        let path = &written.scratch;
        let scratch = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .with_context(|| format!("cannot make {}", path.display()))?;
        // Nobody else reads it, and it ends with this vmm, however that ends.
        std::fs::remove_file(path).with_context(|| format!("cannot unlink {}", path.display()))?;
        scratch.set_len(sectors * SECTOR)?;
        let kept = written
            .kept
            .as_ref()
            .map(|(data, map)| handed_over(data, map, sectors))
            .transpose()?;
        Ok(Self::of(scratch, kept, sectors))
    }

    /// Only what a keeper handed over, to be read.
    pub fn handed_over(data: &Path, map: &Path, sectors: u64) -> anyhow::Result<Self> {
        let kept = handed_over(data, map, sectors)?;
        let none = File::open("/dev/null")?;
        Ok(Self::of(none, Some(kept), sectors))
    }

    fn of(scratch: File, kept: Option<(File, Map)>, sectors: u64) -> Self {
        Self {
            sectors,
            scratch,
            map: Map::new(sectors),
            kept,
            told: Mutex::default(),
            changed: Condvar::new(),
            laying: Mutex::default(),
            laid: Condvar::new(),
        }
    }

    /// Where the sector `at` is to be read, and up to where, at most `end`, those after it are too.
    pub fn place(&self, at: u64, end: u64) -> (Place, u64) {
        let (here, upto) = self.map.run(at, end);
        if here {
            return (Place::Scratch, upto);
        }
        match &self.kept {
            None => (Place::Volume, upto),
            Some((_, map)) => match map.run(at, upto) {
                (true, upto) => (Place::Kept, upto),
                (false, upto) => (Place::Volume, upto),
            },
        }
    }

    /// Reads whole sectors from `at` on, all of which are in `place`.
    pub fn read(&self, place: Place, at: u64, into: &mut [u8]) -> std::io::Result<()> {
        match (place, &self.kept) {
            (Place::Scratch, _) => read_or_zeroes(&self.scratch, into, at * SECTOR),
            (Place::Kept, Some((data, _))) => read_or_zeroes(data, into, at * SECTOR),
            _ => Err(std::io::Error::other("only the volume has these sectors")),
        }
    }

    /// Whether the next save has room for more that the disk changes. With `open` it is one of a machine that only begins to
    /// be protected.
    pub fn has_room(&self, open: bool) -> bool {
        let told = locked(&self.told);
        if told.attempts {
            return told.bytes < ATTEMPT_MOST;
        }
        told.bytes + told.read < if open { OPEN_MOST } else { CHANGES_MOST }
    }

    pub fn attempts(&self, on: bool) {
        locked(&self.told).attempts = on;
        self.changed.notify_all();
    }

    /// Whether an attempt wrote more than it may.
    pub fn is_full(&self) -> bool {
        let told = locked(&self.told);
        told.attempts && told.bytes >= ATTEMPT_MOST
    }

    /// So much was read into the machine's memory: the next save has it.
    pub fn filled(&self, bytes: usize) {
        locked(&self.told).read += bytes;
    }

    /// Waits a moment for a save to be sealed or confirmed.
    pub fn wait(&self) {
        let told = locked(&self.told);
        drop(self.changed.wait_timeout(told, Duration::from_millis(20)));
    }

    /// Puts whole sectors into the scratch. No save has them, and nothing says they are written, until they are told.
    pub fn lay(&self, sector: u64, data: Vec<u8>) -> std::io::Result<Laid<'_>> {
        let end = sector + data.len() as u64 / SECTOR;
        let mut laying = locked(&self.laying);
        while laying.iter().any(|(from, to)| sector < *to && *from < end) {
            laying = self
                .laid
                .wait(laying)
                .unwrap_or_else(PoisonError::into_inner);
        }
        laying.push((sector, end));
        drop(laying);
        let laid = Laid {
            store: self,
            sector,
            end,
            data,
        };
        let mut done = 0;
        while done < laid.data.len() {
            let at = sector * SECTOR + done as u64;
            match self.scratch.write_at(&laid.data[done..], at) {
                Ok(0) => return laid.cut_off(done, std::io::ErrorKind::WriteZero.into()),
                Ok(more) => done += more,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => return laid.cut_off(done, error),
            }
        }
        Ok(laid)
    }

    fn tell(&self, sector: u64, data: Vec<u8>) {
        let length = data.len();
        let told = &mut *locked(&self.told);
        told.bytes += length;
        // Dropping the older one keeps the order: the later one covers all of it.
        if let Some(before) = told.places.insert((sector, length), told.writes.len()) {
            told.writes[before].data = Vec::new();
            told.bytes -= length;
        }
        told.writes.push(Write {
            disk: 0,
            sector,
            data,
        });
        let count = length as u64 / SECTOR;
        self.map.set(sector, count);
        if let Some(back) = &told.back {
            back.since.set(sector, count);
        }
    }

    /// Everything told since the save before, for the save `save`.
    pub fn seal(&self, save: u64) -> Vec<Write> {
        let mut told = locked(&self.told);
        (told.bytes, told.read) = (0, 0);
        if let Some(back) = &mut told.back {
            back.first.get_or_insert(save);
        }
        let mut writes = std::mem::take(&mut told.writes);
        if told.places.len() < writes.len() {
            writes.retain(|write| !write.data.is_empty());
        }
        told.places.clear();
        drop(told);
        self.changed.notify_all();
        writes
    }

    pub fn confirmed(&self, save: u64) {
        let mut told = locked(&self.told);
        told.confirmed = told.confirmed.max(save);
        drop(told);
        self.changed.notify_all();
    }

    /// The next run of written sectors, at `from` or after it, at most `most` of them, all in one place.
    pub fn next_written(&self, from: u64, most: u64) -> Option<(Place, u64, u64)> {
        let mut at = from;
        while at < self.sectors {
            match self.place(at, self.sectors) {
                (Place::Volume, upto) => at = upto,
                (place, upto) => return Some((place, at, upto.min(at + most))),
            }
        }
        None
    }

    /// Begins the way back while the machine goes on: what is written from now on is noted by itself. Returns its number, and
    /// what was written before, since the machine began to be kept.
    pub fn begin_back(&self) -> (u64, Map) {
        let mut told = locked(&self.told);
        told.backs += 1;
        let number = told.backs;
        told.back = Some(Back {
            number,
            through: false,
            since: Map::new(self.sectors),
            first: None,
        });
        // What a keeper handed over is as much missing in the volume as what this vmm wrote.
        let before = Map::new(self.sectors);
        let mut at = 0;
        while let Some((_, start, upto)) = self.next_written(at, self.sectors) {
            before.set(start, upto - start);
            at = upto;
        }
        (number, before)
    }

    /// What was written before the way back of this number began is in the volume.
    pub fn back_is_through(&self, number: u64) {
        if let Some(back) = &mut locked(&self.told).back
            && back.number == number
        {
            back.through = true;
        }
    }

    /// Whether everything written before the way back began is in a confirmed save.
    pub fn back_confirmed(&self) -> bool {
        let told = locked(&self.told);
        let first = told.back.as_ref().and_then(|back| back.first);
        first.is_some_and(|first| told.confirmed >= first)
    }

    /// What was written since the way back began, if all from before is in the volume: `None` when it is not.
    pub fn since(&self) -> Option<Map> {
        locked(&self.told)
            .back
            .as_ref()
            .filter(|back| back.through)
            .map(|back| back.since.copy())
    }

    /// The way back was given up: the next begins afresh.
    pub fn give_up_back(&self) {
        locked(&self.told).back = None;
    }
}

impl Laid<'_> {
    /// Only the first `done` bytes are in the scratch: the machine may read those, so they are told all the same.
    fn cut_off<T>(mut self, done: usize, error: std::io::Error) -> std::io::Result<T> {
        self.data.truncate(done / SECTOR as usize * SECTOR as usize);
        Err(error)
    }

    /// The sectors are written: the next save has them, and whoever reads them finds them.
    pub fn tell(self) {}
}

impl Drop for Laid<'_> {
    fn drop(&mut self) {
        let data = std::mem::take(&mut self.data);
        if !data.is_empty() {
            self.store.tell(self.sector, data);
        }
        let mut laying = locked(&self.store.laying);
        laying.retain(|run| *run != (self.sector, self.end));
        drop(laying);
        self.store.laid.notify_all();
    }
}

/// A sparse file may end before the disk does: the rest is zeroes.
fn read_or_zeroes(file: &File, mut into: &mut [u8], mut at: u64) -> std::io::Result<()> {
    while !into.is_empty() {
        match file.read_at(into, at) {
            Ok(0) => {
                into.fill(0);
                return Ok(());
            }
            Ok(read) => {
                into = &mut into[read..];
                at += read as u64;
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::os::fd::{AsRawFd, FromRawFd};

    use super::*;

    /// A write that fails half-way has changed what the machine reads: the next save must have just that.
    #[test]
    fn what_a_failed_write_did_leave_is_in_the_next_save() {
        // Its second page has no room, as on a disk that is full.
        // SAFETY: a new descriptor of our own, from a name that outlives the call.
        let scratch = unsafe {
            File::from_raw_fd(libc::memfd_create(
                c"scratch".as_ptr(),
                libc::MFD_ALLOW_SEALING,
            ))
        };
        scratch.set_len(4096).unwrap();
        // SAFETY: a plain call on an open descriptor.
        let sealed =
            unsafe { libc::fcntl(scratch.as_raw_fd(), libc::F_ADD_SEALS, libc::F_SEAL_GROW) };
        assert_eq!(sealed, 0);
        let store = Store::of(scratch, None, 64);
        store.lay(0, vec![1; 4096]).unwrap().tell();
        assert_eq!(store.seal(1).len(), 1);
        assert!(store.lay(4, vec![2; 4096]).is_err());
        let mut kept = vec![1; 4096];
        for write in store.seal(2) {
            kept[(write.sector * SECTOR) as usize..][..write.data.len()]
                .copy_from_slice(&write.data);
        }
        let mut reads = vec![0; 4096];
        store.read(Place::Scratch, 0, &mut reads).unwrap();
        assert!(reads == kept, "the machine reads what no save has");
        assert_eq!(store.place(8, 64), (Place::Volume, 64));
    }
}
