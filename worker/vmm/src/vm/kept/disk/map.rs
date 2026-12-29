//! Which sectors of a disk were written: one bit each. A big disk's map takes room only where something was written.

use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

const WORDS: usize = 512;
/// How many sectors one piece of the map covers: 16 MiB of the disk.
const PIECE: u64 = WORDS as u64 * 64;

type Piece = Box<[AtomicU64; WORDS]>;

pub struct Map {
    pieces: Box<[OnceLock<Piece>]>,
    sectors: u64,
}

impl Map {
    pub fn new(sectors: u64) -> Self {
        Self {
            pieces: (0..sectors.div_ceil(PIECE))
                .map(|_| OnceLock::new())
                .collect(),
            sectors,
        }
    }

    /// Reads a map as a keeper writes it: 64-bit words, little-endian. A file shorter than the disk says nothing of the rest.
    pub fn read(file: &File, sectors: u64) -> std::io::Result<Self> {
        let map = Self::new(sectors);
        let bytes = PIECE / 8;
        let mut at = 0;
        // Holes are jumped over: the map of a big disk is mostly holes.
        while let Some(data) = next_data(file, at)? {
            let piece = data / bytes;
            let Some(place) = usize::try_from(piece)
                .ok()
                .and_then(|piece| map.pieces.get(piece))
            else {
                break;
            };
            let mut read = [0u8; WORDS * 8];
            let mut done = 0;
            while done < read.len() {
                match file.read_at(&mut read[done..], piece * bytes + done as u64)? {
                    0 => break,
                    more => done += more,
                }
            }
            let words = place.get_or_init(empty);
            for (word, bytes) in words.iter().zip(read.as_chunks::<8>().0) {
                word.store(u64::from_le_bytes(*bytes), Ordering::Relaxed);
            }
            at = (piece + 1) * bytes;
        }
        Ok(map)
    }

    pub fn copy(&self) -> Self {
        let copy = Self::new(self.sectors);
        for (from, to) in self.pieces.iter().zip(&copy.pieces) {
            if let Some(from) = from.get() {
                let to = to.get_or_init(empty);
                for (from, to) in from.iter().zip(to.iter()) {
                    to.store(from.load(Ordering::Acquire), Ordering::Relaxed);
                }
            }
        }
        copy
    }

    /// Marks `count` sectors from `at` on.
    pub fn set(&self, at: u64, count: u64) {
        let end = at.saturating_add(count).min(self.sectors);
        let mut at = at;
        while at < end {
            let bit = at % 64;
            let here = (64 - bit).min(end - at);
            let mask = (u64::MAX >> (64 - here)) << bit;
            self.pieces[(at / PIECE) as usize].get_or_init(empty)[(at % PIECE / 64) as usize]
                .fetch_or(mask, Ordering::Release);
            at += here;
        }
    }

    /// Whether the sector `at` is marked, and up to where, at most `end`, those after it are like it.
    pub fn run(&self, at: u64, end: u64) -> (bool, u64) {
        let end = end.min(self.sectors);
        let marked = self.word(at).is_some_and(|word| word >> (at % 64) & 1 != 0);
        let mut upto = at;
        while upto < end {
            let Some(word) = self.word(upto) else {
                if marked {
                    break;
                }
                upto = (upto / PIECE + 1) * PIECE;
                continue;
            };
            let other = if marked { !word } else { word } >> (upto % 64);
            if other != 0 {
                upto += u64::from(other.trailing_zeros());
                break;
            }
            upto = (upto / 64 + 1) * 64;
        }
        (marked, upto.min(end))
    }

    fn word(&self, at: u64) -> Option<u64> {
        self.pieces
            .get((at / PIECE) as usize)?
            .get()
            .map(|piece| piece[(at % PIECE / 64) as usize].load(Ordering::Acquire))
    }
}

fn empty() -> Piece {
    Box::new([const { AtomicU64::new(0) }; WORDS])
}

/// Where the next bytes that are not a hole start, at `at` or after it.
fn next_data(file: &File, at: u64) -> std::io::Result<Option<u64>> {
    let at = libc::off_t::try_from(at).map_err(std::io::Error::other)?;
    // SAFETY: lseek takes an open descriptor and plain numbers.
    let found = unsafe { libc::lseek(file.as_raw_fd(), at, libc::SEEK_DATA) };
    if found >= 0 {
        return Ok(u64::try_from(found).ok());
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::ENXIO) => Ok(None),
        _ => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_are_found_as_they_were_marked_across_words_and_pieces() {
        let sectors = 3 * PIECE + 100;
        let map = Map::new(sectors);
        assert_eq!(map.run(0, sectors), (false, sectors));
        for (at, count) in [(3, 1), (60, 10), (PIECE - 5, 70), (sectors - 1, 1)] {
            map.set(at, count);
        }
        let mut runs = Vec::new();
        let mut at = 0;
        while at < sectors {
            let (marked, end) = map.run(at, sectors);
            assert!(end > at);
            if marked {
                runs.push((at, end - at));
            }
            at = end;
        }
        assert_eq!(runs, [(3, 1), (60, 10), (PIECE - 5, 70), (sectors - 1, 1)]);
        assert_eq!(map.run(61, 65), (true, 65), "no further than asked");
        assert_eq!(map.copy().run(60, sectors), (true, 70));
    }

    #[test]
    fn a_map_is_read_from_a_file_with_holes_and_one_cut_short() {
        let file = tempfile::tempfile().unwrap();
        file.write_all_at(&0b1010u64.to_le_bytes(), 2 * PIECE / 8)
            .unwrap();
        let map = Map::read(&file, 4 * PIECE).unwrap();
        assert_eq!(map.run(0, u64::MAX), (false, 2 * PIECE + 1));
        assert_eq!(map.run(2 * PIECE + 1, u64::MAX), (true, 2 * PIECE + 2));
        assert_eq!(map.run(2 * PIECE + 3, u64::MAX), (true, 2 * PIECE + 4));
        assert_eq!(map.run(2 * PIECE + 4, u64::MAX), (false, 4 * PIECE));
    }
}
