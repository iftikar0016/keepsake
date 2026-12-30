//! The memory of a machine that runs elsewhere, or ran, laid into this vmm's: read from a keeper's file of it, and brought up
//! by every save that comes.
//!
//! The file is written on while it is read. That does no harm: a save says what is at a place, never what is different there,
//! so whatever was read too early or too late is right once every save after the reading began is laid (`wire.rs`). Only the
//! order counts: a save is never covered by what was read of the file. So what a save changes on a page that is not read yet
//! waits for that page.
//!
//! What is written here is not marked in the regions' bitmaps: the keepers have it.

use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use anyhow::Context;
use virtax_keeper::wire::{self, CHUNK, PAGE, PageHead, Save};
use vm_memory::{GuestMemoryBackend, GuestMemoryRegion};

use crate::vm::memory::GuestMemoryMmap;

/// How much of the memory a thread takes at a time. Read into a buffer that fits a processor's own cache, looked at there.
const PIECE: usize = 256 << 10;
/// More than these only wait for the memory itself.
const THREADS: usize = 8;
static ZEROS: [u8; PAGE] = [0; PAGE];

/// Regions of memory one after the other: their pages are numbered through all of them, as the keepers do.
struct Stretch {
    first: u64,
    pages: u64,
    guest: u64,
    host: usize,
}

pub struct Copy {
    guest: GuestMemoryMmap,
    stretches: Vec<Stretch>,
    pages: u64,
    /// The pages that may hold something else than zeros: one bit each.
    written: Vec<AtomicU64>,
    /// Those of them that the machine's processors do not have in their sight yet.
    dark: Vec<u64>,
    /// The first page that is still to be read from the file.
    next: u64,
    /// What saves say of pages from there on: which chunks, and a page with those in it.
    waiting: HashMap<u64, (u64, Box<[u8; PAGE]>)>,
}

impl Copy {
    pub fn new(guest: &GuestMemoryMmap) -> Self {
        let mut stretches = Vec::new();
        let mut pages = 0;
        for region in guest.iter() {
            stretches.push(Stretch {
                first: pages,
                pages: region.len() / PAGE as u64,
                guest: region.start_addr().0,
                host: region.as_ptr().addr(),
            });
            pages += region.len() / PAGE as u64;
        }
        let words = pages.div_ceil(64) as usize;
        Self {
            guest: guest.clone(),
            stretches,
            pages,
            written: (0..words).map(|_| AtomicU64::new(0)).collect(),
            dark: vec![0; words],
            next: 0,
            waiting: HashMap::new(),
        }
    }

    pub fn guest(&self) -> &GuestMemoryMmap {
        &self.guest
    }

    fn at(&self, page: u64) -> *mut u8 {
        let stretch = self
            .stretches
            .iter()
            .find(|stretch| page < stretch.first + stretch.pages)
            .unwrap_or(&self.stretches[0]);
        std::ptr::with_exposed_provenance_mut(stretch.host + (page - stretch.first) as usize * PAGE)
    }

    /// Notes that a page holds something from now on.
    fn write(&mut self, page: u64) {
        let (word, bit) = ((page / 64) as usize, 1 << (page % 64));
        if self.written[word].fetch_or(bit, Ordering::Relaxed) & bit == 0 {
            self.dark[word] |= bit;
        }
    }

    /// The whole file is to be read from the start.
    pub fn begin(&mut self) {
        self.next = 0;
        self.waiting.clear();
    }

    pub fn is_whole(&self) -> bool {
        self.next == self.pages
    }

    /// Reads on in `file`, at most `most` pages.
    pub fn read(&mut self, file: &File, most: u64) -> anyhow::Result<()> {
        let until = self.pages.min(self.next.saturating_add(most));
        let size = file.metadata()?.len();
        anyhow::ensure!(
            size == self.pages * PAGE as u64,
            "it holds {size} bytes, and the machine has {}",
            self.pages * PAGE as u64
        );
        let step = (PIECE / PAGE) as u64;
        let next = AtomicU64::new(self.next);
        let this = &*self;
        let work = || -> std::io::Result<Vec<(u64, u64)>> {
            let mut buffer = vec![0u8; PIECE];
            let mut new = Vec::new();
            loop {
                let from = next.fetch_add(step, Ordering::Relaxed);
                if from >= until {
                    return Ok(new);
                }
                let count = step.min(until - from);
                let buffer = &mut buffer[..count as usize * PAGE];
                file.read_exact_at(buffer, from * PAGE as u64)?;
                for (page, data) in (from..).zip(buffer.as_chunks::<PAGE>().0) {
                    let (word, bit) = ((page / 64) as usize, 1u64 << (page % 64));
                    // Pages of zeros take no memory if they are left alone, which is right unless something is there.
                    let was = this.written[word].load(Ordering::Relaxed) & bit != 0;
                    if *data == ZEROS && !was {
                        continue;
                    }
                    // SAFETY: a whole page of a region that is mapped as long as `guest` is, and this thread's alone: no
                    // processor of the machine runs and none of its devices is started.
                    unsafe {
                        std::ptr::copy_nonoverlapping(data.as_ptr(), this.at(page), PAGE);
                    }
                    if !was {
                        this.written[word].fetch_or(bit, Ordering::Relaxed);
                        match new.last_mut() {
                            Some((_, end)) if *end == page => *end += 1,
                            _ => new.push((page, page + 1)),
                        }
                    }
                }
            }
        };
        let threads = std::thread::available_parallelism().map_or(1, usize::from);
        let threads = threads
            .min(THREADS)
            .min((until - self.next).div_ceil(step) as usize);
        let new = std::thread::scope(|scope| {
            let working: Vec<_> = (0..threads).map(|_| scope.spawn(work)).collect();
            let mut new = Vec::new();
            for working in working {
                new.extend(
                    working
                        .join()
                        .map_err(|_| std::io::Error::other("a thread panicked"))??,
                );
            }
            Ok::<_, std::io::Error>(new)
        })
        .context("the file of the machine's memory cannot be read")?;
        for (from, to) in new {
            for page in from..to {
                self.dark[(page / 64) as usize] |= 1 << (page % 64);
            }
        }
        let from = std::mem::replace(&mut self.next, until);
        if !self.waiting.is_empty() {
            for page in from..until {
                if let Some((chunks, data)) = self.waiting.remove(&page) {
                    self.lay_waiting(page, chunks, &data);
                }
            }
        }
        Ok(())
    }

    fn lay_waiting(&mut self, page: u64, chunks: u64, data: &[u8; PAGE]) {
        self.write(page);
        let at = self.at(page);
        for chunk in (0..PAGE / CHUNK).filter(|chunk| chunks >> chunk & 1 != 0) {
            // SAFETY: a chunk within the page, whose memory is this thread's alone, as in `read`.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    data.as_ptr().add(chunk * CHUNK),
                    at.add(chunk * CHUNK),
                    CHUNK,
                );
            }
        }
    }

    /// Lays a save.
    pub fn lay(&mut self, save: &Save<'_>) -> anyhow::Result<()> {
        if save.head.wiped {
            // Whatever the file still has to say is older, or comes again as a save.
            self.wipe();
            self.waiting.clear();
            self.next = self.pages;
        }
        for block in save.blocks() {
            for (head, data) in block?.pages() {
                self.lay_page(head, data)?;
            }
        }
        Ok(())
    }

    fn lay_page(&mut self, head: PageHead, mut data: &[u8]) -> anyhow::Result<()> {
        let page = head.page;
        anyhow::ensure!(
            page < self.pages,
            "a save has a page past the end of memory"
        );
        if page >= self.next {
            let (chunks, waiting) = self
                .waiting
                .entry(page)
                .or_insert_with(|| (0, Box::new([0; PAGE])));
            *chunks |= head.chunks;
            wire::lay(waiting, head.chunks, data);
            return Ok(());
        }
        self.write(page);
        let at = self.at(page);
        let mut left = head.chunks;
        while left != 0 {
            let first = left.trailing_zeros() as usize;
            let count = (left >> first).trailing_ones() as usize;
            let (run, rest) = data.split_at(count * CHUNK);
            // SAFETY: the run lies within the page: a page has 64 chunks. Its memory is this thread's alone, as in `read`.
            unsafe {
                std::ptr::copy_nonoverlapping(run.as_ptr(), at.add(first * CHUNK), run.len());
            }
            data = rest;
            left &= !((u64::MAX >> (64 - count)) << first);
        }
        Ok(())
    }

    /// Makes all of it zeros. What the processors have in their sight stays there.
    fn wipe(&self) {
        let next = AtomicUsize::new(0);
        let threads = std::thread::available_parallelism().map_or(1, usize::from);
        std::thread::scope(|scope| {
            for _ in 0..threads.min(THREADS) {
                scope.spawn(|| {
                    loop {
                        let word = next.fetch_add(1, Ordering::Relaxed);
                        let Some(bits) = self.written.get(word) else {
                            return;
                        };
                        let mut bits = bits.load(Ordering::Relaxed);
                        while bits != 0 {
                            let page = word as u64 * 64 + u64::from(bits.trailing_zeros());
                            bits &= bits - 1;
                            // SAFETY: a whole page, this thread's alone, as in `read`.
                            unsafe { self.at(page).write_bytes(0, PAGE) };
                        }
                    }
                });
            }
        });
    }

    /// The next run of pages that are not in the processors' sight, at most `most` of them: where it is in the machine's
    /// memory, and its size. They count as in sight from then on.
    pub fn next_dark(&mut self, from: &mut u64, most: u64) -> Option<(u64, u64)> {
        let mut page = *from;
        while page < self.pages {
            let rest = self.dark[(page / 64) as usize] >> (page % 64);
            if rest != 0 {
                page += u64::from(rest.trailing_zeros());
                break;
            }
            page = (page / 64 + 1) * 64;
        }
        let stretch = self
            .stretches
            .iter()
            .find(|stretch| (stretch.first..stretch.first + stretch.pages).contains(&page))?;
        let last = page
            .saturating_add(most.max(1))
            .min(stretch.first + stretch.pages);
        let start = page;
        while page < last && self.dark[(page / 64) as usize] >> (page % 64) & 1 != 0 {
            self.dark[(page / 64) as usize] &= !(1 << (page % 64));
            page += 1;
        }
        *from = page;
        Some((
            stretch.guest + (start - stretch.first) * PAGE as u64,
            (page - start) * PAGE as u64,
        ))
    }

    /// The bytes on pages that hold something.
    pub fn bytes(&self) -> u64 {
        let pages: u32 = self
            .written
            .iter()
            .map(|word| word.load(Ordering::Relaxed).count_ones())
            .sum();
        u64::from(pages) * PAGE as u64
    }
}

#[cfg(test)]
mod tests {
    use virtax_keeper::wire::{At, Changes, HEAD, SaveHead};
    use vm_memory::{Bytes, GuestAddress};

    use super::*;

    const PAGES: usize = 600;

    struct Machine {
        memory: Vec<u8>,
        dice: u64,
        saves: u64,
    }

    impl Machine {
        fn roll(&mut self, most: u64) -> u64 {
            self.dice ^= self.dice << 13;
            self.dice ^= self.dice >> 7;
            self.dice ^= self.dice << 17;
            self.dice % most
        }

        /// Changes some pages, and makes the save that says so.
        fn save(&mut self, wiped: bool) -> Vec<u8> {
            if wiped {
                self.memory.fill(0);
            }
            let (mut heads, mut data) = (Vec::new(), Vec::new());
            for page in 0..PAGES {
                if self.roll(12) != 0 {
                    continue;
                }
                let chunks = self.roll(u64::MAX) & self.roll(u64::MAX);
                for chunk in (0..64).filter(|chunk| chunks >> chunk & 1 != 0) {
                    // Zeros too: a page may become empty again.
                    let byte = self.roll(4) as u8;
                    let at = page * PAGE + chunk * CHUNK;
                    self.memory[at..at + CHUNK].fill(byte);
                    data.extend_from_slice(&[byte; CHUNK]);
                }
                heads.push(PageHead {
                    page: page as u64,
                    chunks,
                });
            }
            self.saves += 1;
            let head = SaveHead {
                term: 1,
                after: At {
                    term: 1,
                    save: self.saves - 1,
                },
                wiped,
                ..SaveHead::default()
            };
            let mut changes = Changes::new(heads, data);
            changes.pack(0);
            wire::save(self.saves, &head, b"", &[changes], &[], &[])
        }
    }

    fn lay(copy: &mut Copy, frame: &[u8]) {
        copy.lay(&Save::read(&frame[HEAD..]).unwrap()).unwrap();
    }

    fn differs(copy: &Copy, memory: &[u8]) -> bool {
        let mut read = vec![0; memory.len()];
        let mut at = 0;
        for region in copy.guest.iter() {
            let size = region.len() as usize;
            let start = region.start_addr();
            copy.guest
                .read_slice(&mut read[at..at + size], start)
                .unwrap();
            at += size;
        }
        read != memory
    }

    /// The file is behind the saves, or before them, while it is read piece by piece; the machine is wiped now and then; and
    /// all of it begins anew over what is there. It ends exact each time, but not with a save left out, nor with the file laid
    /// over the saves.
    #[test]
    fn whatever_the_file_had_when_it_was_read_the_saves_after_it_make_it_exact() {
        let guest = GuestMemoryMmap::from_ranges(&[
            (GuestAddress(0), 130 * PAGE),
            (GuestAddress(1 << 32), (PAGES - 130) * PAGE),
        ])
        .unwrap();
        let mut machine = Machine {
            memory: vec![0; PAGES * PAGE],
            dice: 0x1234_5678_9abc_def1,
            saves: 0,
        };
        let mut copy = Copy::new(&guest);
        let mut noticed = [0; 2];
        for round in 0..200 {
            let file = tempfile::tempfile().unwrap();
            file.write_all_at(&machine.memory, 0).unwrap();
            copy.begin();
            let broken = round % 4;
            let mut frames = 0;
            while !copy.is_whole() || frames < 6 {
                let wiped = machine.roll(20) == 0;
                let frame = machine.save(wiped);
                if machine.roll(2) == 0 {
                    // The keeper is quick: the file has this save, and any part of the next.
                    file.write_all_at(&machine.memory, 0).unwrap();
                }
                frames += 1;
                if broken != 1 || frames != 5 {
                    lay(&mut copy, &frame);
                }
                let most = machine.roll(300);
                copy.read(&file, most).unwrap();
            }
            if broken == 2 {
                // As if what a save says of a page did not wait for that page.
                file.write_all_at(&vec![1; PAGES * PAGE], 0).unwrap();
                copy.begin();
                copy.next = copy.pages;
                let frame = machine.save(false);
                lay(&mut copy, &frame);
                copy.next = 0;
                copy.read(&file, u64::MAX).unwrap();
            }
            match broken {
                1 | 2 => noticed[broken - 1] += u32::from(differs(&copy, &machine.memory)),
                _ => assert!(!differs(&copy, &machine.memory), "round {round}"),
            }
        }
        assert!(noticed[0] > 25 && noticed[1] == 50, "{noticed:?}");
        for region in guest.iter() {
            use vm_memory::bitmap::Bitmap;
            let marked = |at: usize| region.bitmap().dirty_at(at);
            assert!(!(0..region.len() as usize).step_by(PAGE).any(marked));
        }
        // Each page that holds something is put in sight once.
        let (mut from, mut dark) = (0, 0);
        while let Some((_, size)) = copy.next_dark(&mut from, if dark == 0 { u64::MAX } else { 7 })
        {
            dark += size;
        }
        assert_eq!(dark, copy.bytes());
        assert!(copy.next_dark(&mut 0, 7).is_none());
    }
}
