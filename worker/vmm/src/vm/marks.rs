//! Which pages of the machine's memory the monitor itself wrote.
//!
//! KVM's log of written pages has only what the processors write, and a save of a protected machine needs both. The marks are
//! looked at in every save while the machine stands still, and there are few of them. So the words that have any are marked as
//! well, and only those are looked at, however large the memory is.

use std::sync::atomic::{AtomicU64, Ordering};

use vm_memory::bitmap::{Bitmap, NewBitmap, RefSlice, WithBitmapSlice};

const PAGE: usize = 4096;

/// A bit for each page, and a bit for each word of those.
#[derive(Debug, Default)]
pub struct Marks {
    pages: Vec<AtomicU64>,
    words: Vec<AtomicU64>,
}

impl Marks {
    /// Hands each word that has marks to `with`, with its number, and clears it. Whoever marks a page meanwhile is found now or
    /// the next time: the page is marked before its word, and the word is cleared before its pages.
    pub fn take(&self, mut with: impl FnMut(usize, u64)) {
        for (place, word) in self.words.iter().enumerate() {
            if word.load(Ordering::SeqCst) == 0 {
                continue;
            }
            let mut marked = word.swap(0, Ordering::SeqCst);
            while marked != 0 {
                let number = place * 64 + marked.trailing_zeros() as usize;
                marked &= marked - 1;
                let pages = self.pages[number].swap(0, Ordering::SeqCst);
                if pages != 0 {
                    with(number, pages);
                }
            }
        }
    }

    pub fn reset(&self) {
        self.take(|_, _| ());
    }
}

impl<'a> WithBitmapSlice<'a> for Marks {
    type S = RefSlice<'a, Self>;
}

impl Bitmap for Marks {
    fn mark_dirty(&self, offset: usize, len: usize) {
        let Some(last) = len.checked_sub(1) else {
            return;
        };
        for page in offset / PAGE..=offset.saturating_add(last) / PAGE {
            // Beyond the end there is nothing to mark, as with vm-memory's own.
            let Some(pages) = self.pages.get(page / 64) else {
                return;
            };
            pages.fetch_or(1 << (page % 64), Ordering::SeqCst);
            let (word, bit) = (&self.words[page / 4096], 1 << (page / 64 % 64));
            if word.load(Ordering::SeqCst) & bit == 0 {
                word.fetch_or(bit, Ordering::SeqCst);
            }
        }
    }

    fn dirty_at(&self, offset: usize) -> bool {
        let page = offset / PAGE;
        self.pages
            .get(page / 64)
            .is_some_and(|pages| pages.load(Ordering::SeqCst) >> (page % 64) & 1 != 0)
    }

    fn slice_at(&self, offset: usize) -> RefSlice<'_, Self> {
        RefSlice::new(self, offset)
    }
}

impl NewBitmap for Marks {
    fn with_len(len: usize) -> Self {
        let words = len.div_ceil(PAGE).div_ceil(64);
        let zeros = |count: usize| (0..count).map(|_| AtomicU64::new(0)).collect();
        Self {
            pages: zeros(words),
            words: zeros(words.div_ceil(64)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn taken(marks: &Marks) -> Vec<usize> {
        let mut pages = Vec::new();
        marks.take(|word, bits| {
            pages.extend(
                (0..64)
                    .filter(|bit| bits >> bit & 1 != 0)
                    .map(|bit| word * 64 + bit),
            );
        });
        pages
    }

    #[test]
    fn what_was_written_is_found_once_wherever_it_is() {
        // Its last word of words is not whole.
        let marks = Marks::with_len((3 * 4096 + 100) * PAGE);
        marks.mark_dirty(PAGE - 1, 2);
        marks.mark_dirty(70 * PAGE, 0);
        marks.mark_dirty(4096 * PAGE + 5, 1);
        marks.mark_dirty((3 * 4096 + 99) * PAGE, 10 * PAGE);
        assert!(marks.dirty_at(0) && marks.dirty_at(PAGE) && !marks.dirty_at(2 * PAGE));
        assert_eq!(taken(&marks)[..3], [0, 1, 4096]);
        assert_eq!(taken(&marks), Vec::<usize>::new());
        assert!(!marks.dirty_at(0));
        marks.slice_at(8 * PAGE).mark_dirty(PAGE, 1);
        assert_eq!(taken(&marks), [9]);
    }

    /// Marks and takes at the same time lose nothing.
    #[test]
    fn a_mark_made_while_they_are_taken_is_not_lost() {
        const PAGES: usize = 5000;
        let marks = Marks::with_len(PAGES * PAGE);
        let mut times = vec![0u32; PAGES];
        std::thread::scope(|scope| {
            let marking = scope.spawn(|| {
                for round in 0..200 {
                    (0..PAGES)
                        .for_each(|page| marks.mark_dirty((page * 7 + round) % PAGES * PAGE, 1));
                }
            });
            while !marking.is_finished() {
                taken(&marks).into_iter().for_each(|page| times[page] += 1);
            }
            marking.join().unwrap();
        });
        let left = taken(&marks);
        assert!(left.iter().all(|page| *page < PAGES));
        left.into_iter().for_each(|page| times[page] += 1);
        assert!(times.iter().all(|times| *times > 0));
        assert!((0..PAGES).all(|page| !marks.dirty_at(page * PAGE)));
    }
}
