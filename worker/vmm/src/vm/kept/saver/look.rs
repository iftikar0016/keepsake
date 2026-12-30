//! Whether the search for changes misses any, for tests: nothing here is done unless `Kept.looks_at` asks for it, and no worker
//! does.
//!
//! After a save some pages are compared with what they held before, in turn. One that differs was written since, so the next
//! save has to compare it. A full copy never shows that one was missed: it reads what the last save left, as the keepers have
//! it.
//!
//! None is reported that is right. A processor's page is in KVM's log before the write to it goes on, or is brought there from
//! the processor's own buffer once it stops, and what a device wrote is marked before it lets itself be shut: so by the time the
//! next save asks, with all of them standing still, whatever was seen written is known as written, even if it was written back
//! since.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::pages::{Finder, Memory};

#[derive(Clone, Default)]
pub struct Look {
    /// How many pages are looked at after each save: none unless a test asks for it.
    each: u64,
    /// How many were, in all.
    looked: Arc<AtomicU64>,
    /// Those that differed after the last save.
    written: Vec<u64>,
}

impl Look {
    pub fn new(each: u32) -> Self {
        Self {
            each: each.into(),
            ..Self::default()
        }
    }

    pub fn looked(&self) -> u64 {
        self.looked.load(Ordering::Relaxed)
    }

    /// To be called after save number `save` and before anything is watched again. The first page that the save missed is an
    /// error.
    pub fn after(&mut self, save: u64, memory: &Memory, finder: &Finder) -> Result<(), u64> {
        if self.each == 0 {
            return Ok(());
        }
        let missed = self.written.drain(..).find(|page| !finder.compares(*page));
        if let Some(missed) = missed {
            return Err(missed);
        }
        let pages = memory.pages();
        // Where the monitor before this one was, more or less.
        let from = save * self.each % pages;
        let all = (from..from + self.each.min(pages)).map(|page| page % pages);
        self.written
            .extend(all.filter(|page| memory.differs(*page)));
        self.looked.fetch_add(self.each, Ordering::Relaxed);
        Ok(())
    }

    /// A save failed, and what it compared goes into the next one in another way.
    pub fn forgets(&mut self) {
        self.written.clear();
    }
}
