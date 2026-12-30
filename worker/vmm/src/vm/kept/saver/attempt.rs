//! A change to the machine that happens whole or never did.
//!
//! From its begin to its end no save is taken, whoever asks for one, so nothing the machine says meanwhile is let go and no
//! keeper hears of it (`links::Trying`). If it is to count, one save has all of it and is closed as any other. If not, this vmm
//! ends as one that is killed, and the machine goes on from the save before, by the way it takes then.

use std::sync::Arc;
use std::time::Duration;

use super::links::Links;
use super::{Bell, Device, Saver};

/// So long the save before is waited for.
const BEGINS: Duration = Duration::from_secs(5);
/// So long whoever hears that it failed has to hear it, before this vmm ends.
const HEARD: Duration = Duration::from_millis(20);
/// The same, if nobody says that it was heard.
pub const UNHEARD: Duration = Duration::from_secs(1);

/// An attempt that is under way. Dropped without `counts`, it never was.
pub struct Attempt {
    links: Arc<Links>,
    devices: Arc<Vec<Device>>,
    bell: Bell,
    /// Nothing is to be undone any more.
    over: bool,
}

/// What became of an attempt that was to count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Counts {
    /// Two keepers have all of it.
    Yes,
    /// None of it: why.
    No(String),
    /// Its save is on its way, and nobody has said yet that it arrived.
    Unknown,
}

impl Saver {
    /// Begins an attempt. Nothing of it may be done before `Attempt::begins`.
    pub fn tries(&self) -> anyhow::Result<Attempt> {
        self.links.tries()?;
        Ok(Attempt {
            links: self.links.clone(),
            devices: self.links.devices(),
            bell: self.bell.clone(),
            over: false,
        })
    }

    /// Ends the attempt that is under way, if there is one, and this vmm with it.
    pub(super) fn gives_way(&self, why: &str) {
        if self.links.fails(why) {
            std::thread::sleep(UNHEARD);
            falls_back();
        }
    }
}

impl Attempt {
    /// Waits until the save before is confirmed and all it has is let go. If that takes too long the machine goes on as if
    /// nobody had asked.
    pub fn begins(mut self) -> anyhow::Result<Self> {
        let before = self.links.taken().save;
        if !self.links.is_out(before, BEGINS) {
            self.never_began();
            anyhow::bail!(
                "two keepers did not have the machine as it was before within {BEGINS:?}: nothing was attempted"
            );
        }
        self.tell(true);
        Ok(self)
    }

    /// Nothing was asked of the machine yet: it goes on being saved.
    pub fn never_began(&mut self) {
        self.tell(false);
        // What it did meanwhile it did by itself, and any save may have it: one that had to have all of it might never be
        // taken, with two keepers away. If none can be any more, this ends as any other attempt.
        self.over = self.links.never_tried();
        self.bell.ring();
    }

    fn tell(&self, on: bool) {
        for device in self.devices.iter() {
            device.kept.attempts(on);
        }
    }

    /// Why it can count no more, if so.
    pub fn failed(&self) -> Option<String> {
        if self.devices.iter().any(|device| device.kept.is_full()) {
            self.links.fails(super::TOO_MUCH);
        }
        self.links.failed()
    }

    /// Has it count: takes the save that has all of it, and waits until two keepers have that and everything held back is let
    /// go.
    pub fn counts(&mut self, within: Duration) -> Counts {
        // Before a save may be taken: the devices hold back for that one again.
        self.tell(false);
        let save = match self.failed().map_or_else(|| self.links.counts(), Err) {
            Ok(save) => save,
            Err(why) => return Counts::No(why),
        };
        self.bell.ring();
        if self.links.is_out(save, within) {
            self.over = true;
            return Counts::Yes;
        }
        // Not taken yet, it never is.
        match self.links.failed() {
            Some(why) => Counts::No(why),
            None if self.links.fails("no save of it could be taken") => {
                Counts::No("no save of it could be taken".to_owned())
            }
            None => {
                self.over = true;
                Counts::Unknown
            }
        }
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        if self.over {
            return;
        }
        self.links.fails("whoever asked for it is gone");
        tracing::warn!(why = ?self.links.failed(), "an attempt failed: the machine goes on from the save before it");
        std::thread::spawn(|| {
            std::thread::sleep(HEARD);
            falls_back();
        });
    }
}

/// The machine goes on from its newest save, which has nothing of the attempt: its keepers hear no more from this vmm, as if
/// it was killed. Nothing that a normal end would still do is done.
pub fn falls_back() -> ! {
    tracing::warn!("this vmm ends, and the machine goes back to before the attempt");
    // SAFETY: ends the process; nothing of it runs any more.
    unsafe { libc::_exit(1) }
}
