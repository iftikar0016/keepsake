//! A protected machine. Again and again it stands still for a fraction of a millisecond, and everything it is by then is
//! sent to its keepers on three servers: the memory that changed, its processors and devices, what its disks were told to
//! write. What it says to the outside waits until two of the three have that save on their disks. So nobody outside ever
//! hears of anything that could still be lost: whichever server dies, or all of them, the machine goes on from a save that
//! knows everything it ever said.
//!
//! `gate` is what its devices share with the saver, `door` a simple device's side of it, `disk` and `net` are the devices
//! made for it, `state` reads the rest of the machine, `claim` is what it goes on from, `past` a save as a point, `standby` has it
//! ready on another server, with the `copy` of its memory, and `saver` takes the saves and speaks with the keepers.

pub mod claim;
pub mod copy;
pub mod disk;
pub mod door;
pub mod gate;
mod machine;
pub mod net;
pub mod past;
pub mod saver;
pub mod standby;
pub mod state;

use std::sync::Arc;

use crate::vm::virtio::{Backend, Label};

/// The exit code of a vmm whose machine another one runs now: it let nothing more go and wrote nothing more down.
pub const SUPERSEDED: i32 = 86;

/// What a machine is started with when it is protected from the start: as it goes on from a save, or as its guest starts
/// again.
#[derive(Default)]
pub struct Kit {
    /// The one its disks and nets were made with.
    pub bell: gate::Bell,
    /// Whether its disks come later: it stands by for a machine that runs elsewhere, whose volumes are not its to touch.
    pub disks_later: bool,
    /// Whether what it says is held back: not while it only begins to be protected.
    pub holds: bool,
    /// Its disks and nets, in the place of those made for any machine.
    pub devices: Vec<(Label, Box<dyn Backend>)>,
}

impl Kit {
    pub fn take(&mut self, label: &Label) -> Option<Box<dyn Backend>> {
        let at = self.devices.iter().position(|(of, _)| of == label)?;
        Some(self.devices.swap_remove(at).1)
    }
}

/// A device of a protected machine.
pub struct Device {
    /// The machine's console, which is no device of its own, has a name that none has.
    pub label: Label,
    pub part: Part,
    pub kept: Arc<dyn gate::Kept>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Part {
    /// The number is its place among the machine's blocks.
    Disk {
        number: u16,
        sectors: u64,
    },
    /// The number is its place among the machine's nets.
    Net {
        number: u16,
    },
    Other,
}

/// Every device of the machine while all of them are shut, in the order of the devices.
pub type Shuts<'a> = Vec<(&'a Device, Box<dyn gate::Shut + 'a>)>;
