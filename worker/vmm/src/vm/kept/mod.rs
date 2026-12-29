//! A protected machine. Again and again it stands still for a fraction of a millisecond, and everything it is by then is
//! sent to its keepers on three servers: the memory that changed, its processors and devices, what its disks were told to
//! write. What it says to the outside waits until two of the three have that save on their disks. So nobody outside ever
//! hears of anything that could still be lost: whichever server dies, or all of them, the machine goes on from a save that
//! knows everything it ever said.
//!
//! `gate` is what its devices share with the saver, `disk` and `net` are the devices made for it, `state` reads the rest of
//! the machine, and `saver` takes the saves and speaks with the keepers.

pub mod disk;
pub mod gate;
pub mod net;
pub mod saver;
pub mod state;

use std::sync::Arc;

use crate::vm::virtio::Label;

/// The exit code of a vmm whose machine another one runs now: it let nothing more go and wrote nothing more down.
pub const SUPERSEDED: i32 = 86;

/// A device of a protected machine.
pub struct Device {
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
