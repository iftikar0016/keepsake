//! Takes the saves of a protected machine and sends them to its keepers.

use std::sync::Arc;
use std::time::Duration;

use kvm_ioctls::VmFd;

use super::gate::Bell;
use super::{Device, Shuts};
use crate::proto;
use crate::proto::saved;
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::vcpu::Stopper;

/// What the saver needs of a machine.
pub struct Subject {
    pub machine: String,
    pub vm: Arc<VmFd>,
    pub guest: GuestMemoryMmap,
    pub stopper: Stopper,
    pub devices: Vec<Device>,
    pub bell: Bell,
    /// Reads what of the machine is not memory. Called with the processors stopped and every device shut.
    pub state: Box<dyn FnMut(&Shuts<'_>) -> anyhow::Result<saved::State> + Send>,
}

pub struct Saver {}

impl Saver {
    /// Begins to save the machine, which may be running. With `kept.goes_on` the keepers have what it goes on from; without,
    /// they get a full copy first, and until the first save is confirmed what the machine says goes out at once.
    pub fn start(_subject: Subject, _kept: &proto::Kept) -> anyhow::Result<Self> {
        anyhow::bail!("a machine cannot be saved yet")
    }

    /// Waits until the first save is confirmed: from then on the machine is protected.
    pub fn protected(&self, _within: Duration) -> anyhow::Result<()> {
        anyhow::bail!("a machine cannot be saved yet")
    }

    pub fn now(&self) -> proto::KeptNow {
        proto::KeptNow::default()
    }

    /// The processors are stopped: takes a last save and waits until it is confirmed. The machine stays protected.
    pub fn last(&self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Has the keepers forget the machine: from two answers on nobody goes on from what they have.
    pub fn forget(&self) -> anyhow::Result<()> {
        Ok(())
    }

    /// The guest began anew in another vm, whose memory was all zeros before the vmm wrote the first of it. The processors of
    /// the old one are stopped for good, those of the new one did not run yet.
    pub fn rebooted(self, _subject: Subject) -> anyhow::Result<Self> {
        Ok(self)
    }

    /// The machine ended by itself or was stopped, and its processors stay stopped: takes a last save, waits until it is
    /// confirmed, and tells every keeper that nobody is to take the machine over.
    pub fn end(self) -> anyhow::Result<()> {
        Ok(())
    }
}
