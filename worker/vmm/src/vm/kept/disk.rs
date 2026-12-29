//! A protected machine's disk. Virtax's volume stays as it was when the machine began to be kept, and is only read. What the
//! machine writes since then goes to a file of this vmm's own and into the next save.

use std::path::PathBuf;

use virtax_machine::BlockName;

use crate::storage::Lease;
use crate::vm::virtio::{Activation, Backend, Ending, Positions};

pub struct Written {
    pub scratch: PathBuf,
    pub kept: Option<(PathBuf, PathBuf)>,
}

pub struct Disk;

impl Disk {
    pub fn new(_: Lease, _: BlockName, _: u16, _: Written) -> anyhow::Result<Self> {
        anyhow::bail!("a disk cannot be protected yet")
    }
}

impl Backend for Disk {
    fn id(&self) -> u16 {
        0
    }
    fn class(&self) -> u32 {
        0
    }
    fn features(&self) -> u64 {
        0
    }
    fn queues(&self) -> u16 {
        0
    }
    fn queue_size(&self) -> u16 {
        0
    }
    fn read_config(&self, _: u64, _: &mut [u8]) {}
    fn activate(&mut self, _: Activation) -> anyhow::Result<()> {
        Ok(())
    }
    fn quiesce(&mut self) -> anyhow::Result<Positions> {
        Ok(Vec::new())
    }
    fn reset(&mut self) -> Ending {
        Ending::default()
    }
}
