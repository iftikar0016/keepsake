//! A protected machine's net device. What the machine sends is copied out of its memory at once and answered, and goes to the
//! tap once the save that knows of it is confirmed.

use std::sync::Arc;

use super::gate::Bell;
use crate::vm::virtio::net::Mac;
use crate::vm::virtio::tap::Queues;
use crate::vm::virtio::{Activation, Backend, Ending, Positions};

pub struct Net;

impl Net {
    pub fn new(_: Mac, _: u16, _: Arc<Queues>, _: Bell, _: bool) -> anyhow::Result<Self> {
        anyhow::bail!("a net cannot be protected yet")
    }
}

impl Backend for Net {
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
