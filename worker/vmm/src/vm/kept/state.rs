//! What of a protected machine is not memory, read at every save without stopping a device. It is the state any save of a
//! machine has (`Vm::save`), but for zeros that are left out, as it goes over the network some hundred times a second.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Context;
use kvm_ioctls::VmFd;

use super::Shuts;
use crate::proto::saved;
use crate::vm::bus::lock;
use crate::vm::vcpu::{Errand, Gate};
use crate::vm::{Fixed, arch, pci, serial};

pub struct Reader {
    pub fixed: Fixed,
    pub vm: Arc<VmFd>,
    pub irqchip: Arc<arch::Irqchip>,
    pub gate: Arc<Gate>,
    pub processors: Processors,
    pub root: Arc<Mutex<pci::Root>>,
    pub serial: Arc<Mutex<serial::Port>>,
    pub clock: Arc<Mutex<arch::Clock>>,
    pub timer: Arc<Mutex<arch::Timer>>,
    /// The name of the assets the machine sees, empty when it has none.
    pub assets: String,
    /// Whether the machine is no longer whole: its devices are being taken over into its next run.
    pub gone: Arc<AtomicBool>,
}

/// Work that is left to do while the machine stands still, for whoever is through with its own: returns once there is none.
pub type Help = Arc<dyn Fn() + Send + Sync>;

/// The processors, each read by its own thread.
pub struct Processors {
    read: Arc<Vec<Mutex<Read>>>,
    host: Arc<arch::Host>,
}

#[derive(Default)]
struct Read {
    known: Option<arch::Known>,
    state: Option<anyhow::Result<saved::Processor>>,
}

impl Processors {
    pub fn new(count: usize, host: Arc<arch::Host>) -> Self {
        Self {
            read: Arc::new((0..count).map(|_| Mutex::default()).collect()),
            host,
        }
    }

    /// The state of each processor that is `present`. Its thread goes on to `help`, as this one does meanwhile: being woken for
    /// each of the two would take longer than either.
    fn state(
        &self,
        gate: &Gate,
        present: &[bool],
        help: &Help,
    ) -> anyhow::Result<Vec<saved::Processor>> {
        let (of, host, helps) = (self.read.clone(), self.host.clone(), help.clone());
        let errand: Errand = Arc::new(move |id, vcpu| {
            if let Some(read) = of.get(id) {
                let read = &mut *lock(read);
                read.state = Some(arch::save_again(vcpu, &host, &mut read.known));
            }
            helps();
        });
        gate.with(&errand, || help());
        self.read
            .iter()
            .zip(present)
            .enumerate()
            .filter(|(_, (_, present))| **present)
            .map(|(id, (read, _))| {
                lock(read)
                    .state
                    .take()
                    .with_context(|| format!("processor {id} ended"))?
                    .with_context(|| format!("cannot save processor {id}"))
            })
            .collect()
    }
}

impl Reader {
    /// Called with the processors stopped and every device shut.
    pub fn read(&mut self, shuts: &Shuts<'_>, help: &Help) -> anyhow::Result<saved::State> {
        anyhow::ensure!(
            !self.gone.load(Ordering::Acquire),
            "the machine starts again"
        );
        // What is typed in meanwhile waits for the port, so that the port and the interrupt controllers agree.
        let serial = lock(&self.serial);
        let (devices, pci_address, owed) = {
            let root = lock(&self.root);
            let devices = root
                .placed()
                .map(|(slot, function)| {
                    let label = function.label();
                    let mut device = shuts
                        .iter()
                        .find(|(device, _)| device.label == *label)
                        .and_then(|(_, shut)| function.save_shut(&**shut))
                        .with_context(|| format!("{} is not shut", label.shown()))?;
                    device.slot = u32::try_from(slot)?;
                    trim(&mut device.config);
                    Ok(device)
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            (devices, root.address(), root.owed())
        };
        // Before the processors, as in `Vm::save_timed`: an edge that the IOAPIC delivers in between is then in a
        // processor's own state, and never in neither.
        let early = arch::chips_early(&self.vm, &self.irqchip)?;
        let present = self.gate.present();
        let processors = self.processors.state(&self.gate, &present, help)?;
        let chips = arch::save_chips(&self.vm, &self.irqchip, early)?;
        let (clock_index, clock_setting) = {
            let clock = lock(&self.clock);
            (u32::from(clock.index()), clock.setting())
        };
        let legacy = saved::Legacy {
            serial: Some(serial.save()),
            clock_index,
            pci_address,
            clock_setting,
            timer: lock(&self.timer).count(),
        };
        let mut state = self
            .fixed
            .state(&present, processors, chips, legacy, devices, owed)?;
        state.assets.clone_from(&self.assets);
        Ok(state)
    }
}

fn trim(bytes: &mut Vec<u8>) {
    let end = bytes
        .iter()
        .rposition(|byte| *byte != 0)
        .map_or(0, |last| last + 1);
    bytes.truncate(end);
}

/// Puts back the zeros a save left out: the state is then one that any machine is built from.
pub fn whole(state: &mut saved::State) {
    for device in &mut state.devices {
        if device.config.len() < pci::CONFIG_SIZE {
            device.config.resize(pci::CONFIG_SIZE, 0);
        }
    }
    state.processors.iter_mut().for_each(arch::whole);
}
