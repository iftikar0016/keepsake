//! What a machine does to be protected: exchanging its disks and nets for those made for it while it runs, going on from a
//! save, starting again, and ending.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use anyhow::Context;
use virtax_machine::{Block, Machine, Net};
use vm_memory::bitmap::Bitmap;
use vm_memory::{GuestAddress, GuestMemoryBackend};

use super::claim::Claim;
use super::disk::{Disk, Written};
use super::gate::{Bell, Kept as _};
use super::saver::attempt::Attempt;
use super::saver::{LAST, Saver, Subject, pages};
use super::state::{Processors, Reader};
use super::{Device, Kit, Part};
use crate::fitting::Fittings;
use crate::proto::{self, saved};
use crate::storage::Storage;
use crate::vm::bus::lock;
use crate::vm::refill::Refill;
use crate::vm::virtio::tap::Queues;
use crate::vm::virtio::vhost_user::VhostUserBlock;
use crate::vm::virtio::{Backend, Ending, Label, net};
use crate::vm::{Built, How, Setup, Shape, Steps, Vm, Wanted, arch, comeback, fits_here};

/// The longest a machine that goes on is held for its memory to be put in its processors' sight.
const IN_SIGHT: Duration = Duration::from_millis(150);
/// The longest a machine that is handed over stands still for its keepers to have it.
const HANDED_OVER: Duration = Duration::from_secs(1);
/// So long it stands still here for whoever is to claim it. If nobody does, this vmm ends: its keepers go on hearing that the
/// machine lives, and none of them would claim it by itself.
const UNCLAIMED: Duration = Duration::from_secs(3);

fn block_label(block: &Block) -> Label {
    Label {
        kind: saved::Kind::Block,
        name: block.name.to_string(),
    }
}

fn net_label(net: &Net) -> Label {
    Label {
        kind: saved::Kind::Net,
        name: net.name.to_string(),
    }
}

/// Where this vmm keeps what disk `number` is told to write.
fn scratch(kept: &proto::Kept, number: usize) -> anyhow::Result<std::path::PathBuf> {
    std::fs::create_dir_all(&kept.scratch)
        .with_context(|| format!("cannot make the directory {}", kept.scratch))?;
    Ok(Path::new(&kept.scratch).join(format!("disk-{number}")))
}

/// The disks a machine goes on from a save with, all of them opened at once.
fn disks(
    machine: &Machine,
    kept: &proto::Kept,
    storage: &Storage,
    shape: &Shape,
    claim: &Claim,
    bell: &Bell,
) -> anyhow::Result<Vec<(Label, Box<dyn Backend>)>> {
    let open = |number: usize, block: &Block| -> anyhow::Result<(Label, Box<dyn Backend>)> {
        let queues = shape
            .blocks
            .iter()
            .find(|(name, _)| name == block.name.as_str())
            .map(|(_, queues)| *queues)
            .with_context(|| format!("the save does not have the block {}", block.name))?;
        let disk = Disk::new(
            storage.attach(&block.volume, &block.name)?,
            block.name.clone(),
            queues,
            Written {
                scratch: scratch(kept, number)?,
                kept: Some(claim.disk(number)),
            },
            bell.clone(),
        )
        .with_context(|| format!("cannot go on with the block {}", block.name))?;
        Ok((block_label(block), Box::new(disk)))
    };
    let open = &open;
    std::thread::scope(|scope| {
        let opening: Vec<_> = machine
            .blocks
            .iter()
            .enumerate()
            .map(|(number, block)| scope.spawn(move || open(number, block)))
            .collect();
        opening
            .into_iter()
            .map(|opening| {
                opening
                    .join()
                    .map_err(|_| anyhow::anyhow!("opening a disk panicked"))?
            })
            .collect()
    })
}

/// The nets a machine goes on from a save with. They carry nothing before it does.
fn nets(
    machine: &Machine,
    fittings: &Fittings,
    shape: &Shape,
    bell: &Bell,
) -> anyhow::Result<Vec<(Label, Box<dyn Backend>)>> {
    let mut nets: Vec<(Label, Box<dyn Backend>)> = Vec::new();
    for net in &machine.nets {
        let tap = fittings
            .taps
            .get(&net.name)
            .with_context(|| format!("the net {} has no tap", net.name))?;
        let address = net
            .address
            .as_str()
            .parse()
            .with_context(|| format!("the net {} has no IPv4 address", net.name))?;
        let taps = Queues::open(tap.tap.as_str(), usize::from(shape.queues))
            .with_context(|| format!("cannot open the tap {}", tap.tap.as_str()))?;
        let device = super::net::Net::new(
            net::mac(address),
            tap.largest.bytes(),
            Arc::new(taps),
            bell.clone(),
            true,
        )
        .with_context(|| format!("cannot go on with the net {}", net.name))?;
        nets.push((net_label(net), Box::new(device)));
    }
    Ok(nets)
}

impl Built {
    /// Builds a machine that runs elsewhere, as `state` shows it, with all but its disks, so that it can go on here soon. Its
    /// memory is to be laid by a `Copy`.
    pub(in crate::vm) fn standing(
        setup: Setup<'_>,
        shape: Shape,
        state: &saved::State,
    ) -> anyhow::Result<Self> {
        fits_here(state, shape.room.cpus)?;
        let mut kit = Kit {
            disks_later: true,
            ..Kit::default()
        };
        kit.devices = nets(setup.machine, setup.fittings, &shape, &kit.bell)?;
        let mut built = Self::make(setup, shape, false, kit)?;
        // How KVM's tables of the memory are built hangs on what the processors show.
        built.set_processors(state)?;
        if let (Some(helper), Some(first)) = (built.helper.take(), built.vcpus.first()) {
            match arch::follow(&helper, first) {
                Ok(()) => built.refill = Some(Refill::idle(helper)),
                Err(error) => {
                    tracing::warn!(
                        error = format!("{error:#}"),
                        "the memory is not put in sight ahead of time: each page will cost its first touch a fault"
                    );
                    built.helper = Some(helper);
                }
            }
        }
        // On from the start: turning it on later takes the longer, the more memory is in sight.
        pages::log(&built.vm, &built.guest, pages::Log::On)?;
        built.steps.log("standing by");
        Ok(built)
    }

    /// The memory is as the claim has it: sets everything else so.
    fn go_on(
        mut self,
        mut state: Box<saved::State>,
        claim: &Claim,
        bytes: u64,
    ) -> anyhow::Result<Vm> {
        let nets = self.machine.nets.clone();
        let packets = claim.packets(nets.len())?;
        // Our part inside a machine puts its hour right once it is told, and what the machine counts by goes on as if no time
        // had passed. A machine without it finds the time gone by, as one whose processors were not run for so long.
        let gap = match comeback::known(&self.guest)? {
            true => None,
            false => Some(arch::later(&mut state)),
        };
        self.hold_back();
        self.set(&state)?;
        arch::count_from(&self.vcpus, &state)?;
        if gap.is_some() {
            arch::were_away(&self.vcpus);
        }
        for (at, length) in arch::wrote_itself(&state) {
            // It goes into the first save, as what the vmm wrote does. The guest says where it is: maybe not in its memory.
            if let Ok(written) = self.guest.get_slice(GuestAddress(at), length) {
                written.bitmap().mark_dirty(0, length);
            }
        }
        {
            let root = lock(&self.root);
            for (net, packets) in nets.iter().zip(packets) {
                let label = net_label(net);
                let kept = root
                    .placed()
                    .find(|(_, function)| *function.label() == label)
                    .and_then(|(_, function)| function.kept());
                if let Some(kept) = kept {
                    kept.again(packets);
                }
            }
        }
        // What waits for the first save is not to wait long.
        self.bell.ring();
        tracing::info!(memory = bytes, set_on_by = ?gap, "the machine goes on from a save");
        self.finish(Wanted::Pause, How::WentOn)
    }

    /// Rule 2: what the machine says is held back from its first word on.
    pub(in crate::vm) fn hold_back(&self) {
        self.console.hold(true);
        for (_, function) in lock(&self.root).placed() {
            if let Some(kept) = function.kept() {
                kept.hold(true);
            }
        }
    }
}

/// See `Vm::is_silent`.
pub struct Silent(tokio::sync::watch::Sender<bool>);

impl Drop for Silent {
    fn drop(&mut self) {
        self.0.send_replace(false);
    }
}

impl Vm {
    /// Builds the machine as the claim has it. It is held: what it does next is to be saved (`Vm::keep`), and so nothing runs
    /// before its saver does.
    pub(in crate::vm) fn go_on_from(
        setup: Setup<'_>,
        state: Box<saved::State>,
        claim: &Claim,
    ) -> anyhow::Result<Self> {
        let shape = Shape::of_state(&state)?;
        fits_here(&state, shape.room.cpus)?;
        let kept = setup.fittings.kept.as_ref();
        let kept = kept.context("nothing says how the machine is protected")?;
        let bell = Bell::default();
        let mut devices = disks(setup.machine, kept, setup.storage, &shape, claim, &bell)?;
        devices.extend(nets(setup.machine, setup.fittings, &shape, &bell)?);
        let kit = Kit {
            bell,
            devices,
            ..Kit::default()
        };
        let holds = setup.memory.keeps_contents();
        let mut built = Built::make(setup, shape, false, kit)?;
        if holds && claim.after_a_try {
            super::claim::wipe(&built.guest);
        }
        let bytes = claim.fill(&built.guest)?;
        built.steps.mark("filled");
        built.go_on(state, claim, bytes)
    }

    /// Goes on with the machine that `standing` has ready, all but for its disks and its state.
    pub(in crate::vm) fn go_on_standing(
        mut standing: Built,
        kept: &proto::Kept,
        storage: &Storage,
        state: Box<saved::State>,
        claim: &Claim,
        bytes: u64,
    ) -> anyhow::Result<Self> {
        standing.steps = Steps::new();
        let (machine, bell) = (&standing.machine, &standing.bell);
        let disks = disks(machine, kept, storage, &standing.shape, claim, bell)?;
        for (label, disk) in disks {
            standing.maker.add(label, disk)?;
        }
        standing.steps.mark("disks");
        standing.go_on(state, claim, bytes)
    }

    /// Lets a machine that goes on from a save run.
    pub fn go_on(&self) {
        self.paused.send_replace(false);
        self.processors.resume();
        self.running.set(true);
    }

    /// Saves the machine that goes on from a save, from its first instruction on, and lets it run.
    pub fn keep(
        &self,
        machine: &Machine,
        kept: &proto::Kept,
        assets: String,
    ) -> anyhow::Result<()> {
        // Before the saver turns KVM's log on.
        let began = Instant::now();
        let pages = self
            .refill
            .as_ref()
            .map_or(0, |refill| refill.at_once(IN_SIGHT));
        let in_sight_us = began.elapsed().as_micros();
        let saver = Saver::start(self.subject(machine, assets)?, kept)?;
        *lock(&self.saver) = Some(saver);
        self.go_on();
        tracing::info!(
            pages,
            in_sight_us,
            saver_us = began.elapsed().as_micros() - in_sight_us,
            "the machine runs on, and is saved"
        );
        Ok(())
    }

    /// Goes on saving a machine whose guest starts again (`Vm::start_again`), and lets it run.
    pub fn keep_on(&self, saver: Saver, machine: &Machine, assets: String) -> anyhow::Result<()> {
        let saver = saver.rebooted(self.subject(machine, assets)?)?;
        *lock(&self.saver) = Some(saver);
        self.resume()
            .map_err(|lost| anyhow::anyhow!("the disks {} cannot be had back", lost.join(", ")))
    }

    /// Protects the machine, which goes on running: exchanges its disks and nets for those made for it, and begins to save it.
    /// It is protected once `Vm::kept_now` says that a save is confirmed: until then what it says goes out at once, and its
    /// disks write to its volumes as before.
    pub fn protect(
        &self,
        machine: &Machine,
        fittings: &Fittings,
        kept: &proto::Kept,
        assets: String,
    ) -> anyhow::Result<()> {
        let mut saver = lock(&self.saver);
        anyhow::ensure!(saver.is_none(), "the machine is protected already");
        let begun = self
            .exchange_for_kept(machine, kept)
            .and_then(|()| Saver::start(self.subject(machine, assets)?, kept));
        match begun {
            Ok(begun) => {
                *saver = Some(begun);
                Ok(())
            }
            Err(error) => {
                if let Err(undone) = self.exchange_back(machine, fittings, true) {
                    tracing::error!(
                        error = format!("{undone:#}"),
                        "a machine that could not be protected does not have its devices back as they were"
                    );
                }
                Err(error)
            }
        }
    }

    /// Gives the machine another keeper, or gives that up, while it goes on.
    pub fn replace_keeper(&self, asked: proto::ReplaceRequest) -> anyhow::Result<()> {
        let saver = lock(&self.saver);
        saver
            .as_ref()
            .context("the machine is not protected")?
            .replace(asked)
    }

    /// Begins an attempt (`Attempt`).
    pub fn attempts(&self) -> anyhow::Result<Attempt> {
        let saver = lock(&self.saver);
        let kept = saver.as_ref().context("the machine is not protected")?;
        kept.tries()
    }

    /// Fails while an attempt is under way.
    pub fn undisturbed(&self) -> anyhow::Result<()> {
        lock(&self.saver)
            .as_ref()
            .map_or(Ok(()), Saver::undisturbed)
    }

    /// What the machine says is held back for long: whoever waits for init to answer goes on waiting until this is dropped.
    pub fn is_silent(&self) -> Silent {
        self.paused.send_replace(true);
        Silent(self.paused.clone())
    }

    /// The machine's devices as its saver sees them, for what is done with them while the machine goes on.
    pub fn kept_devices(&self) -> Vec<Arc<dyn super::gate::Kept>> {
        lock(&self.root)
            .placed()
            .filter_map(|(_, function)| function.kept())
            .collect()
    }

    /// Protects the machine no more. It stands still while its last save is confirmed, what its disks were told to write is
    /// written to its volumes, and two of its keepers forget it: in this order, as nobody may go on from what the keepers have
    /// once the machine writes to its volumes itself. If any of it fails the machine goes on protected.
    ///
    /// One that only begins to be protected needs none of that: nobody goes on with it, and its volumes have everything.
    pub fn unprotect(&self, machine: &Machine, fittings: &Fittings) -> anyhow::Result<()> {
        let mut saver = lock(&self.saver);
        let kept = saver.as_mut().context("the machine is not protected")?;
        if kept.gives_up() {
            drop(saver.take());
            return self.exchange_back(machine, fittings, true);
        }
        kept.undisturbed()?;
        let _ = self.processors.pause();
        let over = kept
            .last(LAST)
            .context("the machine's last save is not confirmed")
            .and_then(|()| {
                // First, as for whoever touches the devices from outside: a save that is under way has them, and wants the
                // root.
                let _inside = self.maker.beside.enter();
                lock(&self.root).settle()
            })
            .and_then(|()| kept.forget());
        if let Err(error) = over {
            {
                let _inside = self.maker.beside.enter();
                lock(&self.root).thaw();
            }
            self.processors.resume();
            return Err(error.context("the machine goes on protected"));
        }
        drop(saver.take());
        let back = self.exchange_back(machine, fittings, false);
        self.processors.resume();
        back
    }

    /// The machine is about to be claimed for another server: it stands still from here on, and its keepers have it as it is
    /// now, with everything that was sent to it. Whoever claims it goes on from there, and ends this vmm (rule 5). Nothing
    /// rests on this: without it the claim goes on from the save before, and what was sent since is sent again.
    pub fn hand_over(&self) -> anyhow::Result<()> {
        let saver = lock(&self.saver);
        let kept = saver
            .as_ref()
            .filter(|kept| !kept.is_open())
            .context("the machine is not protected")?;
        kept.undisturbed()?;
        let _ = self.processors.pause();
        kept.last(HANDED_OVER).inspect_err(|_| {
            self.processors.resume();
        })?;
        std::thread::spawn(|| {
            std::thread::sleep(UNCLAIMED);
            tracing::error!(
                "nobody claimed the machine that was handed over: one of its keepers goes on with it"
            );
            std::process::exit(1);
        });
        Ok(())
    }

    /// Exchanges the machine's disks and nets for those made for a protected one, while it runs.
    pub fn exchange_for_kept(&self, machine: &Machine, kept: &proto::Kept) -> anyhow::Result<()> {
        for (number, block) in machine.blocks.iter().enumerate() {
            let scratch = scratch(kept, number)?;
            self.exchange(&block_label(block), &mut |old| {
                let queues = old.queues();
                let lease = old.lease().with_context(|| {
                    format!(
                        "the block {} is not a volume: only volumes can be protected",
                        block.name
                    )
                })?;
                Ok(Box::new(Disk::new(
                    lease,
                    block.name.clone(),
                    queues,
                    Written {
                        scratch: scratch.clone(),
                        kept: None,
                    },
                    self.bell.clone(),
                )?))
            })?;
        }
        for net in &machine.nets {
            self.exchange(&net_label(net), &mut |old| {
                let (mac, largest) = shown(old);
                let taps = old.taps().context("the net gives up no tap")?;
                Ok(Box::new(super::net::Net::new(
                    mac,
                    largest,
                    taps,
                    self.bell.clone(),
                    false,
                )?))
            })?;
        }
        Ok(())
    }

    /// Gives the machine back the disks and nets any machine has, where it has others. With `settle`, what the disks wrote by
    /// themselves is written to their volumes first.
    fn exchange_back(
        &self,
        machine: &Machine,
        fittings: &Fittings,
        settle: bool,
    ) -> anyhow::Result<()> {
        // What is held back still goes out by the device that has it.
        self.console.hold(false);
        for (_, function) in lock(&self.root).placed() {
            if let Some(kept) = function.kept() {
                kept.hold(false);
            }
        }
        let mut first = Ok(());
        for block in machine.blocks.iter() {
            let leaving = self.maker.leaving.clone();
            let back = self.exchange(&block_label(block), &mut |old| {
                if settle {
                    old.settle()?;
                }
                let lease = old.lease().context("the block gives up no volume")?;
                Ok(Box::new(
                    VhostUserBlock::new(lease, block.name.clone(), self.maker.queues())?
                        .leaving_with(leaving.clone()),
                ))
            });
            first = first.and(back);
        }
        for net in &machine.nets {
            let back = self.exchange(&net_label(net), &mut |old| {
                let (mac, largest) = shown(old);
                let taps = old.taps().context("the net gives up no tap")?;
                let tap = fittings
                    .taps
                    .get(&net.name)
                    .with_context(|| format!("the net {} has no tap", net.name))?;
                Ok(Box::new(net::Net::on(
                    mac,
                    largest,
                    tap.tap.as_str(),
                    taps,
                    &self.maker.guest,
                )?))
            });
            first = first.and(back);
        }
        first
    }

    fn exchange(
        &self,
        label: &Label,
        make: &mut crate::vm::pci::Exchange<'_>,
    ) -> anyhow::Result<()> {
        let began = std::time::Instant::now();
        let ended: Ending = {
            let mut root = lock(&self.root);
            let slot = root
                .slot_of(label.kind, &label.name)
                .with_context(|| format!("the machine has no {}", label.shown()))?;
            let function = root
                .function_at(slot)
                .with_context(|| format!("the machine has no {}", label.shown()))?;
            function.exchange(&mut |old| {
                let mut new = make(old)?;
                self.maker.watched(label, &mut *new);
                Ok(new)
            })?
        };
        ended.end();
        tracing::info!(device = %label.shown(), took_us = began.elapsed().as_micros(), "a device is exchanged while the machine runs");
        Ok(())
    }

    /// What a saver needs of the machine.
    pub fn subject(&self, machine: &Machine, assets: String) -> anyhow::Result<Subject> {
        // The console first: its door keeps out whoever touches the other devices from outside.
        let mut devices = vec![Device {
            label: Label {
                kind: saved::Kind::Vsock,
                name: "console".to_owned(),
            },
            part: Part::Other,
            kept: self.console.clone(),
        }];
        for (_, function) in lock(&self.root).placed() {
            let label = function.label().clone();
            let place = |mut names: Vec<&str>| -> anyhow::Result<u16> {
                let place = names.iter_mut().position(|name| *name == label.name);
                Ok(u16::try_from(place.with_context(|| {
                    format!("the machine's record does not have {}", label.shown())
                })?)?)
            };
            let part = match label.kind {
                saved::Kind::Block => {
                    let mut sectors = [0; 8];
                    function.device_config(&mut sectors);
                    Part::Disk {
                        number: place(machine.blocks.iter().map(|b| b.name.as_str()).collect())?,
                        sectors: u64::from_le_bytes(sectors),
                    }
                }
                saved::Kind::Net => Part::Net {
                    number: place(machine.nets.iter().map(|net| net.name.as_str()).collect())?,
                },
                _ => Part::Other,
            };
            let kept = function
                .kept()
                .with_context(|| format!("{} cannot be saved while it goes on", label.shown()))?;
            devices.push(Device { label, part, kept });
        }
        let mut reader = Reader {
            fixed: self.fixed(),
            vm: self.vm.clone(),
            irqchip: self.irqchip.clone(),
            gate: self.processors.gate(),
            processors: Processors::new(self.processors.vcpus().len(), self.host.clone()),
            root: self.root.clone(),
            serial: self.serial.clone(),
            clock: self.clock.clone(),
            timer: self.timer.clone(),
            assets,
            gone: self.gone.clone(),
        };
        Ok(Subject {
            machine: machine.id.to_string(),
            vm: self.vm.clone(),
            guest: self.maker.guest.clone(),
            stopper: self.processors.stopper(),
            devices,
            bell: self.bell.clone(),
            state: Box::new(move |shuts, help| reader.read(shuts, help)),
        })
    }

    /// How its saves are doing, while the machine is protected.
    pub fn kept_now(&self) -> Option<proto::KeptNow> {
        lock(&self.saver).as_ref().map(Saver::now)
    }

    /// The machine ended by itself or is stopped: it runs no more, and if it is protected, its last save is confirmed and
    /// nobody takes it over. Whether nobody does.
    pub fn end(&self) -> bool {
        let Some(mut saver) = lock(&self.saver).take() else {
            return true;
        };
        let _ = self.processors.pause();
        if saver.gives_up() {
            drop(saver);
            let settled = lock(&self.root).settle();
            if let Err(error) = settled {
                tracing::error!(
                    error = format!("{error:#}"),
                    "the volumes of a machine that began to be protected are not flushed"
                );
            }
            return true;
        }
        saver
            .end()
            .inspect_err(|error| {
                tracing::error!(
                    error = format!("{error:#}"),
                    "the machine's last save is not confirmed: another server may take the machine over"
                );
            })
            .is_ok()
    }

    /// Takes a protected machine apart whose guest starts again: its saver, and the disks and nets that go on in the next run.
    pub fn take_apart(&self) -> Option<(Saver, Kit)> {
        let mut saver = lock(&self.saver).take()?;
        // Its thread stops the processors by their threads, which are gone once this run is.
        saver.rests();
        let _ = self.processors.pause();
        {
            // No save is under way then, and none after finds the machine whole.
            let _shut = self.console.shut();
            self.gone.store(true, Ordering::Release);
        }
        let mut kit = Kit {
            bell: self.bell.clone(),
            holds: !saver.is_open(),
            ..Kit::default()
        };
        let mut ended = Ending::default();
        for function in lock(&self.root).functions() {
            let label = function.label().clone();
            if !matches!(label.kind, saved::Kind::Block | saved::Kind::Net) {
                continue;
            }
            if let Some(mut device) = function.take_backend() {
                ended = ended.and(device.reset());
                kit.devices.push((label, device));
            }
        }
        ended.end();
        Some((saver, kit))
    }
}

/// A net's address and the largest packet it carries, as its driver reads them.
fn shown(net: &mut dyn Backend) -> (net::Mac, u16) {
    let mut config = [0; 12];
    net.read_config(0, &mut config);
    let [a, b, c, d, e, f, _, _, _, _, low, high] = config;
    ([a, b, c, d, e, f], u16::from_le_bytes([low, high]))
}
