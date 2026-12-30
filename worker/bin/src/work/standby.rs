//! Copies that stand by. For each protected machine that runs elsewhere and has this server's keeper, a vmm here follows its
//! saves: it has the machine's memory, taps and processors, and lacks only the disks and the last state. When the machine is
//! to go on here, it becomes the machine's vmm, and no memory is copied.
//!
//! A copy is no machine of this worker's. It is in no slot, its vmm in no list of sockets, and nothing is reported of it. What
//! it has here is written down as a copy's ([`HeldMachine::standby`](super::HeldMachine)), so that a worker started again lets
//! it go and makes another. Whatever is not right about one, the machine goes on without it, as if there had been none.

use std::collections::btree_map::Entry;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use tokio_util::sync::CancellationToken;
use virtax_vmm as vmm;

use super::protect::{GoesOn, kept_ahead};
use super::{Hand, Leaving, Shared, VmmLog, durable, guard, lock, phase, refused};
use crate::cluster::Cluster;
use crate::names::*;
use crate::state::{Machine, Phase, Region, State};
use crate::vmm::{Orders, Processes};

/// How long one that failed waits before it is made again: twice as long after each failure, up to the second.
const AGAIN: [Duration; 2] = match cfg!(test) {
    true => [Duration::from_millis(100), Duration::from_millis(400)],
    false => [Duration::from_secs(1), Duration::from_secs(30)],
};
/// How often it is looked whether its vmm is still there.
const LOOKED: Duration = Duration::from_millis(500);
/// How long its vmm may take to say that it is ready, when the machine is waiting for it.
const SAYING: Duration = Duration::from_millis(50);
/// The longest it may take to go on. It copies the memory after all when it lacks the claimed save.
const GOING_ON: Duration = Duration::from_secs(60);

/// A copy of one machine: the task that makes it and makes it again holds `by` while it is at work on it.
pub(super) struct Standing<P: Processes> {
    /// The machine as it is copied. One that is another now needs another copy.
    of: Machine,
    by: tokio::sync::Mutex<Option<StandsBy<P>>>,
    /// Cancelled once it is wanted no more, or taken.
    leave: CancellationToken,
}

/// A vmm that stands by. Dropped, it is ended.
pub(super) struct StandsBy<P: Processes> {
    vmm: guard::Taken<P>,
    orders: Orders,
    /// What it was asked to stand by with, and for which protection of the machine.
    asked: vmm::TakeRequest,
    token: String,
}

impl<P: Processes> StandsBy<P> {
    /// Fails unless it says that it has all of the machine.
    async fn is_ready(&mut self) -> anyhow::Result<()> {
        let holding =
            tokio::time::timeout(SAYING, self.orders.holding(vmm::HoldingRequest::default()))
                .await
                .context("it does not answer")?
                .map_err(refused("say how far it is"))?
                .into_inner()
                .holding;
        let ready = match holding {
            Some(vmm::holding_answer::Holding::Busy(busy)) => {
                busy.standby.is_some_and(|standby| standby.ready)
            }
            _ => false,
        };
        if !ready {
            bail!("it does not have the machine yet");
        }
        Ok(())
    }
}

impl<P: Processes> Standing<P> {
    /// What makes a copy of what it copies no copy of `machine` as it is now, if anything does. Which worker it runs on, and in which term, makes
    /// no difference. Nor does what its init is told as it boots, `begin`: a machine that goes on booted long ago, and the
    /// environment in it is in another order each time the record is read.
    fn differs(&self, machine: &Machine) -> Option<&'static str> {
        let token = |machine: &Machine| machine.protected.as_ref().map(|kept| kept.token.clone());
        [
            (token(&self.of) == token(machine), "protection"),
            (self.of.shape == machine.shape, "shape"),
            (self.of.most == machine.most, "most it may grow to"),
            (self.of.boot == machine.boot, "way to boot"),
            (self.of.disks == machine.disks, "disks"),
        ]
        .into_iter()
        .find_map(|(same, what)| (!same).then_some(what))
    }

    /// Has it end, and says why, once.
    fn leaves(&self, id: &MachineId, why: &str) {
        if !self.leave.is_cancelled() {
            tracing::info!(%id, "the copy of the machine that stands by here ends: {why}");
            self.leave.cancel();
        }
    }
}

/// Whether a copy of `machine` is to stand by on `node`.
fn wants_standby(machine: &Machine, node: &NodeName) -> bool {
    kept_ahead(machine, node)
        && machine.wanted == Phase::Running
        && machine
            .protected
            .as_ref()
            .is_some_and(|kept| !kept.ending && !kept.token.is_empty())
}

impl<C: Cluster, P: Processes> super::Worker<C, P> {
    /// Has a copy stand by for each machine that wants one here, and no other.
    pub(super) fn mind_standbys(&self, state: &State) {
        if self.shared.keeper.is_none() {
            return;
        }
        let node = self.shared.node();
        // A worker that drains is to hold nothing, and no machine goes to it.
        let serves = !self.shared.parts.cluster.draining();
        let wants_standby = |machine: &Machine| serves && wants_standby(machine, &node);
        let mut standbys = lock(&self.shared.standbys);
        for (id, standing) in standbys.iter() {
            let why = match state.machines.get(id) {
                None => String::from("the machine is no more"),
                // Its start here takes the copy, and judges whether it will do. Ended meanwhile, it would be missing there.
                Some(machine) if goes_on_here(machine, &node) => continue,
                Some(_) if !serves => String::from("this worker drains"),
                Some(machine) if !wants_standby(machine) => String::from(
                    "the machine is not wanted running, is protected no more, or has other keepers",
                ),
                Some(machine) => match standing.differs(machine) {
                    Some(what) => format!("the machine's {what} is another one now"),
                    None => continue,
                },
            };
            standing.leaves(id, &why);
        }
        // What this worker has of a machine as its own, or had until it was taken over, goes first.
        let (own, left): (Vec<MachineId>, Vec<MachineId>) = {
            let held = lock(&self.shared.held);
            let of = |standby: bool| {
                held.0
                    .iter()
                    .filter(move |(_, entry)| entry.standby == standby)
                    .map(|(id, _)| id.clone())
                    .collect()
            };
            (of(false), of(true))
        };
        let wanting = state.machines.iter().filter(|(id, machine)| {
            wants_standby(machine) && !self.slots.contains_key(*id) && !own.contains(id)
        });
        let leaving = left.iter().filter_map(|id| {
            let machine = state.machines.get(id)?;
            (!goes_on_here(machine, &node)).then_some((id, machine))
        });
        let gone = left
            .iter()
            .filter(|id| !state.machines.contains_key(*id) && !standbys.contains_key(*id))
            .filter(|id| !self.shared.is_moment(id));
        for id in gone {
            let (shared, id) = (Arc::clone(&self.shared), id.clone());
            tokio::spawn(async move { shared.clear_standby(&id).await });
        }
        let missing: Vec<(MachineId, Machine)> = wanting
            .chain(leaving)
            .filter(|(id, _)| !standbys.contains_key(*id))
            .map(|(id, machine)| (id.clone(), machine.clone()))
            .collect();
        for (id, machine) in missing {
            let standing = Arc::new(Standing {
                leave: CancellationToken::new(),
                by: tokio::sync::Mutex::new(None),
                of: machine,
            });
            if !wants_standby(&standing.of) {
                standing.leave.cancel();
            }
            // Never in the place of another one, whose vmm nobody would know any more. One that was left here by an earlier
            // run of this worker, and is wanted again, is in both of the lists.
            if let Entry::Vacant(none) = standbys.entry(id.clone()) {
                none.insert(Arc::clone(&standing));
                tokio::spawn(Arc::clone(&self.shared).stand_by(id, standing));
            }
        }
    }
}

/// Whether `machine` is on `node` and is to go on there from its newest save: a copy that is here is what it goes on in.
fn goes_on_here(machine: &Machine, node: &NodeName) -> bool {
    machine.on.as_ref() == Some(node)
        && machine.wanted == Phase::Running
        && machine.protected.as_ref().is_some_and(|kept| kept.term > 0)
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Keeps a copy of machine `id` standing by until it is wanted no more or taken.
    async fn stand_by(self: Arc<Self>, id: MachineId, standing: Arc<Standing<P>>) {
        let mut pause = AGAIN[0];
        loop {
            let socket = {
                let mut by = standing.by.lock().await;
                // What an earlier one left, or an earlier run of this worker.
                self.clear_standby(&id).await;
                let mut hand = Hand::new(&self, self.parts.cluster.position());
                let made = tokio::select! {
                    biased;
                    () = standing.leave.cancelled() => break,
                    made = hand.make_standby(&id, &standing.of) => made,
                };
                match made {
                    Ok(made) => {
                        let socket = made.vmm.socket().to_owned();
                        *by = Some(made);
                        Some(socket)
                    }
                    Err(error) => {
                        tracing::warn!(%id, again_ms = pause.as_millis(), "no copy of the machine stands by here: {error:#}");
                        None
                    }
                }
            };
            if let Some(socket) = socket {
                let since = Instant::now();
                let gone = loop {
                    if !crate::vmm::listened(&socket) {
                        break true;
                    }
                    tokio::select! {
                        () = standing.leave.cancelled() => break false,
                        () = tokio::time::sleep(LOOKED) => {}
                    }
                };
                {
                    // Held until it ended: a start of the machine waits for that, and finds its memory free.
                    let mut by = standing.by.lock().await;
                    match by.take() {
                        Some(stood) => {
                            if gone {
                                tracing::warn!(%id, "the vmm that stood by for the machine is gone");
                            }
                            self.end_stood(&id, stood).await;
                        }
                        // It is the machine's own vmm now.
                        None => break,
                    }
                }
                if standing.leave.is_cancelled() {
                    break;
                }
                if since.elapsed() > AGAIN[1] {
                    pause = AGAIN[0];
                }
            }
            tokio::select! {
                () = standing.leave.cancelled() => {}
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(AGAIN[1]);
        }
        {
            let _by = standing.by.lock().await;
            self.clear_standby(&id).await;
        }
        {
            let mut standbys = lock(&self.standbys);
            if standbys
                .get(&id)
                .is_some_and(|known| Arc::ptr_eq(known, &standing))
            {
                standbys.remove(&id);
            }
        }
        let _ = self.wake.send(());
    }

    /// Fails unless the copy of machine `id` that stands by here has all of it.
    pub(super) async fn copy_is_ready(&self, id: &MachineId) -> anyhow::Result<()> {
        let standing = lock(&self.standbys).get(id).cloned();
        let standing = standing.context("no copy of the machine stands by here")?;
        let mut by = standing
            .by
            .try_lock()
            .context("the copy of the machine is still being made here")?;
        let stood = by
            .as_mut()
            .context("the copy of the machine is still being made here")?;
        stood.is_ready().await
    }

    /// Lets go of what a copy of machine `id` had here, if anything here is a copy's.
    pub(super) async fn clear_standby(self: &Arc<Self>, id: &MachineId) {
        if !self.is_standby(id) {
            return;
        }
        let cleared = async {
            // One given up while it was made may be ending still, with the memory that is let go here.
            self.end_copies(id, None).await?;
            Hand::new(self, self.parts.cluster.position())
                .give_up_machine(id, Leaving::Superseded, VmmLog::Kept)
                .await
        };
        if let Err(error) = cleared.await {
            tracing::warn!(%id, "what a copy of the machine had here is not let go yet: {error:#}");
        }
    }

    pub(super) async fn end_stood(&self, id: &MachineId, stood: StandsBy<P>) {
        let socket = stood.vmm.socket().to_owned();
        match stood.vmm.end().await {
            Ok(()) => {
                lock(&self.asked_to_stand_by).remove(&socket);
            }
            Err(error) => {
                tracing::warn!(%id, "a vmm that stood by for the machine does not end: {error:#}");
            }
        }
    }

    /// Ends every vmm that was asked to stand by for machine `id`, but for `this` one, whatever is known of it otherwise. One
    /// that lives while the machine is made here may lay its saves over the memory of the one that runs.
    async fn end_copies(&self, id: &MachineId, this: Option<&Path>) -> anyhow::Result<()> {
        let others: Vec<PathBuf> = lock(&self.asked_to_stand_by)
            .iter()
            .filter(|(socket, of)| *of == id && Some(socket.as_path()) != this)
            .map(|(socket, _)| socket.clone())
            .collect();
        for socket in others {
            tracing::warn!(%id, socket = %socket.display(), "a vmm that was asked to stand by for the machine may live still: it is ended before anything else of the machine is made here");
            self.gate.may_end()?;
            self.parts
                .processes
                .end(&socket, crate::vmm::ENDING)
                .await
                .context("a copy of the machine still stands by here, and does not end")?;
            lock(&self.asked_to_stand_by).remove(&socket);
        }
        Ok(())
    }

    fn is_standby(&self, id: &MachineId) -> bool {
        lock(&self.held).0.get(id).is_some_and(|held| held.standby)
    }
}

impl<C: Cluster, P: Processes> Hand<C, P> {
    async fn make_standby(&mut self, id: &MachineId, of: &Machine) -> anyhow::Result<StandsBy<P>> {
        if lock(&self.held).0.contains_key(id) {
            bail!("what was here of the machine before is still in use");
        }
        self.shared.end_copies(id, None).await?;
        if let Some(why) = self.shared.too_little_for(id, of.shape.memory, [], false) {
            bail!("{why}");
        }
        let started = Instant::now();
        lock(&self.held).0.entry(id.clone()).or_default().standby = true;
        let held = self.make(
            id,
            of,
            &[Region {
                at: 0,
                size: of.most().memory,
                layers: Vec::new(),
            }],
            durable::Keeping::Synced,
        )?;
        let (socket, mut orders) = self.spare().await?;
        let vmm = guard::Taken::new(
            socket,
            Arc::clone(&self.parts.processes),
            Arc::clone(&self.gate),
        );
        lock(&self.asked_to_stand_by).insert(vmm.socket().to_owned(), id.clone());
        let (asked, _) = self.shared.handed(id, of, held.taps, None);
        let keeper: PathBuf = self
            .shared
            .keeper
            .clone()
            .context("this worker was started without a keeper")?;
        orders
            .standby(vmm::StandbyRequest {
                machine: asked.machine.clone(),
                fittings: asked.fittings.clone(),
                keeper: keeper.display().to_string(),
            })
            .await
            .map_err(refused("stand by for the machine"))?;
        tracing::info!(%id, took_ms = started.elapsed().as_millis(), "a copy of the machine stands by here");
        Ok(StandsBy {
            vmm,
            orders,
            asked,
            token: of
                .protected
                .as_ref()
                .map(|kept| kept.token.clone())
                .unwrap_or_default(),
        })
    }

    /// The copy that stands by here for machine `id`, if one does: known to nobody else from here on, and made anew no more.
    async fn takes_standing(&self, id: &MachineId) -> Option<StandsBy<P>> {
        let standing = lock(&self.shared.standbys).remove(id)?;
        let mut by = match standing.by.try_lock() {
            Ok(by) => by,
            // It is being made: that is given up, and what it had is let go before the machine is made here.
            Err(_) => {
                standing.leaves(
                    id,
                    "it is still being made, or ends already, and the machine is to go on here",
                );
                standing.by.lock().await
            }
        };
        standing.leave.cancel();
        by.take()
    }

    /// Before machine `id` boots here: no copy of it stands by, and nothing is left of one.
    pub(super) async fn none_stands_by(&mut self, id: &MachineId) -> anyhow::Result<()> {
        if let Some(stood) = self.takes_standing(id).await {
            tracing::info!(%id, "the copy of the machine that stands by here ends: the machine boots here");
            self.shared.end_stood(id, stood).await;
        }
        self.shared.end_copies(id, None).await?;
        if self.shared.is_standby(id) {
            self.give_up_machine(id, Leaving::Stays, VmmLog::Kept)
                .await?;
            if let Some(entry) = lock(&self.held).0.get_mut(id) {
                entry.standby = false;
            }
        }
        Ok(())
    }

    /// The copy that stands by here for machine `id`, which is to go on here as its keepers know it by `token`. It and what it
    /// has are the machine's from here on. None when there is none that will do; then no vmm is left of it. Fails while one is
    /// that does not end.
    pub(super) async fn standing_for(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        token: &str,
    ) -> anyhow::Result<Option<StandsBy<P>>> {
        let stood = self.takes_standing(id).await;
        // Whatever comes of it, what is here is no copy's any more: only this start lets go of it.
        if let Some(entry) = lock(&self.held).0.get_mut(id) {
            entry.standby = false;
        }
        let this = stood.as_ref().map(|stood| stood.vmm.socket().to_owned());
        self.shared.end_copies(id, this.as_deref()).await?;
        let Some(stood) = stood else {
            tracing::warn!(%id, "no copy of the machine stands by here for it to go on in");
            return Ok(None);
        };
        let used = self.if_it_will_do(id, wanted, token, stood).await;
        if used.is_none() {
            self.shared.end_copies(id, None).await?;
        }
        Ok(used)
    }

    async fn if_it_will_do(
        &self,
        id: &MachineId,
        wanted: &Machine,
        token: &str,
        mut stood: StandsBy<P>,
    ) -> Option<StandsBy<P>> {
        match self.will_do(id, wanted, token, &mut stood).await {
            Ok(()) => {
                if let Some(entry) = lock(&self.held).0.get_mut(id) {
                    entry.volumes = super::protect::volumes_of(wanted);
                }
                Some(stood)
            }
            Err(why) => {
                tracing::warn!(%id, "the copy of the machine that stands by here is not used: {why:#}");
                self.shared.end_stood(id, stood).await;
                None
            }
        }
    }

    async fn will_do(
        &self,
        id: &MachineId,
        wanted: &Machine,
        token: &str,
        stood: &mut StandsBy<P>,
    ) -> anyhow::Result<()> {
        if stood.token != token {
            bail!("it is of an earlier protection of the machine");
        }
        let taps = lock(&self.held)
            .0
            .get(id)
            .map(|held| held.taps.clone())
            .unwrap_or_default();
        if self.shared.handed(id, wanted, taps, None).0 != stood.asked {
            bail!("the machine is another one now");
        }
        stood.is_ready().await
    }

    /// The machine goes on in the vmm that stood by for it.
    pub(super) async fn go_on(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        mut stood: StandsBy<P>,
        from: &GoesOn<P>,
    ) -> anyhow::Result<super::Running> {
        let started = Instant::now();
        let went_on = async {
            let kept = Some(self.goes_on(id, wanted, from, true)?);
            let going = stood.orders.go_on(vmm::GoOnRequest { kept });
            let busy = tokio::time::timeout(GOING_ON, going)
                .await
                .context("it does not answer")?
                .map_err(refused("go on with the machine"))?
                .into_inner();
            Ok::<_, anyhow::Error>((phase(busy.phase)?, busy))
        }
        .await;
        match went_on {
            Ok((phase, busy)) => {
                tracing::info!(%id, took_us = started.elapsed().as_micros(), "the machine goes on in the vmm that stood by for it");
                let socket = stood.vmm.handed();
                lock(&self.asked_to_stand_by).remove(&socket);
                Ok(self.runs_on(wanted, socket, stood.orders, phase, &busy))
            }
            Err(error) => {
                self.shared.end_stood(id, stood).await;
                Err(error)
            }
        }
    }
}
