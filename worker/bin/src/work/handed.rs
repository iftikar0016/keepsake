//! A protected machine that moves is handed over: it goes on in the copy that stands by where it goes to, and nothing is
//! copied. Everything that takes time is ready before anybody notices: the copy has all of the machine, its disks are open
//! there, and the cluster agreed. Only then its old vmm has it stand still and be saved once more, and the keeper there claims
//! it, which ends the old vmm. From the claim on it is a takeover like any other.
//!
//! Nothing rests on any of this going well. Before the cluster agreed, the machine just stays where it is. After it, whoever
//! stops leaves what a crash leaves: the keepers have the machine, and one of them goes on with it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use tokio::sync::oneshot;
use virtax_keeper::wire::Answer;
use virtax_vmm as vmm;

use super::protect::{ComingOver, claim_of};
use super::redirect::Toward;
use super::{Hand, Shared, lock, refused};
use crate::cluster::Cluster;
use crate::names::*;
use crate::state::{Change, Doing, HandOver, Machine, State};
use crate::vmm::Processes;

/// How long the worker a machine goes to may take until it has everything ready, and how much longer the one it leaves waits
/// before it says itself that nothing came of the move.
const READY_WITHIN: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 20 });
const SILENT: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });
const LOOKED: Duration = Duration::from_millis(20);
/// The longest the machine is waited for to stand still: without that the claim ends its vmm where it is.
const STANDING_STILL: Duration = Duration::from_millis(1500);
/// How long the old vmm may live on before it is ended here: the claim ends it, unless the worker that was to claim is gone.
const LEAVES: Duration = Duration::from_secs(2);

/// Where `machine` is to be handed over to.
fn hands_to(machine: &Machine) -> Option<&NodeName> {
    let kept = machine.protected.as_ref()?;
    kept.hands_to
        .as_ref()
        .filter(|_| kept.term > 0 && !kept.ending)
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Gets each machine that is to be handed over to this worker, one task for each.
    pub(super) fn take_handed(self: &Arc<Self>, state: &State) {
        let node = self.node();
        let coming = state.machines.iter().filter(|(_, machine)| {
            hands_to(machine) == Some(&node) && machine.on.as_ref().is_some_and(|on| *on != node)
        });
        for (id, _) in coming {
            if !lock(&self.taking_handed).insert(id.clone()) {
                continue;
            }
            let (shared, id) = (Arc::clone(self), id.clone());
            tokio::spawn(async move {
                if let Err(why) = shared.comes_by_hand(&id).await {
                    tracing::warn!(%id, "the machine is not handed over to this worker: {why:#}");
                    shared.stays(&id, &format!("{why:#}")).await;
                }
                lock(&shared.taking_handed).remove(&id);
            });
        }
    }

    /// The machine stays where it is, protected as before, and its record says why.
    async fn stays(&self, id: &MachineId, why: &str) {
        let stayed = self.parts.cluster.decide(Change::Stayed {
            machine: id.clone(),
            why: why.to_owned(),
            doing: Doing::Move,
            point: None,
        });
        if let Err(error) = stayed.await {
            tracing::info!(%id, "that the machine stays where it is is not said: {error}");
        }
    }

    async fn comes_by_hand(self: &Arc<Self>, id: &MachineId) -> anyhow::Result<()> {
        let node = self.node();
        let still_to_come = || {
            let state = self.parts.cluster.state();
            let machine = state.machines.get(id)?;
            (hands_to(machine) == Some(&node) && machine.on.as_ref() != Some(&node))
                .then(|| machine.clone())
        };
        let (started, mut expected) = (Instant::now(), None);
        let (machine, term) = loop {
            let Some(machine) = still_to_come() else {
                if let Some(term) = expected {
                    self.not_coming_over(id, term).await;
                }
                return Ok(());
            };
            let kept = machine.protected.clone().unwrap_or_default();
            let ready = async {
                self.copy_is_ready(id).await?;
                expected = Some(kept.term);
                self.expects(id, kept.term, &machine);
                self.open_from_ends(id, &kept.volumes).await
            };
            match ready.await {
                Ok(()) => break (machine, kept.term),
                Err(error) if started.elapsed() > READY_WITHIN => {
                    self.not_coming_over(id, kept.term).await;
                    return Err(error.context(format!(
                        "{node} did not have everything of it ready within {} s",
                        READY_WITHIN.as_secs()
                    )));
                }
                Err(_) => tokio::time::sleep(LOOKED).await,
            }
        };
        let from = machine.on.clone().context("it is on no worker")?;
        let volumes = super::protect::volumes_of(&machine);
        let ready_ms = started.elapsed().as_millis();
        // The start of the machine here waits for this, however soon it sees that the machine is here.
        let (agreed, is_agreed) = oneshot::channel();
        let claimed = {
            let (shared, id, machine, from) = (Arc::clone(self), id.clone(), machine, from.clone());
            tokio::spawn(async move {
                is_agreed.await.ok()?;
                shared.claims_handed(&id, &machine, &from).await
            })
        };
        lock(&self.coming_over).insert(
            id.clone(),
            ComingOver {
                ready: claimed,
                ..ComingOver::new(term, volumes)
            },
        );
        let over = HandOver {
            machine: id.clone(),
            from: from.clone(),
            to: node.clone(),
        };
        let here = || {
            let placed = self.parts.cluster.placed_where(id);
            placed.is_some_and(|(on, _)| on.as_ref() == Some(&node))
        };
        let decided = loop {
            match self.parts.cluster.hand_over(over.clone()).await {
                // Refused because it was agreed the time before, whose answer was lost.
                Ok(Err(_)) if self.parts.cluster.seen_agreed().await && here() => break Ok(()),
                Ok(decided) => break decided,
                Err(why) => {
                    tracing::info!(%id, "the handing over is not decided yet: {why}");
                    tokio::time::sleep(LOOKED).await;
                    if here() {
                        break Ok(());
                    }
                    if still_to_come().is_none() {
                        break Err(why);
                    }
                }
            }
        };
        if let Err(why) = decided {
            drop(agreed);
            self.not_coming_over(id, term).await;
            bail!("the cluster does not agree: {why}");
        }
        self.agreed_to(id, term);
        let _ = agreed.send(());
        self.look_at_once(id);
        tracing::info!(%id, %from, ready_ms, "the machine is handed over to this worker");
        Ok(())
    }

    /// The disks opened here from now on are the machine's, though it is elsewhere still.
    fn expects(&self, id: &MachineId, term: u64, machine: &Machine) {
        lock(&self.coming_over)
            .entry(id.clone())
            .or_insert_with(|| ComingOver::new(term, super::protect::volumes_of(machine)));
    }

    /// The moment nobody may notice: what is sent to the machine comes here and waits, it stands still where it is, and this
    /// worker's keeper claims it.
    async fn claims_handed(
        self: &Arc<Self>,
        id: &MachineId,
        machine: &Machine,
        from: &NodeName,
    ) -> Option<Answer> {
        let started = Instant::now();
        if let Err(error) = self.point_here(id, machine) {
            tracing::info!(%id, "what is sent to the machine does not come here yet: {error:#}");
        }
        let still = self.parts.cluster.stand_still(from, id);
        match tokio::time::timeout(STANDING_STILL, still).await {
            Ok(Ok(())) => {}
            Ok(Err(why)) => {
                tracing::warn!(%id, %from, "the machine is claimed as it runs: {why:#}");
            }
            Err(_) => {
                tracing::warn!(%id, %from, "the machine is claimed as it runs: its worker does not answer");
            }
        }
        let still_us = started.elapsed().as_micros();
        // A claim ends whoever runs the machine. If all this took long, that may be a third worker by now.
        let on = self.parts.cluster.placed_where(id).and_then(|(on, _)| on);
        if on.as_ref() != Some(&self.node()) {
            return None;
        }
        let claimed = self.keeper(&claim_of(id)).await;
        tracing::info!(%id, still_us, claimed_us = started.elapsed().as_micros() - still_us, "the machine stood still, and was claimed for this worker");
        claimed.ok()
    }

    /// Asked by the worker `to`, which the cluster agreed goes on with the machine: its vmm here has it stand still, once and
    /// for all, and its keepers have it as it is then. What is still sent to it here goes there.
    pub(super) async fn stands_still(
        self: &Arc<Self>,
        id: &MachineId,
        to: &NodeName,
    ) -> anyhow::Result<()> {
        // The one that asks may be further on in what the cluster agreed.
        let handed = || {
            let state = self.parts.cluster.state();
            let machine = state.machines.get(id)?;
            let by = machine.protected.as_ref()?.handed_from.as_ref()?;
            (*by == self.node() && machine.on.as_ref() == Some(to)).then(|| machine.clone())
        };
        let machine = match handed() {
            Some(machine) => machine,
            None => {
                self.parts.cluster.seen_agreed().await;
                handed().with_context(|| format!("the machine was not handed over to {to}"))?
            }
        };
        for (_, address, scope) in self.nets_of(id, &machine) {
            if let Err(error) = self.point(id, scope, address, &Toward::Worker(to.clone())) {
                tracing::info!(%id, %to, "what is sent to the machine still comes here: {error:#}");
            }
        }
        let socket = self
            .parts
            .sockets
            .read()
            .ok()
            .and_then(|sockets| sockets.get(id).cloned())
            .context("the machine has no vmm here")?;
        crate::vmm::orders(&socket)
            .hand_over(vmm::HandOverRequest {})
            .await
            .map_err(refused("have the machine stand still"))?;
        // Those it opened in the last moment.
        let (shared, id, to) = (Arc::clone(self), id.clone(), to.clone());
        tokio::spawn(async move { shared.catch_up(&id, &machine, &to).await });
        Ok(())
    }

    /// The worker a machine is to be handed over to takes it by itself. If it does not, the machine stays, protected as it is.
    pub(super) async fn waits_to_be_taken(self: &Arc<Self>, id: &MachineId, machine: &Machine) {
        let to = hands_to(machine).cloned();
        let since = {
            let mut handing = lock(&self.handing);
            let Some(to) = &to else {
                handing.remove(id);
                return;
            };
            let entry = handing.entry(id.clone());
            let (known, since) = entry.or_insert_with(|| (to.clone(), Instant::now()));
            if known != to {
                (*known, *since) = (to.clone(), Instant::now());
            }
            *since
        };
        let left = (READY_WITHIN + SILENT).saturating_sub(since.elapsed());
        if !left.is_zero() {
            self.look_again(id, left);
            return;
        }
        lock(&self.handing).remove(id);
        let to = to.map(|to| to.0).unwrap_or_default();
        self.stays(id, &format!("{to} did not take it")).await;
    }
}

impl<C: Cluster, P: Processes> Hand<C, P> {
    /// Before what is left here of a machine that was handed over is let go: its vmm ends by itself, once it is claimed. Ended
    /// before, the machine would stand still for longer.
    pub(super) async fn is_taken_from_here(&self, id: &MachineId) {
        let handed = || {
            let state = self.parts.cluster.state();
            let kept = state.machines.get(id).and_then(|it| it.protected.clone());
            kept.is_some_and(|kept| kept.handed_from == Some(self.node()))
        };
        let Some(socket) = self.running.as_ref().map(|running| running.socket.clone()) else {
            return;
        };
        let started = Instant::now();
        while handed() && crate::vmm::listened(&socket) {
            if started.elapsed() > LEAVES {
                tracing::warn!(%id, "nobody claimed the machine that was handed over: its vmm here is ended, and one of its keepers goes on with it");
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}
