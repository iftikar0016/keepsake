//! A keeper of a machine that runs here is gone: another worker takes its place while the machine goes on. This worker sees who
//! is away, the cluster chooses the other one, and the machine's vmm gives it a copy and says from when on it counts.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use anyhow::Context;
use virtax_vmm as vmm;

use super::super::{Hand, Shared, lock, refused};
use crate::cluster::Cluster;
use crate::names::*;
use crate::state::{Keepers, Protected};
use crate::vmm::Processes;

/// How long a keeper is away before another worker is to take its place, unless the configuration says.
pub(in crate::work) const REPLACED_AFTER: Duration = Duration::from_mins(5);

/// Since when keepers of machines that run here are away.
pub(in crate::work) type Away = BTreeMap<MachineId, BTreeMap<NodeName, Instant>>;

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Which of the `keepers` of machine `id` was away for too long by now, when only those `here` are not.
    fn away_too_long(
        &self,
        id: &MachineId,
        keepers: impl Iterator<Item = NodeName>,
        here: impl Fn(&NodeName) -> bool,
    ) -> Vec<NodeName> {
        let mut all = lock(&self.away);
        let before = all.remove(id).unwrap_or_default();
        let now = Instant::now();
        let away: BTreeMap<NodeName, Instant> = keepers
            .filter(|keeper| !here(keeper))
            .map(|keeper| {
                let since = before.get(&keeper).copied().unwrap_or(now);
                (keeper, since)
            })
            .collect();
        let long = away
            .iter()
            .filter(|(_, since)| since.elapsed() >= self.replaced_after);
        let long = long.map(|(keeper, _)| keeper.clone()).collect();
        if !away.is_empty() {
            all.insert(id.clone(), away);
        }
        long
    }

    /// Forgets since when the keepers of a machine are away that does not run here any more.
    pub(in crate::work) fn forget_away(&self, here: &BTreeSet<&MachineId>) {
        lock(&self.away).retain(|id, _| here.contains(id));
    }
}

impl<C: Cluster, P: Processes> Hand<C, P> {
    /// Has the machine's vmm go about its keepers as the cluster wants it, and says what the cluster is to hear of them.
    pub(super) async fn minds_keepers(
        &mut self,
        id: &MachineId,
        kept: &Protected,
        now: &vmm::KeptNow,
    ) -> anyhow::Result<Keepers> {
        // A vmm that begins, or one of a build before this, does not say who follows.
        if now.follow.is_empty() {
            return Ok(Keepers::default());
        }
        let node = self.node();
        let keepers: Vec<NodeName> = now.keepers.iter().map(|it| it.as_str().into()).collect();
        let same = keepers.iter().all(|keeper| kept.keepers.contains(keeper));
        let here = |keeper: &NodeName| {
            let mut there = now.follow.iter().chain(&now.copying);
            there.any(|there| *there == keeper.0)
        };
        let counted = kept.keepers.iter().chain(&kept.coming).cloned();
        let long = self
            .shared
            .away_too_long(id, counted.filter(|keeper| *keeper != node), here);
        let mut word = Keepers::default();
        if !same {
            word.keepers = keepers;
            return Ok(word);
        }
        if let (Some(leaving), Some(coming)) = (&kept.leaving, &kept.coming) {
            let given_up = long.contains(coming);
            let at = self.parts.cluster.worker_at(coming);
            let at = at.with_context(|| format!("where worker {coming} is, is not known here"))?;
            let asked = vmm::ReplaceRequest {
                leaving: leaving.0.clone(),
                coming: Some(vmm::Keeper {
                    name: coming.0.clone(),
                    at: format!("{at}:{}", crate::keeper::PORT),
                }),
                give_up: given_up,
            };
            let running = self.running.as_mut().context("it has no vmm here")?;
            let done = running.orders.replace(asked).await;
            match done.map_err(refused("get another keeper")) {
                Ok(_) => word.given_up = given_up.then(|| coming.clone()),
                // It counts by now, or the change before it is not through: what the vmm says next shows it.
                Err(error) => {
                    tracing::info!(%id, %leaving, %coming, "the machine does not change its keepers now: {error:#}")
                }
            }
        } else if kept.leaving.is_none() {
            let gone = long
                .into_iter()
                .find(|keeper| kept.keepers.contains(keeper));
            if let Some(gone) = &gone {
                tracing::warn!(%id, keeper = %gone, "a keeper of the machine is away for too long: another worker is to take its place");
            }
            word.replace = gone;
        }
        if kept.leaving.is_some() || lock(&self.away).contains_key(id) {
            let soon =
                (self.replaced_after / 8).clamp(Duration::from_millis(50), Duration::from_secs(1));
            self.shared.look_again(id, soon);
        }
        Ok(word)
    }
}
