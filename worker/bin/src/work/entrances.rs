//! An ingress node that lost its power has forgotten by which public port each caller came in, and drops what a machine
//! says to one it has not heard since. So it is told the open connections of the protected machines here that came by it:
//! at once when a machine goes on, and in every round in which the other keepers' workers are told.

use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;

use super::{Shared, lock};
use crate::cluster::Cluster;
use crate::names::MachineId;
use crate::proto::{Connections, EnterRequest};
use crate::vmm::Processes;

/// The longest an answer is waited for. Short, because one that was asked while it had no power never answers.
const ANSWERS_WITHIN: Duration = Duration::from_millis(250);
/// How often it is told when a machine goes on, until it took that in, and for how long. After that the rounds do.
const AGAIN: Duration = Duration::from_millis(20);
const AT_ONCE_FOR: Duration = Duration::from_secs(30);
/// The most connections of one message, which may have 4 MiB.
const IN_ONE: usize = 10_000;

/// The ingress nodes of an older build that were spoken of.
static TOO_OLD: Mutex<BTreeSet<Ipv4Addr>> = Mutex::new(BTreeSet::new());

/// The connections that came by each ingress node. Not those whose answers leave from the worker: they pass by none.
pub(super) fn by_ingress(connections: &Connections) -> BTreeMap<Ipv4Addr, Connections> {
    let mut each: BTreeMap<_, Connections> = BTreeMap::new();
    for public in &connections.public {
        if let (None, Ok(at)) = (&public.answers, public.ingress.parse()) {
            each.entry(at).or_default().public.push(public.clone());
        }
    }
    each
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Tells the ingress node at `at` of `connections` of machine `id`. An error: it did not take them in, or not all.
    pub(super) async fn tell_ingress(
        &self,
        id: &MachineId,
        at: Ipv4Addr,
        connections: &Connections,
    ) -> anyhow::Result<()> {
        let cluster = &self.parts.cluster;
        let mut ingress = cluster
            .ingress(at)
            .with_context(|| format!("no ingress node at {at} is known here"))?;
        let flows = connections.public.iter();
        let flows: Vec<_> = flows.filter_map(|public| public.flow.clone()).collect();
        for some in flows.chunks(IN_ONE) {
            let telling = ingress.enter(EnterRequest {
                machine: id.0.clone(),
                from: self.node().0,
                connections: some.to_vec(),
            });
            match tokio::time::timeout(ANSWERS_WITHIN, telling).await? {
                Err(status) if status.code() == tonic::Code::Unimplemented => {
                    if lock(&TOO_OLD).insert(at) {
                        tracing::warn!(%at, "this ingress node is of a build that cannot be told of open connections: should it lose its power, callers who only listen hear nothing until they speak");
                    }
                    return Ok(());
                }
                told => told?,
            };
        }
        Ok(())
    }

    /// Tells every ingress node of the connections of a machine that goes on here, beside its start. What the machine
    /// says again first is what its callers wait for. The ingress node may itself be starting, or not know yet where the
    /// machine is, so it is told until it took them in.
    pub(super) fn tell_ingresses_at_once(
        self: &Arc<Self>,
        id: &MachineId,
        connections: &Connections,
    ) {
        for (at, connections) in by_ingress(connections) {
            let (shared, id) = (Arc::clone(self), id.clone());
            tokio::spawn(async move {
                let (began, count) = (Instant::now(), connections.public.len());
                loop {
                    let told = shared.tell_ingress(&id, at, &connections).await;
                    let took_ms = began.elapsed().as_millis();
                    match told {
                        Ok(()) => {
                            tracing::info!(%id, %at, count, took_ms, "the ingress node knows the machine's open connections");
                            return;
                        }
                        Err(error) if began.elapsed() > AT_ONCE_FOR => {
                            tracing::warn!(%id, %at, count, "the ingress node does not know the machine's open connections yet: {error:#}");
                            return;
                        }
                        Err(_) => tokio::time::sleep(AGAIN).await,
                    }
                }
            });
        }
    }
}
