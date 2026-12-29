//! Wakes the callers of a machine that goes on after an outage.
//!
//! A caller whose machine is gone sends what it asked again after 0.2, 0.4, 0.8 seconds and so on, each wait twice the one
//! before. When the machine is back, the caller may still wait for as long as the outage was. RFC 6069 has a way out: a
//! message "host unreachable" that quotes the segment TCP waits for tells it that the way was broken, not crowded, and
//! undoes one doubling. When the shorter wait is over by then, it sends at once.
//!
//! The quoted sequence number has to be the first one the machine has not acknowledged, and only the machine knows it. So
//! it is asked, at its tap, as if by the caller. This is a help and never a condition: it works on a thread of its own once
//! the machine runs, ends within seconds, and what fails is a line in the log.

use std::net::SocketAddrV4;
use std::sync::Arc;

use virtax_network::{Scope, Transport};

use super::Shared;
use crate::cluster::Cluster;
use crate::names::MachineId;
use crate::state::Machine;
use crate::vmm::Processes;

mod callers;
#[cfg(test)]
mod tests;

use callers::Caller;

/// The most connections of one net whose callers are woken.
const MOST: usize = 4096;

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Has the callers of a machine that just went on from a save send again now. Returns at once.
    pub(super) fn wake_callers(self: &Arc<Self>, id: &MachineId, wanted: &Machine) {
        if self.parts.network.is_none() {
            return;
        }
        let (shared, id, wanted) = (Arc::clone(self), id.clone(), wanted.clone());
        tokio::task::spawn_blocking(move || {
            for (tap, address, scope) in shared.nets_of(&id, &wanted) {
                if scope != Scope::Cluster {
                    continue;
                }
                let callers = shared.callers_of(&id, address);
                if callers.is_empty() {
                    continue;
                }
                let open = callers.len();
                match callers::wake(&tap, address, callers) {
                    Ok(woken) => {
                        tracing::info!(%id, %address, open, ?woken, "who waits for the machine is told to send again")
                    }
                    Err(error) => {
                        tracing::warn!(%id, %address, open, "who waits for the machine sends again only when its own wait is over: {error}")
                    }
                }
            }
        });
    }

    /// The connections through public ports to the machine's net at `address`, each as its caller sees it.
    fn callers_of(&self, id: &MachineId, address: std::net::Ipv4Addr) -> Vec<Caller> {
        let Some(noted) = self.noted_flows(id).and_then(|told| told.connections) else {
            return Vec::new();
        };
        let mut flows = crate::peers::connections_of(&noted).public;
        flows.retain(|public| {
            public.flow.machine == address && public.flow.transport == Transport::Tcp
        });
        flows.truncate(MOST);
        // Where answers go back through the ingress node, the cluster knows the public port.
        let ports = match flows.iter().any(|public| public.answers.is_none()) {
            true => self.routes_now().map(|routes| routes.replies),
            false => None,
        }
        .unwrap_or_default();
        flows
            .into_iter()
            .map(|public| {
                let flow = public.flow;
                let sees: Vec<SocketAddrV4> = match public.answers {
                    Some(under) => vec![under],
                    None => ports
                        .iter()
                        .filter(|port| {
                            port.address == flow.machine
                                && port.port == flow.machine_port
                                && port.protocol == Transport::Tcp
                        })
                        .filter_map(|port| port.public)
                        .collect(),
                };
                Caller {
                    from: SocketAddrV4::new(flow.other, flow.other_port),
                    port: flow.machine_port,
                    sees,
                }
            })
            .filter(|caller| !caller.sees.is_empty())
            .collect()
    }
}
