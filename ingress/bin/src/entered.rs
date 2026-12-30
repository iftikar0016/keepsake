//! Which public port each caller came in by is learned from what the caller sends, and a power cut empties that map: what
//! a machine then says to a caller who only listens is dropped here. The worker a protected machine runs on still knows
//! its open connections, and tells this node those that came by it.

use std::net::{Ipv4Addr, SocketAddrV4};

use tokio::sync::{mpsc, oneshot};
use tonic::service::interceptor::InterceptedService;
use tonic::{Request, Response, Status};
use virtax_cluster::proof::Check;
use virtax_machine::MachineId;
use virtax_network::{Flow, Transport};

use crate::gateway::inside::reach::proto::entrances_server::{Entrances, EntrancesServer};
use crate::gateway::inside::reach::proto::{self as wire, EnterAnswer, EnterRequest};
use crate::public::v4;
use crate::state::{Protocol, View};

pub const METHODS: &[(&str, &[&str])] = &[("virtax.worker.Entrances", &["Enter"])];

/// What a worker told, for the thread that has the packet programs.
pub struct Telling {
    request: EnterRequest,
    answer: oneshot::Sender<Result<EnterAnswer, Status>>,
}

pub type Tellings = mpsc::Receiver<Telling>;

pub struct Told(mpsc::Sender<Telling>);

/// The service, and what it is told. Only a node of the cluster is believed: this opens a way out for a machine's packets.
pub fn entrances(check: Check) -> (InterceptedService<EntrancesServer<Told>, Check>, Tellings) {
    let (tell, tellings) = mpsc::channel(16);
    (
        EntrancesServer::with_interceptor(Told(tell), check),
        tellings,
    )
}

#[tonic::async_trait]
impl Entrances for Told {
    async fn enter(&self, request: Request<EnterRequest>) -> Result<Response<EnterAnswer>, Status> {
        let (answer, answered) = oneshot::channel();
        let telling = Telling {
            request: request.into_inner(),
            answer,
        };
        let nobody = || Status::unavailable("this ingress node carries no public port now");
        self.0.send(telling).await.map_err(|_| nobody())?;
        answered.await.map_err(|_| nobody())?.map(Response::new)
    }
}

impl Telling {
    /// Has `enter` take in what `view` bears out, and answers with how many of them were new.
    pub fn take(
        self,
        view: &View,
        enter: impl FnOnce(&[(Flow, SocketAddrV4)]) -> Result<usize, virtax_network::Error>,
    ) {
        let machine = &self.request.machine;
        let taken = borne_out(view, &self.request).and_then(|connections| {
            let entered = enter(&connections).map_err(|error| {
                tracing::warn!(%machine, %error, "the open connections a worker tells of are not taken in");
                Status::internal(error.to_string())
            })?;
            if entered > 0 {
                let (from, told) = (&self.request.from, self.request.connections.len());
                tracing::info!(%machine, %from, told, entered, "open connections this node did not know are known again");
            }
            Ok(EnterAnswer {
                entered: u32::try_from(entered).unwrap_or(u32::MAX),
            })
        });
        // A worker that waits no more tells it again.
        let _ = self.answer.send(taken);
    }
}

/// Those of the told connections that are the machine's, each with the public port it came in by. The worker does not say
/// which: it is the one that leads there, and with two of them nobody knows.
fn borne_out(view: &View, told: &EnterRequest) -> Result<Vec<(Flow, SocketAddrV4)>, Status> {
    if view.at == 0 {
        return Err(Status::unavailable(
            "this ingress node does not know the cluster's state yet",
        ));
    }
    let id = MachineId::from(told.machine.as_str());
    let machine = view
        .machine(&id)
        .filter(|machine| machine.protected)
        .filter(|machine| {
            machine
                .on
                .as_ref()
                .is_some_and(|on| on.as_str() == told.from)
        })
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "this ingress node knows no protected machine {id} on {}",
                told.from
            ))
        })?;
    let ports: Vec<_> = view
        .ports
        .iter()
        .filter_map(|port| {
            let to = port.to.as_ref().filter(|to| to.machine == id)?;
            let net = machine.nets.iter().find(|net| net.name == to.net)?;
            let transport = match port.protocol {
                Protocol::Tcp => Transport::Tcp,
                Protocol::Udp => Transport::Udp,
            };
            let public = SocketAddrV4::new(v4(port.address)?, port.port);
            Some(((v4(net.address?)?, to.port, transport), public))
        })
        .collect();
    Ok(told
        .connections
        .iter()
        .filter_map(flow_of)
        .filter_map(|flow| {
            let its = (flow.machine, flow.machine_port, flow.transport);
            let mut leading = ports.iter().filter(|(to, _)| *to == its);
            match (leading.next(), leading.next()) {
                (Some((_, public)), None) => Some((flow, *public)),
                _ => None,
            }
        })
        .collect())
}

fn flow_of(flow: &wire::Flow) -> Option<Flow> {
    let address = |text: &str| text.parse::<Ipv4Addr>().ok();
    Some(Flow {
        machine: address(&flow.machine)?,
        machine_port: u16::try_from(flow.machine_port).ok()?,
        other: address(&flow.other)?,
        other_port: u16::try_from(flow.other_port).ok()?,
        transport: match wire::Transport::try_from(flow.transport).ok()? {
            wire::Transport::Tcp => Transport::Tcp,
            wire::Transport::Udp => Transport::Udp,
        },
    })
}

#[cfg(test)]
mod tests;
