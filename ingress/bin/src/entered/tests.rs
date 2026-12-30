use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tokio_util::sync::CancellationToken;
use tonic::Code;
use tonic::service::Interceptor as _;
use virtax_cluster::proof::NodeProof;

use super::*;
use crate::gateway::inside::reach::proto::entrances_client::EntrancesClient;

const VIEW: &str = r#"
    at = 12

    [[machines]]
    id = "m"
    on = "worker-1"
    phase = "running"
    protected = true
    nets = [{ name = "eth0", network = "n", address = "10.0.0.2" }]

    [[machines]]
    id = "other"
    on = "worker-1"
    phase = "running"
    nets = [{ name = "eth0", network = "n", address = "10.0.0.3" }]

    [[ports]]
    address = "203.0.113.10"
    port = 8080
    protocol = "tcp"
    to = { machine = "m", net = "eth0", port = 80 }

    [[ports]]
    address = "203.0.113.10"
    port = 5353
    protocol = "udp"
    to = { machine = "m", net = "eth0", port = 53 }

    [[ports]]
    address = "203.0.113.10"
    port = 443
    protocol = "tcp"
    to = { machine = "m", net = "eth0", port = 8443 }

    [[ports]]
    address = "203.0.113.11"
    port = 443
    protocol = "tcp"
    to = { machine = "m", net = "eth0", port = 8443 }

    [[ports]]
    address = "203.0.113.10"
    port = 81
    protocol = "tcp"
    to = { machine = "other", net = "eth0", port = 80 }
"#;

fn flow(machine: &str, machine_port: u32, transport: wire::Transport) -> wire::Flow {
    wire::Flow {
        machine: machine.to_owned(),
        machine_port,
        other: String::from("198.51.100.9"),
        other_port: 40000,
        transport: transport.into(),
    }
}

fn told(machine: &str, from: &str, connections: Vec<wire::Flow>) -> EnterRequest {
    EnterRequest {
        machine: machine.to_owned(),
        from: from.to_owned(),
        connections,
    }
}

fn proof(key: &str) -> NodeProof {
    let key = toml::Value::from(key).try_into().unwrap();
    NodeProof::new(Some(&key)).unwrap()
}

#[tokio::test]
async fn a_node_of_the_cluster_tells_what_the_view_bears_out_and_no_more_is_taken_in() {
    use wire::Transport::{Tcp, Udp};
    let directory = tempfile::tempdir().unwrap();
    let at = directory.path().join("ingress");
    let stop = CancellationToken::new();
    let (service, mut tellings) = entrances(proof("node key").check());
    let (serving, stopped) = (at.clone(), stop.clone());
    tokio::spawn(async move {
        let router = tonic::transport::Server::builder().add_service(service);
        virtax_program::serve_unix(router, &serving, stopped).await
    });
    while !at.exists() {
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    // Stands in for the thread with the packet programs, and their map.
    let view = Arc::new(Mutex::new(View::default()));
    let map = Arc::new(Mutex::new(BTreeMap::new()));
    let (seen, kept) = (Arc::clone(&view), Arc::clone(&map));
    tokio::spawn(async move {
        while let Some(telling) = tellings.recv().await {
            telling.take(&seen.lock().unwrap(), |connections| {
                let mut kept = kept.lock().unwrap();
                let before = kept.len();
                for (flow, public) in connections {
                    let its = (flow.machine, flow.machine_port);
                    kept.entry(its).or_insert(public.to_string());
                }
                Ok(kept.len() - before)
            });
        }
    });
    let enter = |key: &str, request: EnterRequest| {
        let mut carry = proof(key).carry();
        let mut ingress =
            EntrancesClient::with_interceptor(virtax_program::unix_channel(&at), move |request| {
                carry.call(request)
            });
        async move {
            let answer = ingress.enter(request).await;
            answer
                .map(|answer| answer.into_inner().entered)
                .map_err(|status| status.code())
        }
    };
    let all = || {
        let connections = vec![
            flow("10.0.0.2", 80, Tcp),
            flow("10.0.0.2", 53, Udp),
            // Two ports lead there; none does with this protocol; none at all; and another machine's address.
            flow("10.0.0.2", 8443, Tcp),
            flow("10.0.0.2", 53, Tcp),
            flow("10.0.0.2", 22, Tcp),
            flow("10.0.0.3", 80, Tcp),
            flow("no address", 80, Tcp),
        ];
        told("m", "worker-1", connections)
    };

    assert_eq!(enter("node key", all()).await, Err(Code::Unavailable));
    *view.lock().unwrap() = toml::from_str(VIEW).unwrap();
    assert_eq!(enter("another", all()).await, Err(Code::PermissionDenied));
    let its = || vec![flow("10.0.0.3", 80, Tcp)];
    for request in [
        told("other", "worker-1", its()),
        told("nobody", "worker-1", its()),
        told("m", "worker-2", all().connections),
    ] {
        let refused = enter("node key", request).await;
        assert_eq!(refused, Err(Code::FailedPrecondition));
    }
    assert!(map.lock().unwrap().is_empty());

    assert_eq!(enter("node key", all()).await, Ok(2));
    assert_eq!(enter("node key", all()).await, Ok(0), "told again");
    let machine = Ipv4Addr::new(10, 0, 0, 2);
    let expected = BTreeMap::from([
        ((machine, 80), String::from("203.0.113.10:8080")),
        ((machine, 53), String::from("203.0.113.10:5353")),
    ]);
    assert_eq!(*map.lock().unwrap(), expected);
    stop.cancel();
}
