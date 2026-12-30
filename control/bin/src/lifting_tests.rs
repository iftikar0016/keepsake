use std::sync::Arc;

use virtax_cluster::apply::{Outcome, apply_to};
use virtax_cluster::proto::{self, Placed, Protected, reported::Reported};
use virtax_control_api::machine::ResizeRequest;
use virtax_machine::proto::{Most, Phase, Shape};

use crate::api::lagging::Lagging;
use crate::failure;
use crate::machine::resized;

const GIB: u64 = 1 << 30;

fn protected() -> Lagging {
    let machine = Placed {
        id: "mch_m".to_owned(),
        shape: Some(Shape {
            cpus: 1,
            memory: GIB,
            most: Some(Most {
                cpus: 2,
                memory: GIB,
            }),
            ..Default::default()
        }),
        on: Some("w1".to_owned()),
        phase: Phase::Running.into(),
        wanted: Phase::Running.into(),
        protected: Some(Protected {
            keepers: ["w1", "w2", "w3"].map(String::from).to_vec(),
            term: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let rules = virtax_cluster::rules::SIXTEENTH;
    let state = proto::State {
        rules,
        ..Default::default()
    };
    let mut state = crate::machines_held::with(state, vec![machine]);
    let joins = proto::change::Change::Join(proto::JoinNode {
        name: "w1".to_owned(),
        at: "10.0.0.1".to_owned(),
        kind: proto::NodeKind::Worker.into(),
        applies: Some(virtax_cluster::APPLIES),
        has: None,
    });
    let joins = proto::Change {
        change: Some(joins),
    };
    assert!(matches!(apply_to(&mut state, joins), Outcome::Done(_)));
    Lagging::level(state)
}

fn to(cpus: u32) -> ResizeRequest {
    ResizeRequest {
        machine: "mch_m".to_owned(),
        cpus: Some(cpus),
        memory: None,
    }
}

fn now(cluster: &Lagging) -> Placed {
    let state = cluster.leader.lock().unwrap();
    let machines = state.table::<virtax_cluster::state::Machines>();
    machines.get(&String::from("mch_m")).unwrap().clone()
}

/// As the machine's worker does, once it is asked to: everything is in the machine's disks.
async fn its_worker_lifts(cluster: Arc<Lagging>) {
    while !now(&cluster).protected.is_some_and(|kept| kept.ending) {
        tokio::task::yield_now().await;
    }
    let said = proto::Change {
        change: Some(proto::change::Change::Reported(proto::Reported {
            reported: Some(Reported::Unprotected("mch_m".to_owned())),
            by: "w1".to_owned(),
            ..Default::default()
        })),
    };
    let mut state = cluster.leader.lock().unwrap();
    assert!(matches!(apply_to(&mut state, said), Outcome::Done(_)));
    *cluster.seen.lock().unwrap() = state.clone();
}

#[tokio::test]
async fn a_protected_machine_is_resized_once_its_protection_is_lifted_and_says_why() {
    let cluster = Arc::new(protected());
    let lifting = tokio::spawn(its_worker_lifts(Arc::clone(&cluster)));
    let machine = resized(&*cluster, to(2)).await.unwrap();
    lifting.await.unwrap();
    assert_eq!(machine.shape.unwrap().cpus, 2);
    let kept = machine.protected.unwrap();
    assert!(kept.keepers.is_empty() && !kept.ending);
    assert!(kept.lifted_for.contains("size"), "{}", kept.lifted_for);
}

#[tokio::test]
async fn a_resize_that_is_refused_for_its_own_reason_lifts_nothing() {
    let cluster = protected();
    let refused = resized(&cluster, to(3)).await.unwrap_err();
    assert_eq!(
        failure::detail_name(&refused).as_deref(),
        Some("virtax.machine.OverMost")
    );
    assert!(!now(&cluster).protected.unwrap().ending);
}

#[tokio::test]
async fn a_worker_that_does_not_lift_it_has_the_caller_told_so_and_nothing_changed() {
    let cluster = protected();
    let refused = resized(&cluster, to(2)).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    assert!(refused.message().contains("nothing was changed"));
    assert_eq!(now(&cluster).shape.unwrap().cpus, 1);
}
