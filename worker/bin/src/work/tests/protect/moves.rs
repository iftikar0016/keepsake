//! Protected machines that are handed over, whose worker drains, and whose protection is lifted for a while.

use super::*;

impl Three {
    /// The cluster has it handed over to `to`.
    fn moves(&self, to: &str) {
        self.change(|m| m.protected.as_mut().unwrap().hands_to = Some(to.into()));
    }

    /// The cluster agreed that worker-2 goes on with it, and that one is gone by then.
    async fn handed_over_to_nobody(&self) {
        let over = crate::state::HandOver {
            machine: "m".into(),
            from: "worker-0".into(),
            to: "worker-2".into(),
        };
        let there = self.local.beside("worker-2".into());
        there.hand_over(over).await.unwrap().unwrap();
    }

    fn kept(&self) -> Protected {
        self.m().protected.unwrap()
    }

    /// Whether the vmm that has the machine at `side` was told to have it stand still.
    fn stands_still(&self, side: usize) -> bool {
        let running = self.sides[side].processes.running.lock().unwrap();
        running
            .values()
            .any(|(_, vmm)| vmm.0.lock().unwrap().stands_still)
    }

    /// As its keepers do to a vmm whose machine was claimed from under it.
    async fn is_refused_once_claimed(&self, side: usize, claims: usize, by: &str) {
        self.until("the machine is claimed", |three| {
            three.keepers.claims_of(by) > claims
        })
        .await;
        self.sides[side].vmm_dies("m");
    }
}

#[tokio::test]
async fn a_machine_handed_over_goes_on_in_the_copy_there_and_a_copy_stands_by_where_it_was() {
    let three = Three::standing_by().await;
    for (from, to) in [(0, 2), (2, 1), (1, 0)] {
        let claims = three.keepers.claims_of(NODES[to]);
        three.moves(NODES[to]);
        three
            .until("it stands still where it was", |three| {
                three.stands_still(from) || three.keepers.claims_of(NODES[to]) > claims
            })
            .await;
        assert!(three.stands_still(from), "before it is claimed");
        three.is_refused_once_claimed(from, claims, NODES[to]).await;
        three
            .until("it runs there, and is protected", |three| {
                three.never_booted();
                three.m().on == Some(NODES[to].into())
                    && three.sides[to].vmms("m").len() == 1
                    && three.kept().handed_from.is_none()
            })
            .await;
        assert!(three.sides[to].standbys("m").1, "in the copy that stood by");
        assert_eq!(three.sides[from].drops(), 0, "its disks are not let go");
        three
            .until("a copy stands by at the other two", |three| {
                (0..3).all(|side| three.sides[side].standbys("m").0 == usize::from(side != to))
            })
            .await;
        assert_eq!(three.kept().hands_to, None);
    }
    three.end().await;
}

#[tokio::test]
async fn a_handing_over_whose_answer_is_lost_goes_through_once() {
    let three = Three::standing_by().await;
    three.sides[2].local.loses_an_answer(Vec::new());
    three.moves("worker-2");
    three.is_refused_once_claimed(0, 0, "worker-2").await;
    three
        .until("it runs there", |three| {
            three.never_booted();
            three.sides[2].vmms("m").len() == 1 && three.kept().handed_from.is_none()
        })
        .await;
    assert_eq!(three.keepers.claims_of("worker-2"), 1);
    assert!(
        !three.sides[2]
            .disk_orders()
            .contains(&("give up", String::from("m.root"))),
        "its disks stay open"
    );
    three.end().await;
}

#[tokio::test]
async fn a_machine_whose_copy_is_not_ready_there_stays_where_it_is_and_says_why() {
    let mut three = Three::standing_by().await;
    three.sides[1].stop().await;
    let vmm = three.sides[0].vmms("m");
    three.moves("worker-1");
    three
        .until("the move is given up", |three| {
            three.kept().hands_to.is_none()
        })
        .await;
    assert_eq!(three.m().on, Some("worker-0".into()));
    assert_eq!(three.sides[0].vmms("m"), vmm);
    assert!(!three.stands_still(0) && three.term() > 0);

    // It is there, and does not have all of the machine.
    let ready = &three.sides[2].processes.starts.standby_late;
    ready.store(true, std::sync::atomic::Ordering::SeqCst);
    three.moves("worker-2");
    three
        .until("the move is given up", |three| {
            three.kept().hands_to.is_none()
        })
        .await;
    assert_eq!(three.keepers.claims_of("worker-2"), 0, "nobody claims it");
    assert_eq!(three.m().on, Some("worker-0".into()));
    three.end().await;
}

/// The worker it goes to stops at the worst moment: the cluster agreed, and nobody claims the machine. Its old vmm is ended,
/// and a keeper goes on with it as after any crash.
#[tokio::test]
async fn a_machine_nobody_claims_after_it_was_handed_over_goes_on_at_another_keeper() {
    let mut three = Three::standing_by().await;
    three.sides[2].stop().await;
    three.moves("worker-2");
    three.handed_over_to_nobody().await;
    three
        .until("its old vmm is ended", |three| {
            three.sides[0].vmms("m").is_empty()
        })
        .await;
    three.keepers.claims("worker-1", "m", "worker-0");
    three
        .until("it runs on the third", |three| {
            three.never_booted();
            three.m().on == Some("worker-1".into()) && !three.sides[1].vmms("m").is_empty()
        })
        .await;
    three.end().await;
}

/// Its old worker does as nobody but the one the cluster agreed on asks.
#[tokio::test]
async fn a_machine_stands_still_only_for_the_worker_it_was_handed_over_to() {
    let mut three = Three::standing_by().await;
    three.sides[2].stop().await;
    let asks = |three: &Three, node: &str| {
        let local = three.local.beside(node.into());
        async move { local.stand_still(&"worker-0".into(), &"m".into()).await }
    };
    three.moves("worker-2");
    assert!(asks(&three, "worker-2").await.is_err(), "not agreed yet");
    three.handed_over_to_nobody().await;
    assert!(asks(&three, "worker-1").await.is_err());
    assert!(!three.stands_still(0));
    asks(&three, "worker-2").await.unwrap();
    assert!(three.stands_still(0));
    three.end().await;
}

#[tokio::test]
async fn a_worker_that_drains_holds_nothing_of_a_machine_it_keeps_until_it_serves_again() {
    let three = Three::standing_by().await;
    three.sides[1].local.drains(true);
    three.nothing_left(1).await;
    three
        .until("it listens to its keeper no more", |three| {
            three.keepers.listening("worker-1") == 0
        })
        .await;
    assert!(three.kept().keepers.contains(&"worker-1".into()));
    three.sides[1].local.drains(false);
    three
        .until("a copy stands by again, and it listens", |three| {
            three.sides[1].standbys("m") == (1, false) && three.keepers.listening("worker-1") == 1
        })
        .await;
    three.end().await;
}

/// Its machine handed over, the worker that drains has nothing of it left, no copy either.
#[tokio::test]
async fn a_machine_that_left_a_draining_worker_leaves_nothing_there() {
    let three = Three::standing_by().await;
    three.sides[0].local.drains(true);
    let claims = three.keepers.claims_of("worker-1");
    three.moves("worker-1");
    three.is_refused_once_claimed(0, claims, "worker-1").await;
    three
        .until("it runs there", |three| {
            !three.sides[1].vmms("m").is_empty()
        })
        .await;
    three.nothing_left(0).await;
    three.end().await;
}

#[tokio::test]
async fn a_machine_whose_protection_was_lifted_is_protected_again_once_nothing_changed_for_a_moment()
 {
    let three = Three::protected().await;
    three.change(|m| {
        let kept = m.protected.as_mut().unwrap();
        (kept.ending, kept.lifted_for) = (true, Some(String::from("another size")));
    });
    three
        .until("it is lifted", |three| three.kept().keepers.is_empty())
        .await;
    assert_eq!(three.sides[0].vmms("m"), [None], "its vmm runs on");
    let lifted = |three: &Three| three.kept().lifted_for.is_some();
    // One change after the other, each soon after the one before.
    for memory in [2, 3, 4] {
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(lifted(&three), "not in between");
        three.change(|m| m.shape.memory = memory * 64 * MIB);
    }
    three
        .until("its worker says that it settled", |three| !lifted(three))
        .await;
    // The cluster chooses its keepers again.
    three.protect();
    three
        .until("it is protected again", |three| three.term() > 0)
        .await;
    assert_eq!(three.keepers.claims_of("worker-0"), 2, "copied once more");
    three.end().await;
}
