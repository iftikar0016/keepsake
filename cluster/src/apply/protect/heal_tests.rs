use super::*;
use crate::apply::protect::heal::replace;

/// The worker of m1 says that it is protected in `term`, and `with` of its keepers.
fn with(term: u64, behind: &[&str], with: impl FnOnce(&mut proto::reported::Kept)) -> Reported {
    let Reported::Protected(mut said) = kept(term) else {
        unreachable!("that is what `kept` makes");
    };
    said.behind = behind.iter().map(|it| String::from(*it)).collect();
    with(&mut said);
    Reported::Protected(said)
}

fn away(worker: &str) -> Reported {
    with(1, &[worker], |said| said.replace = Some(worker.into()))
}

fn changing(state: &State) -> (Option<String>, Option<String>) {
    let kept = keeping(state);
    (kept.leaving, kept.coming)
}

fn some(leaving: &str, coming: &str) -> (Option<String>, Option<String>) {
    (Some(leaving.into()), Some(coming.into()))
}

#[test]
fn a_keeper_that_is_away_for_too_long_counts_until_another_one_does() {
    let mut state = protected_now();
    done(&mut state, says("w1", 4, away("w3")));
    assert_eq!(changing(&state), some("w3", "w4"));
    assert_eq!(keeping(&state).keepers, ["w1", "w2", "w3"]);
    assert_eq!(place::given_to(&state, "w4"), 1 << 30, "for the copy");
    assert_eq!(
        place::given_to(&state, "w4"),
        place::given_to_walked(&state, "w4")
    );
    let mut again = state.clone();
    done(&mut again, says("w1", 5, away("w3")));
    assert_eq!(m1(&again), m1(&state), "said again, nothing changes");

    // The new one may count before the cluster hears of it, and goes on with the machine.
    let mut over_there = state.clone();
    done(&mut over_there, over("w1", "w4", 2));
    assert_eq!(changing(&over_there), some("w3", "w4"));

    let now = ["w1", "w2", "w4"].map(String::from);
    let by = |term| with(term, &["w3"], |said| said.keepers = now.to_vec());
    let mut late = over_there.clone();
    let refused = apply_to(&mut late, change(says("w1", 5, by(1))));
    assert!(matches!(refused, Outcome::Refused(_)), "it runs elsewhere");
    done(&mut late, says("w4", 5, by(1)));
    assert_eq!(keeping(&late).keepers, ["w1", "w2", "w3"], "of an old term");
    for (mut state, on, term) in [(state, "w1", 1), (over_there, "w4", 2)] {
        done(&mut state, says(on, 6, by(term)));
        assert_eq!(keeping(&state).keepers, now);
        assert_eq!(changing(&state), (None, None));
        assert!(keeping(&state).behind.is_empty(), "w3 is none of them");
        assert_eq!(place::given_to(&state, "w3"), 0);
    }
}

#[test]
fn without_a_worker_that_can_take_its_place_a_keeper_is_exchanged_once_there_is_one() {
    let mut state = running_at(crate::rules::SIXTEENTH, 3);
    done(&mut state, protect());
    done(&mut state, says("w1", 3, kept(1)));
    done(&mut state, says("w1", 4, away("w3")));
    assert_eq!(changing(&state), (Some("w3".into()), None));
    // It comes back before that, and stays.
    let mut back = state.clone();
    done(&mut back, says("w1", 5, with(1, &[], |_| ())));
    assert_eq!(changing(&back), (None, None));
    // One that is drained does not stay, however well it follows.
    let drain = |node: &str| Change::Drain(proto::DrainNode { node: node.into() });
    let mut drained = state.clone();
    done(&mut drained, drain("w3"));
    let of = |state: &State| worker_at(state, "w3").unwrap().membership();
    assert_eq!(of(&drained), proto::Membership::Drained, "in vain");
    done(&mut drained, says("w1", 5, with(1, &[], |_| ())));
    assert_eq!(changing(&drained), (Some("w3".into()), None));
    let undrain = Change::Undrain(proto::UndrainNode { node: "w3".into() });
    done(&mut drained, undrain);
    assert_eq!(changing(&drained), (None, None), "it serves again");
    // Its copy may be heard of before its worker is.
    let mut soon = state.clone();
    let found = |found: proto::Found| {
        Change::Health(proto::FoundHealth {
            node: "w3".into(),
            found: found as i32,
        })
    };
    done(&mut soon, found(proto::Found::Dead));
    done(&mut soon, says("w1", 5, with(1, &[], |_| ())));
    assert_eq!(changing(&soon), (Some("w3".into()), None));
    done(&mut soon, found(proto::Found::Alive));
    assert_eq!(changing(&soon), (None, None));

    let join = |name: &str| {
        Change::Join(proto::JoinNode {
            name: name.into(),
            at: "10.0.0.9".into(),
            kind: proto::NodeKind::Worker as i32,
            applies: Some(crate::APPLIES),
            has: Some(model::Has {
                architecture: model::Architecture::X8664 as i32,
                interrupt_controllers: Vec::new(),
            }),
        })
    };
    done(&mut state, join("w9"));
    assert_eq!(changing(&state), some("w3", "w9"));
    // That one goes too, and there is no other: the same is taken again only when nobody else can.
    let gone = with(1, &["w3"], |said| said.given_up = Some("w9".into()));
    let mut other = state.clone();
    done(&mut other, join("w8"));
    done(&mut other, says("w1", 5, gone));
    assert_eq!(changing(&other), some("w3", "w8"));
}

/// A machine that is handed over leaves its worker as one of its keepers. That one is drained: it is to go too, and is needed
/// until then.
#[test]
fn a_machine_that_left_a_drained_worker_gets_another_keeper_in_its_place() {
    let mut state = protected_now();
    let drain = Change::Drain(proto::DrainNode { node: "w1".into() });
    done(&mut state, drain);
    assert_eq!(changing(&state), (None, None), "it runs there");
    done(&mut state, over("w1", "w2", 2));
    done(&mut state, says("w2", 5, with(2, &[], |_| ())));
    assert_eq!(changing(&state), some("w1", "w4"));
    assert_eq!(holding(&state, "w1").unwrap().arriving, ["m1"]);
    let now = with(2, &[], |said| {
        said.keepers = ["w4", "w2", "w3"].map(String::from).to_vec();
    });
    done(&mut state, says("w2", 6, now));
    let of = worker_at(&state, "w1").unwrap().membership();
    assert_eq!(of, proto::Membership::Drained);
}

#[test]
fn a_worker_leaves_once_another_one_keeps_the_machine_in_its_place() {
    let mut state = protected_now();
    let leave = || Change::Leave(proto::LeaveNode { node: "w3".into() });
    done(
        &mut state,
        Change::Drain(proto::DrainNode { node: "w3".into() }),
    );
    assert_eq!(changing(&state), some("w3", "w4"));
    let mut again = state.clone();
    replace(&mut again, "m1", "w3").unwrap();
    assert!(again == state, "asked again, nothing changes");
    let refusal = refused_as(&state, leave(), "virtax.cluster.MachineProtected");
    assert!(
        refusal.reason.contains("in its place: w4"),
        "{}",
        refusal.reason
    );
    // One at a time, and never the one it runs on.
    assert!(replace(&mut again, "m1", "w2").is_err());
    assert!(replace(&mut protected_now(), "m1", "w1").is_err());
    assert!(
        replace(&mut protected_now(), "m1", "w4").is_ok(),
        "no keeper"
    );
    let node = String::from("w4");
    done(
        &mut again,
        Change::Drain(proto::DrainNode { node: node.clone() }),
    );
    let coming = Change::Leave(proto::LeaveNode { node });
    refused_as(&again, coming, "virtax.cluster.MachineProtected");

    // Taken over by the one that was to leave, it stays.
    let mut stays = state.clone();
    done(&mut stays, over("w1", "w3", 2));
    assert_eq!(changing(&stays), (None, None));

    let now = with(1, &[], |said| {
        said.keepers = ["w1", "w2", "w4"].map(String::from).to_vec();
    });
    done(&mut state, says("w1", 4, now));
    done(&mut state, leave());
}
