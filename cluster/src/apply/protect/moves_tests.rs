//! Protected machines that move, whose workers drain, and whose protection is lifted for a while.

use super::*;

fn moves(to: &str, draining: &str) -> Change {
    Change::MoveMachine(proto::MoveMachine {
        machine: String::from("m1"),
        to: String::from(to),
        draining: String::from(draining),
        ..Default::default()
    })
}

fn hands_over(from: &str, to: &str) -> Change {
    Change::HandOver(proto::HandOver {
        machine: String::from("m1"),
        from: String::from(from),
        to: String::from(to),
    })
}

/// As [`kept`], with every keeper up to date.
fn whole(term: u64) -> Reported {
    let Reported::Protected(mut said) = kept(term) else {
        unreachable!()
    };
    said.behind.clear();
    Reported::Protected(said)
}

fn all_up() -> State {
    let mut state = asked();
    done(&mut state, says("w1", 3, whole(1)));
    state
}

fn node(change: fn(String) -> Change, node: &str) -> Change {
    change(String::from(node))
}

fn drain(name: &str) -> Change {
    node(|node| Change::Drain(proto::DrainNode { node }), name)
}

fn membership(state: &State, node: &str) -> proto::Membership {
    worker_at(state, node).unwrap().membership()
}

#[test]
fn a_protected_machine_moves_to_another_of_its_keepers_and_its_worker_waits_until_it_runs_there() {
    let mut state = all_up();
    done(&mut state, drain("w1"));
    done(&mut state, moves("w3", ""));
    assert_eq!(m1(&state).moving.as_deref(), Some("w3"));
    assert_eq!(m1(&state).on.as_deref(), Some("w1"), "until all is ready");
    let asked = state.clone();
    done(&mut state, moves("w3", ""));
    assert!(state == asked, "asked twice is asked once");
    refused_as(&state, moves("w2", ""), "virtax.machine.WrongPhase");
    for wrong in [hands_over("w1", "w2"), hands_over("w2", "w3")] {
        refused_as(&state, wrong, "virtax.cluster.NotTakenOver");
    }

    done(&mut state, hands_over("w1", "w3"));
    let machine = m1(&state);
    assert_eq!((machine.on.as_deref(), machine.moving), (Some("w3"), None));
    assert_eq!(keeping(&state).handed_from, "w1");
    assert_eq!(keeping(&state).term, 1, "it is claimed only now");
    let volume = volume(&state, "d1").unwrap();
    assert_eq!(
        (volume.open.as_deref(), volume.held.as_deref()),
        (Some("w3"), Some("w3"))
    );
    assert_eq!(volume.left, keeping(&state).volumes[0].left);
    assert_eq!(membership(&state, "w1"), proto::Membership::Draining);
    assert_eq!(holding(&state, "w1").unwrap().arriving, ["m1"]);
    refused_as(&state, moves("w2", ""), "virtax.machine.WrongPhase");

    let mut ran = state.clone();
    done(&mut ran, says("w3", 1, whole(2)));
    assert_eq!(keeping(&ran).handed_from, "");
    // It has a copy still, until the fourth worker has one in its place.
    assert_eq!(holding(&ran, "w1").unwrap().arriving, ["m1"]);
    let Reported::Protected(mut said) = whole(2) else {
        unreachable!()
    };
    said.keepers = ["w4", "w2", "w3"].map(String::from).to_vec();
    done(&mut ran, says("w3", 2, Reported::Protected(said)));
    assert_eq!(membership(&ran, "w1"), proto::Membership::Drained);

    // The worker it went to dies before it runs it: a third one takes it over.
    done(&mut state, over("w3", "w2", 2));
    assert_eq!(m1(&state).on.as_deref(), Some("w2"));
    assert_eq!(membership(&state, "w1"), proto::Membership::Draining);
}

#[test]
fn a_move_nobody_can_take_is_refused_and_says_who_could() {
    let state = protected_now();
    let why = |state: &State, to: &str| {
        refused_as(state, moves(to, ""), "virtax.cluster.MachineProtected").reason
    };
    let elsewhere = why(&state, "w4");
    assert!(elsewhere.ends_with("now that is w2"), "{elsewhere}");
    let behind = why(&state, "w3");
    assert!(behind.contains("does not have all of it yet"), "{behind}");
    done(&mut state.clone(), moves("w2", ""));

    let early = why(&asked(), "w2");
    assert!(early.contains("only begins to be protected"), "{early}");

    let mut alone = state.clone();
    let dead = |node| {
        Change::Health(proto::FoundHealth {
            node,
            found: proto::Found::Dead as i32,
        })
    };
    done(&mut alone, node(dead, "w2"));
    assert!(why(&alone, "").contains("neither w2 nor w3"));

    let mut ending = state;
    done(&mut ending, unprotect());
    assert!(why(&ending, "w2").contains("still being unprotected"));
}

#[test]
fn a_drain_moves_a_protected_machine_or_says_why_it_stays() {
    let mut state = protected_now();
    refused_as(&state, moves("", "w1"), "virtax.machine.WrongPhase");
    done(&mut state, drain("w1"));
    let mut stays = state.clone();
    done(
        &mut stays,
        node(|node| Change::Exclude(proto::ExcludeNode { node }), "w2"),
    );
    done(&mut stays, moves("", "w1"));
    let machine = m1(&stays);
    assert_eq!(machine.moving, None);
    assert!(machine.waiting.unwrap().starts_with(DRAIN_STAYS));
    done(
        &mut stays,
        node(|node| Change::Include(proto::IncludeNode { node }), "w2"),
    );
    done(&mut stays, moves("", "w1"));
    assert_eq!(m1(&stays).waiting, None);
    assert_eq!(m1(&stays).moving.as_deref(), Some("w2"), "w3 is behind");
}

/// Whatever is asked of a machine on its way, the handing over does not follow.
#[test]
fn a_machine_that_is_stopped_or_unprotected_meanwhile_is_not_handed_over() {
    for given in [stop(), unprotect()] {
        let mut state = all_up();
        done(&mut state, moves("w2", ""));
        done(&mut state, given);
        assert_eq!(m1(&state).moving, None);
        refused_as(
            &state,
            hands_over("w1", "w2"),
            "virtax.cluster.NotTakenOver",
        );
    }
    // The worker gives the move up.
    let mut state = all_up();
    done(&mut state, moves("w2", ""));
    done(
        &mut state,
        says(
            "w1",
            4,
            Reported::Stayed(proto::reported::Stayed {
                machine: String::from("m1"),
                doing: proto::Doing::Move as i32,
                why: String::from("w2 is not ready"),
                ..Default::default()
            }),
        ),
    );
    refused_as(
        &state,
        hands_over("w1", "w2"),
        "virtax.cluster.NotTakenOver",
    );
    assert_eq!(keeping(&state).term, 1, "it stays protected");
    done(&mut state, moves("w2", ""));
}

fn lift() -> Change {
    Change::LiftProtection(proto::LiftProtection {
        machine: String::from("m1"),
        why: String::from("a new size"),
    })
}

fn lifted() -> State {
    let mut state = all_up();
    done(&mut state, lift());
    assert!(keeping(&state).ending);
    done(
        &mut state,
        says("w1", 4, Reported::Unprotected(String::from("m1"))),
    );
    state
}

fn settled(sequence: u64) -> Change {
    says("w1", sequence, Reported::Settled(String::from("m1")))
}

/// The same without a number, whose refusal leaves nothing behind.
fn settled_too_early() -> Change {
    Change::Reported(proto::Reported {
        reported: Some(Reported::Settled(String::from("m1"))),
        ..Default::default()
    })
}

fn resize(cpus: u32) -> Change {
    Change::ResizeMachine(proto::ResizeMachine {
        machine: String::from("m1"),
        cpus: Some(cpus),
        memory: None,
    })
}

#[test]
fn a_lifted_machine_is_like_any_other_and_gets_its_keepers_again_once_it_settled() {
    let state = lifted();
    assert_eq!(
        keeping(&state),
        proto::Protected {
            lifted_for: String::from("a new size"),
            ..Default::default()
        }
    );
    refused_as(&state, over("w1", "w2", 9), "virtax.cluster.NotTakenOver");
    for given in what_must_not_happen() {
        done(&mut with_a_disk_to_plug(state.clone()), given);
    }
    let mut resized = state.clone();
    done(&mut resized, resize(1));
    assert!(keeping(&resized).keepers.is_empty(), "not at once");
    done(&mut resized, settled(5));
    assert_eq!(keeping(&resized).keepers.len(), 3);
    assert_eq!(keeping(&resized).lifted_for, "");

    // Paused, it has not settled, and the wish stays.
    let mut paused = state.clone();
    done(
        &mut paused,
        Change::PauseMachine(proto::PauseMachine {
            machine: String::from("m1"),
        }),
    );
    refused_as(&paused, settled_too_early(), "virtax.machine.WrongPhase");
    done(&mut paused, is("w1", 6, Phase::Paused));
    refused_as(&paused, settled_too_early(), "virtax.machine.WrongPhase");
    done(
        &mut paused,
        Change::ResumeMachine(proto::ResumeMachine {
            machine: String::from("m1"),
        }),
    );
    done(&mut paused, is("w1", 8, Phase::Running));
    done(&mut paused, settled(9));
    assert_eq!(keeping(&paused).keepers.len(), 3);

    // Stopped, it is protected when it runs again, as always.
    let mut stopped = state.clone();
    done(&mut stopped, stop());
    done(&mut stopped, is("w1", 5, Phase::Stopped));
    assert_eq!(keeping(&stopped), proto::Protected::default());

    let mut no_more = state;
    done(&mut no_more, unprotect());
    assert_eq!(m1(&no_more).protected, None);
}

#[test]
fn a_change_that_would_be_refused_anyway_lifts_nothing_and_says_its_own_reason() {
    for state in [asked(), protected_now()] {
        refused_as(&state, resize(9), "virtax.machine.OverMost");
        refused_as(
            &state,
            Change::GrowDisk(proto::GrowDisk {
                disk: String::from("d1"),
                size: 1,
            }),
            "virtax.machine.NotSmaller",
        );
        let resume = Change::ResumeMachine(proto::ResumeMachine {
            machine: String::from("m1"),
        });
        refused_as(&state, resume, "virtax.machine.WrongPhase");
        refused_as(&state, resize(1), "virtax.cluster.MachineProtected");
    }
}

#[test]
fn unprotected_while_it_is_lifted_a_machine_stays_so_and_a_moving_one_is_not_lifted() {
    let mut state = all_up();
    done(&mut state, lift());
    done(&mut state, protect());
    assert!(keeping(&state).ending, "it is protected again by itself");
    done(&mut state, unprotect());
    done(
        &mut state,
        says("w1", 4, Reported::Unprotected(String::from("m1"))),
    );
    assert_eq!(m1(&state).protected, None);

    let mut moving = all_up();
    done(&mut moving, moves("w2", ""));
    refused_as(&moving, lift(), "virtax.machine.WrongPhase");
}

/// Both workers would make it, and it would fail.
#[test]
fn a_machine_stays_while_a_point_of_its_past_is_made_and_its_drain_goes_on_after_that() {
    let mut state = protected_with_nothing_unfrozen();
    let mut moving = state.clone();
    done(&mut moving, moves("w2", ""));
    refused_as(&moving, capture(None), "virtax.machine.WrongPhase");
    done(&mut state, capture(None));
    let refusal = refused_as(&state, moves("w2", ""), "virtax.cluster.MachineProtected");
    assert!(
        refusal.reason.contains("point p1 of its past"),
        "{refusal:?}"
    );
    done(&mut state, drain("w1"));
    done(&mut state, moves("", "w1"));
    let waiting = m1(&state).waiting.expect("it says why it stays");
    assert!(waiting.contains("point p1 of its past"), "{waiting}");
    assert!(m1(&state).moving.is_none());

    // Taken over it goes on, and only where it is now the point is made or fails.
    let not = |by: &str| {
        let not = proto::reported::NotTaken {
            point: String::from("p1"),
            why: String::from("it is not here"),
        };
        says(by, 20, Reported::NotTaken(not))
    };
    let mut gone = state.clone();
    done(&mut gone, over("w1", "w2", 2));
    done(&mut gone, point_taken(21));
    done(&mut gone, not("w1"));
    let open = |state: &State| {
        let taken = state.table::<Taken>().get(&String::from("p1")).is_some();
        (p1(state).failed.is_none(), taken)
    };
    assert_eq!(open(&gone), (true, false), "w1 has no say any more");
    done(&mut gone, not("w2"));
    assert!(p1(&gone).failed.is_some());

    // Taken, but not whole in the pool: the worker is still at it. One it was taken over from does not hold the machine.
    let mut taken = state.clone();
    done(&mut taken, point_taken(22));
    done(&mut taken, moves("", "w1"));
    assert!(m1(&taken).moving.is_none());
    done(&mut taken, over("w1", "w2", 2));
    done(&mut taken, moves("w3", ""));

    done(&mut state, not("w1"));
    done(&mut state, moves("", "w1"));
    assert_eq!(m1(&state).moving.as_deref(), Some("w2"));
    assert_eq!(m1(&state).waiting, None);
}

#[test]
fn a_machine_is_not_handed_over_to_a_keeper_that_is_to_leave() {
    let mut state = all_up();
    let mut moving = state.clone();
    done(&mut state, drain("w1"));
    done(&mut state, says("w1", 4, leaves("w2")));
    assert_eq!(keeping(&state).leaving.as_deref(), Some("w2"));
    let refusal = refused_as(&state, moves("w2", ""), "virtax.cluster.MachineProtected");
    assert!(refusal.reason.contains("now that is w3"), "{refusal:?}");
    done(&mut state, moves("", "w1"));
    assert_eq!(m1(&state).moving.as_deref(), Some("w3"));

    // It is to leave only after the move was asked for.
    done(&mut moving, moves("w2", ""));
    done(&mut moving, says("w1", 4, leaves("w2")));
    refused_as(
        &moving,
        hands_over("w1", "w2"),
        "virtax.cluster.NotTakenOver",
    );
    // A takeover asks nobody.
    done(&mut moving, over("w1", "w2", 2));
    assert_eq!(keeping(&moving).leaving, None, "it runs there, and stays");
}

fn leaves(worker: &str) -> Reported {
    let Reported::Protected(mut said) = whole(1) else {
        unreachable!()
    };
    said.replace = Some(String::from(worker));
    Reported::Protected(said)
}
