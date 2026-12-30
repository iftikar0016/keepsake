#![allow(deprecated, reason = "tests build and read agreed states whole")]
use super::super::*;
use super::*;

#[path = "protect/moves_tests.rs"]
mod moves;

const LIVE: &str = "d1-live";

fn change(change: Change) -> proto::Change {
    proto::Change {
        change: Some(change),
    }
}

fn done(state: &mut State, given: Change) -> Answer {
    match apply_to(state, change(given)) {
        Outcome::Done(answer) => answer,
        Outcome::Refused(refusal) => panic!("refused: {refusal:?}"),
    }
}

/// `given` is refused by `why`, and nothing of the state changes.
#[track_caller]
fn refused_as(state: &State, given: Change, why: &str) -> Refusal {
    let mut after = state.clone();
    match apply_to(&mut after, change(given.clone())) {
        Outcome::Refused(refusal) => {
            assert_eq!(refusal.detail_type, why, "{given:?}: {refusal:?}");
            assert!(after == *state, "{given:?}: a refusal changes nothing");
            refusal
        }
        Outcome::Done(_) => panic!("not refused: {given:?}"),
    }
}

/// What a worker says without a number: applied whenever it comes.
fn says(by: &str, sequence: u64, reported: Reported) -> Change {
    Change::Reported(proto::Reported {
        reported: Some(reported),
        by: String::from(by),
        incarnation: 1,
        sequence,
        made_of: None,
    })
}

fn is(by: &str, sequence: u64, to: Phase) -> Change {
    says(
        by,
        sequence,
        Reported::Transition(proto::Transition {
            machine: String::from("m1"),
            to: to as i32,
            on: String::from(by),
        }),
    )
}

fn protect() -> Change {
    Change::ProtectMachine(proto::ProtectMachine {
        machine: String::from("m1"),
    })
}

fn unprotect() -> Change {
    Change::UnprotectMachine(proto::UnprotectMachine {
        machine: String::from("m1"),
    })
}

fn stop() -> Change {
    Change::StopMachine(proto::StopMachine {
        machine: String::from("m1"),
        force: true,
        grace: 0,
    })
}

fn start() -> Change {
    Change::StartMachine(proto::StartMachine {
        machine: String::from("m1"),
        on: String::from("w1"),
    })
}

fn kept(term: u64) -> Reported {
    Reported::Protected(proto::reported::Kept {
        machine: String::from("m1"),
        term,
        token: String::from("the first time"),
        behind: vec![String::from("w3"), String::from("w4")],
        volumes: vec![proto::KeptVolume {
            volume: String::from("d1"),
            left: Some(proto::LiveLeft {
                layer: String::from(LIVE),
                end: 4096,
                sequence: 12,
            }),
        }],
        ..Default::default()
    })
}

fn over(from: &str, to: &str, term: u64) -> Change {
    Change::TakeOver(proto::TakeOver {
        machine: String::from("m1"),
        from: String::from(from),
        to: String::from(to),
        term,
    })
}

fn m1(state: &State) -> proto::Placed {
    machine_at(state, "m1").unwrap().clone()
}

fn keeping(state: &State) -> proto::Protected {
    m1(state).protected.expect("it is protected")
}

/// `workers` workers, and a machine running on w1 with its disk d1, of whose
/// live layer w1 holds two places.
fn running_at(rules: u32, workers: usize) -> State {
    let mut state = held::with(
        proto::State {
            rules,
            ..Default::default()
        },
        Vec::new(),
    );
    for at in 1..=workers {
        done(
            &mut state,
            Change::Join(proto::JoinNode {
                name: format!("w{at}"),
                at: format!("10.0.0.{at}"),
                kind: proto::NodeKind::Worker as i32,
                applies: Some(crate::APPLIES),
                has: Some(model::Has {
                    architecture: model::Architecture::X8664 as i32,
                    interrupt_controllers: Vec::new(),
                }),
            }),
        );
    }
    done(
        &mut state,
        Change::CreateDisk(proto::CreateDisk {
            id: String::from("d1"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from(LIVE),
            base: String::from("d1-base"),
        }),
    );
    done(
        &mut state,
        Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d1"),
                ..Default::default()
            })),
            ..Default::default()
        }),
    );
    done(
        &mut state,
        Change::Reported(proto::Reported {
            reported: Some(Reported::Empty(String::from("d1-base"))),
            ..Default::default()
        }),
    );
    done(
        &mut state,
        Change::CreateMachine(proto::CreateMachine {
            id: String::from("m1"),
            made: None,
            start: Some(model::Start {
                from: Some(model::start::From::Efi(model::FromEfi {
                    architecture: None,
                    disk: String::from("d1"),
                    size: Some(model::Size {
                        cpus: 2,
                        memory: 1 << 30,
                        most: None,
                    }),
                })),
            }),
            described: None,
            devices: Vec::new(),
            on: String::from("w1"),
        }),
    );
    done(
        &mut state,
        says(
            "w1",
            1,
            Reported::Granted(proto::reported::Granted {
                granted: Some(proto::Segment {
                    on: String::from("pool"),
                    at: 7,
                    r#use: None,
                }),
                to: Some(disk_layer(LIVE)),
                by: String::from("w1"),
                also: vec![proto::Segment {
                    on: String::from("pool"),
                    at: 9,
                    r#use: None,
                }],
                runs: Vec::new(),
            }),
        ),
    );
    done(&mut state, is("w1", 2, Phase::Running));
    state
}

fn running() -> State {
    running_at(crate::rules::SIXTEENTH, 4)
}

fn asked() -> State {
    let mut state = running();
    done(&mut state, protect());
    state
}

/// The machine protected on w1 in term 1, with w1, w2 and w3 as its keepers.
fn protected_now() -> State {
    let mut state = asked();
    done(&mut state, says("w1", 3, kept(1)));
    state
}

#[test]
fn a_running_machine_gets_its_own_worker_and_two_others_as_keepers_and_its_ends_once_it_is_protected()
 {
    let state = asked();
    assert_eq!(keeping(&state).keepers, ["w1", "w2", "w3"]);
    assert_eq!(keeping(&state).term, 0, "asked is not protected");
    let state = protected_now();
    assert_eq!(keeping(&state).term, 1);
    assert_eq!(keeping(&state).volumes[0].left.as_ref().unwrap().end, 4096);
    assert_eq!(keeping(&state).token, "the first time");
    assert_eq!(
        keeping(&state).behind,
        ["w3"],
        "only a keeper can be behind"
    );
    let mut over_there = state.clone();
    done(&mut over_there, over("w1", "w3", 2));
    assert!(
        keeping(&over_there).behind.is_empty(),
        "it goes on there all the same, and its worker says anew"
    );
    let mut again = state.clone();
    done(&mut again, protect());
    assert!(again == state, "asked again, nothing changes");
}

#[test]
fn a_worker_that_takes_no_machine_is_no_keeper() {
    let mut state = running();
    done(
        &mut state,
        Change::Exclude(proto::ExcludeNode {
            node: String::from("w2"),
        }),
    );
    done(&mut state, protect());
    assert_eq!(keeping(&state).keepers, ["w1", "w3", "w4"]);
}

#[test]
fn a_running_machine_is_not_protected_without_two_other_workers() {
    let state = running_at(crate::rules::SIXTEENTH, 2);
    refused_as(&state, protect(), "virtax.cluster.TooFewKeepers");
}

#[test]
fn below_the_sixteenth_rules_nothing_of_it_is_there() {
    let state = running_at(crate::rules::FOURTEENTH, 4);
    for change in [
        protect(),
        unprotect(),
        over("w1", "w2", 2),
        Change::Reported(proto::Reported {
            reported: Some(kept(1)),
            ..Default::default()
        }),
    ] {
        refused_as(&state, change, "virtax.cluster.Malformed");
    }
}

/// Each change that would write to the volume, freeze it or give the machine another shape.
fn what_must_not_happen() -> Vec<Change> {
    let machine = || String::from("m1");
    vec![
        Change::PauseMachine(proto::PauseMachine { machine: machine() }),
        Change::HibernateMachine(proto::HibernateMachine { machine: machine() }),
        Change::CaptureMachine(proto::CaptureMachine {
            machine: machine(),
            point: String::from("p1"),
            made: None,
            described: None,
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: String::from("d2"),
                live: String::from("d1-next"),
            }],
        }),
        Change::ResizeMachine(proto::ResizeMachine {
            machine: machine(),
            cpus: Some(1),
            memory: None,
        }),
        Change::PlugDevice(proto::PlugDevice {
            machine: machine(),
            device: Some(proto::NewDevice {
                kind: Some(proto::new_device::Kind::Block(model::BlockDevice {
                    name: String::from("more"),
                    disk: String::from("d9"),
                    ..Default::default()
                })),
            }),
        }),
        Change::CopyDisk(proto::CopyDisk {
            id: String::from("d2"),
            disk: String::from("d1"),
            live: String::from("d2-live"),
            source_live: String::from("d1-next"),
            ..Default::default()
        }),
        Change::GrowDisk(proto::GrowDisk {
            disk: String::from("d1"),
            size: 2 << 30,
        }),
    ]
}

/// With another disk, d9, that is no machine's.
fn with_a_disk_to_plug(mut state: State) -> State {
    done(
        &mut state,
        Change::CreateDisk(proto::CreateDisk {
            id: String::from("d9"),
            made: None,
            size: 1 << 30,
            described: None,
            live: String::from("d9-live"),
            base: String::from("d9-base"),
        }),
    );
    done(
        &mut state,
        Change::Reported(proto::Reported {
            reported: Some(Reported::Ready(proto::ReadyDisk {
                disk: String::from("d9"),
                ..Default::default()
            })),
            ..Default::default()
        }),
    );
    state
}

#[test]
fn what_would_write_to_a_protected_machines_volumes_or_freeze_them_is_refused() {
    let mut ending = protected_now();
    done(&mut ending, unprotect());
    for (state, says) in [
        (asked(), "unprotect it first"),
        (protected_now(), "unprotect it first"),
        (ending, "still being unprotected"),
    ] {
        let state = with_a_disk_to_plug(state);
        for change in what_must_not_happen() {
            let refusal = refused_as(&state, change, "virtax.cluster.MachineProtected");
            assert!(refusal.reason.contains(says), "{}", refusal.reason);
        }
    }
    let mut stopped = protected_now();
    done(&mut stopped, stop());
    done(&mut stopped, is("w1", 4, Phase::Stopped));
    let grow = what_must_not_happen().pop().unwrap();
    done(&mut stopped, grow);
}

#[test]
fn a_takeover_puts_the_machine_its_volumes_and_their_places_on_the_keeper() {
    let mut state = protected_now();
    let answer = done(&mut state, over("w1", "w3", 2));
    assert_eq!(
        answer.decode::<proto::Placed>().unwrap().on.as_deref(),
        Some("w3")
    );
    let machine = m1(&state);
    assert_eq!(
        (machine.phase(), machine.wanted(), machine.arriving.clone()),
        (Phase::Running, Phase::Running, None)
    );
    assert_eq!(keeping(&state).term, 2);
    assert_eq!(keeping(&state).keepers, ["w1", "w2", "w3"]);
    let volume = volume(&state, "d1").unwrap();
    assert_eq!(
        (volume.open.as_deref(), volume.held.as_deref()),
        (Some("w3"), Some("w3"))
    );
    assert_eq!(volume.left, keeping(&state).volumes[0].left);
    let holders: Vec<(u64, String)> = state
        .segments()
        .iter()
        .filter_map(|segment| match &segment.r#use {
            Some(proto::segment::Use::Held(held)) => Some((segment.at, held.by.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(holders, [(7, String::from("w3")), (9, String::from("w3"))]);
    // Nothing the old worker still says of it counts, whatever it is.
    for (at, late) in [
        is("w1", 10, Phase::Stopped),
        is("w1", 11, Phase::Running),
        says("w1", 12, kept(9)),
    ]
    .into_iter()
    .enumerate()
    {
        let mut after = state.clone();
        let outcome = apply_to(&mut after, change(late));
        assert!(
            matches!(&outcome, Outcome::Refused(refusal) if refusal.detail_type == "virtax.cluster.NotItsWorker"),
            "{at}: {outcome:?}"
        );
        assert_eq!(m1(&after), machine);
    }
    done(
        &mut state,
        says(
            "w1",
            13,
            Reported::Dropped(proto::reported::Dropped {
                node: String::from("w1"),
                volumes: vec![String::from("d1")],
            }),
        ),
    );
    assert_eq!(
        super::super::volume(&state, "d1").unwrap().held.as_deref(),
        Some("w3")
    );
    // And from there again, back to the first.
    done(&mut state, over("w3", "w1", 5));
    assert_eq!(m1(&state).on.as_deref(), Some("w1"));
}

#[test]
fn a_takeover_is_refused_whenever_another_may_run_the_machine_or_its_volumes_are_not_whole() {
    let now = protected_now();
    let after = |changes: Vec<Change>| {
        let mut state = protected_now();
        for change in changes {
            done(&mut state, change);
        }
        state
    };
    for (case, state, given) in [
        ("not protected", running(), over("w1", "w2", 2)),
        ("asked, not protected yet", asked(), over("w1", "w2", 2)),
        ("the term it runs in", now.clone(), over("w1", "w2", 1)),
        ("on another worker", now.clone(), over("w2", "w3", 2)),
        ("to no keeper", now.clone(), over("w1", "w4", 2)),
        ("to where it is", now.clone(), over("w1", "w1", 2)),
        (
            "the second of two, in a lower term",
            after(vec![over("w1", "w3", 7)]),
            over("w3", "w2", 6),
        ),
        (
            "the second of two, from where it was",
            after(vec![over("w1", "w3", 7)]),
            over("w1", "w2", 8),
        ),
        (
            "being unprotected, and its volumes written to",
            after(vec![unprotect(), says("w1", 4, kept(0))]),
            over("w1", "w2", 2),
        ),
        ("stopping", after(vec![stop()]), over("w1", "w2", 2)),
        (
            "stopped",
            after(vec![stop(), is("w1", 4, Phase::Stopped)]),
            over("w1", "w2", 2),
        ),
        (
            "started again, not protected yet",
            after(vec![
                stop(),
                is("w1", 4, Phase::Stopped),
                start(),
                is("w1", 5, Phase::Running),
            ]),
            over("w1", "w2", 2),
        ),
    ] {
        let refusal = refused_as(&state, given, "virtax.cluster.NotTakenOver");
        let why: proto::NotTakenOver = refusal.decode().unwrap();
        assert!(!why.why.is_empty(), "{case}");
    }
}

/// The rule that the volume stands still: before its worker writes to it, the
/// record says so, and nobody opens it from where it ended.
#[test]
fn a_machine_whose_worker_begins_to_write_its_volumes_is_not_taken_over() {
    let mut state = protected_now();
    let Reported::Protected(mut said) = kept(0) else {
        unreachable!()
    };
    said.volumes.clear();
    done(&mut state, says("w1", 4, Reported::Protected(said)));
    assert_eq!(
        (keeping(&state).term, keeping(&state).volumes.len()),
        (0, 0)
    );
    refused_as(&state, over("w1", "w2", 9), "virtax.cluster.NotTakenOver");
}

#[test]
fn a_dead_worker_is_taken_over_from_too() {
    let mut state = protected_now();
    done(
        &mut state,
        Change::Health(proto::FoundHealth {
            node: String::from("w1"),
            found: proto::Found::Dead as i32,
        }),
    );
    done(&mut state, over("w1", "w2", 2));
    assert_eq!(m1(&state).on.as_deref(), Some("w2"));
}

#[test]
fn its_worker_says_it_is_protected_only_with_the_end_of_every_volume_and_whole_frozen_layers() {
    let state = asked();
    let told = |change: fn(&mut proto::reported::Kept)| {
        let Reported::Protected(mut said) = kept(1) else {
            unreachable!()
        };
        change(&mut said);
        Change::Reported(proto::Reported {
            reported: Some(Reported::Protected(said)),
            ..Default::default()
        })
    };
    for wrong in [
        told(|said| said.volumes.clear()),
        told(|said| said.volumes[0].left = None),
        told(|said| said.volumes[0].left.as_mut().unwrap().layer = String::from("other")),
        told(|said| said.volumes.push(said.volumes[0].clone())),
    ] {
        refused_as(&state, wrong, "virtax.cluster.Malformed");
    }
    refused_as(&running(), told(|_| ()), "virtax.cluster.NotProtected");
    // A disk copied before has a frozen layer that is in no pool yet.
    let mut copied = running();
    done(
        &mut copied,
        Change::CopyDisk(proto::CopyDisk {
            id: String::from("d2"),
            disk: String::from("d1"),
            live: String::from("d2-live"),
            source_live: String::from("d1-next"),
            ..Default::default()
        }),
    );
    done(&mut copied, protect());
    let next = told(|said| said.volumes[0].left.as_mut().unwrap().layer = String::from("d1-next"));
    refused_as(&copied, next.clone(), "virtax.cluster.Malformed");
    done(
        &mut copied,
        Change::Reported(proto::Reported {
            reported: Some(Reported::Whole(disk_layer(LIVE))),
            ..Default::default()
        }),
    );
    done(&mut copied, next);
    assert_eq!(keeping(&copied).term, 1);
}

#[test]
fn a_stopped_machine_is_kept_no_more_and_gets_its_keepers_again_when_it_runs() {
    let mut state = protected_now();
    done(&mut state, stop());
    assert_eq!(keeping(&state).term, 1, "until it stopped its volumes lack");
    done(&mut state, is("w1", 4, Phase::Stopped));
    assert_eq!(keeping(&state), proto::Protected::default());
    done(&mut state, start());
    assert!(keeping(&state).keepers.is_empty());
    done(&mut state, is("w1", 5, Phase::Running));
    assert_eq!(keeping(&state).keepers.len(), 3);
    assert_eq!(keeping(&state).term, 0);
}

#[test]
fn a_stopped_machine_can_be_protected_and_unprotected_at_once() {
    let mut state = running();
    done(&mut state, stop());
    done(&mut state, is("w1", 4, Phase::Stopped));
    done(&mut state, protect());
    assert_eq!(keeping(&state), proto::Protected::default());
    done(&mut state, unprotect());
    assert_eq!(m1(&state).protected, None);
    done(&mut state, unprotect());
}

#[test]
fn a_machine_started_without_two_other_workers_gets_its_keepers_once_they_are_there() {
    let mut state = protected_now();
    done(&mut state, stop());
    done(&mut state, is("w1", 4, Phase::Stopped));
    let found = |node: &str, found: proto::Found| {
        Change::Health(proto::FoundHealth {
            node: String::from(node),
            found: found as i32,
        })
    };
    for node in ["w2", "w3"] {
        done(&mut state, found(node, proto::Found::Dead));
    }
    done(&mut state, start());
    done(&mut state, is("w1", 5, Phase::Running));
    assert!(keeping(&state).keepers.is_empty());
    done(&mut state, found("w3", proto::Found::Alive));
    assert_eq!(keeping(&state).keepers.len(), 3);
}

#[test]
fn a_machine_is_unprotected_once_its_worker_wrote_down_what_was_kept() {
    for mut state in [asked(), protected_now()] {
        let ended = says("w1", 9, Reported::Unprotected(String::from("m1")));
        let mut early = state.clone();
        done(&mut early, ended.clone());
        assert_eq!(m1(&early), m1(&state), "nobody asked for it");
        done(&mut state, unprotect());
        assert!(keeping(&state).ending);
        refused_as(&state, protect(), "virtax.cluster.MachineProtected");
        done(&mut state, ended);
        assert_eq!(m1(&state).protected, None);
    }
    let mut stopped = protected_now();
    done(&mut stopped, unprotect());
    done(&mut stopped, stop());
    done(&mut stopped, is("w1", 9, Phase::Stopped));
    assert_eq!(m1(&stopped).protected, None, "a stop writes it down too");
}

#[test]
fn a_machine_is_protected_only_where_nothing_else_is_under_way() {
    let mut paused = running();
    done(
        &mut paused,
        Change::PauseMachine(proto::PauseMachine {
            machine: String::from("m1"),
        }),
    );
    refused_as(&paused, protect(), "virtax.machine.WrongPhase");
    done(&mut paused, is("w1", 3, Phase::Paused));
    refused_as(&paused, protect(), "virtax.machine.WrongPhase");
    let mut moving = running();
    done(
        &mut moving,
        Change::MoveMachine(proto::MoveMachine {
            machine: String::from("m1"),
            to: String::from("w2"),
            ..Default::default()
        }),
    );
    refused_as(&moving, protect(), "virtax.machine.WrongPhase");
    let mut captured = running();
    done(
        &mut captured,
        Change::CaptureMachine(proto::CaptureMachine {
            machine: String::from("m1"),
            point: String::from("p1"),
            made: None,
            described: None,
            disks: vec![proto::CapturedDisk {
                name: String::from("boot"),
                disk: String::from("d2"),
                live: String::from("d1-next"),
            }],
        }),
    );
    refused_as(&captured, protect(), "virtax.machine.WrongPhase");
}

/// A copy stands by at each other keeper, with all of the machine's memory: placement counts it there, wherever the machine is.
#[test]
fn a_protected_machines_memory_counts_on_all_three_of_its_keepers() {
    let given = |state: &State| -> Vec<u64> {
        ["w1", "w2", "w3", "w4"]
            .into_iter()
            .map(|worker| {
                let given = place::given_to(state, worker);
                assert_eq!(given, place::given_to_walked(state, worker), "{worker}");
                given >> 30
            })
            .collect()
    };
    assert_eq!(given(&running()), [1, 0, 0, 0]);
    let mut state = protected_now();
    assert_eq!(given(&state), [1, 1, 1, 0]);
    done(&mut state, over("w1", "w3", 2));
    assert_eq!(given(&state), [1, 1, 1, 0], "as before");
    let mut ending = state.clone();
    done(&mut ending, unprotect());
    done(
        &mut ending,
        says("w3", 1, Reported::Unprotected(String::from("m1"))),
    );
    assert_eq!(given(&ending), [0, 0, 1, 0]);
    done(&mut state, stop());
    done(&mut state, is("w3", 1, Phase::Stopped));
    assert_eq!(given(&state), [0, 0, 0, 0]);
}

/// Workers with room for a machine of 1 GiB, but for those of `full`.
fn with_room_but(full: &[&str]) -> State {
    let mut state = running();
    for worker in ["w1", "w2", "w3", "w4"] {
        done(
            &mut state,
            Change::Capacity(proto::Capacity {
                node: String::from(worker),
                cpus: 8,
                memory_total: 8 << 30,
                memory_in_use: Some(if full.contains(&worker) {
                    (8 << 30) - (1 << 29)
                } else {
                    1 << 30
                }),
                ..Default::default()
            }),
        );
    }
    state
}

#[test]
fn a_machine_is_not_protected_where_its_copies_do_not_fit() {
    let mut state = with_room_but(&["w2"]);
    done(&mut state, protect());
    assert_eq!(keeping(&state).keepers, ["w1", "w3", "w4"]);
    let refusal = refused_as(
        &with_room_but(&["w2", "w4"]),
        protect(),
        "virtax.cluster.TooFewKeepers",
    );
    assert!(refusal.reason.contains("room for all of its memory"));
}

#[test]
fn a_worker_that_keeps_a_protected_machine_does_not_leave_dead_or_alive() {
    let mut state = protected_now();
    let left = keeping(&state).keepers[1].clone();
    done(
        &mut state,
        Change::Drain(proto::DrainNode { node: left.clone() }),
    );
    let leave = || Change::Leave(proto::LeaveNode { node: left.clone() });
    refused_as(&state, leave(), "virtax.cluster.MachineProtected");
    done(
        &mut state,
        Change::Health(proto::FoundHealth {
            node: left.clone(),
            found: proto::Found::Dead as i32,
        }),
    );
    let refusal = refused_as(&state, leave(), "virtax.cluster.MachineProtected");
    assert!(refusal.reason.contains("m1"), "{}", refusal.reason);
    done(&mut state, unprotect());
    done(
        &mut state,
        says("w1", 4, Reported::Unprotected(String::from("m1"))),
    );
    done(&mut state, leave());
    done(&mut state, protect());
    assert!(!keeping(&state).keepers.contains(&left));
}

/// Protected as a worker does it: what the disk's live layer had is frozen and whole in the pool, and the next one, which has
/// nothing, stands still.
fn protected_with_nothing_unfrozen() -> State {
    let mut state = asked();
    let frozen = proto::reported::Frozen {
        frozen: String::from("d1"),
        live: String::from("d1-next"),
    };
    done(&mut state, says("w1", 3, Reported::Frozen(frozen)));
    done(&mut state, says("w1", 4, Reported::Whole(disk_layer(LIVE))));
    let Reported::Protected(mut kept) = kept(1) else {
        unreachable!()
    };
    kept.volumes[0].left = Some(proto::LiveLeft {
        layer: String::from("d1-next"),
        ..Default::default()
    });
    done(&mut state, says("w1", 5, Reported::Protected(kept)));
    state
}

fn time(seconds: i64) -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp { seconds, nanos: 5 })
}

fn capture(at: Option<prost_types::Timestamp>) -> Change {
    let capture = proto::CaptureMachine {
        machine: String::from("m1"),
        point: String::from("p1"),
        made: time(100),
        described: None,
        disks: vec![proto::CapturedDisk {
            name: String::from("boot"),
            disk: String::from("d2"),
            live: String::from("d2-written"),
        }],
    };
    match at {
        None => Change::CaptureMachine(capture),
        at => Change::CaptureMoment(proto::CaptureMoment {
            capture: Some(capture),
            at,
        }),
    }
}

fn p1(state: &State) -> model::Point {
    let point = state.table::<Points>().get(&String::from("p1"));
    point.expect("there is a point").clone()
}

/// What its worker says of the point p1: its memory, and when the machine was so.
fn point_taken(sequence: u64) -> Change {
    let taken = proto::TakenHere {
        point: String::from("p1"),
        machine: String::from("m1"),
        of: Some(proto::Taken {
            memory: vec![proto::MemoryRegion {
                at: 0,
                size: 1 << 30,
                layers: vec![String::from("p1-memory")],
            }],
            disks: vec![proto::TakenDisk {
                name: String::from("boot"),
                volume: String::from("d2"),
                ..Default::default()
            }],
        }),
    };
    let taken = proto::reported::MomentTaken {
        taken: Some(taken),
        was: time(90),
    };
    says("w1", sequence, Reported::MomentTaken(taken))
}

/// A point of a protected machine leaves the machine and its volume as they are, takeover and all, and is ready once
/// everything of it is in the pool.
#[test]
fn a_point_of_a_protected_machines_past_touches_neither_it_nor_its_volume() {
    let mut state = protected_with_nothing_unfrozen();
    let (machine, volume) = (m1(&state), super::volume(&state, "d1").unwrap().clone());
    done(&mut state, capture(time(95)));
    let moment = p1(&state).moment.expect("it is of its past");
    assert_eq!((moment.asked, moment.was), (time(95), None));
    let chain = |state: &State, disk: &str| -> Vec<(String, bool)> {
        let chain = super::volume(state, disk).unwrap().chain.iter();
        let chain = chain.map(|layer| (layer.layer.clone(), layer.is() == Is::Live));
        chain.collect()
    };
    let named = |names: &[(&str, bool)]| -> Vec<(String, bool)> {
        let names = names.iter();
        names
            .map(|(name, live)| (String::from(*name), *live))
            .collect()
    };
    let wants = named(&[("d1-base", false), (LIVE, false), ("d2-written", false)]);
    assert_eq!(chain(&state, "d2"), wants);
    assert_eq!(m1(&state), machine);
    assert!(*super::volume(&state, "d1").unwrap() == volume);

    // The machine goes on elsewhere meanwhile, from where its volume ends.
    let mut gone = state.clone();
    done(&mut gone, over("w1", "w2", 2));

    let place = |at: u64, to: proto::StoredLayerName| {
        Reported::Granted(proto::reported::Granted {
            granted: Some(proto::Segment {
                on: String::from("pool"),
                at,
                r#use: None,
            }),
            to: Some(to),
            by: String::from("w1"),
            ..Default::default()
        })
    };
    let state_of = proto::StoredLayerName {
        name: Some(proto::stored_layer_name::Name::State(String::from("p1"))),
    };
    done(
        &mut state,
        says("w1", 6, place(20, disk_layer("d2-written"))),
    );
    done(
        &mut state,
        says("w1", 7, Reported::Whole(disk_layer("d2-written"))),
    );
    done(&mut state, point_taken(8));
    assert_eq!(p1(&state).moment.unwrap().was, time(90));
    done(&mut state, says("w1", 9, place(21, state_of)));
    done(
        &mut state,
        says("w1", 10, Reported::Kept(String::from("p1"))),
    );
    assert!(!p1(&state).ready, "its memory is not in the pool yet");
    let memory = memory_layer("p1-memory");
    done(&mut state, says("w1", 11, place(22, memory.clone())));
    done(&mut state, says("w1", 12, Reported::Whole(memory)));
    assert!(p1(&state).ready);
    assert!(disk_at(&state, "d2").unwrap().ready);
    assert_eq!(m1(&state), machine);
    assert!(*super::volume(&state, "d1").unwrap() == volume);
}

/// It is refused where there is no past: before the machine is protected, as that ends, and with a time for one that is not.
#[test]
fn only_a_protected_machine_has_a_past() {
    let state = asked();
    refused_as(&state, capture(None), "virtax.cluster.MachineProtected");
    refused_as(&state, capture(time(1)), "virtax.cluster.MachineProtected");
    let mut ending = protected_with_nothing_unfrozen();
    done(&mut ending, unprotect());
    refused_as(&ending, capture(None), "virtax.cluster.MachineProtected");
    refused_as(&running(), capture(time(1)), "virtax.cluster.NotProtected");
    // Writes that are in no frozen layer would be missing in the point.
    refused_as(
        &protected_now(),
        capture(None),
        "virtax.cluster.MachineProtected",
    );
}

#[test]
fn a_point_its_worker_cannot_make_fails_and_says_why() {
    let mut state = protected_with_nothing_unfrozen();
    done(&mut state, capture(None));
    let not = |sequence| {
        let not = proto::reported::NotTaken {
            point: String::from("p1"),
            why: String::from("the past goes back to noon only"),
        };
        says("w1", sequence, Reported::NotTaken(not))
    };
    done(&mut state, not(6));
    let failed = p1(&state).failed.expect("it failed");
    assert_eq!(failed, "the past goes back to noon only");
    assert!(disk_at(&state, "d2").unwrap().failed.is_some());

    let from = |sequence, from| {
        let machine = String::from("m1");
        let past = proto::reported::PastFrom { machine, from };
        says("w1", sequence, Reported::PastFrom(past))
    };
    done(&mut state, from(7, time(50)));
    assert_eq!(keeping(&state).past_from, time(50));
    done(&mut state, over("w1", "w2", 2));
    assert_eq!(keeping(&state).past_from, None, "w2 has a past of its own");
}

#[path = "protect/ending_tests.rs"]
mod ending;
#[path = "protect/heal_tests.rs"]
mod heal;
