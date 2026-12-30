//! Machines whose worker is gone as their protection is to end.

use super::*;

fn unprotected(by: &str, sequence: u64) -> Change {
    says(by, sequence, Reported::Unprotected(String::from("m1")))
}

fn lift() -> Change {
    Change::LiftProtection(proto::LiftProtection {
        machine: String::from("m1"),
        why: String::from("a resize"),
    })
}

#[test]
fn a_machine_whose_protection_is_to_end_is_gone_on_with_and_that_worker_ends_it() {
    for (ends, lifted) in [(unprotect(), false), (lift(), true)] {
        let mut state = protected_now();
        done(&mut state, ends);
        done(&mut state, over("w1", "w2", 2));
        assert!(keeping(&state).ending, "it is to end as before");
        for late in [says("w1", 5, kept(0)), unprotected("w1", 6)] {
            let before = m1(&state);
            match apply_to(&mut state, change(late)) {
                Outcome::Refused(refusal) => {
                    assert_eq!(refusal.detail_type, "virtax.cluster.NotItsWorker");
                }
                Outcome::Done(_) => panic!("w1 has no say any more"),
            }
            assert_eq!(m1(&state), before);
        }
        done(&mut state, says("w2", 5, kept(0)));
        done(&mut state, unprotected("w2", 6));
        let left = m1(&state).protected.map(|kept| kept.lifted_for);
        assert_eq!(left, lifted.then(|| String::from("a resize")));
        assert_eq!(m1(&state).on.as_deref(), Some("w2"));
    }
}

const WORKERS: [&str; 3] = ["w1", "w2", "w3"];

/// Where a worker is at with ending the protection.
#[derive(Clone, Copy, Default, PartialEq)]
enum At {
    #[default]
    Nothing,
    /// It said that it is about to write to the volumes, and heard no answer yet.
    Asked,
    Writes,
}

#[derive(Clone)]
struct World {
    state: State,
    at: [At; 3],
    /// What it said may still come, however late.
    late: [bool; 3],
}

/// Whatever is agreed in whichever order: who writes to the volumes has the machine, and nobody opens them from their old ends
/// from then on. So nothing old is ever written over anything new.
#[test]
fn in_every_order_only_the_worker_that_has_the_machine_writes_to_its_volumes() {
    let mut state = protected_now();
    done(&mut state, unprotect());
    let world = World {
        state,
        at: Default::default(),
        late: [false; 3],
    };
    let mut seen = (0, 0, 0);
    goes(&world, 7, &mut seen);
    let (steps, writes, refused) = seen;
    assert!(writes > 100 && refused > 100, "{steps} {writes} {refused}");
}

fn goes(world: &World, left: usize, seen: &mut (u64, u64, u64)) {
    seen.0 += 1;
    let on = m1(&world.state).on.unwrap();
    let is_over = m1(&world.state).protected.is_none();
    for (index, worker) in WORKERS.into_iter().enumerate() {
        if world.at[index] == At::Writes {
            seen.1 += 1;
            assert_eq!(on, worker, "another one has the machine while it writes");
            assert!(!is_over);
        }
    }
    if left == 0 || is_over {
        return;
    }
    let tries = |change: Change| {
        let mut next = world.clone();
        let outcome = apply_to(&mut next.state, super::change(change));
        (matches!(outcome, Outcome::Done(_)), next)
    };
    for (index, worker) in WORKERS.into_iter().enumerate() {
        // Any keeper claims it at any time, in the next term.
        let (taken, next) = tries(over(&on, worker, keeping(&world.state).term.max(1) + 1));
        if taken {
            goes(&next, left - 1, seen);
        }
        if on == worker && world.at[index] == At::Nothing {
            let mut next = world.clone();
            (next.at[index], next.late[index]) = (At::Asked, true);
            goes(&next, left - 1, seen);
        }
        if world.late[index] {
            let (taken, mut next) = tries(says(worker, 100 - left as u64, kept(0)));
            next.late[index] = false;
            next.at[index] = match taken {
                true => At::Writes,
                false => At::Nothing,
            };
            seen.2 += u64::from(!taken);
            goes(&next, left - 1, seen);
        }
        if world.at[index] == At::Writes {
            let (_, mut next) = tries(unprotected(worker, 100 - left as u64));
            next.at[index] = At::Nothing;
            goes(&next, left - 1, seen);
        }
    }
}
