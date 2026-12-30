//! A protected machine gets another keeper in the place of one that is gone, or is to leave, while it runs. The record says
//! which one is to go (`leaving`) and which one gets the copy in its place (`coming`): only the machine's worker knows when
//! that one counts, and says so with the machine's `keepers` as they are then.

use super::{Machines, Phase, Refusal, State, change_machine, machine_at, place, protected, proto};

/// Whether `worker` keeps `kept`, or is about to: a copy may be there already.
pub(crate) fn keeps(kept: &proto::Protected, worker: &str) -> bool {
    kept.keepers.iter().any(|keeper| keeper == worker) || is_coming(kept, worker)
}

pub(super) fn is_coming(kept: &proto::Protected, worker: &str) -> bool {
    kept.coming.as_deref() == Some(worker)
}

/// Those that keep it, and the one that is about to.
pub(crate) fn all(kept: &proto::Protected) -> impl Iterator<Item = &String> {
    kept.keepers.iter().chain(&kept.coming)
}

/// Has the protected `machine` get another keeper in the place of `leaving`, for a worker that is gone, is drained or is to
/// leave. Nothing changes for the machine meanwhile: `leaving` counts until the other one does. Without a worker that can take
/// its place the record says that it is to leave, and it is exchanged as soon as there is one. Asked again, or for a worker
/// that is none of its keepers, it does nothing.
pub fn replace(state: &mut State, machine: &str, leaving: &str) -> Result<(), Refusal> {
    let found = machine_at(state, machine)?;
    let Some(kept) = &found.protected else {
        return Ok(());
    };
    if !keeps(kept, leaving) || kept.leaving.as_deref() == Some(leaving) {
        return Ok(());
    }
    let no = |why: String| {
        let mut refusal = protected(found);
        refusal.reason = why;
        Err(refusal)
    };
    if kept.ending {
        return Err(protected(found));
    }
    if found.on.as_deref() == Some(leaving) {
        return no(format!(
            "the protected machine {machine} runs on {leaving}: it keeps it for as long as it does"
        ));
    }
    if let Some(other) = &kept.leaving {
        return no(format!(
            "the protected machine {machine} gets another keeper in the place of {other} just now, and the next one after that"
        ));
    }
    change_machine(state, machine, |machine| {
        if let Some(kept) = &mut machine.protected {
            kept.leaving = Some(leaving.to_owned());
        }
        super::Answer::of(&*machine)
    })?;
    choose(state, machine, None);
    Ok(())
}

/// The machines that `worker`, which is being drained, keeps for others get another keeper, where one has room.
pub(in crate::apply) fn drains(state: &mut State, worker: &str) {
    let kept: Vec<String> = state
        .table::<Machines>()
        .in_order()
        .filter(|machine| to_drain(state, machine).any(|keeper| keeper == worker))
        .map(|machine| machine.id.clone())
        .collect();
    for machine in kept {
        // One that gets another keeper just now is asked for again as its worker says that it has.
        let _ = replace(state, &machine, worker);
    }
}

/// The machines of which `worker`, which is being drained, has a copy that another one gets in its place, now or next. Where no
/// worker has room for it nobody waits.
pub(in crate::apply) fn leaving<'s>(
    state: &'s State,
    worker: &str,
) -> impl Iterator<Item = &'s proto::Placed> + use<'s> {
    let worker = worker.to_owned();
    state.table::<Machines>().in_order().filter(move |machine| {
        machine.phase() == Phase::Running
            && !lacks_another(machine)
            && to_drain(state, machine).any(|keeper| *keeper == worker)
    })
}

/// Those that keep `machine` for another worker, and are being drained.
fn to_drain<'s>(
    state: &'s State,
    machine: &'s proto::Placed,
) -> impl Iterator<Item = &'s String> + use<'s> {
    let kept = machine.protected.iter().filter(|kept| kept.term > 0);
    kept.flat_map(|kept| &kept.keepers).filter(|keeper| {
        machine.on.as_ref() != Some(keeper)
            && super::worker_at(state, keeper)
                .is_ok_and(|worker| worker.membership() != proto::Membership::Serving)
    })
}

/// The worker with the most room for the machine that has nothing of it yet, but for `not`.
fn another(state: &State, machine: &proto::Placed, not: Option<&str>) -> Option<String> {
    let kept = machine.protected.as_ref()?;
    let need = place::Need::of_machine(state, machine);
    let others = place::others(state, &need, machine.on.as_deref()?, usize::MAX);
    let mut free = others.into_iter().filter(|other| !keeps(kept, other));
    free.find(|other| Some(other.as_str()) != not)
}

fn choose(state: &mut State, machine: &str, not: Option<&str>) {
    let Ok(found) = machine_at(state, machine) else {
        return;
    };
    let Some(coming) = another(state, found, not) else {
        return;
    };
    let _ = change_machine(state, machine, |machine| {
        if let Some(kept) = &mut machine.protected {
            kept.coming = Some(coming);
        }
    });
}

pub(crate) fn lacks_another(machine: &proto::Placed) -> bool {
    let kept = machine.protected.as_ref();
    machine.phase() == Phase::Running
        && kept.is_some_and(|kept| kept.leaving.is_some() && kept.coming.is_none() && !kept.ending)
}

/// Whether the keeper that is to leave `machine` is back, and nothing else has it leave.
fn is_back(state: &State, machine: &str) -> bool {
    let kept = machine_at(state, machine)
        .ok()
        .and_then(|machine| machine.protected.as_ref());
    kept.is_some_and(|kept| {
        kept.leaving.as_ref().is_some_and(|leaving| {
            !kept.behind.contains(leaving)
                && super::worker_at(state, leaving).is_ok_and(crate::state::takes_machines)
        })
    })
}

/// After every change: one of whose keepers is to leave gets another one as soon as a worker can take it. If that keeper is back
/// before, it stays.
pub(in crate::apply) fn choose_others(state: &mut State) {
    let lacking: Vec<String> = state
        .table::<Machines>()
        .by_in_order::<crate::state::MachineLacksKeeper>(..)
        .map(|machine| machine.id.clone())
        .collect();
    for machine in lacking {
        if is_back(state, &machine) {
            let _ = change_machine(state, &machine, |machine| {
                if let Some(kept) = &mut machine.protected {
                    kept.leaving = None;
                }
            });
        } else {
            choose(state, &machine, None);
        }
    }
}

/// What the machine's worker says of its keepers: who they are, that one was away for too long, or that the one that was to
/// come does not.
pub(super) fn said(state: &mut State, said: &proto::reported::Kept) -> Result<(), Refusal> {
    let machine = machine_at(state, &said.machine)?;
    let Some(kept) = &machine.protected else {
        return Ok(());
    };
    // One that the machine was taken over from knows nothing newer.
    if said.term < kept.term {
        return Ok(());
    }
    let mut distinct = said.keepers.clone();
    distinct.sort_unstable();
    distinct.dedup();
    let given_up = said.given_up.as_deref().filter(|it| is_coming(kept, it));
    let given_up = given_up.map(str::to_owned);
    change_machine(state, &said.machine, |machine| {
        let Some(kept) = &mut machine.protected else {
            return;
        };
        if distinct.len() == 3 {
            kept.keepers.clone_from(&said.keepers);
        }
        let gone = |leaving: &String| !kept.keepers.contains(leaving);
        if kept.leaving.as_ref().is_some_and(gone) {
            (kept.leaving, kept.coming) = (None, None);
        }
        if given_up.is_some() {
            kept.coming = None;
        }
    })?;
    if given_up.is_some() {
        choose(state, &said.machine, given_up.as_deref());
    }
    match &said.replace {
        // It says so again for as long as it is so.
        Some(leaving) => replace(state, &said.machine, leaving).or(Ok(())),
        None => {
            let drains = to_drain(state, machine_at(state, &said.machine)?).next();
            match drains.cloned() {
                Some(leaving) => replace(state, &said.machine, &leaving).or(Ok(())),
                None => Ok(()),
            }
        }
    }
}

/// The machine goes on on `to`. One that was to leave, and runs it now, stays.
pub(super) fn went_on(kept: &mut proto::Protected, to: &str) {
    if kept.leaving.as_deref() == Some(to) {
        (kept.leaving, kept.coming) = (None, None);
    }
}
