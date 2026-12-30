//! A protected machine, from the sixteenth rules. Three keepers have it, one on each of three workers, and nothing is
//! written to its volumes while they do. So the state knows where each volume ends, and when the machine's server dies any
//! keeper's worker can open them from there and go on with it: [`take_over`], or [`hand_over`] when it moves. What would write
//! to a volume or freeze it is refused meanwhile, since those ends would no longer be true: its protection is lifted first
//! ([`lift`]).

pub mod heal;

use std::collections::{BTreeSet, HashSet};

use virtax_machine::proto as model;

use super::pool::has_segments;
use super::{
    Answer, Applied, Is, Machines, Phase, Points, Refusal, Taken, Volumes, blocks, change_machine,
    disk_layer, given, machine_at, malformed, not_arriving, noted, on_its_way, place, proto,
    settle_drains, settled, using, volume, whole_layer, worker_at, wrong_phase,
};
use crate::state::State;

mod handed;
mod lifted;

pub(super) use handed::{hand_over, handed_over_by, moves};
pub use lifted::is_kept;
pub(super) use lifted::{judged, lift, lifted_first, settled_again};

const STILL_ENDING: &str = "the machine is still being unprotected: ask again once it is";

fn protected(machine: &proto::Placed) -> Refusal {
    let mut refusal = Refusal::from(proto::MachineProtected {
        machine: machine.id.clone(),
    });
    if machine.protected.as_ref().is_some_and(|kept| kept.ending) {
        STILL_ENDING.clone_into(&mut refusal.reason);
    }
    refusal
}

/// Whether `machine` is protected, or its worker may be at making it so. One
/// that is stopped has its volumes whole and to itself, like any other, and so
/// has one that has no keepers.
pub(super) fn holds(machine: &proto::Placed) -> bool {
    machine
        .protected
        .as_ref()
        .is_some_and(|kept| !kept.keepers.is_empty())
        && !(machine.phase() == Phase::Stopped && machine.wanted() == Phase::Stopped)
}

/// Refuses what must not happen to a protected machine. One that `state` does
/// not have is for others to refuse.
pub(super) fn refused(state: &State, machine: &str) -> Result<(), Refusal> {
    match machine_at(state, machine) {
        Ok(machine) if holds(machine) => Err(protected(machine)),
        _ => Ok(()),
    }
}

/// [`refused`] for a capture. Of a machine that is protected, a point is made of its past, and neither it nor its volumes are
/// touched: refused only while it begins or ends to be protected.
pub(super) fn not_captured(state: &State, machine: &str) -> Result<(), Refusal> {
    match machine_at(state, machine) {
        Ok(machine) if has_past(machine) => Ok(()),
        _ => refused(state, machine),
    }
}

fn has_past(machine: &proto::Placed) -> bool {
    holds(machine)
        && machine
            .protected
            .as_ref()
            .is_some_and(|kept| kept.term > 0 && !kept.ending)
}

/// Which moment a point of `machine` is of, when it is made of its past.
pub(super) fn moment(
    machine: &proto::Placed,
    at: Option<prost_types::Timestamp>,
) -> Result<Option<model::Moment>, Refusal> {
    if has_past(machine) {
        return Ok(Some(model::Moment {
            asked: at,
            was: None,
        }));
    }
    match at {
        None => Ok(None),
        Some(_) => Err(proto::NotProtected {
            machine: machine.id.clone(),
        }
        .into()),
    }
}

/// The chain of a point's disk made of the past of the machine that has `disk`: the frozen layers of that one, and one more,
/// `written`, that its worker makes of what the machine wrote since it is protected. The volume itself stays as it is, and so
/// does where the record says that it ends (rule 6). Its live layer has nothing: the worker froze it before that.
pub(super) fn captured_chain(
    state: &State,
    machine: &proto::Placed,
    disk: &str,
    written: &str,
) -> Result<Vec<proto::ChainLayer>, Refusal> {
    let chain = volume(state, disk).map(|volume| volume.chain.as_slice());
    let Some([frozen @ .., live]) = chain else {
        return Err(malformed("a disk of a protected machine"));
    };
    if live.is() != Is::Live || has_segments(state, &disk_layer(&live.layer)) {
        let mut refusal = protected(machine);
        "a disk of the protected machine has writes of its own that are in no frozen layer, and no point can be made of it: unprotect it first, and protect it again"
            .clone_into(&mut refusal.reason);
        return Err(refusal);
    }
    let mut chain = frozen.to_vec();
    chain.push(super::chain_layer(written, Is::Frozen));
    Ok(chain)
}

/// Whether `by` is the worker that point `point` of a machine's past is to be made by: the one the machine is on. The one it
/// was taken over from may still be at it too.
pub(super) fn makes_moment(state: &State, point: &str, by: &str) -> bool {
    let point = state.table::<Points>().get(&String::from(point));
    point.is_none_or(|point| {
        point.moment.is_none()
            || machine_at(state, &point.of)
                .is_ok_and(|machine| machine.on.as_deref().is_none_or(|on| on == by))
    })
}

/// Its worker's word that a point of a machine's past cannot be made.
pub(super) fn not_taken(state: &mut State, not: proto::reported::NotTaken, by: &str) -> Applied {
    let point = state.table::<Points>().get(&not.point);
    let waits = point
        .is_some_and(|point| point.moment.is_some() && !point.ready && point.failed.is_none())
        && makes_moment(state, &not.point, by);
    if waits {
        super::fail_point(state, &not.point, not.why);
    }
    noted()
}

/// Its worker's word from when on the machine's past is kept.
pub(super) fn past_from(state: &mut State, past: &proto::reported::PastFrom) -> Applied {
    let is_kept = |machine: &proto::Placed| has_past(machine);
    if machine_at(state, &past.machine).is_ok_and(is_kept) {
        change_machine(state, &past.machine, |machine| {
            if let Some(kept) = &mut machine.protected {
                kept.past_from = past.from;
            }
        })?;
    }
    noted()
}

/// Why `worker` cannot leave the cluster while it keeps a protected machine,
/// or is about to: until that machine has another keeper ([`heal::replace`]).
pub(super) fn kept_by(state: &State, worker: &str) -> Option<Refusal> {
    let machine = state.table::<Machines>().in_order().find(|machine| {
        machine
            .protected
            .as_ref()
            .is_some_and(|kept| heal::keeps(kept, worker))
    })?;
    let goes = machine.protected.as_ref().and_then(|kept| {
        let coming = || {
            kept.coming
                .as_deref()
                .unwrap_or("no other worker yet: none has room")
        };
        (kept.leaving.as_deref() == Some(worker)).then(coming)
    });
    let mut refusal = protected(machine);
    refusal.reason = match goes {
        Some(coming) => format!(
            "worker {worker} keeps the protected machine {} until another worker does in its place: {coming}",
            machine.id
        ),
        None => format!(
            "worker {worker} is one of the three that keep the protected machine {}: a keeper that is gone is exchanged for another one after a while, or unprotect the machine first, and protect it again once the worker has left",
            machine.id
        ),
    };
    Some(refusal)
}

/// [`refused`] for the machine that has `disk`.
pub(super) fn disk_refused(state: &State, disk: &str) -> Result<(), Refusal> {
    using(state, disk).map_or(Ok(()), |machine| refused(state, &machine))
}

pub(super) fn protect(state: &mut State, change: &proto::ProtectMachine) -> Applied {
    let machine = machine_at(state, &change.machine)?;
    match &machine.protected {
        Some(kept) if !kept.lifted_for.is_empty() => return Ok(Answer::of(machine)),
        Some(kept) if kept.ending => return Err(protected(machine)),
        Some(_) => return Ok(Answer::of(machine)),
        None => {}
    }
    may_begin(state, machine)?;
    let keepers = match machine.wanted() {
        Phase::Running => keepers(state, machine).ok_or_else(|| proto::TooFewKeepers {
            machine: machine.id.clone(),
        })?,
        _ => Vec::new(),
    };
    change_machine(state, &change.machine, |machine| {
        machine.protected = Some(proto::Protected {
            keepers,
            ..Default::default()
        });
        Answer::of(&*machine)
    })
}

/// Refuses a machine to which something else is happening, which would write to
/// its volumes or freeze them.
fn may_begin(state: &State, machine: &proto::Placed) -> Result<(), Refusal> {
    settled(state, &machine.id)?;
    not_arriving(machine, true)?;
    if !matches!(machine.wanted(), Phase::Running | Phase::Stopped) {
        return Err(wrong_phase(machine.wanted()));
    }
    // A point that is not taken yet freezes the machine's disks once it is.
    let capturing = state.table::<Points>().in_order().any(|point| {
        point.of == machine.id
            && !point.ready
            && point.failed.is_none()
            && state.table::<Taken>().get(&point.id).is_none()
    });
    match capturing {
        true => Err(on_its_way(machine)),
        false => Ok(()),
    }
}

/// The worker `machine` is on, and the two others with the most room for it.
fn keepers(state: &State, machine: &proto::Placed) -> Option<Vec<String>> {
    let on = machine.on.clone()?;
    let others = place::others(state, &place::Need::of_machine(state, machine), &on, 2);
    (others.len() == 2).then(|| std::iter::once(on).chain(others).collect())
}

pub(crate) fn lacks_keepers(machine: &proto::Placed) -> bool {
    (machine.phase(), machine.wanted()) == (Phase::Running, Phase::Running)
        && machine.moving.is_none()
        && machine.protected.as_ref().is_some_and(|kept| {
            kept.keepers.is_empty() && !kept.ending && kept.lifted_for.is_empty()
        })
}

/// After every change: a machine that runs again, and is to be protected, gets
/// its keepers as soon as two other workers can take it.
pub(super) fn choose_keepers(state: &mut State) {
    let chosen: Vec<(String, Vec<String>)> = state
        .table::<Machines>()
        .by_in_order::<crate::state::MachineWithoutKeepers>(..)
        .filter(|machine| may_begin(state, machine).is_ok())
        .filter_map(|machine| Some((machine.id.clone(), keepers(state, machine)?)))
        .collect();
    for (machine, keepers) in chosen {
        let _ = change_machine(state, &machine, |machine| {
            if let Some(kept) = &mut machine.protected {
                kept.keepers = keepers;
            }
        });
    }
}

/// A machine that stopped is kept no more. It is protected anew when it runs
/// again, unless it was being unprotected.
pub(super) fn stopped(machine: &mut proto::Placed) {
    machine.protected = machine
        .protected
        .take()
        .filter(|kept| !kept.ending || !kept.lifted_for.is_empty())
        .map(|_| proto::Protected::default());
}

pub(super) fn unprotect(state: &mut State, change: &proto::UnprotectMachine) -> Applied {
    change_machine(state, &change.machine, |machine| {
        let runs = holds(machine);
        match &mut machine.protected {
            // Its worker may have begun already, whatever the state knows.
            Some(kept) if runs => {
                kept.ending = true;
                kept.lifted_for.clear();
                // It was to be handed over, which it no longer can.
                machine.moving = None;
            }
            kept => *kept = None,
        }
        Answer::of(&*machine)
    })
}

fn not_taken_over(machine: &str, why: &str) -> Refusal {
    proto::NotTakenOver {
        machine: String::from(machine),
        why: String::from(why),
    }
    .into()
}

/// Its worker's word that the machine is protected; with term 0, that it is
/// not for now, since what was kept is about to be written to its volumes. The
/// record takes the second first, so that from then on nobody opens them from
/// ends that are no longer true.
pub(super) fn said(state: &mut State, said: proto::reported::Kept) -> Applied {
    let machine = machine_at(state, &said.machine)?;
    if said.term == 0 && machine.protected.is_some() {
        change_machine(state, &said.machine, |machine| {
            if let Some(kept) = &mut machine.protected {
                kept.term = 0;
                kept.volumes.clear();
                kept.token.clear();
                kept.behind.clear();
                kept.past_from = None;
            }
        })?;
        return noted();
    }
    let Some(kept) = machine.protected.as_ref().filter(|kept| !kept.ending) else {
        return Err(proto::NotProtected {
            machine: said.machine,
        }
        .into());
    };
    if machine.phase() != Phase::Running || kept.keepers.is_empty() {
        return Err(wrong_phase(machine.phase()));
    }
    let disks: BTreeSet<&str> = blocks(machine.shape.as_ref())
        .map(|block| block.disk.as_str())
        .collect();
    let named: BTreeSet<&str> = said
        .volumes
        .iter()
        .map(|kept| kept.volume.as_str())
        .collect();
    if named != disks || named.len() != said.volumes.len() {
        return Err(malformed("where each of the machine's volumes ends, once"));
    }
    for kept in &said.volumes {
        let chain = volume(state, &kept.volume).map(|volume| volume.chain.as_slice());
        let Some(([frozen @ .., live], left)) = chain.zip(kept.left.as_ref()) else {
            return Err(malformed("where the volume's live layer ends"));
        };
        if live.is() != Is::Live || live.layer != left.layer {
            return Err(malformed("the end of the volume's own live layer"));
        }
        // Another worker opens them from the pool, which must have them.
        if !frozen
            .iter()
            .all(|known| whole_layer(state, &disk_layer(&known.layer)))
        {
            return Err(malformed("volumes whose frozen layers the pool has whole"));
        }
    }
    heal::said(state, &said)?;
    change_machine(state, &said.machine, |machine| {
        if let Some(kept) = &mut machine.protected {
            if said.term > kept.term {
                kept.handed_from.clear();
            }
            kept.term = kept.term.max(said.term);
            kept.volumes = said.volumes;
            kept.token = said.token;
            kept.behind = said.behind;
            kept.behind.retain(|keeper| kept.keepers.contains(keeper));
        }
    })?;
    // The worker that handed it over may have waited for this alone.
    settle_drains(state);
    noted()
}

/// Its worker's word that the machine is protected no more, for good or for now.
pub(super) fn ended(state: &mut State, machine: &str) -> Applied {
    change_machine(state, machine, |machine| {
        if let Some(kept) = machine.protected.take_if(|kept| kept.ending) {
            machine.protected = lifted::left_of(&kept);
        }
    })?;
    settle_drains(state);
    noted()
}

/// Whether the state is as it has to be for `to` to go on with `machine`; why
/// not, when it is not. One whose protection is to end may be gone on with for
/// as long as it has a term: its worker writes nothing to its volumes before
/// the record took its word of that ([`said`]), which it takes only from the
/// worker the machine is on. The one that goes on with it ends its protection.
fn expected<'s>(
    state: &'s State,
    machine: &str,
    from: &str,
    to: &str,
) -> Result<&'s proto::Protected, &'static str> {
    let machine = machine_at(state, machine).map_err(|_| "no such machine")?;
    let Some(kept) = machine.protected.as_ref().filter(|kept| kept.term > 0) else {
        return Err(
            "the machine is not protected, or its worker writes to its volumes what was kept, which is not all there yet",
        );
    };
    if machine.on.as_deref() != Some(from) {
        return Err("the machine is not on the worker it is taken over from");
    }
    if (machine.phase(), machine.wanted()) != (Phase::Running, Phase::Running) {
        return Err("the machine is not wanted running, or does not run");
    }
    // One that is about to become a keeper may count already, by what the machine's keepers know.
    if to == from || !heal::keeps(kept, to) {
        return Err("the worker is not another one of the machine's keepers");
    }
    worker_at(state, to).map_err(|_| "the worker is not a member")?;
    // The volumes stand still: nothing was refused that could have changed
    // them, unless something was forgotten to be refused.
    let still = kept.volumes.iter().all(|kept| {
        volume(state, &kept.volume)
            .and_then(|volume| volume.chain.last())
            .zip(kept.left.as_ref())
            .is_some_and(|(top, left)| top.is() == Is::Live && top.layer == left.layer)
    });
    if !still {
        return Err("a volume's live layer is not the one that was kept");
    }
    Ok(kept)
}

/// The machine is on `to` from this change on, as after a switch
/// ([`super::switch`]): its volumes are open there, each from where it ended
/// when the machine was protected, and the places held for them are held by
/// `to`. It arrives from nowhere, since `from` has nothing of it to give back.
pub(super) fn take_over(state: &mut State, over: &proto::TakeOver) -> Applied {
    given(&over.machine, "the machine that is taken over")?;
    machine_at(state, &over.machine)?;
    let volumes = expected(state, &over.machine, &over.from, &over.to)
        .and_then(|kept| match over.term > kept.term {
            true => Ok(kept.volumes.clone()),
            // The rule of one at a time: a keeper promises each term to one worker, so
            // of two takeovers the higher term is the one whose worker may run it.
            false => Err("the machine runs in that term or a higher one already"),
        })
        .map_err(|why| not_taken_over(&over.machine, why))?;
    goes_on_at(
        state,
        &over.machine,
        &over.from,
        &over.to,
        volumes,
        |kept| {
            kept.term = over.term;
            kept.handed_from.clear();
        },
    )
}

/// Puts `machine` on `to`, with its volumes open there from where they ended.
fn goes_on_at(
    state: &mut State,
    machine: &str,
    from: &str,
    to: &str,
    volumes: Vec<proto::KeptVolume>,
    change: impl FnOnce(&mut proto::Protected),
) -> Applied {
    let answer = change_machine(state, machine, |machine| {
        machine.on = Some(String::from(to));
        machine.moving = None;
        machine.waiting = None;
        if let Some(kept) = &mut machine.protected {
            // What the worker before knew of them. This one says anew.
            kept.behind.clear();
            heal::went_on(kept, to);
            change(kept);
            kept.past_from = None;
        }
        Answer::of(&*machine)
    })?;
    let mut live = HashSet::new();
    for kept in volumes {
        live.extend(kept.left.as_ref().map(|left| disk_layer(&left.layer)));
        state.update::<Volumes, _>(&kept.volume, |volume| {
            volume.open = Some(String::from(to));
            volume.held = Some(String::from(to));
            volume.left = kept.left;
        });
    }
    state.hand_over(from, to, &live);
    super::forget_regions(state, machine);
    settle_drains(state);
    Ok(answer)
}

#[cfg(test)]
#[path = "protect_tests.rs"]
mod tests;
