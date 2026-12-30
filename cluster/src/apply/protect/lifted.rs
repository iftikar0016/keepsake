//! What cannot be done to a protected machine is done to one whose protection was lifted for it. Control lifts it when such a
//! change is refused, and asks again. The machine has no keepers then, so that it is one like any other, and what it wrote is
//! all in its volumes. But that it is to be protected stays written down: once its worker says that the machine ran for a
//! moment with nothing asked of it, it gets its keepers again, whoever asked for what and whether it was ever done.

use super::super::{applied, using};
use super::{
    Answer, Applied, change_machine, holds, machine_at, may_begin, noted, on_its_way,
    proto, protected,
};
use crate::state::State;
use proto::change::Change;

/// The machine whose protection has to be lifted before `change` can be done.
pub(in crate::apply) fn lifted_first(state: &State, change: &Change) -> Option<String> {
    let machine = match change {
        Change::PauseMachine(change) => change.machine.clone(),
        Change::HibernateMachine(change) => change.machine.clone(),
        Change::ResizeMachine(change) => change.machine.clone(),
        Change::PlugDevice(change) => change.machine.clone(),
        Change::UnplugDevice(change) => change.machine.clone(),
        Change::CopyDisk(change) => using(state, &change.disk)?,
        Change::GrowDisk(change) => using(state, &change.disk)?,
        _ => return None,
    };
    is_kept(state, &machine).then_some(machine)
}

/// Whether the machine is protected, or its worker may be at making it so.
#[must_use]
pub fn is_kept(state: &State, machine: &str) -> bool {
    machine_at(state, machine).is_ok_and(holds)
}

/// Refuses `change`, which `machine`'s protection is in the way of. But first it is done to a machine that is not protected,
/// in a copy of the state: what is refused there is refused for that reason, and nobody lifts anything for it.
pub(in crate::apply) fn judged(state: &State, change: Change, machine: &str) -> Applied {
    let mut without = state.clone();
    change_machine(&mut without, machine, |machine| machine.protected = None)?;
    applied(&mut without, change)?;
    Err(protected(machine_at(state, machine)?))
}

pub(in crate::apply) fn lift(state: &mut State, change: proto::LiftProtection) -> Applied {
    let machine = machine_at(state, &change.machine)?;
    if !holds(machine) {
        return Ok(Answer::of(machine));
    }
    if machine.moving.is_some() {
        return Err(on_its_way(machine));
    }
    if machine.protected.as_ref().is_some_and(|kept| kept.ending) {
        // It ends already, for this or for good.
        return Ok(Answer::of(machine));
    }
    change_machine(state, &change.machine, |machine| {
        if let Some(kept) = &mut machine.protected {
            kept.ending = true;
            kept.lifted_for = match change.why.is_empty() {
                true => String::from("a change that cannot be made while it is protected"),
                false => change.why,
            };
        }
        Answer::of(&*machine)
    })
}

/// Its worker's word that a machine whose protection was lifted ran for a moment with nothing asked of it: it gets its keepers
/// again in the same change.
pub(in crate::apply) fn settled_again(state: &mut State, machine: &str) -> Applied {
    let placed = machine_at(state, machine)?;
    let lifted = |kept: &proto::Protected| !kept.lifted_for.is_empty() && !kept.ending;
    if !placed.protected.as_ref().is_some_and(lifted) {
        return noted();
    }
    may_begin(state, placed)?;
    change_machine(state, machine, |machine| {
        if let Some(kept) = &mut machine.protected {
            kept.lifted_for.clear();
        }
    })?;
    noted()
}

/// What stays of a protection that ended: that the machine is to be protected, when it was only lifted.
pub(super) fn left_of(kept: &proto::Protected) -> Option<proto::Protected> {
    (!kept.lifted_for.is_empty()).then(|| proto::Protected {
        lifted_for: kept.lifted_for.clone(),
        ..Default::default()
    })
}
