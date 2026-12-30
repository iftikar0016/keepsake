//! A protected machine moves by being handed over: another one of its keepers goes on with it while the worker it leaves
//! still lives. Nothing is copied, since a copy stands by there already.

use super::super::DRAIN_STAYS;
use super::{
    Answer, Applied, Machines, Phase, Refusal, STILL_ENDING, change_machine, expected, given,
    goes_on_at, machine_at, not_taken_over, on_its_way, place, protected, proto, settled,
    worker_at, wrong_phase,
};
use crate::state::{Members, Points, PointsOn, State, Taken};

/// A move of a machine that is kept: to `change.to`, or to the keeper with the most room.
pub(in crate::apply) fn moves(state: &mut State, change: &proto::MoveMachine) -> Applied {
    let machine = machine_at(state, &change.machine)?;
    let drains = !change.draining.is_empty();
    if drains {
        let still_drains = state
            .table::<Members>()
            .get(&change.draining)
            .is_some_and(|member| member.membership() == proto::Membership::Draining);
        if machine.on.as_deref() != Some(change.draining.as_str()) || !still_drains {
            return Err(wrong_phase(machine.phase()));
        }
    }
    let there = [machine.on.as_deref(), machine.moving.as_deref()];
    if !change.to.is_empty() && there.contains(&Some(change.to.as_str())) {
        return Ok(Answer::of(machine));
    }
    settled(state, &change.machine)?;
    if machine.wanted() != Phase::Running {
        return Err(wrong_phase(machine.wanted()));
    }
    let to = match goes_to(state, machine, &change.to) {
        Ok(to) => to,
        Err(refusal) if drains => {
            return change_machine(state, &change.machine, |machine| {
                machine.waiting = Some(format!("{DRAIN_STAYS}{}", refusal.reason));
                Answer::of(&*machine)
            });
        }
        Err(refusal) => return Err(refusal),
    };
    change_machine(state, &change.machine, |machine| {
        machine.moving = Some(to);
        machine.called_off = None;
        machine
            .waiting
            .take_if(|waiting| waiting.starts_with(DRAIN_STAYS));
        Answer::of(&*machine)
    })
}

/// The keeper `machine` can go to, `to` if that is one.
fn goes_to(state: &State, machine: &proto::Placed, to: &str) -> Result<String, Refusal> {
    let no = |why: String| {
        let mut refusal = protected(machine);
        refusal.reason = why;
        Err(refusal)
    };
    let Some(kept) = &machine.protected else {
        return no(String::from("the machine is not protected"));
    };
    if kept.ending {
        return no(String::from(STILL_ENDING));
    }
    if kept.term == 0 {
        return no(String::from(
            "the machine only begins to be protected: it can move once it is",
        ));
    }
    if !kept.handed_from.is_empty() {
        return Err(on_its_way(machine));
    }
    if let Some(point) = being_made(state, machine) {
        return no(format!(
            "point {point} of its past is being made on the worker it is on: it can move once that is done"
        ));
    }
    let others = || {
        let elsewhere = |keeper: &&String| machine.on.as_ref() != Some(keeper);
        kept.keepers.iter().filter(elsewhere)
    };
    let can: Vec<&str> = others()
        .filter(|keeper| {
            // One that is to leave is on its way out, and what it has may go at any moment.
            !kept.behind.contains(keeper)
                && kept.leaving.as_ref() != Some(keeper)
                && worker_at(state, keeper).is_ok_and(place::takes_machines)
        })
        .map(String::as_str)
        .collect();
    if can.contains(&to) {
        return Ok(String::from(to));
    }
    let listed = |workers: Vec<&str>| workers.join(" or ");
    if to.is_empty() {
        // Its memory counts at each of them already.
        return match place::roomiest(state, &can) {
            Some(roomiest) => Ok(roomiest),
            None => no(format!(
                "a protected machine moves to another worker that keeps it, and neither {} takes machines and has all of it now",
                listed(others().map(String::as_str).collect()).replace(" or ", " nor ")
            )),
        };
    }
    let now = match can.is_empty() {
        true => String::from("none of them can take it now"),
        false => format!("now that is {}", listed(can)),
    };
    no(match others().any(|keeper| keeper == to) {
        true => format!(
            "worker {to} keeps the machine, but takes no machines now, is to keep it no more, or does not have all of it yet: a protected machine moves to another worker that keeps it, and {now}"
        ),
        false => format!(
            "worker {to} does not keep the machine: a protected machine moves to another worker that keeps it, and {now}"
        ),
    })
}

/// The point of `machine`'s past that its worker is at. Elsewhere it would be made a second time, and fail. One that was
/// taken before the machine went on here is the business of the worker that has it, which may be gone.
fn being_made(state: &State, machine: &proto::Placed) -> Option<String> {
    let made_here = |point: &str| {
        let point = String::from(point);
        let on = state.table::<PointsOn>().get(&point);
        state.table::<Taken>().get(&point).is_none()
            || on.is_some_and(|on| machine.on.as_deref() == Some(on.worker.as_str()))
    };
    let mut points = state.table::<Points>().in_order();
    points
        .find(|point| {
            point.of == machine.id
                && point.moment.is_some()
                && !point.ready
                && point.failed.is_none()
                && made_here(&point.id)
        })
        .map(|point| point.id.clone())
}

/// The machine is on `to` from this change on, as after a takeover. But the worker it leaves lives, and holds its drain until
/// the machine runs where it went.
pub(in crate::apply) fn hand_over(state: &mut State, over: &proto::HandOver) -> Applied {
    given(&over.machine, "the machine that is handed over")?;
    let machine = machine_at(state, &over.machine)?;
    let moving = machine.moving.as_deref() == Some(over.to.as_str());
    let is = |what: fn(&proto::Protected, &str) -> bool| {
        let kept = machine.protected.as_ref();
        kept.is_some_and(|kept| what(kept, &over.to))
    };
    let volumes = if !moving {
        Err("the machine is not moving to that worker")
    } else if is(|kept, _| kept.ending) {
        Err("the machine is being unprotected")
    } else if is(|kept, to| kept.leaving.as_deref() == Some(to)) {
        Err("the worker is to keep the machine no more")
    } else {
        expected(state, &over.machine, &over.from, &over.to)
    }
    .map_err(|why| not_taken_over(&over.machine, why))?
    .volumes
    .clone();
    goes_on_at(
        state,
        &over.machine,
        &over.from,
        &over.to,
        volumes,
        |kept| {
            kept.handed_from.clone_from(&over.from);
        },
    )
}

/// The machines `worker` handed over that do not run yet where they went.
pub(in crate::apply) fn handed_over_by<'s>(
    state: &'s State,
    worker: &str,
) -> impl Iterator<Item = &'s proto::Placed> + use<'s> {
    let worker = worker.to_owned();
    state.table::<Machines>().in_order().filter(move |machine| {
        machine
            .protected
            .as_ref()
            .is_some_and(|kept| kept.handed_from == worker)
    })
}
