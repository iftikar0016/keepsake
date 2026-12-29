//! The decisions of a keeper, each a function of what it knows and nothing else. The keeper calls these, and so does the
//! model that tries every order of events there can be (`rules/model.rs`).

use crate::wire::At;

#[cfg(test)]
mod model;

/// The highest term a keeper promised, and to which server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Promise {
    pub term: u64,
    pub to: String,
}

/// Rule 3: a term is promised to one server at most, and never one at or below what was promised before.
#[must_use]
pub fn may_promise(now: &Promise, term: u64) -> bool {
    term > now.term
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Opens {
    Yes,
    /// Two other keepers promised this term, and this one hears of it only now. It is as good as asked to promise it: that is
    /// to be on its disk before the monitor is answered.
    PromiseFirst,
    Refused,
}

/// Whether a monitor that runs its machine `on` a server in `term` is heard.
#[must_use]
pub fn may_open(now: &Promise, term: u64, on: &str) -> Opens {
    if term > now.term {
        Opens::PromiseFirst
    } else if term == now.term && on == now.to {
        Opens::Yes
    } else {
        Opens::Refused
    }
}

/// Whether a save may be written down: from a connection of the term that is promised now (rule 3), and right after the
/// newest one. A save of a lower term than its connection's is one that a keeper passes on.
#[must_use]
pub fn follows(now: &Promise, heard_in: u64, newest: Option<At>, after: At, at: At) -> bool {
    heard_in == now.term && at.term <= heard_in && newest == Some(after) && at > after
}

/// Whether a full copy may take the place of what is there. It never leads back: a save this keeper once answered for is
/// either there or followed by a newer one.
#[must_use]
pub fn may_replace(now: &Promise, heard_in: u64, newest: Option<At>, at: At) -> bool {
    heard_in == now.term && at.term <= heard_in && newest.is_none_or(|newest| at > newest)
}

/// What a claim goes on from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum From {
    /// What the claiming keeper has itself.
    Mine(Option<At>),
    /// What the keeper of this place in the list has.
    Theirs(usize, At),
}

/// Rule 4: the newest of what those that promised have, the claiming keeper's own promise among them. `None` until two
/// promised.
#[must_use]
pub fn goes_on_from(mine: Option<At>, others: &[(usize, Option<At>)]) -> Option<From> {
    let (place, newest) = others.iter().max_by_key(|(_, newest)| *newest)?;
    Some(match newest {
        Some(at) if Some(*at) > mine => From::Theirs(*place, *at),
        _ => From::Mine(mine),
    })
}
