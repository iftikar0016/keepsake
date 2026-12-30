//! The decisions of a keeper, each a function of what it knows and nothing else. The keeper calls these, and so does the
//! model that tries every order of events there can be (`rules/model.rs`).

use crate::wire::{At, Keeper, Set};

#[cfg(test)]
mod model;

impl Set {
    /// The three a machine begins to be kept by.
    #[must_use]
    pub fn of(keepers: &[Keeper]) -> Self {
        Self {
            keepers: keepers.to_vec(),
            ..Self::default()
        }
    }

    /// The newer of two is the one that counts.
    #[must_use]
    pub fn date(&self) -> (u64, u64) {
        (self.term, self.number)
    }

    /// Everybody whose word may count, each once.
    pub fn all(&self) -> impl Iterator<Item = &Keeper> {
        let new = |keeper: &&Keeper| self.keepers.iter().all(|it| it.name != keeper.name);
        self.keepers.iter().chain(self.next.iter().filter(new))
    }

    /// Whether `name` stays one of the machine's keepers.
    #[must_use]
    pub fn stays(&self, name: &str) -> bool {
        let last = match self.next.is_empty() {
            true => &self.keepers,
            false => &self.next,
        };
        last.iter().any(|keeper| keeper.name == name)
    }

    /// The same keepers, as the monitor of a new term begins with them. That takes the place of whatever else a keeper may
    /// have heard from a monitor before: had it counted, the claim would have found it.
    #[must_use]
    pub fn in_term(&self, term: u64) -> Self {
        Self {
            term,
            number: 0,
            ..self.clone()
        }
    }

    /// The first step to other keepers: `coming` is about to take the place of `leaving`. `None` while there is a change
    /// already, and if that is no change of these three.
    #[must_use]
    pub fn changing(&self, leaving: &str, coming: &Keeper) -> Option<Self> {
        let there = |name: &str| self.keepers.iter().any(|keeper| keeper.name == name);
        if !self.next.is_empty() || !there(leaving) || there(&coming.name) {
            return None;
        }
        let mut next = self.keepers.clone();
        for keeper in next.iter_mut().filter(|keeper| keeper.name == leaving) {
            keeper.clone_from(coming);
        }
        Some(Self {
            next,
            number: self.number + 1,
            ..self.clone()
        })
    }

    /// The second and last step: the new three alone.
    #[must_use]
    pub fn changed(&self) -> Self {
        let mut before = self.before.clone();
        let left = self
            .keepers
            .iter()
            .filter(|keeper| !self.stays(&keeper.name));
        before.extend(left.map(|keeper| keeper.at.clone()));
        before.retain(|at| self.next.iter().all(|keeper| keeper.at != *at));
        before.sort_unstable();
        before.dedup();
        Self {
            keepers: self.next.clone(),
            next: Vec::new(),
            before,
            term: self.term,
            number: self.number + 1,
        }
    }
}

/// Rule 1, and how many it takes for all others: two of the three keepers, and while they change two of the new three as well.
/// Whatever that many did or know, that many others cannot miss.
#[must_use]
pub fn enough(of: &Set, has: impl Fn(&str) -> bool) -> bool {
    let two = |of: &[Keeper]| of.iter().filter(|keeper| has(&keeper.name)).count() >= 2;
    two(&of.keepers) && (of.next.is_empty() || two(&of.next))
}

/// The newest save that enough keepers have, where `have` says up to which one each does.
#[must_use]
pub fn confirmed(of: &Set, have: impl Fn(&str) -> u64) -> u64 {
    let up_to = of.all().map(|keeper| have(&keeper.name));
    let sure = up_to.filter(|save| enough(of, |name| have(name) >= *save));
    sure.max().unwrap_or(0)
}

/// Whether the new three may count alone from now on: enough wrote down that the keepers change, so any claim hears of it, and
/// every save that was ever confirmed, by the old three alone too, is with two of the new ones.
#[must_use]
pub fn may_count_alone(
    changing: &Set,
    wrote: impl Fn(&str) -> bool,
    have: impl Fn(&str) -> u64,
    ever_confirmed: u64,
) -> bool {
    enough(changing, wrote) && confirmed(changing, have) >= ever_confirmed
}

/// Whether a keeper writes down that these are the machine's keepers: a word of the monitor it promised, and no late one.
#[must_use]
pub fn may_change(now: &Promise, heard_in: u64, known: &Set, new: &Set) -> bool {
    heard_in == now.term && new.term == heard_in && new.date() >= known.date()
}

/// Whether `who`, who knows the keepers of the date `knows`, is worth a promise. Not one that is no keeper any more and did not
/// hear of it: it could not go on with the machine, and would keep those from it that can. That is no matter of safety.
#[must_use]
pub fn may_ask(known: &Set, who: &str, knows: (u64, u64)) -> bool {
    knows > known.date() || known.keepers.is_empty() || known.stays(who)
}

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

/// Whether a keeper may forget a machine whose monitor, or a claim, says that everything up to `at` is in its volumes. Not if
/// it promised a later term, since another server may run the machine by then, and not if it has something newer: that word
/// was under way for a while, and the machine went on.
#[must_use]
pub fn may_forget(now: &Promise, newest: Option<At>, at: At) -> bool {
    at.term >= now.term && newest <= Some(at)
}

/// Whether nothing goes on from what the keepers have, since everything that was ever confirmed is in the volumes. Asked of two
/// keepers that promised, each with its newest save and the one it forgot the machine at. That one of them forgot is not
/// enough: a monitor that two did not answer goes on, and has its next saves confirmed by the other two.
#[must_use]
pub fn is_over(promised: &[(Option<At>, Option<At>)]) -> bool {
    let newest = promised.iter().filter_map(|(newest, _)| *newest).max();
    let forgotten = promised
        .iter()
        .filter_map(|(_, forgotten)| *forgotten)
        .max();
    forgotten.is_some() && forgotten >= newest
}

/// What a keeper answers a claim with. Nobody goes on from an open save: the machine wrote to its volumes after it, and said
/// things that it does not know of.
#[must_use]
pub fn has_to_go_on_from(newest: Option<At>, open: bool) -> Option<At> {
    newest.filter(|_| !open)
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
