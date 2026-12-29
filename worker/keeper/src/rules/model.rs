//! The protocol, checked in full: three keepers, a first monitor and claims of two more terms by any server, in every order
//! in which their steps can happen. Any message may be lost, late or come twice: whatever was said can reach a keeper at any
//! time after, or never. Whoever crashes takes no more steps, or forgets what it had not flushed.
//!
//! What a keeper does with a message is decided by the functions of `rules`.

use std::collections::{HashSet, VecDeque};

use super::*;

/// Monitors take so many saves in a term.
const SAVES: u8 = 2;
const TERMS: usize = 3;
const NAMES: [&str; 3] = ["a", "b", "c"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Break {
    Nothing,
    HaveBeforeFlush,
    PromiseBeforeFlush,
    /// The same term is promised to a second server.
    PromiseTwice,
    /// A claim goes on with its own promise alone.
    OneIsEnough,
    TakeTheOlder,
    /// Saves of a lower term than was promised are still written down.
    HearTheOld,
}

/// A term and a save in one number: 0 is none.
type Code = u8;

fn code(at: Option<At>) -> Code {
    at.map_or(0, |at| (at.term << 4 | at.save) as Code)
}

fn at(code: Code) -> Option<At> {
    (code != 0).then_some(At {
        term: u64::from(code >> 4),
        save: u64::from(code & 15),
    })
}

/// What a keeper has: the promised term, the server it is promised to, the newest save.
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
struct Has {
    term: u8,
    to: u8,
    newest: Code,
}

impl Has {
    fn promise(self) -> Promise {
        Promise {
            term: u64::from(self.term),
            to: NAMES[usize::from(self.to)].to_owned(),
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
struct Claim {
    /// What each keeper answered: 0 nothing yet, otherwise its newest save plus one.
    promised: [u8; 3],
    /// Once this server's own keeper promised: what the claim goes on from.
    base: Option<Code>,
    /// Which keeper has it.
    from: u8,
    /// The monitor may run.
    done: bool,
}

#[derive(Clone, Default, PartialEq, Eq, Hash)]
struct State {
    has: [Has; 3],
    /// What of it is on the disk: the same, unless a rule is broken.
    disk: [Has; 3],
    /// For each term, and each server that may claim it.
    claims: [[Claim; 3]; TERMS],
    /// Up to which of a term's own saves each keeper answered. That the monitor took them is no step of its own: a save that
    /// reached nobody yet is the same as none.
    have: [[u8; 3]; TERMS],
}

impl State {
    fn start() -> Self {
        let mut state = Self::default();
        // Term 1 began on the first server, with the promises of two.
        state.has[0].term = 1;
        state.has[1].term = 1;
        state.disk = state.has;
        state.claims[0][0].base = Some(0);
        state.claims[0][0].done = true;
        state
    }

    fn runs(&self, term: usize) -> Option<(usize, Code)> {
        let server = (0..3).find(|server| self.claims[term][*server].done)?;
        Some((server, self.claims[term][server].base?))
    }

    /// The save of this number of a term's own ones, the first being 1. 0 is what the term goes on from.
    fn save(&self, term: usize, number: u8) -> Option<At> {
        let (_, base) = self.runs(term)?;
        if number == 0 {
            return at(base);
        }
        Some(At {
            term: term as u64 + 1,
            save: at(base).unwrap_or_default().save + u64::from(number),
        })
    }

    /// The newest confirmed save of a term: two keepers answered for it.
    fn confirmed(&self, term: usize) -> u8 {
        let mut have = self.have[term];
        have.sort_unstable();
        have[1]
    }

    /// Whether everything up to `old` is part of `new`.
    fn contains(&self, mut new: Option<At>, old: At) -> bool {
        while let Some(at) = new {
            if at.term == old.term {
                return at.save >= old.save;
            }
            let term = at.term as usize - 1;
            new = self.save(term, 0);
        }
        false
    }

    fn wrong(&self) -> Option<String> {
        for term in 0..TERMS {
            if self.claims[term].iter().filter(|claim| claim.done).count() > 1 {
                return Some(format!("two servers run term {}", term + 1));
            }
            let Some((_, base)) = self.runs(term) else {
                continue;
            };
            for before in 0..term {
                let confirmed = self.confirmed(before);
                if confirmed > 0
                    && let Some(old) = self.save(before, confirmed)
                    && !self.contains(at(base), old)
                {
                    return Some(format!(
                        "{old:?} is confirmed, and term {} goes on from {:?} without it",
                        term + 1,
                        at(base)
                    ));
                }
            }
        }
        None
    }

    fn change(&mut self, keeper: usize, flushed: bool, change: impl Fn(&mut Has)) {
        change(&mut self.has[keeper]);
        if flushed {
            self.disk[keeper] = self.has[keeper];
        }
    }

    /// Everything that can happen next.
    fn next(&self, broken: Break, mut to: impl FnMut(Self)) {
        for keeper in 0..3 {
            // The power goes, or everything reaches the disk. Both are nothing where the keeper flushes before it answers.
            if self.has[keeper] != self.disk[keeper] {
                let mut next = self.clone();
                next.has[keeper] = next.disk[keeper];
                to(next);
                let mut next = self.clone();
                next.disk[keeper] = next.has[keeper];
                to(next);
            }
        }
        for term in 0..TERMS {
            if let Some((server, _)) = self.runs(term) {
                for keeper in 0..3 {
                    for number in 1..=SAVES {
                        for copy in [false, true] {
                            if let Some(next) =
                                self.hears(broken, keeper, term, server, number, copy)
                            {
                                to(next);
                            }
                        }
                    }
                }
            }
            if term > 0 {
                for server in 0..3 {
                    self.claims(broken, term, server, &mut to);
                }
            }
        }
    }

    /// A keeper hears a save of a monitor, or a full copy up to it.
    fn hears(
        &self,
        broken: Break,
        keeper: usize,
        term: usize,
        server: usize,
        number: u8,
        copy: bool,
    ) -> Option<Self> {
        let mut next = self.clone();
        let heard_in = term as u64 + 1;
        match may_open(&self.has[keeper].promise(), heard_in, NAMES[server]) {
            Opens::Yes => {}
            Opens::PromiseFirst => {
                next.change(keeper, broken != Break::PromiseBeforeFlush, |has| {
                    has.term = heard_in as u8;
                    has.to = server as u8;
                })
            }
            Opens::Refused if broken == Break::HearTheOld => {}
            Opens::Refused => return None,
        }
        let mut now = next.has[keeper].promise();
        if broken == Break::HearTheOld {
            now.term = heard_in;
        }
        let newest = at(next.has[keeper].newest);
        let save = self.save(term, number)?;
        let taken = if copy {
            may_replace(&now, heard_in, newest, save)
        } else {
            follows(&now, heard_in, newest, self.save(term, number - 1)?, save)
        };
        if taken {
            next.change(keeper, broken != Break::HaveBeforeFlush, |has| {
                has.newest = code(Some(save))
            });
            next.have[term][keeper] = next.have[term][keeper].max(number);
        }
        (next != *self).then_some(next)
    }

    /// The steps of a server that claims a term.
    fn claims(&self, broken: Break, term: usize, server: usize, to: &mut impl FnMut(Self)) {
        let claim = self.claims[term][server];
        let wanted = term as u64 + 1;
        let may = |keeper: usize| {
            let now = self.has[keeper].promise();
            may_promise(&now, wanted) || broken == Break::PromiseTwice && now.term == wanted
        };
        let promise = |state: &mut Self, keeper: usize| {
            state.change(keeper, broken != Break::PromiseBeforeFlush, |has| {
                has.term = wanted as u8;
                has.to = server as u8;
            });
        };
        let Some(base) = claim.base else {
            for keeper in (0..3).filter(|keeper| *keeper != server) {
                // The question may reach a keeper long after the claim was given up.
                if claim.promised[keeper] == 0 && may(keeper) {
                    let mut next = self.clone();
                    promise(&mut next, keeper);
                    next.claims[term][server].promised[keeper] = self.has[keeper].newest + 1;
                    to(next);
                }
                if (claim.promised[keeper] != 0 || broken == Break::OneIsEnough) && may(server) {
                    let mine = at(self.has[server].newest);
                    let theirs = at(claim.promised[keeper].saturating_sub(1));
                    let mut from = goes_on_from(mine, &[(keeper, theirs)]).expect("two promised");
                    if broken == Break::TakeTheOlder && mine.is_some() {
                        from = From::Mine(mine);
                    }
                    let mut next = self.clone();
                    promise(&mut next, server);
                    let claim = &mut next.claims[term][server];
                    (claim.base, claim.from) = match from {
                        From::Mine(at) => (Some(code(at)), server as u8),
                        From::Theirs(place, at) => (Some(code(Some(at))), place as u8),
                    };
                    // Its monitor runs at once: one that runs later, or never, is one that nobody heard yet.
                    claim.done = claim.base != Some(0) && usize::from(claim.from) == server;
                    to(next);
                }
            }
            return;
        };
        if base == 0 {
            // Nobody asked has anything: the claim fails.
            return;
        }
        let mine = self.has[server];
        let holds = (mine.term, mine.to) == (wanted as u8, server as u8);
        let there = self.has[usize::from(claim.from)].newest;
        if !claim.done && holds && mine.newest != base && there != 0 {
            // It is fetched from the keeper that has it, whatever that one has by now.
            let fetched = at(there).expect("not none");
            if may_replace(&mine.promise(), wanted, at(mine.newest), fetched) {
                let mut next = self.clone();
                next.change(server, broken != Break::HaveBeforeFlush, |has| {
                    has.newest = there
                });
                to(next);
            }
        }
        if mine.newest == base {
            // A keeper that promised, and is behind, is brought up to it.
            for keeper in (0..3).filter(|keeper| claim.promised[*keeper] != 0) {
                let has = self.has[keeper];
                let (Some(after), Some(save)) = (at(claim.promised[keeper] - 1), at(base)) else {
                    continue;
                };
                if self.contains(Some(save), after)
                    && follows(&has.promise(), wanted, at(has.newest), after, save)
                    && may_open(&has.promise(), wanted, NAMES[server]) == Opens::Yes
                {
                    let mut next = self.clone();
                    next.change(keeper, broken != Break::HaveBeforeFlush, |has| {
                        has.newest = base
                    });
                    to(next);
                }
            }
        }
    }
}

/// Tries everything. How many states there are, or what went wrong.
fn explore(broken: Break) -> Result<(usize, usize), String> {
    let mut seen = HashSet::new();
    let mut left = VecDeque::from([State::start()]);
    seen.insert(State::start());
    let mut later = 0;
    while let Some(state) = left.pop_front() {
        if let Some(why) = state.wrong() {
            return Err(why);
        }
        later +=
            usize::from(state.confirmed(0) > 0 && state.confirmed(1) > 0 && state.confirmed(2) > 0);
        state.next(broken, |next| {
            if !seen.contains(&next) {
                seen.insert(next.clone());
                left.push_back(next);
            }
        });
    }
    Ok((seen.len(), later))
}

#[test]
fn no_order_of_events_loses_a_confirmed_save() {
    let (states, later) = explore(Break::Nothing).unwrap();
    println!("{states} states, in {later} of them all three terms have confirmed saves");
    assert!(later > 0);
}

#[test]
fn each_broken_rule_is_noticed() {
    for broken in [
        Break::HaveBeforeFlush,
        Break::PromiseBeforeFlush,
        Break::PromiseTwice,
        Break::OneIsEnough,
        Break::TakeTheOlder,
        Break::HearTheOld,
    ] {
        println!(
            "{broken:?}: {}",
            explore(broken).expect_err("nobody noticed")
        );
    }
}
