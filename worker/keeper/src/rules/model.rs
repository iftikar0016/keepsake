//! The protocol, checked in full: three keepers, a first monitor and claims of two more terms by any server, in every order
//! in which their steps can happen. Any message may be lost, late or come twice: whatever was said can reach a keeper at any
//! time after, or never. Whoever crashes takes no more steps, or forgets what it had not flushed.
//!
//! What a keeper does with a message is decided by the functions of `rules`.

use std::collections::{HashSet, VecDeque};

use super::*;

/// The number of a save that is newer than any of its term.
const LAST: u64 = 15;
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
    /// A keeper forgets the machine though it promised a later term.
    ForgetForTheOld,
    /// A keeper forgets the machine though it has something newer than what is in the volumes.
    ForgetTheNewer,
    /// One keeper that forgot the machine is taken as word enough that it is over.
    OneForgot,
    /// A claim that finds it over says so before a second keeper noted it.
    OverAlone,
    /// A claim goes on from an open save.
    GoOnFromOpen,
    /// A server starts the machine from its volumes because its own keeper alone has nothing to go on from.
    BootAlone,
}

/// Everything there can be is too much to try at once: this is tried with more saves, or with the end of being kept.
#[derive(Debug, Clone, Copy)]
struct Scope {
    /// Claims go up to this term.
    terms: usize,
    /// How many saves a monitor takes in each term.
    saves: [u8; TERMS],
    /// Monitors write everything to the volumes, and have the keepers forget the machine.
    ends: bool,
    /// The first save is an open one: the machine only begins to be protected.
    opens: bool,
    broken: Break,
}

impl Scope {
    fn long(broken: Break) -> Self {
        Self {
            terms: 3,
            saves: [2, 2, 2],
            ends: false,
            opens: false,
            broken,
        }
    }

    fn opening(broken: Break) -> Self {
        Self {
            opens: true,
            ..Self::long(broken)
        }
    }

    fn is_open(self, save: Option<At>) -> bool {
        self.opens && save == Some(At { term: 1, save: 1 })
    }

    fn ending(broken: Break) -> Self {
        Self {
            terms: 3,
            // That the last one goes on at all is what counts there.
            saves: [2, 1, 0],
            ends: true,
            opens: false,
            broken,
        }
    }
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
    /// It forgot the machine: everything up to this save is in the volumes.
    forgotten: Code,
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
    /// And at which save it forgot the machine.
    forgotten: [Code; 3],
    /// Once this server's own keeper promised: what the claim goes on from.
    base: Option<Code>,
    /// Which keeper has it.
    from: u8,
    /// The monitor may run.
    done: bool,
    /// Nothing goes on: this server's keeper forgot the machine, and once a second one did the worker is told.
    ends: bool,
    over: bool,
    /// Neither of the two that promised has a save to go on from: the machine starts from its volumes.
    boots: bool,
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
    /// The saves of each term up to which its monitor wrote everything to the volumes, one bit each, to end being kept.
    wrote: [u8; TERMS],
    /// The latest of them at which each keeper forgot the machine.
    forgot: [[u8; 3]; TERMS],
    /// The one at which two did: the machine runs on without keepers.
    plain: [u8; TERMS],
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

    fn wrong(&self, scope: Scope) -> Option<String> {
        for term in 0..TERMS {
            if self.claims[term].iter().filter(|claim| claim.done).count() > 1 {
                return Some(format!("two servers run term {}", term + 1));
            }
            // Then or later: a machine that starts from its volumes has no save that anybody was ever answered from.
            if self.claims[term].iter().any(|claim| claim.boots) {
                for before in 0..term {
                    let confirmed = self.confirmed(before);
                    if confirmed > 0
                        && let Some(old) = self.save(before, confirmed)
                        && !scope.is_open(Some(old))
                    {
                        return Some(format!(
                            "{old:?} is confirmed, and term {} starts from the volumes",
                            term + 1
                        ));
                    }
                }
            }
            let Some((_, base)) = self.runs(term) else {
                continue;
            };
            if scope.is_open(at(base)) {
                return Some(format!("term {} goes on from an open save", term + 1));
            }
            for before in 0..term {
                let confirmed = self.confirmed(before);
                if confirmed > 0
                    && let Some(old) = self.save(before, confirmed)
                    && !scope.is_open(Some(old))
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
        self.ended_wrong()
    }

    /// Once two keepers forgot the machine, no later term goes on, and the volumes have every confirmed save.
    fn ended_wrong(&self) -> Option<String> {
        for term in 0..TERMS {
            let over = self.claims[term].iter().any(|claim| claim.over);
            if self.plain[term] == 0 && !over {
                continue;
            }
            if (term + 1..TERMS).any(|later| self.runs(later).is_some()) {
                return Some(format!(
                    "it ended in term {}, and a later one goes on",
                    term + 1
                ));
            }
            for by in 0..TERMS {
                let confirmed = self.confirmed(by);
                let Some(save) = self.save(by, confirmed).filter(|_| confirmed > 0) else {
                    continue;
                };
                let written = (0..TERMS).any(|by| {
                    (1..=2).any(|number| {
                        self.wrote[by] >> number & 1 != 0
                            && self.contains(self.save(by, number), save)
                    })
                });
                if !written {
                    return Some(format!(
                        "it ended in term {}, and {save:?} is not in the volumes",
                        term + 1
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
    fn next(&self, scope: Scope, mut to: impl FnMut(Self)) {
        let broken = scope.broken;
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
        for term in 0..scope.terms {
            if let Some((server, _)) = self.runs(term) {
                for keeper in 0..3 {
                    for number in (1..=scope.saves[term]).filter(|_| self.plain[term] == 0) {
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
            if scope.ends && self.runs(term).is_some() {
                self.ends(broken, term, scope.saves[term], &mut to);
            }
            if term > 0 {
                for server in 0..3 {
                    self.claims(scope, term, server, &mut to);
                }
            }
        }
    }

    /// The steps of a monitor that ends being kept, or tries to. That it gives up and goes on is no step of its own.
    fn ends(&self, broken: Break, term: usize, saves: u8, to: &mut impl FnMut(Self)) {
        let newest = self.have[term].into_iter().max().unwrap_or(0);
        for number in 1..=saves {
            let bit = 1 << number;
            if self.wrote[term] & bit == 0 {
                // A last save, confirmed; then the volumes are written.
                if newest == number && self.confirmed(term) == number {
                    let mut next = self.clone();
                    next.wrote[term] |= bit;
                    to(next);
                }
                continue;
            }
            let save = self.save(term, number).expect("it runs");
            for keeper in 0..3 {
                if let Some(mut next) = self.forgets(broken, keeper, save) {
                    next.forgot[term][keeper] = next.forgot[term][keeper].max(number);
                    if next != *self {
                        to(next);
                    }
                }
            }
            let answered = self.forgot[term].iter().filter(|at| **at == number);
            if self.plain[term] == 0 && newest == number && answered.count() >= 2 {
                let mut next = self.clone();
                next.plain[term] = number;
                to(next);
            }
        }
    }

    /// A keeper is told that everything up to `save` is in the volumes.
    fn forgets(&self, broken: Break, keeper: usize, save: At) -> Option<Self> {
        let has = self.has[keeper];
        let mut now = has.promise();
        if broken == Break::ForgetForTheOld {
            now.term = 0;
        }
        let newest = at(has.newest).filter(|_| broken != Break::ForgetTheNewer);
        if !may_forget(&now, newest, save) {
            return None;
        }
        let mut next = self.clone();
        next.change(keeper, true, |has| {
            has.newest = 0;
            has.forgotten = has.forgotten.max(code(Some(save)));
        });
        Some(next)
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
        let has = next.has[keeper];
        let newest = at(has.newest);
        let save = self.save(term, number)?;
        let taken = if copy {
            may_replace(&now, heard_in, newest.max(at(has.forgotten)), save)
        } else {
            follows(&now, heard_in, newest, self.save(term, number - 1)?, save)
        };
        if taken {
            next.change(keeper, broken != Break::HaveBeforeFlush, |has| {
                has.newest = code(Some(save));
                has.forgotten = 0;
            });
            next.have[term][keeper] = next.have[term][keeper].max(number);
        }
        (next != *self).then_some(next)
    }

    /// The steps of a server that claims a term.
    fn claims(&self, scope: Scope, term: usize, server: usize, to: &mut impl FnMut(Self)) {
        let broken = scope.broken;
        let says = |newest: Code| {
            let open = scope.is_open(at(newest)) && broken != Break::GoOnFromOpen;
            has_to_go_on_from(at(newest), open)
        };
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
            if broken == Break::BootAlone && says(self.has[server].newest).is_none() && may(server)
            {
                let mut next = self.clone();
                promise(&mut next, server);
                next.claims[term][server].base = Some(0);
                next.claims[term][server].boots = true;
                to(next);
            }
            for keeper in (0..3).filter(|keeper| *keeper != server) {
                // The question may reach a keeper long after the claim was given up.
                if claim.promised[keeper] == 0 && may(keeper) {
                    let mut next = self.clone();
                    promise(&mut next, keeper);
                    next.claims[term][server].promised[keeper] =
                        code(says(self.has[keeper].newest)) + 1;
                    next.claims[term][server].forgotten[keeper] = self.has[keeper].forgotten;
                    to(next);
                }
                if (claim.promised[keeper] != 0 || broken == Break::OneIsEnough) && may(server) {
                    let mine = says(self.has[server].newest);
                    let theirs = at(claim.promised[keeper].saturating_sub(1));
                    let mut from = goes_on_from(mine, &[(keeper, theirs)]).expect("two promised");
                    if broken == Break::TakeTheOlder && mine.is_some() {
                        from = From::Mine(mine);
                    }
                    let mut next = self.clone();
                    promise(&mut next, server);
                    let forgotten = [self.has[server].forgotten, claim.forgotten[keeper]].map(at);
                    if is_over(&[(mine, forgotten[0]), (theirs, forgotten[1])])
                        || broken == Break::OneForgot && forgotten.iter().any(Option::is_some)
                    {
                        let last = At {
                            term: wanted,
                            save: LAST,
                        };
                        let mut next = next.forgets(broken, server, last).expect("it promised");
                        let claim = &mut next.claims[term][server];
                        claim.base = Some(0);
                        claim.ends = true;
                        claim.over = broken == Break::OverAlone;
                        to(next);
                        continue;
                    }
                    let claim = &mut next.claims[term][server];
                    (claim.base, claim.from) = match from {
                        From::Mine(at) => (Some(code(at)), server as u8),
                        From::Theirs(place, at) => (Some(code(Some(at))), place as u8),
                    };
                    // Its monitor runs at once: one that runs later, or never, is one that nobody heard yet.
                    claim.done = claim.base != Some(0) && usize::from(claim.from) == server;
                    claim.boots = claim.base == Some(0);
                    to(next);
                }
            }
            return;
        };
        if claim.ends && !claim.over {
            let last = At {
                term: wanted,
                save: LAST,
            };
            for keeper in (0..3).filter(|keeper| *keeper != server) {
                if let Some(mut next) = self.forgets(broken, keeper, last) {
                    next.claims[term][server].over = true;
                    to(next);
                }
            }
        }
        if base == 0 {
            return;
        }
        let mine = self.has[server];
        let holds = (mine.term, mine.to) == (wanted as u8, server as u8);
        let there = self.has[usize::from(claim.from)].newest;
        if !claim.done && holds && mine.newest != base && there != 0 {
            // It is fetched from the keeper that has it, whatever that one has by now.
            let fetched = at(there).expect("not none");
            let newest = at(mine.newest.max(mine.forgotten));
            if may_replace(&mine.promise(), wanted, newest, fetched) {
                let mut next = self.clone();
                next.change(server, broken != Break::HaveBeforeFlush, |has| {
                    has.newest = there;
                    has.forgotten = 0;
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

/// Tries everything. How many states there are, in how many of them all three terms have confirmed saves, and in how many the
/// machine is kept no more; or what went wrong.
fn explore(scope: Scope) -> Result<[usize; 3], String> {
    let mut seen = HashSet::new();
    let mut left = VecDeque::from([State::start()]);
    seen.insert(State::start());
    let (mut later, mut ended) = (0, 0);
    while let Some(state) = left.pop_front() {
        if let Some(why) = state.wrong(scope) {
            return Err(why);
        }
        later += usize::from((0..TERMS).all(|term| state.confirmed(term) > 0));
        let over = state.claims.iter().flatten().any(|claim| claim.over);
        ended += usize::from(over || state.plain != [0; TERMS]);
        state.next(scope, |next| {
            if !seen.contains(&next) {
                seen.insert(next.clone());
                left.push_back(next);
            }
        });
    }
    Ok([seen.len(), later, ended])
}

#[test]
fn no_order_of_events_loses_a_confirmed_save() {
    let [states, later, _] = explore(Scope::long(Break::Nothing)).unwrap();
    println!("{states} states, in {later} of them all three terms have confirmed saves");
    assert!(later > 0);
}

#[test]
fn nobody_goes_on_from_an_open_save_and_none_that_counts_is_left_behind() {
    let [states, later, _] = explore(Scope::opening(Break::Nothing)).unwrap();
    println!("{states} states, in {later} of them all three terms have confirmed saves");
    assert!(later > 0);
}

fn try_every_end(scope: Scope) {
    let [states, _, ended] = explore(scope).unwrap();
    println!("{states} states, in {ended} of them the machine is kept no more");
    assert!(ended > 0);
}

#[test]
fn nothing_goes_on_or_is_lost_once_two_keepers_forgot_the_machine() {
    let mut scope = Scope::ending(Break::Nothing);
    scope.terms = 2;
    try_every_end(scope);
}

#[test]
#[ignore = "takes a minute"]
fn nothing_goes_on_or_is_lost_with_two_claims_after_it() {
    try_every_end(Scope::ending(Break::Nothing));
}

#[test]
fn each_broken_rule_is_noticed() {
    for scope in [
        Scope::long(Break::HaveBeforeFlush),
        Scope::long(Break::PromiseBeforeFlush),
        Scope::long(Break::PromiseTwice),
        Scope::long(Break::OneIsEnough),
        Scope::long(Break::TakeTheOlder),
        Scope::long(Break::HearTheOld),
        Scope::opening(Break::GoOnFromOpen),
        Scope::opening(Break::BootAlone),
        Scope::ending(Break::ForgetForTheOld),
        Scope::ending(Break::ForgetTheNewer),
        Scope::ending(Break::OneForgot),
        Scope::ending(Break::OverAlone),
    ] {
        let why = explore(scope).expect_err("nobody noticed");
        println!("{:?}: {why}", scope.broken);
    }
}
