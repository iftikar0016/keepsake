//! The protocol, checked in full: three keepers, a first monitor and claims of two more terms by any server, in every order
//! in which their steps can happen. Any message may be lost, late or come twice: whatever was said can reach a keeper at any
//! time after, or never. Whoever crashes takes no more steps, or forgets what it had not flushed.
//!
//! And once more with a fourth server, which becomes a keeper in the place of another one meanwhile.
//!
//! What a keeper does with a message is decided by the functions of `rules`.

use std::collections::HashSet;
use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex};

use super::*;

/// The number of a save that is newer than any of its term.
const LAST: u64 = 15;
const TERMS: usize = 3;
/// How many states are looked at beside each other.
const THREADS: usize = 6;
/// The most servers.
const MOST: usize = 4;
const NAMES: [&str; MOST + 1] = ["a", "b", "c", "d", "nobody"];
const NOBODY: u8 = MOST as u8;

/// Who keeps the machine: the first three, on the way to others or not. A later monitor whose claim did not hear of the first
/// change may begin another one.
type Who = u8;
const FIRST: Who = 0;
const OTHERS: [(&str, &str); 5] = [
    ("abc", ""),
    ("abc", "abd"),
    ("abd", ""),
    ("abc", "adc"),
    ("adc", ""),
];

static SETS: LazyLock<[Set; 5]> = LazyLock::new(|| {
    OTHERS.map(|(keepers, next)| Set {
        keepers: named(keepers),
        next: named(next),
        ..Set::default()
    })
});

/// What `enough` says of each of them, for any of the servers, one bit each.
static ENOUGH: LazyLock<[[bool; 1 << MOST]; 5]> = LazyLock::new(|| {
    let says = |set: usize, has: usize| enough(&SETS[set], |name| has >> server(name) & 1 != 0);
    std::array::from_fn(|set| std::array::from_fn(|has| says(set, has)))
});

/// Everybody whose word may count, one bit each.
static ALL: LazyLock<[u8; 5]> = LazyLock::new(|| {
    let all = |set: usize| {
        SETS[set]
            .all()
            .fold(0, |all, it| all | 1 << server(&it.name))
    };
    std::array::from_fn(all)
});

fn named(names: &str) -> Vec<Keeper> {
    let one = |name: char| Keeper {
        name: name.to_string(),
        at: String::new(),
    };
    names.chars().map(one).collect()
}

fn server(name: &str) -> usize {
    usize::from(name.as_bytes()[0] - b'a')
}

fn enough_of(who: Who, has: impl Fn(usize) -> bool) -> bool {
    let bits = (0..MOST).fold(0, |bits, keeper| bits | usize::from(has(keeper)) << keeper);
    ENOUGH[usize::from(who)][bits]
}

fn changes(who: Who) -> bool {
    who % 2 == 1
}

/// What a keeper knows of who keeps the machine: the term and the number of the word, and who. A later one is larger.
type Word = u8;

fn word(term: usize, number: u8, who: Who) -> Word {
    (term as u8 + 1) << 5 | number << 3 | who
}

fn who(word: Word) -> Who {
    word & 7
}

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
    /// The new three confirm saves as soon as they are named, though a claim may not hear of them.
    ConfirmByTheNew,
    /// They count alone before enough wrote down that they are to.
    AloneUnheard,
    /// They count alone though saves that were confirmed before are not with two of them.
    AloneBehind,
    /// They count alone in a later term though two of them do not have what it goes on from.
    AloneWithoutTheBase,
    /// A claim goes by the keepers its own one knows, though another one that promised knows newer ones.
    IgnoreTheNewer,
    /// The one that comes is counted while its copy is not whole.
    CountTheUnfinished,
    /// The one that left is still counted.
    CountTheLeft,
    /// Of the keepers that change, a claim takes any two.
    ClaimWithAnyTwo,
    /// The keepers forget the machine by the old three alone though they change.
    ForgetByTheOld,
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
    /// There are four servers, and the last one takes the place of a keeper.
    heals: bool,
    /// Which servers may claim each term, one bit each.
    by: [u8; TERMS],
    broken: Break,
}

impl Scope {
    fn long(broken: Break) -> Self {
        Self {
            terms: 3,
            saves: [2, 2, 1],
            ends: false,
            opens: false,
            heals: false,
            by: [0b1111; TERMS],
            broken,
        }
    }

    fn healing(terms: usize, saves: [u8; TERMS], broken: Break) -> Self {
        Self {
            terms,
            saves,
            heals: true,
            ..Self::long(broken)
        }
    }

    fn healing_and_ending(broken: Break) -> Self {
        Self {
            ends: true,
            by: [0, 0b1010, 0],
            ..Self::healing(2, [1, 0, 0], broken)
        }
    }

    /// The change is begun or gone on with by the monitor of the second term, and the new keeper claims the third one.
    fn healing_later(broken: Break) -> Self {
        Self {
            by: [0, 0b0010, 0b1000],
            ..Self::healing(3, [1, 0, 0], broken)
        }
    }

    fn servers(self) -> std::ops::Range<usize> {
        0..if self.heals { 4 } else { 3 }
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
            heals: false,
            by: [0b1111; TERMS],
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
    /// Who keeps the machine, as it was told last.
    knows: Word,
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
    promised: [u8; MOST],
    /// And at which save it forgot the machine.
    forgotten: [Code; MOST],
    /// And who keeps the machine as it knows.
    knew: [Word; MOST],
    /// The newest of them, by which this claim and its monitor go.
    who: Who,
    /// Once this server's own keeper promised: what the claim goes on from.
    base: Option<Code>,
    /// Which keeper has it.
    from: u8,
    /// The monitor may run.
    done: bool,
    /// Nothing goes on: this server's keeper forgot the machine, and once a second one did the worker is told.
    ends: bool,
    over: bool,
}

#[derive(Clone, Default, PartialEq, Eq, Hash)]
struct State {
    has: [Has; MOST],
    /// What of it is on the disk: the same, unless a rule is broken.
    disk: [Has; MOST],
    /// For each term, and each server that may claim it.
    claims: [[Claim; MOST]; TERMS],
    /// Up to which of a term's own saves each keeper answered. That the monitor took them is no step of its own: a save that
    /// reached nobody yet is the same as none.
    have: [[u8; MOST]; TERMS],
    /// The newest confirmed save of a term. It stays so whoever counts later.
    confirmed: [u8; TERMS],
    /// How often a term's monitor changed who keeps the machine.
    changed: [u8; TERMS],
    /// Which of these words each keeper answered, counted from 1.
    wrote_who: [[u8; MOST]; TERMS],
    /// The saves of each term up to which its monitor wrote everything to the volumes, one bit each, to end being kept.
    wrote: [u8; TERMS],
    /// The latest of them at which each keeper forgot the machine.
    forgot: [[u8; MOST]; TERMS],
    /// The one at which enough did: the machine runs on without keepers.
    plain: [u8; TERMS],
}

impl State {
    fn start() -> Self {
        let mut state = Self::default();
        // Term 1 began on the first server, with the promises of two.
        state.has[0].term = 1;
        state.has[1].term = 1;
        for (keeper, has) in state.has.iter_mut().enumerate() {
            has.knows = word(0, 0, FIRST);
            state.wrote_who[0][keeper] = 1;
        }
        state.disk = state.has;
        state.claims[0][0].base = Some(0);
        state.claims[0][0].done = true;
        state
    }

    fn runs(&self, term: usize) -> Option<(usize, Code)> {
        let server = (0..MOST).find(|server| self.claims[term][*server].done)?;
        Some((server, self.claims[term][server].base?))
    }

    /// The word of a term's monitor of this number: 0 is what it goes on with, or else it began a change, or ended one.
    fn word(&self, term: usize, number: u8) -> Word {
        let server = self.runs(term).map_or(0, |(server, _)| server);
        let mut who = self.claims[term][server].who;
        for _ in 0..number {
            who = match who {
                FIRST if term > 0 => 3,
                who => who + 1,
            };
        }
        word(term, number, who)
    }

    /// Who keeps the machine now, for the monitor of this term.
    fn who(&self, term: usize) -> Who {
        who(self.word(term, self.changed[term]))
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

    /// The monitor confirms what enough keepers answered for by now.
    fn confirm(&mut self, broken: Break, term: usize) {
        let now = self.who(term);
        let by = match broken {
            Break::ConfirmByTheNew if changes(now) => now + 1,
            _ => now,
        };
        let have = self.have[term];
        let up_to = |name: &str| u64::from(have[server(name)]);
        let mut sure = confirmed(&SETS[usize::from(by)], up_to) as u8;
        if broken == Break::CountTheLeft && now != FIRST && !changes(now) {
            let mut have = have;
            have.sort_unstable();
            sure = have[MOST - 2];
        }
        self.confirmed[term] = self.confirmed[term].max(sure);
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
            // Then or later: a claim that finds nothing has the machine start from its volumes, and is as wrong about what was
            // confirmed.
            let nothing = |claim: &Claim| claim.base == Some(0) && !claim.ends;
            let nothing = self.claims[term].iter().any(nothing);
            let runs = self.runs(term).map(|(_, base)| base);
            let Some(base) = runs.or(nothing.then_some(0)) else {
                continue;
            };
            if scope.is_open(at(base)) {
                return Some(format!("term {} goes on from an open save", term + 1));
            }
            for before in 0..term {
                let confirmed = self.confirmed[before];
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

    /// Once enough keepers forgot the machine, no later term goes on, and the volumes have every confirmed save.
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
                let confirmed = self.confirmed[by];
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
        for keeper in scope.servers() {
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
                if scope.heals && self.plain[term] == 0 && (scope.ends || term + 1 < scope.terms) {
                    self.heals(broken, term, server, &mut to);
                }
                for keeper in scope.servers() {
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
                self.ends(scope, term, &mut to);
            }
            if term > 0 {
                for server in scope.servers().filter(|it| scope.by[term] >> it & 1 != 0) {
                    self.claims(scope, term, server, &mut to);
                }
            }
        }
    }

    /// The steps of a change of the keepers. That the one that comes gets its copy first is no condition here: what it has not
    /// does not count.
    fn heals(&self, broken: Break, term: usize, server: usize, to: &mut impl FnMut(Self)) {
        let (number, now) = (self.changed[term], self.who(term));
        let may = match changes(now) {
            false => now == FIRST,
            true => {
                let wrote = |name: &str| {
                    broken == Break::AloneUnheard
                        || self.wrote_who[term][self::server(name)] > number
                };
                // What the term goes on from counts too, as the save before its first.
                let base = |keeper: usize| {
                    let has = self.has[keeper];
                    let base = at(self.runs(term).map_or(0, |(_, base)| base));
                    base.is_none_or(|base| {
                        usize::from(has.term) == term + 1 && self.contains(at(has.newest), base)
                    })
                };
                let have = |name: &str| match self.have[term][self::server(name)] {
                    0 => {
                        u64::from(base(self::server(name)) || broken == Break::AloneWithoutTheBase)
                    }
                    own => 1 + u64::from(own),
                };
                let ever = match broken {
                    Break::AloneBehind => 0,
                    _ => 1 + u64::from(self.confirmed[term]),
                };
                may_count_alone(&SETS[usize::from(now)], wrote, have, ever)
            }
        };
        if may {
            let mut next = self.clone();
            next.changed[term] += 1;
            next.confirm(broken, term);
            to(next);
        }
        // Any of its words, on a new connection or as a frame, now or late.
        for keeper in 0..MOST {
            for number in 0..=number {
                let word = self.word(term, number);
                let mut next = self.clone();
                if !next.opens(broken, keeper, term, server, word) {
                    continue;
                }
                let wrote = &mut next.wrote_who[term][keeper];
                *wrote = (*wrote).max(number + 1);
                to(next);
            }
        }
    }

    /// A keeper hears a monitor of this term at all, which says who keeps the machine.
    fn opens(
        &mut self,
        broken: Break,
        keeper: usize,
        term: usize,
        server: usize,
        word: Word,
    ) -> bool {
        let heard_in = term as u64 + 1;
        match may_open(&self.has[keeper].promise(), heard_in, NAMES[server]) {
            Opens::Yes => {}
            Opens::PromiseFirst => {
                self.change(keeper, broken != Break::PromiseBeforeFlush, |has| {
                    has.term = heard_in as u8;
                    has.to = server as u8;
                })
            }
            Opens::Refused if broken == Break::HearTheOld => return true,
            Opens::Refused => return false,
        }
        let dated = |word: Word| Set {
            term: u64::from(word >> 5),
            number: u64::from(word >> 3 & 3),
            ..Set::default()
        };
        let has = self.has[keeper];
        if may_change(&has.promise(), heard_in, &dated(has.knows), &dated(word)) {
            self.change(keeper, true, |has| has.knows = word);
        }
        true
    }

    /// The steps of a monitor that ends being kept, or tries to. That it gives up and goes on is no step of its own.
    fn ends(&self, scope: Scope, term: usize, to: &mut impl FnMut(Self)) {
        let broken = scope.broken;
        let newest = self.have[term].into_iter().max().unwrap_or(0);
        for number in 1..=scope.saves[term] {
            let bit = 1 << number;
            if self.wrote[term] & bit == 0 {
                // A last save, confirmed; then the volumes are written.
                if newest == number && self.confirmed[term] == number {
                    let mut next = self.clone();
                    next.wrote[term] |= bit;
                    to(next);
                }
                continue;
            }
            let save = self.save(term, number).expect("it runs");
            for keeper in scope.servers() {
                if let Some(mut next) = self.forgets(broken, keeper, save) {
                    next.forgot[term][keeper] = next.forgot[term][keeper].max(number);
                    if next != *self {
                        to(next);
                    }
                }
            }
            let by = match broken {
                Break::ForgetByTheOld => FIRST,
                _ => self.who(term),
            };
            let answered = enough_of(by, |keeper| self.forgot[term][keeper] == number);
            if self.plain[term] == 0 && newest == number && answered {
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
        // Heard for the first time, it says who keeps the machine: with an older word it is a step of its own.
        let known = usize::from(self.has[keeper].knows >> 5) == term + 1;
        let word = match known {
            true => self.has[keeper].knows,
            false => self.word(term, 0),
        };
        if !next.opens(broken, keeper, term, server, word) {
            return None;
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
        let unfinished = broken == Break::CountTheUnfinished && copy && keeper == MOST - 1;
        if taken {
            if !unfinished {
                next.change(keeper, broken != Break::HaveBeforeFlush, |has| {
                    has.newest = code(Some(save));
                    has.forgotten = 0;
                });
            }
            next.have[term][keeper] = next.have[term][keeper].max(number);
            next.confirm(broken, term);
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
        let last = At {
            term: wanted,
            save: LAST,
        };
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
        let others = || scope.servers().filter(|keeper| *keeper != server);
        let Some(base) = claim.base else {
            // It asks those that count as far as it knows, and is one of them itself.
            let knows = |by: Word| ALL[usize::from(who(by))];
            let knew = (0..MOST).filter(|keeper| claim.promised[*keeper] != 0);
            let asks = knew.fold(knows(self.has[server].knows), |all, keeper| {
                all | knows(claim.knew[keeper])
            });
            if asks >> server & 1 == 0 {
                return;
            }
            if broken == Break::BootAlone && says(self.has[server].newest).is_none() && may(server)
            {
                let mut next = self.clone();
                promise(&mut next, server);
                next.claims[term][server].base = Some(0);
                to(next);
            }
            for keeper in others().filter(|keeper| asks >> keeper & 1 != 0) {
                // The question may reach a keeper long after the claim was given up.
                if claim.promised[keeper] == 0 && may(keeper) {
                    let mut next = self.clone();
                    promise(&mut next, keeper);
                    let has = self.has[keeper];
                    let claim = &mut next.claims[term][server];
                    claim.promised[keeper] = code(says(has.newest)) + 1;
                    claim.forgotten[keeper] = has.forgotten;
                    claim.knew[keeper] = has.knows;
                    to(next);
                }
            }
            if !may(server) {
                return;
            }
            // Any of the answers may be lost, so it decides by any of them.
            for heard in 1u8..1 << MOST {
                let heard = |keeper: usize| heard >> keeper & 1 != 0;
                if (0..MOST).any(|keeper| {
                    heard(keeper) && (keeper == server || !scope.servers().contains(&keeper))
                }) {
                    continue;
                }
                let gave = |keeper: usize| claim.promised[keeper] != 0;
                if others()
                    .any(|keeper| heard(keeper) && !gave(keeper) && broken != Break::OneIsEnough)
                {
                    continue;
                }
                let mine = self.has[server];
                let knew = others().filter(|keeper| heard(*keeper));
                let knew = knew.map(|keeper| claim.knew[keeper]);
                let newest = match broken {
                    Break::IgnoreTheNewer => mine.knows,
                    _ => knew.fold(mine.knows, Word::max),
                };
                let by = who(newest);
                let enough = enough_of(by, |keeper| keeper == server || heard(keeper));
                if enough || broken == Break::ClaimWithAnyTwo {
                    self.decides(scope, term, server, newest, &heard, says, to);
                }
            }
            return;
        };
        if claim.ends && !claim.over {
            for keeper in others() {
                if let Some(mut next) = self.forgets(broken, keeper, last) {
                    let all = next.has;
                    let forgot = |keeper: usize| at(all[keeper].forgotten) >= Some(last);
                    next.claims[term][server].over = enough_of(claim.who, forgot);
                    if next != *self {
                        to(next);
                    }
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
        if !claim.done && holds && mine.newest == base {
            let mut next = self.clone();
            next.claims[term][server].done = true;
            to(next);
        }
        if mine.newest == base {
            // A keeper that promised, and is behind, is brought up to it.
            for keeper in others().filter(|keeper| claim.promised[*keeper] != 0) {
                let has = self.has[keeper];
                let (Some(after), Some(save)) = (at(claim.promised[keeper] - 1), at(base)) else {
                    continue;
                };
                if self.contains(Some(save), after)
                    && follows(&has.promise(), wanted, at(has.newest), after, save)
                    && may_open(&has.promise(), wanted, NAMES[server]) == Opens::Yes
                {
                    let mut next = self.clone();
                    let word = word(term, 0, claim.who);
                    next.opens(broken, keeper, term, server, word);
                    next.change(keeper, broken != Break::HaveBeforeFlush, |has| {
                        has.newest = base
                    });
                    to(next);
                }
            }
        }
    }

    /// A claim has the answers of those it `heard`, and gives its own promise: what it goes on from, if from anything.
    #[expect(clippy::too_many_arguments, reason = "a step of `claims`")]
    fn decides(
        &self,
        scope: Scope,
        term: usize,
        server: usize,
        newest: Word,
        heard: &impl Fn(usize) -> bool,
        says: impl Fn(Code) -> Option<At>,
        to: &mut impl FnMut(Self),
    ) {
        let broken = scope.broken;
        let (wanted, by) = (term as u64 + 1, who(newest));
        let claim = self.claims[term][server];
        let mine = says(self.has[server].newest);
        let others = scope.servers().filter(|keeper| heard(*keeper));
        let others: Vec<_> = others
            .map(|keeper| (keeper, at(claim.promised[keeper].saturating_sub(1))))
            .collect();
        let mut from = goes_on_from(mine, &others).expect("one more promised");
        if broken == Break::TakeTheOlder && mine.is_some() {
            from = From::Mine(mine);
        }
        let mut next = self.clone();
        next.change(server, broken != Break::PromiseBeforeFlush, |has| {
            has.term = wanted as u8;
            has.to = server as u8;
        });
        next.change(server, true, |has| has.knows = has.knows.max(newest));
        let theirs = others.iter();
        let mut forgotten: Vec<_> = theirs
            .map(|(keeper, newest)| (*newest, at(claim.forgotten[*keeper])))
            .collect();
        forgotten.push((mine, at(self.has[server].forgotten)));
        let one = forgotten.iter().any(|(_, forgotten)| forgotten.is_some());
        if is_over(&forgotten) || broken == Break::OneForgot && one {
            let last = At {
                term: wanted,
                save: LAST,
            };
            let mut next = next.forgets(broken, server, last).expect("it promised");
            let claim = &mut next.claims[term][server];
            claim.base = Some(0);
            claim.ends = true;
            claim.who = by;
            claim.over = broken == Break::OverAlone;
            return to(next);
        }
        let claim = &mut next.claims[term][server];
        (claim.base, claim.from) = match from {
            From::Mine(at) => (Some(code(at)), server as u8),
            From::Theirs(place, at) => (Some(code(Some(at))), place as u8),
        };
        claim.who = by;
        // Its monitor runs at once: one that runs later, or never, is one that nobody heard yet.
        claim.done = claim.base != Some(0) && usize::from(claim.from) == server;
        to(next);
    }
}

impl State {
    /// What no step looks at any more is left out, so that fewer states differ.
    fn plainly(mut self, scope: Scope) -> Self {
        if scope.broken == Break::PromiseTwice {
            return self;
        }
        for term in 1..TERMS {
            for server in scope.servers() {
                let wanted = term as u64 + 1;
                let may = |has: &Has| may_promise(&has.promise(), wanted);
                let claim = &mut self.claims[term][server];
                if claim.base.is_some() {
                    claim.forgotten = [0; MOST];
                    claim.knew = [0; MOST];
                } else if !may(&self.has[server]) && !may(&self.disk[server]) {
                    // Its own keeper promised as much to another one: it comes to nothing, whoever else promises.
                    *claim = Claim::default();
                    let all = self.has.iter_mut().chain(&mut self.disk);
                    for has in all.filter(|has| (has.term, has.to) == (wanted as u8, server as u8))
                    {
                        has.to = NOBODY;
                    }
                }
            }
        }
        self
    }
}

/// Tries everything. How many states there are, in how many of them all terms have confirmed saves, and in how many the
/// machine is kept no more; or what went wrong.
fn explore(scope: Scope) -> Result<[usize; 3], String> {
    // A state is known again by 64 bits of it. That two of a hundred million have the same ones happens once in thousands of runs.
    const PARTS: usize = 256;
    let by = BuildHasherDefault::<DefaultHasher>::default();
    let seen: [Mutex<HashSet<u64>>; PARTS] = std::array::from_fn(|_| Mutex::default());
    let is_new = |state: &State| {
        let hash = by.hash_one(state);
        let mut part = seen[hash as usize % PARTS].lock().unwrap();
        part.insert(hash)
    };
    let (states, later, ended) = Default::default();
    let count = |of: &AtomicUsize, one: bool| of.fetch_add(usize::from(one), Ordering::Relaxed);
    let wrong = Mutex::new(None);
    let mut left = vec![State::start()];
    while !left.is_empty() {
        let each = left.len().div_ceil(THREADS).max(1000);
        let work = |some: &[State]| {
            let mut found = Vec::new();
            for state in some {
                if let Some(why) = state.wrong(scope) {
                    wrong.lock().unwrap().get_or_insert(why);
                    break;
                }
                count(&states, true);
                count(
                    &later,
                    (0..scope.terms).all(|term| state.confirmed[term] > 0),
                );
                let over = state.claims.iter().flatten().any(|claim| claim.over);
                count(&ended, over || state.plain != [0; TERMS]);
                state.next(scope, |next| {
                    let next = next.plainly(scope);
                    if is_new(&next) {
                        found.push(next);
                    }
                });
            }
            found
        };
        let found: Vec<_> = std::thread::scope(|scope| {
            let threads = left.chunks(each).map(|some| scope.spawn(|| work(some)));
            let threads: Vec<_> = threads.collect();
            threads.into_iter().map(|it| it.join().unwrap()).collect()
        });
        let why = wrong.lock().unwrap().take();
        if let Some(why) = why {
            return Err(why);
        }
        left = found.concat();
    }
    Ok([states, later, ended].map(AtomicUsize::into_inner))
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
fn a_machine_gets_another_keeper_and_loses_nothing() {
    let [states, ..] = explore(Scope::healing(2, [2, 0, 0], Break::Nothing)).unwrap();
    println!("{states} states");
}

#[test]
fn a_later_monitor_goes_on_with_the_change_and_loses_nothing() {
    let [states, ..] = explore(Scope::healing_later(Break::Nothing)).unwrap();
    println!("{states} states");
}

#[test]
fn a_machine_that_gets_another_keeper_can_be_kept_no_more() {
    try_every_end(Scope::healing_and_ending(Break::Nothing));
}

#[test]
#[ignore = "takes minutes"]
fn more_of_the_same_loses_nothing() {
    let mut scopes = [
        Scope::long(Break::Nothing),
        Scope::healing_later(Break::Nothing),
        Scope::healing_and_ending(Break::Nothing),
    ];
    scopes[0].saves = [2, 2, 2];
    scopes[1].by[2] = 0b1111;
    scopes[2].by[1] = 0b1111;
    for scope in scopes {
        println!("{} states", explore(scope).unwrap()[0]);
    }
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
        Scope::healing(2, [1, 0, 0], Break::ConfirmByTheNew),
        Scope::healing(2, [1, 0, 0], Break::AloneUnheard),
        Scope::healing(2, [1, 0, 0], Break::AloneBehind),
        Scope::healing(2, [1, 0, 0], Break::IgnoreTheNewer),
        Scope::healing(2, [1, 0, 0], Break::CountTheUnfinished),
        Scope::healing(2, [1, 0, 0], Break::CountTheLeft),
        Scope::healing(2, [1, 0, 0], Break::ClaimWithAnyTwo),
        Scope::healing_later(Break::AloneWithoutTheBase),
        Scope::healing_and_ending(Break::ForgetByTheOld),
    ] {
        let why = explore(scope).expect_err("nobody noticed");
        println!("{:?}: {why}", scope.broken);
    }
}
