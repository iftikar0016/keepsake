//! The lab: three servers on one computer, each with a keeper, a monitor and a disk of its own that forgets what was not
//! flushed (`disk`). Again and again everything of one, two or all three of them is killed at one instant, at any moment of an
//! ordinary run and while the machine is going on, and the same guest and the same connection have to go on.
//!
//! All that is random comes from one number (VIRTAX_TRY_SEED), round by round: with VIRTAX_TRY_FIRST a run begins at that
//! round. The choices are the same again then; the moments differ a little, since the computer is never as busy twice.

mod disk;

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use disk::{Disk, Lasts, Proven};
use virtax_keeper::wire::At;

use super::*;

/// So long at most until the machine is heard again after a cut.
const HEARD_WITHIN: Duration = Duration::from_secs(30);
/// A monitor that is refused ends within this time.
const ENDS_WITHIN: Duration = Duration::from_secs(5);
const REFUSED: i32 = 86;
/// A look at everything that goes on, and the next step where one is due.
const TICK: Duration = Duration::from_micros(300);

/// So many pages are looked at after each save, whether the next one misses any.
const LOOKS_AT: u32 = 256;

type Outcome<T = ()> = Result<T, String>;

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug, Clone)]
pub struct Dice(u64);

impl Dice {
    /// One of its own for each use, so that none depends on how often another was thrown.
    fn new(seed: u64, what: u64) -> Self {
        let mut dice = Self(seed ^ what.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        dice.next();
        dice
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ mixed >> 30).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ mixed >> 27).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ mixed >> 31
    }

    pub fn below(&mut self, most: u64) -> u64 {
        self.next() % most
    }

    fn percent(&mut self, chance: u64) -> bool {
        self.below(100) < chance
    }

    fn up_to(&mut self, most: Duration) -> Duration {
        Duration::from_micros(self.below(most.as_micros() as u64 + 1))
    }
}

/// What a cut waits for, while the machine is going on after the one before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    /// Nothing: any moment.
    Any,
    /// A keeper was started, and reads what it has.
    KeeperStarts,
    /// It answers.
    KeeperIsBack,
    Claims,
    Claimed,
    /// A monitor was told to go on.
    Goes,
    /// It said that the machine runs.
    Went,
}

#[derive(Debug, Clone)]
struct Strike {
    at: Event,
    after: Duration,
    /// How many servers, of those that are up.
    servers: usize,
    /// The one the machine runs on, or is to, is among them.
    the_one: bool,
    /// Only the monitor there dies, and the server with its keeper lives on.
    alone: bool,
    dice: Dice,
}

/// Everything that is random in one round.
#[derive(Debug, Clone)]
struct Round {
    /// Before anything happens every keeper has all of the machine and everybody stands by.
    settled: bool,
    wait: Duration,
    /// Another server claims the machine while it runs, as if its own could not be reached.
    taken_away: bool,
    /// Its monitor is asked to hand it over before that.
    handed_over: bool,
    strikes: VecDeque<Strike>,
    claims_after: Duration,
    /// Who claims it, by preference, and whether the first two do so at the same time.
    order: [usize; 3],
    two_claim: bool,
    /// Those two go on at the same time too, each with what it was given.
    two_go: bool,
    /// The first answer to a claim is lost with who asked, and the same server claims the machine again.
    asks_again: bool,
    /// Servers that are back get a monitor that stands by even while the machine runs nowhere.
    early: bool,
    /// Whoever stands by goes on. Otherwise a new monitor does.
    stands_by: bool,
    off: [Duration; 3],
    lasts: [Lasts; 3],
    dice: Dice,
}

impl Round {
    fn new(seed: u64, number: u64) -> Self {
        let mut dice = Dice::new(seed, number + 1);
        let ms = Duration::from_millis;
        let taken_away = dice.percent(15);
        let cuts = match dice.below(100) {
            _ if taken_away => dice.below(3),
            0..55 => 1,
            55..85 => 2,
            _ => 3,
        };
        let mut strikes = VecDeque::new();
        for cut in 0..cuts {
            let first = cut == 0 && !taken_away;
            let at = match dice.below(8) {
                _ if first => Event::Any,
                0 => Event::KeeperStarts,
                1 => Event::KeeperIsBack,
                2 => Event::Claims,
                3 | 4 => Event::Claimed,
                5 => Event::Goes,
                6 => Event::Went,
                _ => Event::Any,
            };
            let within = match (at, dice.below(3)) {
                _ if first => ms(0),
                (Event::Any, _) => ms(700),
                (_, 0) => ms(2),
                (_, 1) => ms(15),
                _ => ms(80),
            };
            strikes.push_back(Strike {
                at,
                after: dice.up_to(within),
                servers: [1, 1, 2, 3][dice.below(4) as usize],
                // What the next one waits for comes only if the machine has to go on.
                the_one: dice.percent(if cut + 1 < cuts { 90 } else { 60 }),
                alone: dice.percent(20),
                dice: Dice(dice.next()),
            });
        }
        let first = dice.below(3) as usize;
        let second = (first + 1 + dice.below(2) as usize) % 3;
        let mut each = || {
            let long = dice.percent(25);
            let off = dice.up_to(ms(if long { 600 } else { 30 }));
            let lasts = match dice.percent(35) {
                true => Lasts::Part,
                false => Lasts::Flushed,
            };
            (off, lasts)
        };
        let each = [each(), each(), each()];
        Self {
            settled: dice.percent(35),
            wait: match dice.below(3) {
                0 => dice.up_to(ms(20)),
                1 => dice.up_to(ms(120)),
                _ => dice.up_to(ms(500)),
            },
            taken_away,
            handed_over: taken_away && dice.percent(60),
            strikes,
            claims_after: dice.up_to(ms(15)),
            order: [first, second, 3 - first - second],
            two_claim: dice.percent(20),
            two_go: dice.percent(60),
            asks_again: dice.percent(12),
            early: dice.percent(50),
            stands_by: dice.percent(75),
            off: each.map(|(off, _)| off),
            lasts: each.map(|(_, lasts)| lasts),
            dice: Dice(dice.next()),
        }
    }
}

/// What dies when a server is cut, shared with the thread that does it.
struct Held {
    up: bool,
    disk: Option<Disk>,
    /// The keeper first, then its monitors. Nobody has waited for these, so their numbers are nobody else's.
    programs: Vec<i32>,
    /// Monitors that were killed while the server lives on.
    killed: Vec<i32>,
}

struct Cut {
    number: u64,
    /// The servers that were up.
    of: usize,
    servers: Vec<usize>,
    alone: bool,
}

/// Everything of some servers ends at one instant: first their disks stop, then every program is killed, and only then those
/// who wait for a disk are let go, so that no program ever hears of an error before it is dead.
fn cut(servers: &[Arc<Mutex<Held>>], mut strike: Strike, one: usize, number: u64) -> Cut {
    let mut all: Vec<_> = servers.iter().map(|server| lock(server)).collect();
    let mut up: Vec<usize> = (0..3).filter(|at| all[*at].up).collect();
    let of = up.len();
    if strike.alone && up.contains(&one) {
        let held = &mut *all[one];
        for monitor in held.programs.drain(1..) {
            // SAFETY: a plain system call, on a program of this test that nobody has waited for.
            unsafe { libc::kill(monitor, libc::SIGKILL) };
            held.killed.push(monitor);
        }
        return Cut {
            number,
            of,
            servers: vec![one],
            alone: true,
        };
    }
    let mut which = Vec::new();
    if strike.the_one
        && let Some(at) = up.iter().position(|at| *at == one)
    {
        which.push(up.remove(at));
    }
    while which.len() < strike.servers && !up.is_empty() {
        which.push(up.remove(strike.dice.below(up.len() as u64) as usize));
    }
    for at in &which {
        let disk = all[*at].disk.as_mut().expect("it is up");
        disk.last_words(number).expect("the disk still works");
    }
    for at in &which {
        all[*at].disk.as_mut().expect("it is up").stops();
    }
    // Of a server that loses its power nothing says that all stops in the same microsecond. Its programs may outlive the disk
    // a little, and only then is a save often on its way to it: what of it got there is for the dice.
    if strike.dice.percent(60) {
        let began = Instant::now();
        while began.elapsed() < Duration::from_millis(15)
            && !which
                .iter()
                .all(|at| all[*at].disk.as_ref().is_some_and(Disk::is_in_the_middle))
        {
            std::thread::sleep(Duration::from_micros(50));
        }
    }
    for at in &which {
        for program in &all[*at].programs {
            // SAFETY: a plain system call, on a program of this test that nobody has waited for.
            unsafe { libc::kill(*program, libc::SIGKILL) };
        }
    }
    for at in &which {
        all[*at].disk.as_mut().expect("it is up").lets_go();
        all[*at].up = false;
    }
    Cut {
        number,
        of,
        servers: which,
        alone: false,
    }
}

/// Where a server is on its way back.
enum Stage {
    /// Its programs go, its power is off for a while, and its disk comes back.
    Off(JoinHandle<(Disk, std::io::Result<Proven>)>),
    KeeperStarts(Instant),
    Up,
}

enum Does {
    StandsBy,
    /// It was told to go on.
    Goes(tokio::task::JoinHandle<Outcome>),
    Runs,
    /// Another one was promised a later term, and it has to end by itself. Or it did not go on, and may do so.
    IsOver {
        since: Instant,
        has_to: bool,
    },
}

/// A monitor of one server.
struct Mine {
    monitor: Monitor,
    does: Does,
    /// 0 while it stands by.
    term: u64,
    now: Arc<Mutex<Option<Box<Busy>>>>,
}

/// What was heard of the machine in one term.
struct Term {
    term: u64,
    heard: Arc<Heard>,
    /// The last number that was heard before it, and the first that was heard in it: 0 until then.
    before: u64,
    first: Arc<AtomicU64>,
    /// Another one went on at the same time, with a later term: of this one nothing may ever be heard.
    silent: bool,
    now: Arc<Mutex<Option<Box<Busy>>>>,
}

struct Claiming {
    on: usize,
    asked: JoinHandle<anyhow::Result<Claimed>>,
}

/// What was tried.
#[derive(Default)]
struct Tally {
    rounds: u64,
    /// Cuts of one, two and three servers at one instant.
    cuts: [u64; 3],
    all_there_are: u64,
    /// Only the monitor of one server.
    alone: u64,
    asked_again: u64,
    /// Those that came while the machine was going on after another.
    during: BTreeMap<String, u64>,
    forgot: u64,
    torn: u64,
    kept: u64,
    takeovers: u64,
    stood_by: u64,
    taken_away: u64,
    handed_over: u64,
    two_went: u64,
    /// Told to go on, and it did not: somebody else had claimed the machine since, or there were no two keepers.
    again: u64,
    refused_claims: u64,
    compared: u64,
    took: Vec<Duration>,
}

struct Lab {
    trial: Try,
    seed: u64,
    began: Instant,
    held: Vec<Arc<Mutex<Held>>>,
    stages: Vec<Stage>,
    keepers: Vec<Option<Program>>,
    monitors: Vec<Option<Mine>>,
    /// Not before this another monitor is started there.
    pauses: [Instant; 3],
    terms: VecDeque<Term>,
    /// Which save every claim was answered with, and the newest confirmed one of each term.
    claims: BTreeMap<u64, At>,
    confirmed: BTreeMap<u64, u64>,
    /// How many pages the monitor of each term looked at (`Kept.looks_at`).
    looked: BTreeMap<u64, u64>,
    claiming: Vec<Claiming>,
    /// The term that is being handed over, and the server that claims the machine after that.
    handing: Option<(u64, usize, tokio::task::JoinHandle<Outcome>)>,
    handed: u64,
    /// Answered, and not told to a monitor yet.
    claimed: Vec<(usize, Claimed)>,
    connection: Connection,
    round: Round,
    striking: Option<(Event, JoinHandle<Cut>)>,
    cuts: u64,
    /// Since when the machine is waited for, and how far everything was then.
    since: Instant,
    from: (u64, BTreeMap<String, u64>, u64),
    said: VecDeque<String>,
    tally: Tally,
}

impl Lab {
    fn says(&mut self, what: impl std::fmt::Display) {
        if self.said.len() > 2000 {
            self.said.pop_front();
        }
        let at = self.began.elapsed().as_secs_f64();
        let line = format!("{at:10.4} {what}");
        if std::env::var_os("VIRTAX_TRY_SAYS").is_some() {
            println!("{line}");
        }
        self.said.push_back(line);
    }

    async fn new(seed: u64) -> Self {
        let mut trial = Try::new(96 << 20);
        // Nobody waits for a retransmission longer than for the machine.
        std::fs::write("/proc/sys/net/ipv4/tcp_rto_max_ms", "1000").unwrap();
        assert!(ip(&format!(
            "neigh replace 10.98.0.2 lladdr 02:00:0a:62:00:02 dev {BRIDGE} nud permanent"
        )));
        trial.keepers.clear();
        // Small halves are full often, and most of a small past goes soon.
        let sizes = "--half-mb 16 --room-mb 16 --past-mb 32";
        trial.told = sizes.split(' ').map(str::to_owned).collect();
        let mut held = Vec::new();
        for on in 0..3 {
            let data = trial.dir.path().join(format!("server-{on}/data"));
            std::fs::remove_dir_all(&data).unwrap();
            let disk = Disk::new(data, &mut Dice::new(seed, 1 << 40 | on)).unwrap();
            held.push(Arc::new(Mutex::new(Held {
                up: true,
                disk: Some(disk),
                programs: Vec::new(),
                killed: Vec::new(),
            })));
        }
        let mut keepers = Vec::new();
        for (on, held) in held.iter().enumerate() {
            let keeper = trial.start_keeper(on);
            lock(held).programs.push(keeper.0.id() as i32);
            keepers.push(Some(keeper));
        }
        (0..3).for_each(|on| trial.keeper_is_up(on));
        let mut monitor = trial.up(None).await;
        trial.goes_on("its boot").await;
        let connection = Connection::open();
        connection.goes_on("its boot").await;
        let on = TAPS.iter().position(|tap| *tap == monitor.tap).unwrap();
        lock(&held[on]).programs.push(monitor.program.0.id() as i32);
        trial.protect(&mut monitor, on).await;
        let now = watch(&monitor);
        let first = Term {
            term: 1,
            heard: trial.heard.clone(),
            before: 0,
            first: Arc::new(AtomicU64::new(1)),
            silent: false,
            now: now.clone(),
        };
        let mut monitors = vec![None, None, None];
        monitors[on] = Some(Mine {
            monitor,
            does: Does::Runs,
            term: 1,
            now,
        });
        Self {
            trial,
            seed,
            began: Instant::now(),
            held,
            stages: vec![Stage::Up, Stage::Up, Stage::Up],
            keepers,
            monitors,
            pauses: [Instant::now(); 3],
            terms: VecDeque::from([first]),
            claims: BTreeMap::from([(1, At::default())]),
            confirmed: BTreeMap::new(),
            looked: BTreeMap::new(),
            claiming: Vec::new(),
            handing: None,
            handed: 0,
            claimed: Vec::new(),
            connection,
            round: Round::new(seed, 0),
            striking: None,
            cuts: 0,
            since: Instant::now(),
            from: Default::default(),
            said: VecDeque::new(),
            tally: Tally::default(),
        }
    }

    fn is_up(&self, on: usize) -> bool {
        lock(&self.held[on]).up
    }

    /// Where the machine runs, or is about to.
    fn one(&self) -> Option<usize> {
        let goes = |mine: &Mine| matches!(mine.does, Does::Goes(_) | Does::Runs);
        let going = (0..3).filter(|on| self.monitors[*on].as_ref().is_some_and(goes));
        going.max_by_key(|on| self.monitors[*on].as_ref().map(|mine| mine.term))
    }

    fn runs(&self) -> Option<usize> {
        self.one().filter(|on| {
            let mine = self.monitors[*on].as_ref();
            mine.is_some_and(|mine| matches!(mine.does, Does::Runs))
        })
    }

    /// From here on the machine is waited for.
    fn is_waited_for(&mut self) {
        let heard = &self.trial.heard;
        self.since = Instant::now();
        self.from = (
            heard.beat.load(Ordering::SeqCst),
            heard.workers.lock().unwrap().clone(),
            self.connection.asked.load(Ordering::SeqCst),
        );
    }

    /// Whether it was heard since, all of its workers have worked, and its caller was answered.
    fn is_heard(&self) -> bool {
        let (beat, workers, asked) = &self.from;
        let heard = &self.trial.heard;
        let now = heard.workers.lock().unwrap().clone();
        heard.beat.load(Ordering::SeqCst) > *beat
            && (now.iter()).all(|(name, done)| name == "socket" || Some(done) != workers.get(name))
            && self.connection.asked.load(Ordering::SeqCst) >= asked + 3
    }

    /// Something happened that the next cut may have waited for.
    fn reaches(&mut self, event: Event) {
        let next = self.round.strikes.front();
        if self.striking.is_some() || next.is_none_or(|next| next.at != event) {
            return;
        }
        self.strikes();
    }

    fn strikes(&mut self) {
        let Some(strike) = self.round.strikes.pop_front() else {
            return;
        };
        let (servers, one) = (self.held.clone(), self.one().unwrap_or(0));
        self.cuts += 1;
        let number = self.cuts;
        let at = strike.at;
        let striking = std::thread::spawn(move || {
            std::thread::sleep(strike.after);
            cut(&servers, strike, one, number)
        });
        self.striking = Some((at, striking));
    }

    /// One look at everything.
    async fn tick(&mut self) -> Outcome {
        if self
            .striking
            .as_ref()
            .is_some_and(|(_, it)| it.is_finished())
        {
            let (at, striking) = self.striking.take().expect("it was just there");
            let cut = striking.join().map_err(|_| "a cut went wrong")?;
            self.says(format_args!(
                "cut {}: servers {:?} of {} that were up, {at:?}",
                cut.number, cut.servers, cut.of
            ));
            if cut.alone {
                self.says("that was its monitor alone");
                self.tally.alone += 1;
            } else if !cut.servers.is_empty() {
                self.tally.cuts[cut.servers.len() - 1] += 1;
                self.tally.all_there_are += u64::from(cut.servers.len() == cut.of);
                *self.tally.during.entry(format!("{at:?}")).or_default() += 1;
            }
            self.is_waited_for();
            self.reaches(Event::Any);
        }
        for on in 0..3 {
            self.brings_back(on)?;
        }
        self.judges()?;
        for on in 0..3 {
            self.sees_to(on).await?;
        }
        self.has_it_go_on().await
    }

    /// A server that was cut is brought back, step by step.
    fn brings_back(&mut self, on: usize) -> Outcome {
        match &mut self.stages[on] {
            Stage::Off(back) if back.is_finished() => {
                let Stage::Off(back) = std::mem::replace(&mut self.stages[on], Stage::Up) else {
                    unreachable!();
                };
                let (mut disk, proven) = back.join().map_err(|_| "a disk went wrong")?;
                self.tally.torn += std::mem::take(&mut disk.torn);
                match proven.map_err(|error| format!("server {on}: {error}"))? {
                    Proven::Forgot => self.tally.forgot += 1,
                    Proven::Kept => self.tally.kept += 1,
                }
                // Started while no cut can come between, which would miss it.
                let mut held = lock(&self.held[on]);
                let keeper = self.trial.start_keeper(on);
                *held = Held {
                    up: true,
                    disk: Some(disk),
                    programs: vec![keeper.0.id() as i32],
                    killed: Vec::new(),
                };
                drop(held);
                self.keepers[on] = Some(keeper);
                self.stages[on] = Stage::KeeperStarts(Instant::now());
                self.says(format_args!("server {on} is back"));
                self.reaches(Event::KeeperStarts);
            }
            Stage::Off(_) => {}
            _ if !lock(&self.held[on]).up => self.falls(on),
            &mut Stage::KeeperStarts(since) => {
                if self.trial.keeper(on).state().is_ok() {
                    self.stages[on] = Stage::Up;
                    self.says(format_args!(
                        "keeper {on} answers after {:?}",
                        since.elapsed()
                    ));
                    self.reaches(Event::KeeperIsBack);
                } else if since.elapsed() > WITHIN && self.is_up(on) {
                    return Err(format!("keeper {on} does not start"));
                }
            }
            Stage::Up => {
                let keeper = self.keepers[on].as_mut().expect("it is up");
                if let Some(ended) = keeper.0.try_wait().map_err(|error| error.to_string())?
                    && self.is_up(on)
                {
                    return Err(format!("keeper {on} ended by itself: {ended}"));
                }
            }
        }
        Ok(())
    }

    /// Its power is off. All of it is dead already, or dies now that nobody waits for its disk any more.
    fn falls(&mut self, on: usize) {
        let mut held = lock(&self.held[on]);
        held.programs.clear();
        let mut disk = held.disk.take().expect("it was up");
        drop(held);
        let keeper = self.keepers[on].take();
        let monitor = self.monitors[on].take().map(|mine| mine.monitor.program);
        self.claimed.retain(|(of, _)| *of != on);
        let (off, lasts) = (self.round.off[on], self.round.lasts[on]);
        let mut dice = Dice(self.round.dice.next());
        self.stages[on] = Stage::Off(std::thread::spawn(move || {
            drop((keeper, monitor));
            std::thread::sleep(off);
            let proven = disk.comes_back(lasts, &mut dice);
            (disk, proven)
        }));
    }

    /// A program of a server that is up is there no more, or is to go.
    fn retires(&mut self, on: usize) {
        let Some(mine) = self.monitors[on].take() else {
            return;
        };
        let number = mine.monitor.program.0.id() as i32;
        let mut held = lock(&self.held[on]);
        held.programs.retain(|program| *program != number);
        held.killed.retain(|program| *program != number);
        drop(held);
        drop(mine);
        self.pauses[on] = Instant::now() + Duration::from_millis(5);
    }

    /// Looks after the monitor of a server: it stands by while the machine runs elsewhere, and nobody ends without a reason.
    async fn sees_to(&mut self, on: usize) -> Outcome {
        if let Some(mine) = &mut self.monitors[on] {
            let ended = mine.monitor.program.0.try_wait();
            let ended = ended.map_err(|error| error.to_string())?;
            let number = mine.monitor.program.0.id() as i32;
            let (term, stands_by) = (mine.term, matches!(mine.does, Does::StandsBy));
            if let Some(ended) = ended {
                if !self.is_up(on) {
                    return Ok(());
                }
                let code = ended.code();
                self.says(format_args!(
                    "the monitor of term {term} on {on} ended: {ended}"
                ));
                // A claim that came to nothing may still have been promised a later term by some.
                // One that was handed over and nobody claims ends too.
                let unclaimed = "nobody claimed the machine that was handed over";
                let is_right = code == Some(REFUSED)
                    || term == self.handed && self.trial.logs().contains(unclaimed);
                let killed = lock(&self.held[on]).killed.contains(&number);
                if !stands_by && !is_right && !killed {
                    let log = self.trial.logs();
                    let last = log.lines().rfind(|line| line.contains("ERROR"));
                    return Err(format!(
                        "the monitor of term {term} on server {on} ended by itself: {ended}, {last:?}"
                    ));
                }
                self.retires(on);
                return Ok(());
            }
            match &mut mine.does {
                Does::Goes(goes) if goes.is_finished() => {
                    let went = goes.await.map_err(|error| error.to_string())?;
                    if !lock(&self.held[on]).up {
                        return Ok(());
                    }
                    match went {
                        Ok(()) => {
                            mine.does = Does::Runs;
                            wakes(TAPS[on]);
                            self.says(format_args!("term {term} runs on {on}"));
                            self.reaches(Event::Went);
                        }
                        Err(why) => {
                            self.tally.again += 1;
                            // It may be about to end by itself, and says with what then.
                            mine.does = Does::IsOver {
                                since: Instant::now(),
                                has_to: false,
                            };
                            self.says(format_args!("term {term} did not go on on {on}: {why}"));
                        }
                    }
                }
                Does::IsOver { since, has_to } if since.elapsed() > ENDS_WITHIN => {
                    if *has_to {
                        return Err(format!(
                            "the monitor of term {term} on {on} is over, and lives"
                        ));
                    }
                    self.retires(on);
                }
                _ => {}
            }
            return Ok(());
        }
        let is_to = matches!(self.stages[on], Stage::Up)
            && Instant::now() > self.pauses[on]
            && self.one().is_none_or(|one| one != on)
            && self.claiming.iter().all(|claiming| claiming.on != on)
            && self.claimed.iter().all(|(of, _)| *of != on)
            && (self.runs().is_some() || self.round.early);
        if !is_to {
            return Ok(());
        }
        let Some(mut monitor) = self.spare(on).await else {
            return Ok(());
        };
        let asked = StandbyRequest {
            machine: Some(self.trial.machine()),
            fittings: Some(self.trial.fittings(monitor.tap, None)),
            keeper: self.trial.socket(on).display().to_string(),
        };
        let stands_by = monitor.client.standby(asked).await;
        let now = watch(&monitor);
        self.monitors[on] = Some(Mine {
            monitor,
            does: Does::StandsBy,
            term: 0,
            now,
        });
        if let Err(error) = stands_by
            && !self.is_killed(on)
        {
            return Err(format!("nobody can stand by on {on}: {error}"));
        }
        Ok(())
    }

    /// Whether the monitor of a server was killed, with all of the server or alone.
    fn is_killed(&self, on: usize) -> bool {
        let number = self.monitors[on].as_ref();
        let number = number.map(|mine| mine.monitor.program.0.id() as i32);
        let held = lock(&self.held[on]);
        !held.up || number.is_some_and(|number| held.killed.contains(&number))
    }

    /// A monitor with nothing in it, which dies with its server from here on. `None`: that was cut meanwhile.
    async fn spare(&mut self, on: usize) -> Option<Monitor> {
        let mut monitor = self.trial.spare().await;
        monitor.tap = TAPS[on];
        let mut held = lock(&self.held[on]);
        held.up.then(|| {
            held.programs.push(monitor.program.0.id() as i32);
            monitor
        })
    }

    /// Has the machine claimed where it runs nowhere, and whoever got it go on.
    async fn has_it_go_on(&mut self) -> Outcome {
        if self
            .handing
            .as_ref()
            .is_some_and(|(.., handing)| handing.is_finished())
            && let Some((term, on, handing)) = self.handing.take()
        {
            let handed = handing.await.map_err(|error| error.to_string())?;
            self.says(format_args!("term {term} is handed over: {handed:?}"));
            // It is claimed all the same if that failed: nothing rests on it.
            if self.is_up(on) && self.runs().is_some() {
                self.claims(on);
            }
        }
        let answered = self
            .claiming
            .extract_if(.., |claiming| claiming.asked.is_finished());
        for Claiming { on, asked } in answered.collect::<Vec<_>>() {
            match asked.join().map_err(|_| "a claim panicked")? {
                Ok(claimed) => {
                    self.says(format_args!(
                        "server {on} was promised term {}, from {:?}",
                        claimed.term, claimed.at
                    ));
                    // Whatever became of the server: it was given.
                    if let Some(before) = self.claims.insert(claimed.term, claimed.at) {
                        return Err(format!(
                            "term {} was given twice: from {before:?}, and from {:?}",
                            claimed.term, claimed.at
                        ));
                    }
                    if self.is_up(on) && std::mem::take(&mut self.round.asks_again) {
                        self.tally.asked_again += 1;
                        self.claims(on);
                    } else if self.is_up(on) {
                        self.claimed.push((on, claimed));
                        self.reaches(Event::Claimed);
                    }
                }
                Err(error) => {
                    self.says(format_args!("server {on} claimed in vain: {error:#}"));
                    self.tally.refused_claims += 1;
                    self.pauses[on] = Instant::now() + Duration::from_millis(5);
                }
            }
        }
        if !self.claimed.is_empty() {
            if self.round.two_go && !self.claiming.is_empty() {
                return Ok(());
            }
            return self.goes().await;
        }
        let nobody = self.one().is_none() && self.claiming.is_empty();
        if nobody && self.since.elapsed() >= self.round.claims_after {
            let is_there = |on: &usize| matches!(self.stages[*on], Stage::Up);
            let there: Vec<usize> = self.round.order.into_iter().filter(is_there).collect();
            if there.len() >= 2 && self.pauses[there[0]] < Instant::now() {
                let many = if self.round.two_claim { 2 } else { 1 };
                there[..many].iter().for_each(|on| self.claims(*on));
                self.reaches(Event::Claims);
            }
        }
        Ok(())
    }

    fn hands_over_to(&mut self, on: usize) {
        let Some(mine) = self.one().and_then(|one| self.monitors[one].as_ref()) else {
            return;
        };
        let (term, mut client) = (mine.term, mine.monitor.client.clone());
        points_at(TAPS[on]);
        let handing = tokio::spawn(async move {
            let handed = client.hand_over(HandOverRequest {}).await;
            handed.map(drop).map_err(|status| status.to_string())
        });
        self.handing = Some((term, on, handing));
        self.handed = term;
        self.tally.handed_over += 1;
        self.says(format_args!("term {term} is to be handed over to {on}"));
    }

    fn claims(&mut self, on: usize) {
        let keeper = self.trial.keeper(on);
        let asked = std::thread::spawn(move || keeper.claim(NAME, None, WITHIN));
        self.claiming.push(Claiming { on, asked });
        self.says(format_args!("server {on} claims the machine"));
    }

    /// Those who were answered go on, each with what it was given. Who had the machine before is over.
    async fn goes(&mut self) -> Outcome {
        for mine in self.monitors.iter_mut().flatten() {
            if matches!(mine.does, Does::Goes(_) | Does::Runs) {
                mine.does = Does::IsOver {
                    since: Instant::now(),
                    has_to: true,
                };
            }
        }
        let claimed = std::mem::take(&mut self.claimed);
        self.tally.two_went += u64::from(claimed.len() > 1);
        self.tally.takeovers += 1;
        let last = self.trial.heard.clone();
        let newest = claimed.iter().map(|(_, claimed)| claimed.term).max();
        for (on, claimed) in claimed {
            let stands_by = (self.monitors[on].as_ref())
                .is_some_and(|mine| matches!(mine.does, Does::StandsBy));
            let (mut monitor, now) = if self.round.stands_by && stands_by {
                let mine = self.monitors[on].take().expect("it stands by");
                (mine.monitor, mine.now)
            } else {
                self.retires(on);
                let Some(monitor) = self.spare(on).await else {
                    continue;
                };
                let now = watch(&monitor);
                (monitor, now)
            };
            let heard = Heard {
                beat: last.beat.load(Ordering::SeqCst).into(),
                workers: Mutex::new(last.workers.lock().unwrap().clone()),
                ..Heard::default()
            };
            let heard = Arc::new(heard);
            if newest == Some(claimed.term) {
                self.trial.heard = heard.clone();
                points_at(monitor.tap);
            }
            let term = claimed.term;
            let first = Arc::new(AtomicU64::new(0));
            self.terms.push_back(Term {
                term,
                heard: heard.clone(),
                before: heard.beat.load(Ordering::SeqCst),
                first: first.clone(),
                silent: newest != Some(term),
                now: now.clone(),
            });
            let scratch = self.trial.dir.path().join(format!("scratch-of-{term}"));
            let kept = Kept {
                scratch: scratch.display().to_string(),
                looks_at: LOOKS_AT,
                ..self.trial.kept(&claimed, on)
            };
            let is_there = self.round.stands_by && stands_by;
            self.tally.stood_by += u64::from(is_there);
            let (machine, fittings) = (
                self.trial.machine(),
                self.trial.fittings(monitor.tap, Some(kept.clone())),
            );
            let mut client = monitor.client.clone();
            let listens = listen(&mut monitor, heard, first).await;
            let goes = tokio::spawn(async move {
                listens?;
                let said = |status: tonic::Status| status.to_string();
                if is_there {
                    let go_on = GoOnRequest { kept: Some(kept) };
                    client.go_on(go_on).await.map_err(said)?;
                } else {
                    let take = TakeRequest {
                        machine: Some(machine),
                        fittings: Some(fittings),
                    };
                    client.take(take).await.map_err(said)?;
                    let start = StartRequest::default();
                    client.start(start).await.map_err(said)?;
                }
                Ok(())
            });
            self.says(format_args!(
                "term {term} is to go on on {on}, {}",
                if is_there {
                    "where it stood by"
                } else {
                    "anew"
                }
            ));
            self.monitors[on] = Some(Mine {
                monitor,
                does: Does::Goes(goes),
                term,
                now,
            });
        }
        // Of two that go on at once only the later one may.
        let one = self
            .one()
            .and_then(|on| self.monitors[on].as_ref().map(|mine| mine.term));
        for mine in &mut self.monitors {
            if let Some(it) = mine
                && matches!(it.does, Does::Goes(_))
                && newest.max(one) != Some(it.term)
            {
                it.does = Does::IsOver {
                    since: Instant::now(),
                    has_to: true,
                };
            }
        }
        self.reaches(Event::Goes);
        while self.terms.len() > 16 {
            let old = self.terms.pop_front().expect("there are more");
            let scratch = format!("scratch-of-{}", old.term);
            let _ = std::fs::remove_dir_all(self.trial.dir.path().join(scratch));
        }
        Ok(())
    }

    /// Whether anything is wrong with what is known so far.
    fn judges(&mut self) -> Outcome {
        for term in &self.terms {
            let number = term.term;
            let wrong = term.heard.wrong.lock().unwrap().clone();
            if let Some(wrong) = wrong {
                return Err(format!("the guest in term {number}: {wrong}"));
            }
            let busy = lock(&term.now);
            let kept = busy.as_ref().and_then(|busy| busy.kept.as_ref());
            if let Some(kept) = kept.filter(|kept| kept.looked > 0) {
                self.looked.insert(number, kept.looked);
            }
            if let Some(kept) = kept
                && kept.term == number
                // Until then it is the one it went on from.
                && (self.claims.get(&number)).is_some_and(|from| kept.confirmed > from.save)
            {
                let newest = self.confirmed.entry(number).or_default();
                *newest = kept.confirmed.max(*newest);
            }
        }
        // Nobody is heard any more once a later term is, whatever of it is read when.
        for one in &self.terms {
            let last = one.heard.beat.load(Ordering::SeqCst);
            if one.silent && last != one.before {
                return Err(format!(
                    "term {} said {last}, and a later one was given before it went on",
                    one.term
                ));
            }
            for later in self.terms.iter().filter(|later| later.term > one.term) {
                let first = later.first.load(Ordering::SeqCst);
                if first != 0 && last >= first && !one.silent {
                    return Err(format!(
                        "term {} said {last}, and term {} {first}: it forgot what was said",
                        one.term, later.term
                    ));
                }
            }
        }
        // What was confirmed in a term every later one knows, in whatever order this is heard of.
        for (&term, &save) in self.confirmed.iter().rev().take(8) {
            for (&later, &from) in self.claims.range(term + 1..) {
                if from < (At { term, save }) {
                    return Err(format!(
                        "term {later} goes on from {from:?}, though save {save} of term {term} was confirmed"
                    ));
                }
            }
        }
        if self.connection.speaking.is_finished() {
            return Err("the connection broke, or was answered wrong".into());
        }
        if self.since.elapsed() > HEARD_WITHIN && !self.is_heard() {
            return Err(format!("the machine is not heard for {HEARD_WITHIN:?}"));
        }
        Ok(())
    }

    /// Every keeper has all of the machine and gets each save, and everybody else stands by, ready.
    fn is_settled(&self) -> bool {
        let Some(one) = self.runs() else {
            return false;
        };
        (0..3).all(|on| {
            let Some(mine) = &self.monitors[on] else {
                return false;
            };
            lock(&mine.now)
                .as_ref()
                .is_some_and(|busy| match on == one {
                    true => busy
                        .kept
                        .as_ref()
                        .is_some_and(|kept| kept.follow.len() == 3),
                    false => busy.standby.as_ref().is_some_and(|now| now.ready),
                })
        })
    }

    /// Where everybody is, for who looks for a fault.
    fn stands(&self) -> String {
        let mut all = format!("claiming {}, ", self.claiming.len());
        for on in 0..3 {
            let up = if self.is_up(on) { "up" } else { "off" };
            all += &format!("\n    server {on} {up}: ");
            match &self.monitors[on] {
                None => all += "no monitor",
                Some(mine) => {
                    let does = match mine.does {
                        Does::StandsBy => "stands by",
                        Does::Goes(_) => "goes on",
                        Does::Runs => "runs",
                        Does::IsOver { .. } => "is over",
                    };
                    let busy = lock(&mine.now);
                    let now = busy.as_ref().map(|busy| (&busy.kept, &busy.standby));
                    all += &format!("term {} {does}, {now:?}", mine.term);
                }
            }
        }
        all
    }

    async fn until(&mut self, what: &str, is: impl Fn(&Self) -> bool) -> Outcome {
        let began = Instant::now();
        while !is(self) {
            if began.elapsed() > 2 * HEARD_WITHIN {
                return Err(format!("{what}: not within {:?}", began.elapsed()));
            }
            self.tick().await?;
            tokio::time::sleep(TICK).await;
        }
        Ok(())
    }

    async fn round(&mut self, number: u64) -> Outcome {
        self.round = Round::new(self.seed, number);
        self.says(format!("round {number}: {:?}", self.round));
        if self.round.settled {
            self.is_waited_for();
            self.until("all are ready", Self::is_settled).await?;
        }
        let until = Instant::now() + self.round.wait;
        self.is_waited_for();
        self.until("a while", |_| Instant::now() >= until).await?;

        let began = Instant::now();
        self.is_waited_for();
        if self.round.taken_away {
            let one = self.one();
            let other = |on: &usize| Some(*on) != one && matches!(self.stages[*on], Stage::Up);
            if let Some(on) = self.round.order.into_iter().find(other)
                && self.runs().is_some()
            {
                if self.round.handed_over {
                    self.hands_over_to(on);
                } else {
                    self.tally.taken_away += 1;
                    self.claims(on);
                }
                self.reaches(Event::Claims);
            }
        }
        self.reaches(Event::Any);
        self.until("it goes on", |lab| {
            lab.striking.is_none()
                && lab
                    .round
                    .strikes
                    .front()
                    .is_none_or(|next| next.at != Event::Any)
                && lab.claiming.is_empty()
                && lab.handing.is_none()
                && lab.claimed.is_empty()
                && lab.runs().is_some_and(|on| lab.is_up(on))
                && lab
                    .monitors
                    .iter()
                    .flatten()
                    .all(|mine| !matches!(mine.does, Does::IsOver { .. }))
                && lab.is_heard()
        })
        .await?;
        self.round.strikes.clear();
        self.tally.rounds += 1;
        self.tally.took.push(began.elapsed());
        self.says(format_args!("round {number} took {:?}", began.elapsed()));
        if let Some(kept) = self.runs().and_then(|on| self.monitors[on].as_ref()) {
            let kept = lock(&kept.now).as_ref().and_then(|busy| busy.kept.clone());
            self.says(format!("{kept:?}"));
        }
        Ok(())
    }

    /// One keeper loses everything and gets a full copy of the machine as it runs. Then all three have the same.
    async fn compares(&mut self) -> Outcome {
        self.round.strikes.clear();
        self.is_waited_for();
        self.until("all are ready", Self::is_settled).await?;
        let lost = self.round.order[0];
        let one = self.one().ok_or("it runs nowhere")?;
        // Its server is cut, and comes back with a new disk.
        let strike = Strike {
            at: Event::Any,
            after: Duration::ZERO,
            servers: 1,
            the_one: true,
            alone: false,
            dice: Dice(1),
        };
        self.cuts += 1;
        cut(&self.held, strike, lost, self.cuts);
        let data = self.trial.dir.path().join(format!("server-{lost}/data"));
        let old = lock(&self.held[lost]).disk.take();
        let (keeper, monitor) = (self.keepers[lost].take(), self.monitors[lost].take());
        lock(&self.held[lost]).programs.clear();
        self.says(format_args!(
            "server {lost} loses all it has; the machine runs on {one}"
        ));
        let mut dice = Dice(self.round.dice.next());
        self.stages[lost] = Stage::Off(std::thread::spawn(move || {
            drop((keeper, monitor.map(|mine| mine.monitor.program)));
            drop(old);
            (Disk::new(data, &mut dice).unwrap(), Ok(Proven::Kept))
        }));
        self.is_waited_for();
        self.until("a lost keeper has all again", |lab| {
            lab.is_settled() && lab.is_heard()
        })
        .await?;

        let one = self.one().ok_or("it runs nowhere")?;
        self.retires(one);
        // The last save may have reached one keeper alone: the first claim that asks it brings the others up to it.
        let mut has = Vec::new();
        for keeper in [0, 1, 2, 0, 1, 2] {
            let claimed = self.trial.keeper(keeper).claim(NAME, None, WITHIN);
            let claimed = claimed.map_err(|error| format!("keeper {keeper}: {error:#}"))?;
            if self.claims.insert(claimed.term, claimed.at).is_some() {
                return Err(format!("term {} was given twice", claimed.term));
            }
            let read = |name: &str| std::fs::read(claimed.dir.join(name)).unwrap_or_default();
            has.push((
                claimed.at,
                read("memory"),
                read("disk-0"),
                read("disk-0.map"),
            ));
        }
        let first = &has[3];
        for (keeper, it) in has[3..].iter().enumerate() {
            let pages = it.1.chunks(4096).zip(first.1.chunks(4096)).enumerate();
            let differ: Vec<usize> = pages
                .filter(|(_, (one, other))| one != other)
                .map(|(page, _)| page)
                .collect();
            if it.0 != first.0 || it.1.is_empty() || !differ.is_empty() || it.3 != first.3 {
                return Err(format!(
                    "keeper {keeper} has {:?}, the first one {:?}; server {lost} got a new copy; these pages differ: {differ:?}; the disks' maps are the same: {}",
                    it.0,
                    first.0,
                    it.3 == first.3
                ));
            }
            for (sector, (one, other)) in it.2.chunks(512).zip(first.2.chunks(512)).enumerate() {
                if it.3[sector / 8] >> (sector % 8) & 1 != 0 && one != other {
                    return Err(format!("keeper {keeper} has another sector {sector}"));
                }
            }
        }
        self.tally.compared += 1;
        self.says("all three keepers have the same");
        self.is_waited_for();
        self.until("it goes on", |lab| lab.runs().is_some() && lab.is_heard())
            .await
    }

    /// Everything there is to find out what went wrong.
    fn keeps(&self, to: &Path) -> std::io::Result<()> {
        std::fs::create_dir_all(to)?;
        let said: Vec<_> = self.said.iter().map(String::as_str).collect();
        std::fs::write(to.join("what-happened"), said.join("\n"))?;
        let from = self.trial.dir.path();
        std::fs::copy(from.join("vmm.log"), to.join("monitors.log"))?;
        for (on, held) in self.held.iter().enumerate() {
            std::fs::copy(
                from.join(format!("server-{on}/log")),
                to.join(format!("keeper-{on}.log")),
            )?;
            if let Some(disk) = &lock(held).disk {
                disk.save(&to.join(format!("disk-{on}")))?;
            }
        }
        Ok(())
    }

    /// The logs do not fill the computer's memory in a long run.
    fn trims(&self) {
        let from = self.trial.dir.path();
        let logs = (0..3).map(|on| from.join(format!("server-{on}/log")));
        for log in logs.chain([from.join("vmm.log")]) {
            if std::fs::metadata(&log).is_ok_and(|about| about.len() > 32 << 20) {
                // Everybody writes at its end, wherever that is.
                let _ = File::options()
                    .write(true)
                    .open(&log)
                    .and_then(|log| log.set_len(0));
            }
        }
    }
}

/// Asks a monitor all the time how it is doing, until it is gone.
fn watch(monitor: &Monitor) -> Arc<Mutex<Option<Box<Busy>>>> {
    let now = Arc::new(Mutex::new(None));
    let (mut client, said) = (monitor.client.clone(), now.clone());
    tokio::spawn(async move {
        while let Ok(answer) = client.holding(HoldingRequest::default()).await {
            if let Some(holding_answer::Holding::Busy(busy)) = answer.into_inner().holding {
                *lock(&said) = Some(busy);
            }
            tokio::time::sleep(Duration::from_millis(4)).await;
        }
    });
    now
}

/// As `Try::listen`, on a monitor that may be killed at any time.
async fn listen(monitor: &mut Monitor, heard: Arc<Heard>, first: Arc<AtomicU64>) -> Outcome {
    let (typing, typed) = mpsc::channel(4);
    let written = monitor.client.console(ReceiverStream::new(typed)).await;
    let mut written = written.map_err(|status| status.to_string())?.into_inner();
    monitor.typing = Some(typing);
    tokio::spawn(async move {
        let before = heard.beat.load(Ordering::SeqCst);
        while let Ok(Some(characters)) = written.message().await {
            for line in characters.bytes.split_inclusive(|byte| *byte == b'\n') {
                heard.takes_in(line);
                let now = heard.beat.load(Ordering::SeqCst);
                if now != before && first.load(Ordering::SeqCst) == 0 {
                    first.store(now, Ordering::SeqCst);
                }
            }
        }
    });
    Ok(())
}

/// Has the caller ask again as soon as the machine is there, as a worker does.
fn wakes(tap: &'static str) {
    std::thread::spawn(move || {
        // Of this thread's network. The machine's address and port, as the kernel writes them.
        let all = std::fs::read_to_string("/proc/thread-self/net/tcp").unwrap_or_default();
        let mut open = all
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>());
        let Some(one) = open.find(|words| words.get(2) == Some(&"0200620A:1B58")) else {
            return;
        };
        let port = u16::from_str_radix(&one[1][9..], 16).unwrap();
        let caller = callers::Caller {
            from: std::net::SocketAddrV4::new([10, 98, 0, 1].into(), port),
            port: 7000,
            sees: vec!["10.98.0.2:7000".parse().unwrap()],
        };
        // The machine may be cut meanwhile.
        let _ = callers::wake(tap, [10, 98, 0, 2].into(), vec![caller]);
    });
}

/// Mounts are this run's alone and go with it, however it ends, and so do all of its files.
fn a_place_of_its_own() {
    // SAFETY: plain system calls, with strings that end with a zero.
    unsafe {
        assert_eq!(libc::unshare(libc::CLONE_NEWNS), 0, "root only");
        let (none, how) = (std::ptr::null(), libc::MS_REC | libc::MS_PRIVATE);
        assert_eq!(libc::mount(none, c"/".as_ptr(), none, how, none.cast()), 0);
        let (what, at) = (c"tmpfs".as_ptr(), c"/dev/shm".as_ptr());
        assert_eq!(libc::mount(what, at, what, 0, none.cast()), 0);
    }
}

fn given(name: &str) -> Option<u64> {
    std::env::var(name)
        .ok()
        .map(|number| number.parse().unwrap())
}

#[test]
#[ignore = "as the others, and the module nbd: proof/lab.sh runs it"]
fn everything_of_a_server_is_killed_at_any_moment_on_disks_that_forget() {
    let most = given("VIRTAX_TRY_CUTS").unwrap_or(40);
    let seconds = given("VIRTAX_TRY_SECONDS").map_or(Duration::MAX, Duration::from_secs);
    let seed = given("VIRTAX_TRY_SEED").unwrap_or_else(|| {
        let now = std::time::UNIX_EPOCH.elapsed().unwrap();
        now.as_nanos() as u64 % 1_000_000_007
    });
    let first = given("VIRTAX_TRY_FIRST").unwrap_or(0);
    println!("virtax-try: seed {seed}");
    a_place_of_its_own();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut lab = Lab::new(seed).await;
        let mut number = first;
        let mut compared = 0;
        let came = loop {
            if lab.cuts >= most || lab.began.elapsed() >= seconds {
                break lab.compares().await;
            }
            if let Err(why) = lab.round(number).await {
                break Err(why);
            }
            number += 1;
            if lab.cuts >= compared + 200 {
                compared = lab.cuts;
                if let Err(why) = lab.compares().await {
                    break Err(why);
                }
                lab.trims();
            }
        };
        lab.reports(number, came);
    });
}

impl Lab {
    /// Says what was tried and what came of it, and fails if anything was wrong.
    fn reports(mut self, round: u64, came: Outcome) {
        let seconds = self.began.elapsed().as_secs_f64();
        let mut failed = came.err();
        if let Some(why) = &failed {
            self.says(format_args!("round {round}: {why}"));
            self.says(self.stands());
            let to = std::env::var_os("VIRTAX_TRY_KEEP").map(PathBuf::from);
            match to.map(|to| self.keeps(&to).map(|()| to)) {
                Some(Ok(to)) => println!("virtax-try: all there is to see is in {}", to.display()),
                Some(Err(error)) => println!("virtax-try: not all is kept: {error}"),
                None => {}
            }
            for line in self
                .said
                .iter()
                .rev()
                .take(40)
                .collect::<Vec<_>>()
                .iter()
                .rev()
            {
                println!("  {line}");
            }
        }
        let pages: u64 = self.looked.values().sum();
        let asked = self.connection.asked.load(Ordering::SeqCst);
        let longest = Duration::from_micros(self.connection.waited.load(Ordering::SeqCst));
        if self.connection.speaking.is_finished() || failed.is_none() {
            self.connection.over.store(true, Ordering::SeqCst);
            if let Err(why) = self.connection.speaking.join().unwrap() {
                failed = Some(format!(
                    "{}{why}",
                    failed.map_or(String::new(), |it| it + ": ")
                ));
            }
        }
        for held in &self.held {
            for program in lock(held).programs.drain(..) {
                // SAFETY: a plain system call, on a program of this test that nobody has waited for.
                unsafe { libc::kill(program, libc::SIGKILL) };
            }
        }
        self.keepers.clear();
        self.monitors.clear();
        let tally = &mut self.tally;
        tally.took.sort_unstable();
        let took = |share: usize| {
            let at = tally.took.len().saturating_sub(1) * share / 100;
            tally.took.get(at).copied().unwrap_or_default().as_millis()
        };
        let [one, two, three] = tally.cuts;
        println!(
            "virtax-try: {} cuts in {seconds:.0} s: {one} of one server, {two} of two, {three} of all three; {} times a monitor alone died, and {} times an answer to a claim was lost with who asked; when: {:?}",
            one + two + three,
            tally.alone,
            tally.asked_again,
            tally.during
        );
        println!(
            "virtax-try: {} takeovers, {} of them by a monitor that stood by; {} times it was claimed while it ran, {} times handed over, {} times two went on at once; {} times it had to be tried again, {} claims were in vain",
            tally.takeovers,
            tally.stood_by,
            tally.taken_away,
            tally.handed_over,
            tally.two_went,
            tally.again,
            tally.refused_claims
        );
        println!(
            "virtax-try: the canaries were right each time: {} disks forgot what was not flushed, {} kept a part of it or were flushed by others, and {} times a part of a save that was on its way was there; {} times all three keepers were compared; {pages} pages were looked at, whether a save misses one",
            tally.forgot, tally.kept, tally.torn, tally.compared
        );
        println!(
            "virtax-try: {asked} questions answered over one connection, the longest wait {longest:.1?}; a round takes {} ms (half of them), {} ms (nine of ten)",
            took(50),
            took(90)
        );
        println!(
            "virtax-lab: {{\"seed\":{},\"rounds\":{round},\"cuts\":[{one},{two},{three}],\"monitors\":{},\"asked_again\":{},\"seconds\":{seconds:.0},\"takeovers\":{},\"stood_by\":{},\"taken_away\":{},\"handed_over\":{},\"two_went\":{},\"compared\":{},\"forgot\":{},\"torn\":{},\"answers\":{asked},\"pages\":{pages},\"longest_ms\":{},\"failed\":{}}}",
            self.seed,
            tally.alone,
            tally.asked_again,
            tally.takeovers,
            tally.stood_by,
            tally.taken_away,
            tally.handed_over,
            tally.two_went,
            tally.compared,
            tally.forgot,
            tally.torn,
            longest.as_millis(),
            failed
                .as_ref()
                .map_or("null".into(), |why| format!("{why:?}"))
        );
        if let Some(why) = failed {
            panic!("seed {}, round {round}: {why}", self.seed);
        }
    }
}
