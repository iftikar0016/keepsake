//! The lab: four servers on one computer, each with a keeper, a monitor and a disk of its own that forgets what was not
//! flushed (`disk`). Three of them keep the machine at any time, and now and then the fourth takes the place of one of these.
//! Again and again everything of one, some or all of them is killed at one instant, at any moment of an ordinary run, while the
//! machine is going on and at each step to other keepers, and the same guest and the same connection have to go on.
//!
//! All that is random comes from one number (VIRTAX_TRY_SEED), round by round: with VIRTAX_TRY_FIRST a run begins at that
//! round. The choices are the same again then; the moments differ a little, since the computer is never as busy twice.

mod disk;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use disk::{Disk, Lasts, Proven};
use virtax_keeper::wire::{self, At};

use super::*;

/// So long at most until the machine is heard again after a cut.
const HEARD_WITHIN: Duration = Duration::from_secs(30);
/// A monitor that is refused ends within this time.
const ENDS_WITHIN: Duration = Duration::from_secs(5);
/// Slow disks are as fast as the others again after this: a keeper whose disk stays slow may never have all of the machine.
const SLOW_FOR: Duration = Duration::from_secs(4);
const REFUSED: i32 = 86;
const SERVERS: usize = TAPS.len();
/// The server that ran the machine is back, and nobody claimed it: its worker does so after this time at the latest.
const CLAIMS_ITSELF: Duration = Duration::from_secs(5);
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
    /// Another keeper is to get a copy of the machine.
    Copies,
    /// The machine's keepers wrote down that they change: both threes count.
    Both,
    /// They wrote down that the new three count alone.
    Alone,
}

impl Event {
    /// Whether it is one of the steps to other keepers.
    fn is_step(self) -> bool {
        matches!(self, Self::Copies | Self::Both | Self::Alone)
    }
}

/// Which server a cut is after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Whom {
    /// The one the machine runs on, or is to.
    TheOne,
    Leaving,
    Coming,
    Any,
}

/// One of the machine's keepers is to go, and the server that keeps nothing takes its place.
#[derive(Debug, Clone)]
struct Exchange {
    /// Its server is gone for good, with its disk. Otherwise it is alive, as if the machine was to be kept elsewhere.
    lost: bool,
    /// So long after it began it is to be given up again.
    gives_up: Option<Duration>,
    dice: Dice,
}

#[derive(Debug, Clone)]
struct Strike {
    at: Event,
    after: Duration,
    /// How many servers, of those that are up.
    servers: usize,
    /// The one the machine runs on, or is to, is among them.
    the_one: bool,
    /// Of a cut at a step to other keepers: which server is among them.
    whom: Whom,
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
    order: [usize; SERVERS],
    two_claim: bool,
    /// Nobody claims it but the keepers, for silence, and the server it ran on.
    silent: bool,
    /// That server does so as soon as it is there.
    itself: bool,
    exchange: Option<Exchange>,
    /// The disks of the keeper that comes and of the other one that stays take in only so many bytes a second from when it
    /// follows. So the word that others count overtakes saves that the other two have, and these two not yet.
    slow: Option<u64>,
    /// One of the servers that are cut stays away until the machine went on, if the others are enough for that.
    stays_away: bool,
    /// Those two go on at the same time too, each with what it was given.
    two_go: bool,
    /// The first answer to a claim is lost with who asked, and the same server claims the machine again.
    asks_again: bool,
    /// Servers that are back get a monitor that stands by even while the machine runs nowhere.
    early: bool,
    /// Whoever stands by goes on. Otherwise a new monitor does.
    stands_by: bool,
    off: [Duration; SERVERS],
    lasts: [Lasts; SERVERS],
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
        let mut exchange = dice.percent(35).then(|| Exchange {
            lost: dice.percent(40),
            gives_up: dice.percent(15).then(|| dice.up_to(ms(1600))),
            dice: Dice(dice.next()),
        });
        // At its steps most of all. Where none is under way the next cut comes at any moment.
        let steps = exchange.is_some() && !taken_away && dice.percent(75);
        let mut strikes = VecDeque::new();
        for cut in 0..cuts {
            let first = cut == 0 && !taken_away;
            let at = match dice.below(8) {
                it if first && steps => match it {
                    0 | 1 => Event::Copies,
                    2..5 => Event::Both,
                    _ => Event::Alone,
                },
                _ if first => Event::Any,
                // Whoever goes on after that goes on with the change, too.
                _ if steps && dice.percent(35) => match dice.below(2) {
                    0 => Event::Both,
                    _ => Event::Alone,
                },
                0 => Event::KeeperStarts,
                1 => Event::KeeperIsBack,
                2 => Event::Claims,
                3 | 4 => Event::Claimed,
                5 => Event::Goes,
                6 => Event::Went,
                _ => Event::Any,
            };
            let within = match (at, dice.below(3)) {
                (Event::Copies, 0) => ms(1800),
                // Over in some milliseconds.
                (Event::Both, 0 | 1) => ms(1),
                _ if first && !steps => ms(0),
                (Event::Any, _) => ms(700),
                (_, 0) => ms(2),
                (_, 1) => ms(15),
                _ => ms(80),
            };
            strikes.push_back(Strike {
                at,
                after: dice.up_to(within),
                servers: [1, 1, 1, 2, 2, 3, 3, 4][dice.below(8) as usize],
                // What the next one waits for comes only if the machine has to go on.
                the_one: dice.percent(if cut + 1 < cuts { 90 } else { 60 }),
                whom: match dice.below(4) {
                    0 => Whom::TheOne,
                    1 => Whom::Leaving,
                    2 => Whom::Coming,
                    _ => Whom::Any,
                },
                alone: dice.percent(20),
                dice: Dice(dice.next()),
            });
        }
        let slow = steps && dice.percent(30);
        let slow = slow.then(|| (1 << 20) * [1, 2, 3, 4, 6, 8, 12, 16][dice.below(8) as usize]);
        // Mostly the machine's server is cut then, as soon as the new three count alone: what it had confirmed is to be there.
        let aims = slow.is_some() && dice.percent(70);
        if let (Some(_), Some(exchange)) = (slow, &mut exchange) {
            (exchange.lost, exchange.gives_up) = (false, None);
        }
        if let (true, Some(first)) = (aims, strikes.front_mut()) {
            first.at = Event::Alone;
            first.after = dice.up_to(ms(20));
            (first.servers, first.whom, first.alone) = (1, Whom::TheOne, false);
        }
        let mut order = [0, 1, 2, 3];
        for at in 1..SERVERS {
            order.swap(at, dice.below(at as u64 + 1) as usize);
        }
        let mut each = || {
            let long = dice.percent(25);
            let off = dice.up_to(ms(if long { 600 } else { 30 }));
            let lasts = match dice.percent(35) {
                true => Lasts::Part,
                false => Lasts::Flushed,
            };
            (off, lasts)
        };
        let each = [each(), each(), each(), each()];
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
            order,
            silent: dice.percent(35),
            itself: dice.percent(50),
            exchange,
            slow,
            stays_away: aims || dice.percent(30),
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
    let mut up: Vec<usize> = (0..SERVERS).filter(|at| all[*at].up).collect();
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
    /// It is gone for good, with its disk. Another one comes once an other keeper has its place.
    Gone(JoinHandle<()>),
}

/// The keepers change, as the cluster has it.
struct Change {
    exchange: Exchange,
    leaving: usize,
    coming: usize,
    began: Instant,
    /// In which term the monitor was asked for it last, and not before when it is asked again.
    asked: u64,
    again: Instant,
    /// How far it was seen to be.
    step: Option<Event>,
    /// How much of each keeper's log was read.
    read: [u64; SERVERS],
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
    /// Cuts of one server, two and so on at one instant.
    cuts: [u64; SERVERS],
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
    /// Another keeper took the place of one that was gone, of one that was alive, or did not after all.
    exchanged_lost: u64,
    exchanged_alive: u64,
    given_up: u64,
    /// Cuts while keepers changed: at which step, and who was hit.
    steps: BTreeMap<String, u64>,
    /// Claims that were answered while both threes counted.
    of_both: u64,
    /// A server stayed away until the others went on.
    away: u64,
    /// Two of the new three had slow disks as keepers changed.
    slow: u64,
    /// Claims of keepers for silence.
    silent: u64,
    /// Saves that were looked at in the keepers' journals, and how many of them were packed.
    saves: u64,
    packed: u64,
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
    pauses: [Instant; SERVERS],
    /// The three that keep the machine, and the step to others that is under way.
    three: [usize; 3],
    change: Option<Change>,
    away: Option<usize>,
    /// Two disks are slow until then.
    slow_until: Option<Instant>,
    /// Whether the keeper of each server has all of the machine, or could have it again after a cut. Not with a new disk, nor
    /// before a full copy is whole.
    has_it: [bool; SERVERS],
    /// The last term that was given while both threes counted.
    both: Option<u64>,
    /// Those that are no keepers any more, or never became one, and are to forget what they have.
    leaves: Vec<(usize, Option<JoinHandle<anyhow::Result<()>>>)>,
    /// What the keepers say that they claimed for silence.
    says_gone: std::sync::mpsc::Sender<(usize, u64)>,
    hears_gone: std::sync::mpsc::Receiver<(usize, u64)>,
    /// Where the machine ran last, and since when nobody has it.
    last: usize,
    nobody: Option<Instant>,
    /// Up to which save the journals were looked at.
    counted: At,
    newest_counted: At,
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
        // How long the machine may be away is for the lab to say, not for this kernel.
        std::fs::write("/proc/sys/net/ipv4/tcp_retries2", "100").unwrap();
        assert!(ip(&format!(
            "neigh replace 10.98.0.2 lladdr 02:00:0a:62:00:02 dev {BRIDGE} nud permanent"
        )));
        trial.keepers.clear();
        // Small halves are full often, and most of a small past goes soon.
        let sizes = "--half-mb 16 --room-mb 16 --past-mb 32";
        // They claim it for silence too, a little sooner than on servers where a claim is to be made by hand.
        let times = "--closed-ms 300 --started-ms 1000";
        let told = sizes.split(' ').chain(times.split(' '));
        trial.told = told.map(str::to_owned).collect();
        trial.watched = true;
        trial.asked = "packs";
        // The fourth keeps nothing at first.
        let fourth = trial.named.len();
        let mut held = Vec::new();
        for on in 0..SERVERS {
            if on == fourth {
                let server = Try::server(trial.dir.path(), on);
                trial.named.push(server);
                std::fs::create_dir(trial.dir.path().join(format!("server-{on}/data"))).unwrap();
            }
            let data = trial.dir.path().join(format!("server-{on}/data"));
            std::fs::remove_dir_all(&data).unwrap();
            let disk = Disk::new(data, &mut Dice::new(seed, 1 << 40 | on as u64)).unwrap();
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
        (0..SERVERS).for_each(|on| trial.keeper_is_up(on));
        let mut monitor = trial.up(None).await;
        trial.goes_on("its boot").await;
        let connection = Connection::open();
        connection.goes_on("its boot").await;
        let on = TAPS.iter().position(|tap| *tap == monitor.tap).unwrap();
        lock(&held[on]).programs.push(monitor.program.0.id() as i32);
        let fourth = trial.named.pop().expect("there are four");
        trial.protect(&mut monitor, on).await;
        trial.named.push(fourth);
        let now = watch(&monitor);
        let first = Term {
            term: 1,
            heard: trial.heard.clone(),
            before: 0,
            first: Arc::new(AtomicU64::new(1)),
            silent: false,
            now: now.clone(),
        };
        let mut monitors = vec![None, None, None, None];
        monitors[on] = Some(Mine {
            monitor,
            does: Does::Runs,
            term: 1,
            now,
        });
        let (says_gone, hears_gone) = std::sync::mpsc::channel();
        let lab = Self {
            trial,
            seed,
            began: Instant::now(),
            held,
            stages: (0..SERVERS).map(|_| Stage::Up).collect(),
            keepers,
            monitors,
            pauses: [Instant::now(); SERVERS],
            three: [0, 1, 2],
            change: None,
            away: None,
            slow_until: None,
            has_it: [true, true, true, false],
            both: None,
            leaves: Vec::new(),
            says_gone,
            hears_gone,
            last: on,
            nobody: None,
            counted: At::default(),
            newest_counted: At::default(),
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
        };
        (0..SERVERS).for_each(|on| lab.watches(on));
        lab
    }

    /// Listens to a keeper as a worker does, until that keeper ends.
    fn watches(&self, on: usize) {
        let (keeper, says) = (self.trial.keeper(on), self.says_gone.clone());
        std::thread::spawn(move || {
            let Ok(mut watch) = keeper.watch() else {
                return;
            };
            while let Ok(gone) = watch.hear() {
                let _ = says.send((on, gone.term));
            }
        });
    }

    fn is_up(&self, on: usize) -> bool {
        lock(&self.held[on]).up
    }

    /// Where the machine runs, or is about to.
    fn one(&self) -> Option<usize> {
        let goes = |mine: &Mine| matches!(mine.does, Does::Goes(_) | Does::Runs);
        let going = (0..SERVERS).filter(|on| self.monitors[*on].as_ref().is_some_and(goes));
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
        // Who waits for a step to other keepers, and did not hear of it, is not too late at the next one.
        let is_it = |at: Event| {
            let step = |event| {
                [Event::Copies, Event::Both, Event::Alone]
                    .iter()
                    .position(|it| *it == event)
            };
            at == event || step(event).is_some_and(|now| step(at).is_some_and(|at| at < now))
        };
        if self.striking.is_some() || next.is_none_or(|next| !is_it(next.at)) {
            return;
        }
        self.strikes();
    }

    fn strikes(&mut self) {
        let Some(mut strike) = self.round.strikes.pop_front() else {
            return;
        };
        let (servers, mut one) = (self.held.clone(), self.one().unwrap_or(0));
        if strike.at.is_step()
            && let Some(change) = &self.change
        {
            let of = match strike.whom {
                Whom::TheOne => one,
                Whom::Leaving => change.leaving,
                Whom::Coming => change.coming,
                Whom::Any => strike.dice.below(SERVERS as u64) as usize,
            };
            // Only the machine's own server has a monitor worth killing alone.
            strike.alone &= of == one;
            (one, strike.the_one) = (of, true);
        }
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
            if let Some(change) = &self.change
                && let Some(step) = change.step
            {
                for (who, is) in [
                    ("the machine's server", self.one().unwrap_or(self.last)),
                    ("the one that leaves", change.leaving),
                    ("the one that comes", change.coming),
                ] {
                    if cut.servers.contains(&is) {
                        *self
                            .tally
                            .steps
                            .entry(format!("{step:?}: {who}"))
                            .or_default() += 1;
                    }
                }
            }
            self.is_waited_for();
            if self.round.stays_away && self.away.is_none() && !cut.alone && !cut.servers.is_empty()
            {
                let one = self.round.dice.below(cut.servers.len() as u64) as usize;
                let one = cut.servers[one];
                if self.can_do_without(one) {
                    self.says(format_args!(
                        "server {one} stays away until the machine went on"
                    ));
                    self.tally.away += 1;
                    self.away = Some(one);
                }
            }
            self.reaches(Event::Any);
        }
        if self.slow_until.is_some_and(|until| Instant::now() > until) {
            self.are_fast_again();
        }
        if self.away.is_some_and(|on| !self.can_do_without(on))
            || self.away.is_some() && self.runs().is_some() && self.is_heard()
        {
            self.away = None;
        }
        for on in 0..SERVERS {
            self.brings_back(on)?;
        }
        self.judges()?;
        for on in 0..SERVERS {
            self.sees_to(on).await?;
        }
        self.minds_keepers().await?;
        self.minds_who_left();
        self.has_it_go_on().await
    }

    /// A server that was cut is brought back, step by step.
    fn brings_back(&mut self, on: usize) -> Outcome {
        let is_away = self.away == Some(on);
        match &mut self.stages[on] {
            Stage::Off(back) if back.is_finished() && !is_away => {
                let Stage::Off(back) = std::mem::replace(&mut self.stages[on], Stage::Up) else {
                    unreachable!();
                };
                let (mut disk, proven) = back.join().map_err(|_| "a disk went wrong")?;
                self.tally.torn += std::mem::take(&mut disk.torn);
                match proven.map_err(|error| format!("the lab is wrong: server {on}: {error}"))? {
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
            Stage::Gone(_) => {
                if self.change.as_ref().is_some_and(|it| it.leaving == on) {
                    return Ok(());
                }
                let Stage::Gone(gone) = std::mem::replace(&mut self.stages[on], Stage::Up) else {
                    unreachable!();
                };
                let data = self.trial.dir.path().join(format!("server-{on}/data"));
                let mut dice = Dice(self.round.dice.next());
                self.stages[on] = Stage::Off(std::thread::spawn(move || {
                    let _ = gone.join();
                    (Disk::new(data, &mut dice).unwrap(), Ok(Proven::Kept))
                }));
            }
            _ if !lock(&self.held[on]).up => self.falls(on),
            &mut Stage::KeeperStarts(since) => {
                if let Ok(kept) = self.trial.keeper(on).state() {
                    self.stages[on] = Stage::Up;
                    // It says itself what a cut left of it.
                    self.has_it[on] = kept.iter().any(|it| it.whole);
                    self.says(format_args!(
                        "keeper {on} answers after {:?}",
                        since.elapsed()
                    ));
                    self.watches(on);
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
        let stands_by = |mine: &Mine| matches!(mine.does, Does::StandsBy);
        if self.monitors[on].as_ref().is_some_and(stands_by) && !self.may_stand_by(on) {
            self.retires(on);
        }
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
            && self.may_stand_by(on)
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
            if !self.three.contains(&on) {
                self.retires(on);
                self.pauses[on] = Instant::now() + Duration::from_millis(50);
                return Ok(());
            }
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
            } else if let Some(one) = self.one() {
                points_at(TAPS[one]);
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
                    self.are_keepers(&claimed)?;
                    // Whatever became of the server: it was given.
                    if let Some(before) = self.claims.insert(claimed.term, claimed.at) {
                        return Err(format!(
                            "term {} was given twice: from {before:?}, and from {:?}",
                            claimed.term, claimed.at
                        ));
                    }
                    if self.terms.back().is_some_and(|it| it.term > claimed.term) {
                        self.says(format_args!("term {} is over already", claimed.term));
                    } else if self.is_up(on) && std::mem::take(&mut self.round.asks_again) {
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
                    // Another one's turn: this one may be no keeper any more.
                    self.pauses[on] = Instant::now() + Duration::from_millis(40);
                    // Its network was made ready for the machine, which may still run where it was.
                    if let Some(one) = self.one() {
                        points_at(TAPS[one]);
                        wakes(TAPS[one]);
                    }
                }
            }
        }
        if !self.claimed.is_empty() {
            if self.round.two_go && !self.claiming.is_empty() {
                return Ok(());
            }
            return self.goes().await;
        }
        // A keeper claimed it for silence, and says so to its server's worker: that one goes on, if nobody else did meanwhile.
        while let Ok((on, term)) = self.hears_gone.try_recv() {
            let is_over = self.terms.back().is_some_and(|it| it.term >= term);
            let is_asked = self.claiming.iter().any(|claiming| claiming.on == on);
            self.says(format_args!("keeper {on} claimed term {term} for silence"));
            self.tally.silent += 1;
            if !is_over && !is_asked && matches!(self.stages[on], Stage::Up) {
                self.claims(on);
            }
        }
        if self.one().is_some() {
            self.nobody = None;
            return Ok(());
        }
        let nobody = self.nobody.get_or_insert_with(Instant::now).elapsed();
        if self.claiming.is_empty() && self.since.elapsed() >= self.round.claims_after {
            let is_there = |on: &usize| {
                matches!(self.stages[*on], Stage::Up) && self.pauses[*on] < Instant::now()
            };
            let mut there: Vec<usize> = self.round.order.into_iter().filter(is_there).collect();
            if self.round.silent {
                let is_time = self.round.itself || nobody > CLAIMS_ITSELF;
                there.retain(|on| is_time && *on == self.last);
            }
            if !there.is_empty() && self.enough_are_up() {
                let many = if self.round.two_claim { 2 } else { 1 };
                there.truncate(many);
                there.iter().for_each(|on| self.claims(*on));
                self.reaches(Event::Claims);
            }
        }
        Ok(())
    }

    /// Whether the machine can go on with those servers that are up, by one of the threes that may count now.
    fn enough_are_up(&self) -> bool {
        let two = |of: &[usize; 3]| {
            of.iter()
                .filter(|on| matches!(self.stages[**on], Stage::Up))
                .count()
                >= 2
        };
        two(&self.three) || self.change.as_ref().is_some_and(|it| two(&self.next(it)))
    }

    /// Whether the others are enough, by both threes once both may count, as soon as they are back from a cut.
    fn can_do_without(&self, on: usize) -> bool {
        let two = |of: [usize; 3]| {
            let there = |it: &&usize| **it != on && self.has_it[**it];
            of.iter().filter(there).count() >= 2
        };
        let both = |it: &Change| matches!(it.step, Some(Event::Both | Event::Alone));
        two(self.three)
            && self
                .change
                .as_ref()
                .is_none_or(|it| !both(it) || two(self.next(it)))
    }

    /// The three that are to keep the machine.
    fn next(&self, change: &Change) -> [usize; 3] {
        self.three.map(|on| {
            if on == change.leaving {
                change.coming
            } else {
                on
            }
        })
    }

    /// Of a server that keeps the machine, or gets a copy of it to do so.
    fn may_stand_by(&self, on: usize) -> bool {
        let comes = |it: &Change| it.coming == on && it.step.is_some();
        self.three.contains(&on) || self.change.as_ref().is_some_and(comes)
    }

    fn numbers(&self, names: impl Iterator<Item = String>) -> BTreeSet<usize> {
        let number = |name: String| self.trial.named.iter().position(|it| it.name == name);
        names
            .map(|name| number(name).expect("one of the four"))
            .collect()
    }

    /// Whoever claims the machine knows its keepers: the three, or those that are to be.
    fn are_keepers(&mut self, claimed: &Claimed) -> Outcome {
        let set = &claimed.keepers;
        let names = |of: &[wire::Keeper]| self.numbers(of.iter().map(|it| it.name.clone()));
        let (now, next) = (names(&set.keepers), names(&set.next));
        let three = BTreeSet::from(self.three);
        let to = self.change.as_ref().map(|it| BTreeSet::from(self.next(it)));
        let is_right = match next.is_empty() {
            true => now == three || Some(&now) == to.as_ref(),
            false => now == three && Some(&next) == to.as_ref(),
        };
        if !next.is_empty() {
            self.tally.of_both += 1;
            self.both = Some(claimed.term);
        }
        if !is_right {
            return Err(format!(
                "term {} is kept by {now:?} and soon {next:?}, and it was {three:?} and to be {to:?}",
                claimed.term
            ));
        }
        Ok(())
    }

    /// The server that keeps nothing is to take the place of one that does, if nothing of that kind is under way.
    fn begins_to_change(&mut self) {
        let Some(mut exchange) = self.round.exchange.clone() else {
            return;
        };
        let is_quiet = self.change.is_none() && self.leaves.is_empty() && self.striking.is_none();
        let (Some(one), true) = (self.runs(), is_quiet) else {
            return;
        };
        let coming = (0..SERVERS).find(|on| !self.three.contains(on));
        let coming = coming.expect("three of four keep it");
        let mut others: Vec<usize> = self.three.into_iter().filter(|on| *on != one).collect();
        let leaving = others.swap_remove(exchange.dice.below(others.len() as u64) as usize);
        exchange.lost &= matches!(self.stages[leaving], Stage::Up) && self.is_up(leaving);
        // A second disk that is lost before the first one's keeper has a copy again is more than three keepers can bear.
        exchange.lost &= self.can_do_without(leaving);
        if exchange.lost {
            let gone = self.loses(leaving);
            self.stages[leaving] = Stage::Gone(gone);
        }
        self.says(format_args!(
            "{coming} is to keep it in the place of {leaving}{}",
            if exchange.lost {
                ", which is gone for good"
            } else {
                ""
            }
        ));
        let logs =
            std::array::from_fn(|on| std::fs::metadata(self.log(on)).map_or(0, |it| it.len()));
        self.change = Some(Change {
            exchange,
            leaving,
            coming,
            began: Instant::now(),
            asked: 0,
            again: Instant::now(),
            step: None,
            read: logs,
        });
    }

    fn log(&self, on: usize) -> PathBuf {
        self.trial.dir.path().join(format!("server-{on}/log"))
    }

    /// Everything of one server is cut, and its disk is gone.
    fn loses(&mut self, on: usize) -> JoinHandle<()> {
        self.has_it[on] = false;
        let strike = Strike {
            at: Event::Any,
            after: Duration::ZERO,
            servers: 1,
            the_one: true,
            whom: Whom::Any,
            alone: false,
            dice: Dice(1),
        };
        self.cuts += 1;
        cut(&self.held, strike, on, self.cuts);
        let old = lock(&self.held[on]).disk.take();
        let (keeper, monitor) = (self.keepers[on].take(), self.monitors[on].take());
        lock(&self.held[on]).programs.clear();
        self.claimed.retain(|(of, _)| *of != on);
        std::thread::spawn(move || {
            drop((keeper, monitor.map(|mine| mine.monitor.program)));
            drop(old);
        })
    }

    /// Has the machine's monitor go about its keepers as the cluster wants it, and hears from it which ones count, as a worker
    /// does.
    async fn minds_keepers(&mut self) -> Outcome {
        self.reads_logs();
        let Some(one) = self.runs().filter(|one| self.is_up(*one)) else {
            return Ok(());
        };
        let mine = self.monitors[one].as_ref().expect("it runs there");
        let (term, mut client) = (mine.term, mine.monitor.client.clone());
        let kept = lock(&mine.now).as_ref().and_then(|busy| busy.kept.clone());
        let Some(kept) = kept.filter(|it| it.term == term && !it.keepers.is_empty()) else {
            return Ok(());
        };
        for on in self.numbers(kept.copying.iter().cloned()) {
            self.has_it[on] = false;
        }
        for on in self.numbers(kept.follow.iter().cloned()) {
            self.has_it[on] = matches!(self.stages[on], Stage::Up) || self.has_it[on];
        }
        if let (Some(speed), Some(change)) = (self.round.slow, &self.change)
            && kept.copying.is_empty()
            && self
                .numbers(kept.follow.iter().cloned())
                .contains(&change.coming)
        {
            let slow = self.next(change).into_iter().filter(|on| *on != one);
            let slow: Vec<usize> = slow.collect();
            self.round.slow = None;
            self.slow_until = Some(Instant::now() + SLOW_FOR);
            self.tally.slow += 1;
            self.says(format_args!(
                "the disks of {slow:?} take in {speed} bytes a second"
            ));
            for on in slow {
                if let Some(disk) = &lock(&self.held[on]).disk {
                    disk.takes_in(speed);
                }
            }
        }
        let now = self.numbers(kept.keepers.iter().cloned());
        let next = self.change.as_ref().map(|it| self.next(it));
        if now != BTreeSet::from(self.three) {
            let Some(next) = next.filter(|next| BTreeSet::from(*next) == now) else {
                return Err(format!(
                    "term {term} is kept by {now:?}, and it was {:?} and to be {next:?}",
                    self.three
                ));
            };
            let change = self.change.take().expect("they were to change");
            self.three = next;
            self.leaves.push((change.leaving, None));
            match change.exchange.lost {
                true => self.tally.exchanged_lost += 1,
                false => self.tally.exchanged_alive += 1,
            }
            self.says(format_args!(
                "{} keeps it in the place of {}, after {:?}",
                change.coming,
                change.leaving,
                change.began.elapsed()
            ));
            return Ok(());
        }
        let Some(change) = &mut self.change else {
            return Ok(());
        };
        let keeper = |on: usize| Keeper {
            name: self.trial.named[on].name.clone(),
            at: self.trial.named[on].at.clone(),
        };
        // The machine went on where it was to be kept no more: there it stays. That is so only if the change did not count yet.
        let turned = change.leaving == one;
        let is_late = |after: Duration| change.began.elapsed() >= after;
        let give_up = turned || change.exchange.gives_up.is_some_and(is_late);
        if !give_up && change.asked == term || Instant::now() < change.again {
            return Ok(());
        }
        change.asked = term;
        let (leaving, coming) = (change.leaving, change.coming);
        let asked = ReplaceRequest {
            leaving: self.trial.named[leaving].name.clone(),
            coming: Some(keeper(coming)),
            give_up,
        };
        let answer = client.replace(asked).await;
        let is_killed = self.is_killed(one);
        match answer {
            Ok(_) if give_up => {
                self.says(format_args!("{coming} is not to keep it after all"));
                self.change = None;
                self.leaves.push((coming, None));
                self.tally.given_up += 1;
            }
            Ok(_) => {
                self.says(format_args!(
                    "term {term} is asked to have {coming} for {leaving}"
                ));
                self.steps_to(Event::Copies);
            }
            Err(status) => {
                if let Some(change) = &mut self.change {
                    change.asked = 0;
                    change.again = Instant::now() + Duration::from_millis(20);
                    if give_up && !turned && !is_killed {
                        // Too late for that: it does count.
                        change.exchange.gives_up = None;
                    }
                }
                self.says(format_args!(
                    "its keepers do not change: {}",
                    status.message()
                ));
            }
        }
        Ok(())
    }

    fn steps_to(&mut self, step: Event) {
        if let Some(change) = &mut self.change {
            change.step = Some(step);
            self.reaches(step);
        }
    }

    /// What the keepers wrote down of who they are is in their logs a moment before the monitor knows that enough did.
    fn reads_logs(&mut self) {
        let Some(change) = &self.change else {
            return;
        };
        let mut read = change.read;
        let (mut both, mut alone) = (false, false);
        for (on, read) in read.iter_mut().enumerate() {
            let size = std::fs::metadata(self.log(on)).map_or(0, |it| it.len());
            if size <= *read {
                *read = size;
                continue;
            }
            let mut new = vec![0; (size - *read) as usize];
            let log = File::open(self.log(on));
            let _ = log
                .and_then(|log| std::os::unix::fs::FileExt::read_exact_at(&log, &mut new, *read));
            // Only whole lines.
            let end = new
                .iter()
                .rposition(|byte| *byte == b'\n')
                .map_or(0, |at| at + 1);
            *read += end as u64;
            for line in String::from_utf8_lossy(&new[..end]).lines() {
                let Some((_, names)) = line.split_once(": kept by ") else {
                    continue;
                };
                both |= names.ends_with(" soon");
                alone |= !names.ends_with(" soon")
                    && names.contains(&self.trial.named[change.coming].name);
            }
        }
        let step = change.step;
        self.change.as_mut().expect("it was just there").read = read;
        if both && matches!(step, None | Some(Event::Copies)) {
            self.steps_to(Event::Both);
        }
        if alone && step != Some(Event::Alone) {
            self.steps_to(Event::Alone);
        }
    }

    /// Who keeps the machine no more is told to forget it, until it does.
    fn minds_who_left(&mut self) {
        let mut left = Vec::new();
        for (on, asked) in &mut self.leaves {
            match asked {
                Some(it) if it.is_finished() => {
                    let done = asked.take().expect("it was just there").join();
                    if done.is_ok_and(|done| done.is_ok()) {
                        left.push(*on);
                    } else {
                        self.pauses[*on] = Instant::now() + Duration::from_millis(20);
                    }
                }
                None if matches!(self.stages[*on], Stage::Up)
                    && self.pauses[*on] < Instant::now() =>
                {
                    let keeper = self.trial.keeper(*on);
                    *asked = Some(std::thread::spawn(move || keeper.leave(NAME)));
                }
                _ => {}
            }
        }
        for on in left {
            self.leaves.retain(|(of, _)| *of != on);
            self.has_it[on] = false;
            self.says(format_args!("{on} keeps nothing of it any more"));
        }
    }

    /// Counts the saves in a keeper's journal that are packed. No cut is under way, or its disk would be in use as it is to go.
    fn counts_saves(&mut self) {
        let up = |on: &usize| matches!(self.stages[*on], Stage::Up) && self.is_up(*on);
        let Some(on) = self.three.into_iter().find(up) else {
            return;
        };
        let data = self
            .trial
            .dir
            .path()
            .join(format!("server-{on}/data"))
            .join(NAME);
        // The past has journals too.
        let files = std::fs::read_dir(data).into_iter().flatten().flatten();
        let is_journal = |name: &std::ffi::OsStr| name.to_string_lossy().starts_with("journal-");
        for file in files.filter(|file| is_journal(&file.file_name())) {
            let all = std::fs::read(file.path()).unwrap_or_default();
            let mut at = 0;
            while let Some(head) = all.get(at..).and_then(|left| left.first_chunk()) {
                at += 4096;
                let Ok(head) = wire::Head::read(head) else {
                    continue;
                };
                let body = at - 4096 + wire::HEAD;
                let Some(body) = all.get(body..body + head.length as usize) else {
                    continue;
                };
                if head.kind != wire::Kind::Save || head.holds(body).is_err() {
                    continue;
                }
                let Ok(save) = wire::Save::read(body) else {
                    continue;
                };
                at += (body.len() / 4096) * 4096;
                let it = At {
                    term: save.head.term,
                    save: head.number,
                };
                if it <= self.counted {
                    continue;
                }
                self.newest_counted = self.newest_counted.max(it);
                let size: usize = save.page_heads().map(|page| page.size()).sum();
                self.tally.saves += 1;
                self.tally.packed += u64::from(size > body.len());
            }
        }
        self.counted = self.newest_counted;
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
            self.last = on;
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
        // The new monitor knows of the change only if the keepers do. Otherwise it is to be asked for it.
        if let Some(change) = &mut self.change {
            change.step = None;
            if newest.is_some() && newest == self.both {
                self.steps_to(Event::Both);
            }
        }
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
        let is_up = |stage: &Stage| matches!(stage, Stage::Up);
        if self.change.is_some() || !self.leaves.is_empty() || !self.stages.iter().all(is_up) {
            return false;
        }
        self.three.into_iter().all(|on| {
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
        all += &format!(
            "kept by {:?}, those that leave {}",
            self.three,
            self.leaves.len()
        );
        if let Some(change) = &self.change {
            all += &format!(
                ", {} comes for {}, {:?}, since {:?}",
                change.coming,
                change.leaving,
                change.step,
                change.began.elapsed()
            );
        }
        for on in 0..SERVERS {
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

    fn are_fast_again(&mut self) {
        self.slow_until = None;
        for held in &self.held {
            if let Some(disk) = &lock(held).disk {
                disk.takes_in(0);
            }
        }
    }

    async fn round(&mut self, number: u64) -> Outcome {
        self.are_fast_again();
        self.round = Round::new(self.seed, number);
        self.says(format!("round {number}: {:?}", self.round));
        if self.round.settled {
            self.is_waited_for();
            self.until("all are ready", Self::is_settled).await?;
        }
        self.begins_to_change();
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
                && lab.round.strikes.front().is_none_or(|next| match next.at {
                    Event::Any => false,
                    at => !at.is_step() || lab.change.is_none(),
                })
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
        self.away = None;
        if number.is_multiple_of(4) {
            self.counts_saves();
        }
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
        let lost = self.three[self.round.order[0] % 3];
        let one = self.one().ok_or("it runs nowhere")?;
        // Its server is cut, and comes back with a new disk.
        let gone = self.loses(lost);
        self.says(format_args!(
            "server {lost} loses all it has; the machine ran on {one}"
        ));
        self.stages[lost] = Stage::Gone(gone);
        self.is_waited_for();
        self.until("a lost keeper has all again", |lab| {
            lab.is_settled() && lab.is_heard()
        })
        .await?;

        let one = self.one().ok_or("it runs nowhere")?;
        self.retires(one);
        // The last save may have reached one keeper alone: the first claim that asks it brings the others up to it.
        let mut has = Vec::new();
        for keeper in self.three.into_iter().chain(self.three) {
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
        let logs = (0..SERVERS).map(|on| from.join(format!("server-{on}/log")));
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

/// What a run did, as its record has it after each round.
#[derive(Debug, Default, Clone, Copy)]
struct Did {
    rounds: u64,
    /// All cuts, also those of a monitor alone and of a keeper that loses its disk for good.
    all: u64,
    cuts: [u64; SERVERS],
    exchanged: [u64; 3],
    ms: u64,
}

impl Did {
    fn and(self, more: Self) -> Self {
        Self {
            rounds: self.rounds + more.rounds,
            all: self.all + more.all,
            cuts: std::array::from_fn(|at| self.cuts[at] + more.cuts[at]),
            exchanged: std::array::from_fn(|at| self.exchanged[at] + more.exchanged[at]),
            ms: self.ms + more.ms,
        }
    }
}

/// The record of a run, for one that ends with the computer it runs on. The same run started again goes on after it, with
/// other dice. Only rounds that ended count.
struct Record {
    /// What the parts before this one did, and how many there were.
    before: Did,
    part: u64,
    seed: u64,
    lines: Option<std::sync::mpsc::Sender<String>>,
    writes: Option<std::thread::JoinHandle<()>>,
}

impl Record {
    fn open(seed: u64) -> Self {
        let mut record = Self {
            before: Did::default(),
            part: 0,
            seed,
            lines: None,
            writes: None,
        };
        let Some(path) = std::env::var_os("VIRTAX_TRY_RECORD").map(PathBuf::from) else {
            return record;
        };
        let old = std::fs::read_to_string(&path).unwrap_or_default();
        if old.lines().any(|line| line.starts_with("over")) {
            // That run came to its end. This one is another.
            std::fs::rename(&path, path.with_extension("record.before")).unwrap();
        } else if old.lines().any(|line| line.starts_with("part")) {
            let mut parts: BTreeMap<u64, Did> = BTreeMap::new();
            for line in old.lines() {
                let mut words = line.split(' ');
                let kind = words.next();
                let numbers: Result<Vec<u64>, _> = words.map(str::parse).collect();
                match (kind, numbers.as_deref()) {
                    (Some("part"), Ok([part, _])) => {
                        parts.insert(*part, Did::default());
                    }
                    // The last line may be half there.
                    (
                        Some("round"),
                        Ok([part, rounds, all, a, b, c, d, lost, alive, not, ms, 0]),
                    ) => {
                        let did = Did {
                            rounds: *rounds,
                            all: *all,
                            cuts: [*a, *b, *c, *d],
                            exchanged: [*lost, *alive, *not],
                            ms: *ms,
                        };
                        parts.insert(*part, did);
                    }
                    _ => {}
                }
            }
            record.before = parts.values().copied().fold(Did::default(), Did::and);
            record.part = parts.keys().max().map_or(0, |last| last + 1);
            record.seed = Dice::new(seed, 1 << 41 | record.part).next() % 1_000_000_007;
        }
        let mut file = File::options()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        let (says, hears) = std::sync::mpsc::channel::<String>();
        // A disk that is slow with this is not to hold up the lab.
        let writes = std::thread::spawn(move || {
            while let Ok(mut lines) = hears.recv() {
                lines.extend(hears.try_iter());
                file.write_all(lines.as_bytes()).unwrap();
                file.sync_all().unwrap();
            }
        });
        if record.part == 0 {
            let _ = says.send(
                "# part NUMBER SEED; round PART ROUNDS CUTS OF-ONE OF-TWO OF-THREE OF-FOUR LOST ALIVE GIVEN-UP MS 0: all of that part up to there\n"
                    .into(),
            );
        } else {
            let _ = says.send(format!(
                "\n# part {} was cut off. The round it was in counts as nothing.\n",
                record.part - 1
            ));
        }
        let _ = says.send(format!("part {} {}\n", record.part, record.seed));
        (record.lines, record.writes) = (Some(says), Some(writes));
        record
    }

    fn says(&self, line: String) {
        if let Some(lines) = &self.lines {
            lines.send(line).expect("the record can be written");
        }
    }

    fn round(&self, did: Did) {
        let ([a, b, c, d], [lost, alive, not]) = (did.cuts, did.exchanged);
        self.says(format!(
            "round {} {} {} {a} {b} {c} {d} {lost} {alive} {not} {} 0\n",
            self.part, did.rounds, did.all, did.ms
        ));
    }

    /// The run came to its end, whether anything was wrong or not.
    fn ends(mut self, failed: Option<&str>) {
        self.says(format!("over: {}\n", failed.unwrap_or("nothing was wrong")));
        self.lines = None;
        if let Some(writes) = self.writes.take() {
            writes.join().unwrap();
        }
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
    let record = Record::open(seed);
    let (seed, before) = (record.seed, record.before);
    println!("virtax-try: seed {seed}");
    if record.part > 0 {
        println!(
            "virtax-try: it goes on after {} parts that were cut off, with {} cuts in {} rounds that ended",
            record.part, before.all, before.rounds
        );
    }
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
            let so_long = lab.began.elapsed() + Duration::from_millis(before.ms);
            if before.all + lab.cuts >= most || so_long >= seconds {
                break lab.compares().await;
            }
            if let Err(why) = lab.round(number).await {
                break Err(why);
            }
            number += 1;
            record.round(lab.did());
            if lab.cuts >= compared + 200 {
                compared = lab.cuts;
                if let Err(why) = lab.compares().await {
                    break Err(why);
                }
                lab.trims();
            }
        };
        lab.reports(number, came, record);
    });
}

impl Lab {
    fn did(&self) -> Did {
        let tally = &self.tally;
        Did {
            rounds: tally.rounds,
            all: self.cuts,
            cuts: tally.cuts,
            exchanged: [tally.exchanged_lost, tally.exchanged_alive, tally.given_up],
            ms: self.began.elapsed().as_millis() as u64,
        }
    }

    /// Says what was tried and what came of it, and fails if anything was wrong.
    fn reports(mut self, round: u64, came: Outcome, record: Record) {
        let did = self.did();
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
        let [one, two, three, four] = tally.cuts;
        println!(
            "virtax-try: {} cuts in {seconds:.0} s: {one} of one server, {two} of two, {three} of three, {four} of all four; {} times a monitor alone died, and {} times an answer to a claim was lost with who asked; when: {:?}",
            one + two + three + four,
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
            "virtax-try: {} times another keeper took the place of one that was gone for good, {} times of one that was alive, and {} times it was given up; {} claims were answered while both threes counted; cuts meanwhile: {:?}",
            tally.exchanged_lost, tally.exchanged_alive, tally.given_up, tally.of_both, tally.steps
        );
        println!(
            "virtax-try: {} claims of keepers for silence, {} times a server stayed away until the others went on, {} times two of the new three had slow disks; {} of {} saves in the journals were packed",
            tally.silent, tally.away, tally.slow, tally.packed, tally.saves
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
            "virtax-lab: {{\"seed\":{},\"rounds\":{round},\"cuts\":[{one},{two},{three},{four}],\"exchanged\":[{},{},{}],\"of_both\":{},\"silent\":{},\"away\":{},\"slow\":{},\"saves\":{},\"packed\":{},\"monitors\":{},\"asked_again\":{},\"seconds\":{seconds:.0},\"takeovers\":{},\"stood_by\":{},\"taken_away\":{},\"handed_over\":{},\"two_went\":{},\"compared\":{},\"forgot\":{},\"torn\":{},\"answers\":{asked},\"pages\":{pages},\"longest_ms\":{},\"all\":{},\"parts_before\":{},\"before\":{{\"rounds\":{},\"all\":{},\"cuts\":{:?},\"exchanged\":{:?},\"seconds\":{}}},\"failed\":{}}}",
            self.seed,
            tally.exchanged_lost,
            tally.exchanged_alive,
            tally.given_up,
            tally.of_both,
            tally.silent,
            tally.away,
            tally.slow,
            tally.saves,
            tally.packed,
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
            did.all,
            record.part,
            record.before.rounds,
            record.before.all,
            record.before.cuts,
            record.before.exchanged,
            record.before.ms / 1000,
            failed
                .as_ref()
                .map_or("null".into(), |why| format!("{why:?}"))
        );
        let total = did.and(record.before);
        println!(
            "virtax-try: in all, with {} parts before that were cut off: {} cuts, {:?} of them of one server, two, three and all four; {:?} keepers exchanged for one that was gone, one that was alive, and given up; {} rounds in {} s",
            record.part,
            total.all,
            total.cuts,
            total.exchanged,
            total.rounds,
            total.ms / 1000
        );
        record.ends(failed.as_deref());
        if let Some(why) = failed {
            panic!("seed {}, round {round}: {why}", self.seed);
        }
    }
}
