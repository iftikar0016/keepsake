//! Three real keepers, and a machine that is saved a hundred times a second while keepers, monitors and whole servers are
//! killed at random. Whatever a claim hands out is compared with what the machine was at that save.

#![allow(clippy::unwrap_used)]

mod common;

use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::ops::{Deref, Range};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{sleep, spawn};
use std::time::{Duration, Instant};

use common::{Dice, Image, Root, Server, call, free_port, receive, send};
use virtax_keeper::client::{Claimed, Client};
use virtax_keeper::rules;
use virtax_keeper::wire::*;

const PAGES: usize = 256;
const SECTORS: usize = 2048;
/// The last one keeps nothing at first.
const NAMES: [&str; 4] = ["a", "b", "c", "d"];

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// What the test knows: every save as it was, and the newest that any monitor saw confirmed.
#[derive(Default)]
struct World {
    saves: Mutex<BTreeMap<At, Image>>,
    confirmed: Mutex<At>,
    /// What each term went on from.
    bases: Mutex<BTreeMap<u64, At>>,
    /// The newest confirmed save of each term.
    of_term: Mutex<BTreeMap<u64, u64>>,
    /// How often the machine began to be protected anew. What is confirmed late for one before says nothing of this one.
    began: AtomicU64,
    claims: AtomicUsize,
    failed: Mutex<Option<String>>,
}

impl World {
    fn fail(&self, why: String) {
        self.failed.lock().unwrap().get_or_insert(why);
    }

    /// Whatever was confirmed in a term, all later ones know, in whatever order the test hears of it: what a monitor that stood
    /// still reads late, or a claim that was answered late.
    fn checks(&self, bases: &BTreeMap<u64, At>, of_term: &BTreeMap<u64, u64>, only: u64) {
        for (&term, &save) in of_term {
            let at = At { term, save };
            for (&later, &base) in bases.range(term + 1..) {
                if term != only && later != only {
                    continue;
                }
                let mut known = base;
                while known.term > term {
                    known = bases[&known.term];
                }
                if known < at {
                    self.fail(format!(
                        "term {later} goes on from {base:?}, which does not know {at:?}, and that was confirmed"
                    ));
                }
            }
        }
    }

    /// A claim was answered.
    fn goes_on(&self, term: u64, from: At) {
        let mut bases = self.bases.lock().unwrap();
        if let Some(before) = bases.insert(term, from) {
            self.fail(format!(
                "term {term} goes on from {before:?}, and again from {from:?}"
            ));
        }
        self.checks(&bases, &self.of_term.lock().unwrap(), term);
    }

    fn begins_anew(&self) {
        let mut confirmed = self.confirmed.lock().unwrap();
        self.began.fetch_add(1, Ordering::AcqRel);
        *confirmed = At::default();
        self.saves.lock().unwrap().clear();
        self.bases.lock().unwrap().clear();
        self.of_term.lock().unwrap().clear();
    }

    fn confirm(&self, began: u64, at: At) {
        let mut confirmed = self.confirmed.lock().unwrap();
        if began != self.began.load(Ordering::Acquire) {
            return;
        }
        let bases = self.bases.lock().unwrap();
        let mut of_term = self.of_term.lock().unwrap();
        let newest = of_term.entry(at.term).or_default();
        *newest = at.save.max(*newest);
        self.checks(&bases, &of_term, at.term);
        if at > *confirmed {
            *confirmed = at;
            // The one a claim may go on from, and whatever is newer.
            self.saves.lock().unwrap().retain(|save, _| *save >= at);
        }
    }
}

struct Now {
    image: Image,
    at: At,
    /// The last frames, each with the save before it.
    frames: VecDeque<(At, At, Arc<Vec<u8>>)>,
}

/// A monitor without a machine.
struct Monitor {
    server: usize,
    /// Of which protection it is: [`World::began`].
    began: u64,
    now: Mutex<Now>,
    more: Condvar,
    over: AtomicBool,
    /// It stands still, with its connections open.
    frozen: AtomicBool,
    /// It takes no saves, and goes on speaking with its keepers.
    quiet: AtomicBool,
    streams: Mutex<Vec<TcpStream>>,
    /// Where each server's keeper is, and what it said last: the save it has, and the word on who the keepers are, from 1 on.
    all: Vec<Keeper>,
    have: [AtomicU64; 4],
    wrote: [AtomicU64; 4],
    keepers: Mutex<Set>,
    confirmed: AtomicU64,
    /// It gets the last server's keeper in the place of this one's.
    leaving: Mutex<Option<String>>,
    /// The change goes no further than that both threes count.
    stays: AtomicBool,
    /// What one server's keeper is told of where another one is, which is wrong: it cannot reach it.
    misled: Mutex<Option<(usize, Keeper)>>,
}

/// How far a change of the keepers is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    Before,
    Copies,
    Both,
    Alone,
    Through,
}

impl Monitor {
    fn start(
        world: &Arc<World>,
        server: usize,
        client: &Client,
        all: Vec<Keeper>,
        claimed: Claimed,
    ) -> Arc<Self> {
        let name = NAMES[server];
        let begins = claimed.dir.as_os_str().is_empty();
        let image = if begins {
            Image::new(PAGES, SECTORS)
        } else {
            // The directory of a claim that is over is taken away.
            Image::reads(&claimed.dir).unwrap_or_else(|_| Image::new(PAGES, SECTORS))
        };
        world.goes_on(claimed.term, claimed.at);
        // Once this server's keeper promised a later term, that one's saves go into the files of this claim, and later the files
        // go. Its monitor is refused everywhere that counts, and what it read is nobody's.
        let is_over = || {
            let state = client.state().unwrap_or_default();
            state.iter().any(|kept| kept.promised > claimed.term)
        };
        let was = world.saves.lock().unwrap().get(&claimed.at).cloned();
        // This keeper may not have heard of the later term yet. Then its files are as they were, and only the test has forgotten
        // that save, since newer ones are confirmed in that term.
        let is_forgotten = || was.is_none() && world.confirmed.lock().unwrap().term > claimed.term;
        let is_right = begins || {
            match &was {
                Some(was) if *was == image => Ok(()),
                Some(was) => Err(format!(
                    "what was handed out is not {:?}: memory {} disk {} map {} state {}",
                    claimed.at,
                    was.memory == image.memory,
                    was.disk == image.disk,
                    was.map == image.map,
                    was.state == image.state
                )),
                None => Err(format!("nobody took {:?}", claimed.at)),
            }
            .map_err(|why| match is_over() || is_forgotten() {
                true => println!("term {} was over as it was read: {why}", claimed.term),
                false => world.fail(why),
            })
            .is_ok()
        };
        if !begins && is_right {
            let packets = std::fs::read(claimed.dir.join("packets")).unwrap_or_default();
            if !packets.ends_with(&claimed.at.save.to_le_bytes()) && !is_over() {
                world.fail("the last packet is not the save's".into());
            }
            world.claims.fetch_add(1, Ordering::Relaxed);
        }
        let monitor = Arc::new(Self {
            server,
            began: world.began.load(Ordering::Acquire),
            now: Mutex::new(Now {
                image,
                at: claimed.at,
                frames: VecDeque::new(),
            }),
            more: Condvar::new(),
            over: AtomicBool::new(false),
            frozen: AtomicBool::new(false),
            quiet: AtomicBool::new(false),
            streams: Mutex::default(),
            all,
            have: Default::default(),
            wrote: Default::default(),
            keepers: Mutex::new(claimed.keepers.clone()),
            // What it goes on from counts as confirmed by keepers that change once enough of them have it.
            confirmed: AtomicU64::new(claimed.at.save),
            leaving: Mutex::default(),
            stays: AtomicBool::new(false),
            misled: Mutex::default(),
        });
        for place in 0..4 {
            let (monitor, world, claimed, name) = (
                monitor.clone(),
                world.clone(),
                claimed.clone(),
                name.to_owned(),
            );
            spawn(move || {
                while !monitor.over() {
                    monitor.thaws();
                    if monitor.speaks_to(place) {
                        let _ = monitor.speak(&world, place, &claimed, &name);
                    }
                    sleep(ms(30));
                }
            });
        }
        let (of, world) = (monitor.clone(), world.clone());
        spawn(move || {
            let mut dice = Dice(claimed.term * 77 + 5);
            while !of.over() {
                // It does not run far ahead of its keepers, as the real one does not: this test keeps all of the machine for each
                // save. But a full copy ends only a few saves later.
                let far = of.now.lock().unwrap().at.save > of.confirmed() + 50;
                sleep(ms(if far { 200 } else { 10 }));
                of.thaws();
                let mut now = of.now.lock().unwrap();
                if of.quiet.load(Ordering::Acquire) {
                    continue;
                }
                let after = now.at;
                let at = At {
                    term: claimed.term,
                    save: after.save + 1,
                };
                let confirmed = of.confirmed();
                // Now and then one that is larger than a half of the journal.
                let (pages, chunks) = if dice.below(100) == 0 {
                    (900, 64)
                } else {
                    (dice.below(12), 1 + dice.below(64) as u32)
                };
                let frame = now
                    .image
                    .save(at, after, confirmed, pages, chunks, &mut dice);
                world.saves.lock().unwrap().insert(at, now.image.clone());
                now.at = at;
                now.frames.push_back((after, at, Arc::new(frame)));
                if now.frames.len() > 20 {
                    now.frames.pop_front();
                }
                drop(now);
                of.more.notify_all();
            }
        });
        monitor
    }

    fn over(&self) -> bool {
        self.over.load(Ordering::Acquire)
    }

    fn thaws(&self) {
        while self.frozen.load(Ordering::Acquire) && !self.over() {
            sleep(ms(1));
        }
    }

    fn confirmed(&self) -> u64 {
        self.confirmed.load(Ordering::Acquire)
    }

    fn speaks_to(&self, place: usize) -> bool {
        let keepers = self.keepers.lock().unwrap();
        let comes = NAMES[place] == "d" && self.leaving.lock().unwrap().is_some();
        comes || keepers.all().any(|keeper| keeper.name == NAMES[place])
    }

    fn step(&self) -> Step {
        let keepers = self.keepers.lock().unwrap();
        let word = |place: usize| self.wrote[place].load(Ordering::Acquire);
        let wrote = |name: &str| word(place(name)) > keepers.number;
        let new = keepers.keepers.iter().any(|keeper| keeper.name == "d");
        let comes = self.leaving.lock().unwrap().is_some();
        match (new, keepers.next.is_empty(), comes) {
            (true, ..) if rules::enough(&keepers, wrote) => Step::Through,
            (true, ..) => Step::Alone,
            (_, false, _) => Step::Both,
            (.., true) => Step::Copies,
            _ => Step::Before,
        }
    }

    /// A keeper said something: confirms what it can, and has others count when it is time.
    fn moves_on(&self, world: &World, term: u64) {
        let mut keepers = self.keepers.lock().unwrap();
        let have = |name: &str| self.have[place(name)].load(Ordering::Acquire);
        loop {
            let save = rules::confirmed(&keepers, have);
            if save > self.confirmed.fetch_max(save, Ordering::AcqRel) {
                world.confirm(self.began, At { term, save });
            }
            let wrote =
                |name: &str| self.wrote[place(name)].load(Ordering::Acquire) > keepers.number;
            let next = if !keepers.next.is_empty() {
                let alone = !self.stays.load(Ordering::Acquire)
                    && rules::may_count_alone(&keepers, wrote, have, self.confirmed());
                alone.then(|| keepers.changed())
            } else {
                let leaving = self.leaving.lock().unwrap().clone();
                let ready = have("d") > 0 && have("d") >= self.confirmed();
                leaving
                    .filter(|_| ready)
                    .and_then(|leaving| keepers.changing(&leaving, &self.all[3]))
            };
            let Some(next) = next else { break };
            *keepers = next;
        }
        self.more.notify_all();
    }

    /// As if it was killed.
    fn kill(&self) {
        self.over.store(true, Ordering::Release);
        self.more.notify_all();
        for stream in self.streams.lock().unwrap().iter() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    fn speak(
        self: &Arc<Self>,
        world: &Arc<World>,
        place: usize,
        claimed: &Claimed,
        name: &str,
    ) -> anyhow::Result<()> {
        let open = {
            let now = self.now.lock().unwrap();
            Open {
                machine: "m".into(),
                token: claimed.token.clone(),
                term: claimed.term,
                on: name.into(),
                keepers: self.keepers.lock().unwrap().clone(),
                memory: now.image.memory_runs(),
                disks: now.image.disks(),
            }
        };
        let mut told = open.keepers.number;
        let mut stream = call(&self.all[place].at, &says(Kind::Open, 0, &open))?;
        self.streams.lock().unwrap().push(stream.try_clone()?);
        if self.over() {
            // The connections of a program that is killed are closed, this one too.
            self.kill();
            return Ok(());
        }
        let (head, body) = receive(&mut stream)?;
        if head.kind == Kind::Refused {
            self.kill();
            return Ok(());
        }
        let opened: Opened = said(&body).unwrap();
        self.wrote[place].fetch_max(told + 1, Ordering::AcqRel);
        if let Some(newest) = opened.newest
            // One of another term that is not what this one goes on from is none of its saves, whatever its number.
            && (newest == claimed.at || newest.term == claimed.term)
        {
            // The answer to what it was sent last may be lost with the connection before.
            let _one = self.streams.lock().unwrap();
            self.have[place].store(newest.save, Ordering::Release);
            self.moves_on(world, claimed.term);
        }
        let mut hears = stream.try_clone()?;
        let (of, world, term) = (self.clone(), world.clone(), claimed.term);
        spawn(move || {
            while let Ok((head, _)) = receive(&mut hears) {
                of.thaws();
                match head.kind {
                    Kind::Refused => of.kill(),
                    Kind::Have => {
                        // One at a time, so that the test sees confirmations in their order.
                        let _one = of.streams.lock().unwrap();
                        of.have[place].store(head.number, Ordering::Release);
                        of.moves_on(&world, term);
                    }
                    Kind::Set => {
                        let _one = of.streams.lock().unwrap();
                        of.wrote[place].fetch_max(head.number + 1, Ordering::AcqRel);
                        of.moves_on(&world, term);
                    }
                    _ => {}
                }
            }
        });
        // Right after what the keeper has, or a full copy first.
        let now = self.now.lock().unwrap();
        let follows = |at: At| now.at == at || now.frames.iter().any(|(after, ..)| *after == at);
        let (mut sent, mut whole) = match opened.newest {
            Some(newest) if follows(newest) => {
                drop(now);
                (newest, None)
            }
            _ => {
                // What it has does not count until the copy is whole.
                self.have[place].store(0, Ordering::Release);
                let (image, last) = (now.image.clone(), now.frames.back().cloned());
                drop(now);
                let Some((_, at, frame)) = last else {
                    return Ok(());
                };
                image.pieces(|piece| send(&mut stream, &piece))?;
                send(&mut stream, &frame)?;
                (at, Some(at.save + 3))
            }
        };
        while !self.over() && self.speaks_to(place) {
            let keepers = self.keepers.lock().unwrap().clone();
            if keepers.number > told {
                told = keepers.number;
                let mut keepers = keepers;
                if let Some((_, wrong)) =
                    (self.misled.lock().unwrap().as_ref()).filter(|(whom, _)| *whom == place)
                {
                    let all = keepers.keepers.iter_mut().chain(&mut keepers.next);
                    all.filter(|it| it.name == wrong.name)
                        .for_each(|it| it.clone_from(wrong));
                }
                send(&mut stream, &says(Kind::Set, told, &keepers))?;
            }
            let mut now = self.now.lock().unwrap();
            while now.at == sent && !self.over() {
                now = self.more.wait_timeout(now, ms(100)).unwrap().0;
            }
            let next = now
                .frames
                .iter()
                .find(|(after, ..)| *after == sent)
                .cloned();
            drop(now);
            self.thaws();
            let Some((_, at, frame)) = next else {
                return Ok(());
            };
            send(&mut stream, &frame)?;
            sent = at;
            if whole.is_some_and(|whole| at.save >= whole) {
                send(&mut stream, &frame_of_whole(at))?;
                whole = None;
            }
        }
        Ok(())
    }
}

fn place(name: &str) -> usize {
    NAMES.iter().position(|it| *it == name).unwrap()
}

fn frame_of_whole(at: At) -> Vec<u8> {
    virtax_keeper::wire::frame(Kind::Whole, at.save, &[])
}

/// The worker of a server: starts a monitor when its keeper claimed the machine, or when it is told to.
struct Cluster {
    world: Arc<World>,
    servers: Vec<Mutex<Server>>,
    up: Vec<AtomicBool>,
    monitors: Mutex<Vec<Arc<Monitor>>>,
    claiming: [Mutex<()>; 4],
    /// The server that has the machine now, as far as virtax's control nodes know.
    placed: AtomicUsize,
    /// How many milliseconds a monitor needs to start.
    slow: AtomicU64,
    /// Whether one can start there at all.
    broken: [AtomicBool; 4],
    /// The test is over: no monitor starts any more.
    over: AtomicBool,
}

/// A test's servers, which end with it. The threads that play their workers have them too, and never let go of them.
struct Servers(Arc<Cluster>);

impl Servers {
    fn new(root: &std::path::Path, options: &[&str]) -> Self {
        let servers = NAMES.map(|name| Server::new(root, name, free_port(), options));
        Self(Arc::new(Cluster {
            world: Arc::default(),
            servers: servers.map(Mutex::new).into(),
            up: (0..4).map(|_| AtomicBool::new(true)).collect(),
            monitors: Mutex::default(),
            claiming: Default::default(),
            placed: AtomicUsize::new(0),
            slow: AtomicU64::new(0),
            broken: Default::default(),
            over: AtomicBool::new(false),
        }))
    }
}

impl Deref for Servers {
    type Target = Arc<Cluster>;

    fn deref(&self) -> &Arc<Cluster> {
        &self.0
    }
}

impl Drop for Servers {
    fn drop(&mut self) {
        self.over.store(true, Ordering::Release);
        for server in &self.servers {
            let server = server.lock();
            server.unwrap_or_else(PoisonError::into_inner).kill();
        }
        let monitors = self.monitors.lock();
        for monitor in monitors.unwrap_or_else(PoisonError::into_inner).iter() {
            monitor.kill();
        }
    }
}

impl Cluster {
    fn at(&self, server: usize) -> String {
        self.servers[server].lock().unwrap().at.clone()
    }

    fn start(&self, server: usize) {
        let mut server = self.servers[server].lock().unwrap();
        server.start();
        server.wait();
    }

    /// Each of the first three servers has a worker that goes on with whatever its keeper claims.
    fn works(self: &Arc<Self>) {
        self.work(0..3);
    }

    /// All four servers start, each with such a worker.
    fn all_work(self: &Arc<Self>) {
        (0..4).for_each(|server| self.start(server));
        self.work(0..4);
    }

    fn work(self: &Arc<Self>, servers: Range<usize>) {
        for server in servers {
            let of = self.clone();
            spawn(move || {
                while !of.over.load(Ordering::Acquire) {
                    let client = of.client(server);
                    if let Ok(mut watch) = client.watch() {
                        while let Ok(_gone) = watch.hear() {
                            of.run(server);
                        }
                    }
                    sleep(ms(20));
                }
            });
        }
    }

    /// The machine begins to be kept, and runs on the first server.
    fn begin(&self, token: &str) -> Arc<Monitor> {
        let begin = Begin {
            token: token.into(),
            keepers: self.keepers(),
        };
        let claimed = self.client(0).claim("m", Some(begin), ms(5000)).unwrap();
        assert_eq!((claimed.term, claimed.at), (1, At::default()));
        let first = Monitor::start(&self.world, 0, &self.client(0), self.all(), claimed);
        self.monitors.lock().unwrap().push(first.clone());
        first
    }

    fn all(&self) -> Vec<Keeper> {
        let keepers = (0..4).map(|it| Keeper {
            name: NAMES[it].into(),
            at: self.at(it),
        });
        keepers.collect()
    }

    fn keepers(&self) -> Vec<Keeper> {
        self.all()[..3].to_vec()
    }

    fn client(&self, server: usize) -> Client {
        self.servers[server].lock().unwrap().client()
    }

    fn run(&self, server: usize) {
        // What one claim hands out goes with the next one of the same server.
        let _one = self.claiming[server].lock().unwrap();
        self.placed.store(server, Ordering::Release);
        // As a worker does, it tries again for as long as the machine is to run here.
        let mut waits = [100, 300].into_iter();
        let claimed = loop {
            let claimed = self
                .client(server)
                .claim("m", None, Duration::from_secs(10));
            let Ok(claimed) = claimed else { return };
            sleep(ms(self.slow.load(Ordering::Acquire)));
            if !self.up[server].load(Ordering::Acquire) {
                return;
            }
            if !self.broken[server].load(Ordering::Acquire) {
                break claimed;
            }
            sleep(ms(waits.next().unwrap_or(1000)));
            if self.placed.load(Ordering::Acquire) != server {
                return;
            }
        };
        let mut monitors = self.monitors.lock().unwrap();
        if self.over.load(Ordering::Acquire) {
            return;
        }
        // This server's own one is dead before the next one starts.
        for monitor in monitors.iter().filter(|monitor| monitor.server == server) {
            monitor.kill();
        }
        let client = self.client(server);
        monitors.push(Monitor::start(
            &self.world,
            server,
            &client,
            self.all(),
            claimed,
        ));
        monitors.retain(|monitor| !monitor.over());
    }

    /// Whether its keeper has all of the machine, and hears its monitor.
    fn is_whole(&self, server: usize) -> bool {
        let state = self.client(server).state().unwrap();
        state.first().is_some_and(|it| it.whole && it.connected)
    }

    fn kill_monitors(&self, server: usize) {
        for monitor in self
            .monitors
            .lock()
            .unwrap()
            .iter()
            .filter(|monitor| monitor.server == server)
        {
            monitor.kill();
        }
    }

    fn running(&self) -> Option<usize> {
        let monitors = self.monitors.lock().unwrap();
        monitors
            .iter()
            .rev()
            .find(|monitor| !monitor.over())
            .map(|monitor| monitor.server)
    }

    /// Waits until the machine goes on; how long that took.
    fn goes_on(&self, what: &str) -> Duration {
        let start = Instant::now();
        let from = *self.world.confirmed.lock().unwrap();
        loop {
            if let Some(why) = self.world.failed.lock().unwrap().as_ref() {
                panic!("after {what}: {why}");
            }
            let now = *self.world.confirmed.lock().unwrap();
            if now.term > from.term || now.save > from.save + 5 {
                return start.elapsed();
            }
            assert!(
                start.elapsed() < Duration::from_secs(20),
                "the machine stands still after {what}"
            );
            sleep(ms(2));
        }
    }
}

/// The machine's server is lost, and `taken` is how long the others wait for the first one that claimed it.
fn loses_a(taken: &str, before: impl Fn(&Cluster)) -> (Root, Servers, Duration) {
    let root = Root::default();
    let options = [
        ["--half-mb", "2"],
        ["--closed-ms", "300"],
        ["--started-ms", "1000"],
        ["--taken-ms", taken],
    ];
    let cluster = Servers::new(root.path(), &options.concat());
    (0..3).for_each(|server| cluster.start(server));
    cluster.works();
    cluster.begin("one");
    cluster.goes_on("the beginning");
    before(&cluster);
    cluster.up[0].store(false, Ordering::Release);
    cluster.servers[0].lock().unwrap().kill();
    cluster.kill_monitors(0);
    let time = cluster.goes_on("its server was lost");
    (root, cluster, time)
}

/// b, which is first in line, claims it again and again and never gets a monitor to run. It has its turn, and then c has.
#[test]
fn a_server_that_cannot_start_it_keeps_nobody_else_from_it() {
    let (_root, _cluster, time) = loses_a("1000", |cluster| {
        cluster.broken[1].store(true, Ordering::Release);
    });
    println!("c goes on with it after {time:?}");
}

/// Each server needs longer to start it than the others wait at first. They do not take it from each other for ever.
#[test]
fn servers_that_need_long_to_start_it_get_the_time() {
    let (_root, _cluster, time) = loses_a("400", |cluster| {
        cluster.slow.store(1000, Ordering::Release);
    });
    println!("it goes on after {time:?}");
}

/// Garbage, and words with a token that is not the machine's.
fn a_stranger(at: &str, dice: &mut Dice) {
    let ask = |ask| says(Kind::Ask, 0, &ask);
    let (machine, token) = ("m".to_owned(), "guessed".to_owned());
    let bytes = match dice.below(4) {
        0 => {
            if let Ok(mut stream) = TcpStream::connect(at) {
                let garbage: Vec<u8> = (0..200).flat_map(|_| dice.roll().to_le_bytes()).collect();
                let _ = send(&mut stream, &garbage);
                let _ = receive(&mut stream);
            }
            return;
        }
        1 => ask(Ask::Promise {
            machine,
            token,
            term: 1 << 40,
            to: "x".into(),
            begin: true,
            silent: false,
            knows: (0, 0),
            only_asks: false,
            has: None,
        }),
        2 => ask(Ask::Forget {
            machine,
            token,
            at: At {
                term: u64::MAX,
                save: u64::MAX,
            },
        }),
        _ => ask(Ask::Drop { machine }),
    };
    if let Ok(mut stream) = call(at, &bytes) {
        let _ = receive(&mut stream);
    }
}

/// Whatever comes late: a claim, or that a save was confirmed.
#[test]
fn a_save_that_a_claim_does_not_know_is_noticed_in_any_order() {
    let at = |term, save| At { term, save };
    let fails = |claimed: At, late: bool| {
        let world = World::default();
        world.goes_on(1, At::default());
        world.goes_on(3, at(1, 10));
        if !late {
            world.confirm(0, at(3, 12));
        }
        world.goes_on(6, at(3, 12));
        world.confirm(0, at(6, 13));
        world.goes_on(5, claimed);
        if late {
            world.confirm(0, at(3, 12));
        }
        world.failed.lock().unwrap().is_some()
    };
    for late in [false, true] {
        assert!(!fails(at(3, 12), late));
        assert!(fails(at(3, 11), late) && fails(at(1, 10), late));
    }
    let world = World::default();
    world.goes_on(1, At::default());
    world.goes_on(1, At::default());
    assert!(world.failed.lock().unwrap().is_some(), "two of one term");
}

#[test]
fn killed_at_random_the_machine_goes_on_from_all_it_ever_confirmed() {
    let root = Root::default();
    let seconds = std::env::var("SECONDS").map_or(40, |it| it.parse().unwrap());
    let seed = std::env::var("SEED").map_or(1, |it| it.parse().unwrap());
    let options = [
        "--half-mb",
        "2",
        "--closed-ms",
        "300",
        "--taken-ms",
        "1500",
        "--started-ms",
        "1500",
    ];
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    cluster.works();
    cluster.begin("secret");
    cluster.goes_on("the start");

    let mut dice = Dice(seed * 2 + 99);
    let mut took: BTreeMap<&str, Vec<Duration>> = BTreeMap::new();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(seconds) {
        sleep(ms(dice.below(400) as u64));
        a_stranger(
            &cluster.servers[dice.below(3)].lock().unwrap().at.clone(),
            &mut dice,
        );
        let on = cluster.running().unwrap_or(0);
        let any = dice.below(3);
        let kill = |server: usize| {
            cluster.up[server].store(false, Ordering::Release);
            cluster.servers[server].lock().unwrap().kill();
            cluster.kill_monitors(server);
        };
        let start_again = |server: usize| {
            cluster.up[server].store(true, Ordering::Release);
            cluster.servers[server].lock().unwrap().start();
            cluster.servers[server].lock().unwrap().wait();
        };
        let (what, time) = match dice.below(8) {
            0 => {
                cluster.servers[any].lock().unwrap().kill();
                let time = cluster.goes_on("a keeper was killed");
                start_again(any);
                ("a keeper killed", time)
            }
            1 => {
                cluster.kill_monitors(on);
                (
                    "a monitor killed, another server claims",
                    cluster.goes_on("a monitor was killed"),
                )
            }
            2 => {
                cluster.kill_monitors(on);
                cluster.run(on);
                (
                    "a monitor killed, its worker claims",
                    cluster.goes_on("a monitor was started again"),
                )
            }
            3 => {
                kill(on);
                let time = cluster.goes_on("a server was killed");
                start_again(on);
                ("a server killed", time)
            }
            4 => {
                (0..3).for_each(kill);
                sleep(ms(dice.below(100) as u64));
                let first = dice.below(3);
                // The third one comes later, or first.
                let late = dice.below(3);
                (0..3).filter(|it| *it != late).for_each(start_again);
                if first != late {
                    cluster.run(first);
                }
                let time = cluster.goes_on("all were killed");
                start_again(late);
                ("all killed, two come back", time)
            }
            5 => {
                // One keeper's state rots on its disk. It is brought up again by the monitor, or by a claim of its own.
                let mut server = cluster.servers[any].lock().unwrap();
                server.kill();
                for name in ["state-0", "state-1"] {
                    let path = server.dir.join("data/m").join(name);
                    // The second one is made with the second save that the files are brought up to.
                    let Ok(mut bytes) = std::fs::read(&path) else {
                        continue;
                    };
                    // Made just now, and not written yet.
                    let Some(byte) = bytes.get_mut(40) else {
                        continue;
                    };
                    *byte ^= 1;
                    std::fs::write(&path, bytes).unwrap();
                }
                server.start();
                server.wait();
                let client = server.client();
                drop(server);
                if dice.below(2) == 0 {
                    cluster.kill_monitors(on);
                    cluster.run(any);
                }
                let time = cluster.goes_on("a keeper's files were damaged");
                let start = Instant::now();
                while !client.state().unwrap()[0].whole {
                    assert!(
                        start.elapsed() < Duration::from_secs(10),
                        "it is never whole again"
                    );
                    sleep(ms(5));
                }
                ("a keeper's files damaged", time)
            }
            6 => {
                // The whole server stands still, and nothing is closed: as if the plug was pulled. Then it goes on, and its
                // monitor does not know yet that another one runs the machine.
                let monitors: Vec<_> = cluster
                    .monitors
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|it| it.server == on)
                    .cloned()
                    .collect();
                let freeze = |frozen: bool| {
                    monitors
                        .iter()
                        .for_each(|it| it.frozen.store(frozen, Ordering::Release));
                    let server = cluster.servers[on].lock().unwrap();
                    let signal = if frozen { libc::SIGSTOP } else { libc::SIGCONT };
                    // SAFETY: a signal to a child of ours that was not waited for.
                    unsafe {
                        libc::kill(server.child.as_ref().unwrap().id().cast_signed(), signal)
                    };
                };
                freeze(true);
                sleep(ms(30)); // What was on its way arrives.
                let time = cluster.goes_on("a server stood still");
                freeze(false);
                let start = Instant::now();
                while !monitors.iter().all(|it| it.over()) {
                    assert!(start.elapsed() < ms(10_000), "two monitors run");
                    sleep(ms(5));
                }
                ("a server stands still, and comes back", time)
            }
            _ => {
                // Two claim at once, while the machine runs.
                let of = cluster.clone();
                let other = spawn(move || of.run((any + 1) % 3));
                cluster.run(any);
                other.join().unwrap();
                (
                    "two servers claim at once",
                    cluster.goes_on("two claimed at once"),
                )
            }
        };
        took.entry(what).or_default().push(time);
    }
    for (what, mut times) in took {
        times.sort_unstable();
        println!(
            "{what}: {} times, goes on after {} ms, at most {} ms",
            times.len(),
            times[times.len() / 2].as_millis(),
            times[times.len() - 1].as_millis()
        );
    }
    let confirmed = *cluster.world.confirmed.lock().unwrap();
    println!(
        "{} claims compared, {confirmed:?} confirmed last",
        cluster.world.claims.load(Ordering::Relaxed)
    );

    // Dropped, it is gone everywhere, and an old monitor is refused.
    let on = cluster.running().unwrap_or(0);
    cluster.client(on).forget("m").unwrap();
    let start = Instant::now();
    while cluster.running().is_some() {
        assert!(start.elapsed() < ms(10_000), "a monitor goes on");
        sleep(ms(5));
    }
    // Two know it by then. The third hears of it a little later, and each lists it while its connection to the monitor ends.
    for server in 0..3 {
        while !cluster.client(server).state().unwrap().is_empty() {
            assert!(start.elapsed() < ms(20_000), "{server} keeps it");
            sleep(ms(5));
        }
    }
}

/// Asks a keeper what a monitor or another keeper would.
fn ask(at: &str, ask: &Ask) -> (Kind, Vec<u8>) {
    let mut stream = call(at, &says(Kind::Ask, 0, ask)).unwrap();
    let (head, body) = receive(&mut stream).unwrap();
    (head.kind, body)
}

/// What a keeper on the server `to` asks the others for if it claims the machine.
fn promise(term: u64, to: &str) -> Ask {
    Ask::Promise {
        machine: "m".into(),
        token: "one".into(),
        term,
        to: to.into(),
        begin: false,
        silent: false,
        knows: (0, 0),
        only_asks: false,
        has: None,
    }
}

/// A server comes back, its keeper before its worker: what it claimed then, nobody would run, and it would keep the other server
/// from it. The keeper whose worker listens claims, though it is second in line; the first does so too once its worker is there.
#[test]
fn a_keeper_claims_only_while_its_worker_listens() {
    let root = Root::default();
    let options = ["--half-mb", "2", "--closed-ms", "100", "--started-ms", "0"];
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    let monitor = cluster.begin("one");
    cluster.goes_on("the beginning");
    let mut watch = cluster.client(2).watch().unwrap();
    monitor.kill();
    cluster.servers[0].lock().unwrap().kill();
    let start = Instant::now();
    let gone = watch.hear().unwrap();
    assert_eq!((gone.machine.as_str(), gone.term), ("m", 2));
    assert!(start.elapsed() < ms(3000), "{:?}", start.elapsed());
    let state = cluster.client(1).state().unwrap();
    assert_eq!(
        state[0].promised_to, "c",
        "the first in line claimed nothing"
    );
    // Its worker is gone, and the claim waits for a monitor for nothing. The other one's comes.
    drop(watch);
    cluster.servers[2].lock().unwrap().kill();
    cluster.start(0);
    sleep(ms(300));
    let state = cluster.client(1).state().unwrap();
    assert_eq!(state[0].promised_to, "c", "nobody listens, nobody claims");
    assert!(cluster.client(0).watch().is_ok());
}

/// A monitor on the server `on`, which is only this connection to one keeper, and is heard. That one is told of these `keepers`.
fn opens(
    cluster: &Cluster,
    image: &Image,
    keepers: &[Keeper],
    server: usize,
    on: &str,
    term: u64,
) -> TcpStream {
    let open = Open {
        machine: "m".into(),
        token: "one".into(),
        term,
        on: on.into(),
        keepers: Set::of(keepers),
        memory: image.memory_runs(),
        disks: image.disks(),
    };
    let mut stream = call(&cluster.at(server), &says(Kind::Open, 0, &open)).unwrap();
    assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Opened);
    stream
}

/// The machine begins on a, with such a monitor, and has one save, of which `not_a` lacks the copy. b is told of the keepers as
/// `b_knows` them.
fn by_hand(cluster: &Cluster, b_knows: &[Keeper], not_a: bool) -> (Image, At, [TcpStream; 3]) {
    let mut image = Image::new(PAGES, SECTORS);
    let keepers = cluster.keepers();
    let begin = Begin {
        token: "one".into(),
        keepers: keepers.clone(),
    };
    let term = cluster.client(0).claim("m", Some(begin), ms(5000));
    let term = term.unwrap().term;
    let mut streams = [0, 1, 2].map(|server| {
        let keepers = if server == 1 { b_knows } else { &keepers };
        opens(cluster, &image, keepers, server, "a", term)
    });
    for stream in &mut streams {
        image.pieces(|piece| send(stream, &piece)).unwrap();
    }
    let at = At { term, save: 2 };
    let save = image.save(at, At { term, save: 1 }, 0, 3, 3, &mut Dice(7));
    for stream in &mut streams[usize::from(not_a)..] {
        send(stream, &save).unwrap();
        send(stream, &frame_of_whole(at)).unwrap();
        assert_eq!(receive(stream).unwrap().0.kind, Kind::Have);
    }
    (image, at, streams)
}

/// The monitor on a ends, and b lacks its last save: whoever claims the machine there has to fetch it.
fn b_is_behind(cluster: &Cluster, b_knows: &[Keeper]) -> Image {
    let (mut image, last, mut streams) = by_hand(cluster, b_knows, false);
    let at = At { save: 3, ..last };
    let save = image.save(at, last, 0, 3, 3, &mut Dice(8));
    for server in [0, 2] {
        send(&mut streams[server], &save).unwrap();
        assert_eq!(receive(&mut streams[server]).unwrap().0.kind, Kind::Have);
    }
    image
}

/// A way to the keeper at `to` on which an answer waits for `holds`, which is given the question. `over`: whoever asked has the
/// answer, or wants none any more.
fn between(
    to: String,
    holds: impl Fn(&[u8]) + Send + Sync + 'static,
    over: impl Fn() + Send + Sync + 'static,
) -> String {
    // What a keeper says to prove itself comes before any answer.
    const PROOF: u64 = 4 + 32 + 32;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap().to_string();
    let does = Arc::new((holds, over));
    spawn(move || {
        for mut asks in listener.incoming().flatten() {
            let Ok(mut answers) = TcpStream::connect(&to) else {
                continue;
            };
            let question = Arc::<Mutex<Vec<u8>>>::default();
            let (mut from, mut into) = (asks.try_clone().unwrap(), answers.try_clone().unwrap());
            let (said, of) = (question.clone(), does.clone());
            spawn(move || {
                let mut part = [0; 4096];
                while let Ok(length @ 1..) = from.read(&mut part) {
                    said.lock().unwrap().extend_from_slice(&part[..length]);
                    if into.write_all(&part[..length]).is_err() {
                        break;
                    }
                }
                let _ = into.shutdown(Shutdown::Both);
                (of.1)();
            });
            let of = does.clone();
            spawn(move || {
                let mut first = [0; 1];
                let _ = std::io::copy(&mut (&mut answers).take(PROOF), &mut asks);
                if answers.read_exact(&mut first).is_ok() {
                    let question = question.lock().unwrap().clone();
                    (of.0)(&question);
                    let _ = asks.write_all(&first);
                    let _ = std::io::copy(&mut answers, &mut asks);
                }
                let _ = asks.shutdown(Shutdown::Both);
            });
        }
    });
    at
}

fn is_fetch(question: &[u8]) -> bool {
    question.windows(7).any(|word| word == b"\"fetch\"")
}

fn until(what: &str, is_so: impl Fn() -> bool) {
    let start = Instant::now();
    while !is_so() {
        assert!(start.elapsed() < ms(15_000), "never {what}");
        sleep(ms(1));
    }
}

/// b claims the machine, and what it has to fetch for that takes longer than its turn. c goes on meanwhile, and b does not take
/// the machine back from there.
#[test]
fn a_claim_that_takes_longer_than_its_turn_leaves_the_machine_where_it_is() {
    let root = Root::default();
    let options = ["--half-mb", "2", "--started-ms", "0", "--taken-ms", "1000"];
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    let fetches = Arc::new((AtomicBool::new(false), AtomicBool::new(false)));
    let mut b_knows = cluster.keepers();
    let of = fetches.clone();
    let holds = move |question: &[u8]| {
        if is_fetch(question) {
            of.0.store(true, Ordering::Release);
            while !of.1.load(Ordering::Acquire) {
                sleep(ms(1));
            }
        }
    };
    b_knows[2].at = between(cluster.at(2), holds, || ());
    let image = b_is_behind(&cluster, &b_knows);
    cluster.servers[0].lock().unwrap().kill();
    let b = cluster.client(1);
    let claim = spawn(move || b.claim("m", None, ms(30_000)));
    until("b fetches", || fetches.0.load(Ordering::Acquire));

    let gone = cluster.client(2).watch().unwrap().hear().unwrap();
    let claimed = cluster.client(2).claim("m", None, ms(5000)).unwrap();
    assert_eq!((gone.term, claimed.term), (3, 3));
    let keepers = cluster.keepers();
    let _streams = [1, 2].map(|server| {
        let mut stream = opens(&cluster, &image, &keepers, server, "c", 3);
        send(&mut stream, &frame(Kind::Beat, 3, &[])).unwrap();
        stream
    });
    fetches.1.store(true, Ordering::Release);
    let claim = claim.join().unwrap().map(|claimed| claimed.term);
    assert!(claim.is_err(), "b took it back: {claim:?}");
    for server in [1, 2] {
        let state = &cluster.client(server).state().unwrap()[0];
        let promised = (state.promised, state.promised_to.as_str());
        assert_eq!((promised, state.connected), ((3, "c"), true));
    }
}

/// c promised a later term than the others know, and says so only once a, which is enough, promised b the one it asked for. c
/// would refuse a monitor of that term, so none is to be started.
#[test]
fn a_refusal_that_comes_after_enough_promised_counts_too() {
    let root = Root::default();
    let options = ["--half-mb", "2", "--started-ms", "0"];
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    let fetching = Arc::new(AtomicBool::new(false));
    let heard = Arc::new(AtomicUsize::new(0));
    let mut b_knows = cluster.keepers();
    let (of, c_said) = (fetching.clone(), heard.clone());
    // Asked whether it would, and then to do it: b has both answers before it has what it fetches.
    let holds = move |question: &[u8]| {
        if is_fetch(question) {
            of.store(true, Ordering::Release);
            until("b hears c", || c_said.load(Ordering::Acquire) >= 2);
        }
    };
    b_knows[0].at = between(cluster.at(0), holds, || ());
    let holds = move |_: &[u8]| until("b fetches", || fetching.load(Ordering::Acquire));
    let over = move || {
        heard.fetch_add(1, Ordering::AcqRel);
    };
    b_knows[2].at = between(cluster.at(2), holds, over);
    let image = b_is_behind(&cluster, &b_knows);
    assert_eq!(ask(&cluster.at(2), &promise(40, "a")).0, Kind::Answer);

    let claimed = cluster.client(1).claim("m", None, ms(30_000)).unwrap();
    assert!(claimed.term > 40, "claimed in term {}", claimed.term);
    assert_eq!(claimed.at.save, 3);
    opens(&cluster, &image, &b_knows, 2, "b", claimed.term);
}

/// a is gone, and b, the first in line, came back a moment ago: it has the machine as it was before, and not the saves since.
/// c has all of it, and goes first, instead of standing by while b gets a whole copy. If no worker listens on c, b does go on,
/// from all that c has.
fn b_is_far_behind(c_listens: bool) {
    let root = Root::default();
    let options = ["--half-mb", "2", "--started-ms", "0", "--line-ms", "400"];
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    let (mut image, last, mut streams) = by_hand(&cluster, &cluster.keepers(), false);
    let at = At { save: 3, ..last };
    for server in [0, 2] {
        // Whoever gets a copy anew has no save before it at hand.
        image
            .pieces(|piece| send(&mut streams[server], &piece))
            .unwrap();
    }
    let save = image.save(at, last, 0, 3, 3, &mut Dice(8));
    for server in [0, 2] {
        send(&mut streams[server], &save).unwrap();
        send(&mut streams[server], &frame_of_whole(at)).unwrap();
        assert_eq!(receive(&mut streams[server]).unwrap().0.kind, Kind::Have);
    }
    // The monitor is heard by all until somebody listens on both.
    let listen = Arc::new(AtomicBool::new(false));
    let of = listen.clone();
    let speaks = spawn(move || {
        while !of.load(Ordering::Acquire) {
            for stream in &mut streams {
                send(stream, &frame(Kind::Beat, at.save, &[])).unwrap();
            }
            sleep(ms(20));
        }
        streams
    });
    let mut on_b = cluster.client(1).watch().unwrap();
    let mut on_c = c_listens.then(|| cluster.client(2).watch().unwrap());
    cluster.servers[0].lock().unwrap().kill();
    listen.store(true, Ordering::Release);
    let _streams = speaks.join().unwrap();
    let start = Instant::now();

    let promised = || cluster.client(1).state().unwrap()[0].promised;
    until("claimed", || promised() > last.term);
    let gone = on_c.as_mut().unwrap_or(&mut on_b).hear().unwrap();
    // b lets c go first for 1050 ms, from 250 ms on.
    assert!(start.elapsed() < ms(4000), "{:?}", start.elapsed());
    assert_eq!((gone.term, gone.at), (last.term + 1, at));
    let to = cluster.client(1).state().unwrap()[0].promised_to.clone();
    assert_eq!(to, if c_listens { "c" } else { "b" });
    let log = std::fs::read_to_string(root.path().join("b/log")).unwrap();
    assert_eq!(log.contains("fetched up to"), !c_listens, "{log}");
    assert!(log.contains("c has all of it, and may go first"), "{log}");
}

#[test]
fn whoever_has_all_of_it_goes_first() {
    b_is_far_behind(true);
}

#[test]
fn one_that_lacks_much_goes_on_if_nobody_else_does() {
    b_is_far_behind(false);
}

/// A server goes down just as it goes on with a machine, before its monitor says a word: with `opened`, one did open the machine,
/// and nobody closed its connection. The others don't wait for it as long as for a server that is getting the machine ready, also
/// if the first of them has no copy of the machine yet.
fn goes_down_before_it_speaks(opened: bool, all_have_it: bool) {
    let root = Root::default();
    let options = ["--half-mb", "2", "--started-ms", "0", "--closed-ms", "5000"];
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    let keepers = cluster.keepers();
    let (image, _, streams) = by_hand(&cluster, &keepers, !all_have_it);
    let mut watch = cluster.client(2).watch().unwrap();
    drop(streams);

    let claimed = cluster.client(1).claim("m", None, ms(5000)).unwrap();
    let opens = |server| opens(&cluster, &image, &keepers, server, "b", claimed.term);
    let _streams = opened.then(|| [0, 2].map(opens));
    let promised = |server: usize| {
        let state = &cluster.client(server).state().unwrap()[0];
        (state.promised, state.promised_to.clone())
    };
    sleep(ms(2500));
    for server in 0..3 {
        assert_eq!(promised(server), (2, "b".into()), "it is still there");
    }
    let start = Instant::now();
    cluster.servers[1].lock().unwrap().kill();
    let gone = watch.hear().unwrap();
    let took = start.elapsed();
    assert!(took < ms(3000), "{took:?}");
    assert_eq!((gone.machine.as_str(), gone.term), ("m", 3));
    assert_eq!(promised(0), (3, "c".into()));
}

#[test]
fn a_server_that_goes_down_as_it_takes_a_machine_is_not_waited_for() {
    goes_down_before_it_speaks(false, true);
}

#[test]
fn nor_is_one_whose_monitor_opened_it() {
    goes_down_before_it_speaks(true, true);
}

#[test]
fn nor_while_a_keeper_has_no_copy_yet() {
    goes_down_before_it_speaks(false, false);
}

/// A machine begins to be protected, and its monitor says nothing for long while the first copy of it is under way. No keeper
/// has anything to go on from yet: none claims it, and its monitor is not turned away for that.
#[test]
fn a_machine_that_no_keeper_has_yet_is_claimed_by_none() {
    let root = Root::default();
    let options = ["--half-mb", "2", "--started-ms", "0", "--taken-ms", "100"];
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    let _workers = [0, 1, 2].map(|server| cluster.client(server).watch().unwrap());
    let begin = Begin {
        token: "one".into(),
        keepers: cluster.keepers(),
    };
    let claimed = cluster.client(0).claim("m", Some(begin), ms(5000)).unwrap();
    let image = Image::new(PAGES, SECTORS);
    let open = Open {
        machine: "m".into(),
        token: "one".into(),
        term: claimed.term,
        on: "a".into(),
        keepers: Set::of(&cluster.keepers()),
        memory: image.memory_runs(),
        disks: image.disks(),
    };
    let begins = Piece {
        disk: 0,
        first: 0,
        count: 1,
        data: None,
    };
    let mut streams = [0, 1, 2].map(|server| {
        let mut stream = call(&cluster.at(server), &says(Kind::Open, 0, &open)).unwrap();
        assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Opened);
        send(&mut stream, &frame(Kind::Beat, 0, &[])).unwrap();
        send(&mut stream, &begins.frame(Kind::Pages)).unwrap();
        stream
    });
    sleep(ms(1500));
    for (server, stream) in streams.iter_mut().enumerate() {
        send(stream, &frame(Kind::Beat, 0, &[])).unwrap();
        stream.set_read_timeout(Some(ms(100))).unwrap();
        let said = receive(stream).map(|(head, _)| head.kind);
        let silent = said.is_err_and(|error| error.kind() == std::io::ErrorKind::WouldBlock);
        assert!(silent, "keeper {server} ends the connection");
        let state = &cluster.client(server).state().unwrap()[0];
        assert_eq!((state.promised, state.promised_to.as_str()), (1, "a"));
    }
}

/// Every server loses its power just after a machine began to be protected: two keepers have it whole, and the one of its own
/// server, back first, not yet. Whether nothing was ever confirmed is never for one keeper to say.
#[test]
fn that_nothing_was_confirmed_is_said_by_two_keepers_or_not_at_all() {
    use virtax_keeper::client::Nothing;
    let root = Root::default();
    let never = "600000";
    let mut options = vec!["--half-mb", "2"];
    for time in ["--silence-ms", "--closed-ms", "--taken-ms", "--started-ms"] {
        options.extend([time, never]);
    }
    let cluster = Servers::new(root.path(), &options);
    let restart = |servers: &[usize]| {
        (0..3).for_each(|server| cluster.servers[server].lock().unwrap().kill());
        servers.iter().for_each(|server| cluster.start(*server));
    };
    let claim = || cluster.client(0).claim("m", None, ms(10_000));
    (0..3).for_each(|server| cluster.start(server));
    let begin = Begin {
        token: "one".into(),
        keepers: cluster.keepers(),
    };
    let claimed = cluster.client(0).claim("m", Some(begin), ms(5000)).unwrap();
    restart(&[0]);
    let alone = claim().unwrap_err();
    assert!(!alone.is::<Nothing>(), "one says it alone: {alone:#}");
    cluster.start(1);
    let two = claim().unwrap_err();
    assert!(two.is::<Nothing>(), "two do not say it: {two:#}");

    // Now the other two get all of it, and a save that is not open.
    let term = cluster.client(0).state().unwrap()[0]
        .promised
        .max(claimed.term)
        + 1;
    restart(&[1, 2]);
    let mut dice = Dice(7);
    let mut image = Image::new(PAGES, SECTORS);
    let open = Open {
        machine: "m".into(),
        token: "one".into(),
        term,
        on: "a".into(),
        keepers: Set::of(&cluster.keepers()),
        memory: image.memory_runs(),
        disks: image.disks(),
    };
    let mut streams = [1, 2].map(|server| {
        let promised = ask(&cluster.at(server), &promise(term, "a"));
        assert_eq!(promised.0, Kind::Answer);
        let mut stream = call(&cluster.at(server), &says(Kind::Open, 0, &open)).unwrap();
        assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Opened);
        image.pieces(|piece| send(&mut stream, &piece)).unwrap();
        stream
    });
    let at = At { term, save: 9 };
    let save = image.save(at, At { term, save: 8 }, 0, 3, 3, &mut dice);
    for stream in &mut streams {
        send(stream, &save).unwrap();
        send(stream, &frame_of_whole(at)).unwrap();
        assert_eq!(receive(stream).unwrap().0.kind, Kind::Have);
    }
    restart(&[0]);
    for _ in 0..3 {
        let alone = claim().unwrap_err();
        assert!(!alone.is::<Nothing>(), "one says it alone: {alone:#}");
    }
    cluster.start(2);
    assert_eq!(claim().unwrap().at, at, "what was confirmed is gone");
}

/// A monitor has a save confirmed by the two other keepers, and dies before its own server's keeper hears of it. That one is
/// asked again: what it said before is no answer any more.
#[test]
fn what_a_claim_was_answered_is_not_said_again() {
    let root = Root::default();
    let never = "600000";
    let mut options = vec!["--half-mb", "2"];
    for time in ["--silence-ms", "--closed-ms", "--taken-ms", "--started-ms"] {
        options.extend([time, never]);
    }
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    let first = cluster.begin("one");
    cluster.goes_on("the beginning");
    // On a busy computer one of them may be at a full copy still, or again, and that ends with a save.
    while !(0..3).all(|server| cluster.is_whole(server)) {
        sleep(ms(5));
    }
    // All three have its last save.
    first.quiet.store(true, Ordering::Release);
    sleep(ms(50));
    let last = first.now.lock().unwrap().at.save;
    let start = Instant::now();
    while (0..3).any(|server| first.have[server].load(Ordering::Acquire) < last) {
        assert!(start.elapsed() < ms(20_000), "they do not have it");
        sleep(ms(5));
    }
    first.kill();
    let claim = || cluster.client(0).claim("m", None, ms(10_000)).unwrap();
    let claimed = claim();
    let mut image = Image::read(&claimed.dir);
    let at = At {
        term: claimed.term,
        save: claimed.at.save + 1,
    };
    let save = image.save(at, claimed.at, 0, 3, 3, &mut Dice(7));
    let open = Open {
        machine: "m".into(),
        token: "one".into(),
        term: claimed.term,
        on: "a".into(),
        keepers: claimed.keepers.clone(),
        memory: image.memory_runs(),
        disks: image.disks(),
    };
    for server in [1, 2] {
        let mut stream = call(&cluster.at(server), &says(Kind::Open, 0, &open)).unwrap();
        let (_, body) = receive(&mut stream).unwrap();
        assert_eq!(said::<Opened>(&body).unwrap().newest, Some(claimed.at));
        send(&mut stream, &save).unwrap();
        assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Have);
    }
    let again = claim();
    assert_eq!(again.at, at, "what was confirmed is gone");
    assert!(again.term > claimed.term);
    assert!(Image::read(&again.dir) == image);
}

/// The disks of two keepers are nearly full. The machine waits, since one keeper confirms nothing. But nobody takes its server for
/// dead, and nobody gives up what was confirmed: whoever claims it goes on from there, and once there is room it runs on.
#[test]
fn keepers_without_room_have_what_they_have_and_hear_the_monitor() {
    let root = Root::default();
    // Longer than a busy computer takes, and shorter than this test looks on.
    let mut options = vec!["--half-mb", "2"];
    for time in ["--silence-ms", "--closed-ms", "--started-ms"] {
        options.extend([time, "1500"]);
    }
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    cluster.works();
    cluster.begin("one");
    cluster.goes_on("the beginning");
    let is_full = |server: usize, full: bool| {
        let start = Instant::now();
        while !cluster.client(server).state().unwrap()[0].whole {
            assert!(start.elapsed() < ms(10_000), "it never has a copy");
            sleep(ms(5));
        }
        let mut server = cluster.servers[server].lock().unwrap();
        server.kill();
        server.options.truncate(8);
        if full {
            let more_than_there_is = ["--room-mb".to_owned(), "1000000000".to_owned()];
            server.options.extend(more_than_there_is);
        }
        server.start();
        server.wait();
    };
    is_full(1, true);
    cluster.goes_on("the disk of one keeper is full");
    is_full(2, true);
    sleep(ms(1000));
    let before = *cluster.world.confirmed.lock().unwrap();
    sleep(ms(2500));
    assert_eq!(*cluster.world.confirmed.lock().unwrap(), before);
    for server in [1, 2] {
        let state = &cluster.client(server).state().unwrap()[0];
        assert!(
            state.whole && state.full && state.connected,
            "keeper {server}: {state:?}"
        );
        assert_eq!(state.promised, 1, "its server was taken for dead");
    }

    // Now that server does go down. What the two full ones have is all that was ever confirmed.
    cluster.up[0].store(false, Ordering::Release);
    cluster.servers[0].lock().unwrap().kill();
    cluster.kill_monitors(0);
    let start = Instant::now();
    while cluster.running().is_none() {
        assert!(start.elapsed() < ms(10_000), "nobody goes on");
        sleep(ms(5));
    }
    is_full(1, false);
    is_full(2, false);
    cluster.goes_on("there is room again");
}

/// Two forgot the machine, and the third was not told, as one that was only about to become a keeper: it refuses the machine as
/// it is protected next, until what it has is cleared. What it has of that next protection cannot be.
#[test]
fn what_a_keeper_has_of_an_earlier_protection_is_cleared_and_nothing_else() {
    let root = Root::default();
    let cluster = Servers::new(root.path(), &["--half-mb", "2"]);
    (0..3).for_each(|server| cluster.start(server));
    cluster.world.begins_anew();
    let monitor = cluster.begin("one");
    let third = cluster.client(2);
    let has = |token: &str| {
        let state = third.state().unwrap();
        let known_as = virtax_keeper::wire::known_as(token);
        state.iter().any(|it| it.whole && it.known_as == known_as)
    };
    let until = |what: &str, holds: &dyn Fn() -> bool| {
        let start = Instant::now();
        while !holds() {
            assert!(start.elapsed() < ms(10_000), "{what}");
            sleep(ms(5));
        }
    };
    until("the third has it whole", &|| has("one"));
    let clear = |token: &str| third.clear("m", &virtax_keeper::wire::known_as(token));
    assert!(clear("two").is_err(), "it has it under another token");
    assert!(has("one"));
    monitor.kill();
    clear("one").unwrap();
    assert!(third.state().unwrap().is_empty());
    clear("one").unwrap();

    cluster.world.begins_anew();
    let _monitor = cluster.begin("two");
    until("it takes it as it is protected now", &|| has("two"));
    assert!(clear("one").is_err(), "a late word changes nothing");
    assert!(has("two"));
}

/// The end of being kept, on three keepers of which some are away: nobody goes on from what is over, and nobody takes for over
/// what goes on.
#[test]
fn a_machine_that_was_forgotten_never_comes_back_unless_its_monitor_goes_on() {
    let root = Root::default();
    // Only this test's workers claim.
    let never = "600000";
    let options = [
        "--half-mb",
        "2",
        "--silence-ms",
        never,
        "--closed-ms",
        never,
        "--taken-ms",
        never,
        "--started-ms",
        never,
    ];
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    let kill = |server: usize| cluster.servers[server].lock().unwrap().kill();
    let claim = |server: usize| cluster.client(server).claim("m", None, ms(10_000));
    let is_over = |server: usize| {
        claim(server)
            .unwrap_err()
            .is::<virtax_keeper::client::Dropped>()
    };
    let kept = |server: usize| !cluster.client(server).state().unwrap().is_empty();
    let forget = |server: usize, token: &str, at: At| {
        let (machine, token) = ("m".to_owned(), token.to_owned());
        let (kind, body) = ask(&cluster.at(server), &Ask::Forget { machine, token, at });
        match kind {
            Kind::Refused => "refused",
            _ => match said::<Answer>(&body).unwrap() {
                Answer::Dropped => "dropped",
                _ => "no",
            },
        }
    };
    // The last save, confirmed by all that are there.
    let last = |monitor: &Monitor| {
        monitor.quiet.store(true, Ordering::Release);
        let at = monitor.now.lock().unwrap().at;
        let start = Instant::now();
        while monitor.confirmed() < at.save {
            assert!(
                start.elapsed() < ms(5000),
                "the last save is not confirmed: {at:?}, they have {:?}",
                monitor.have
            );
            sleep(ms(1));
        }
        at
    };
    let again = |token: &str| {
        cluster.world.begins_anew();
        let monitor = cluster.begin(token);
        cluster.goes_on("a beginning");
        monitor
    };

    // Only one keeper heard that it is over. The monitor goes on, and so does whoever claims it.
    let monitor = again("one");
    let at = last(&monitor);
    kill(1);
    kill(2);
    assert_eq!(forget(0, "one", at), "dropped");
    cluster.start(1);
    monitor.quiet.store(false, Ordering::Release);
    cluster.goes_on("one keeper forgot it");
    cluster.start(2);
    kill(0);
    cluster.goes_on("the one that forgot it is away");
    cluster.start(0);
    cluster.goes_on("it is back");
    monitor.kill();
    cluster.run(0);
    cluster.goes_on("a claim on the server whose keeper forgot it");

    // An earlier term cannot end what a later one runs.
    assert_eq!(forget(1, "one", at), "refused");
    let monitor = cluster.monitors.lock().unwrap().last().unwrap().clone();

    // Two keepers heard it, and one of them was killed right after it said so. The third was away.
    let at = last(&monitor);
    kill(2);
    monitor.kill();
    assert_eq!(forget(0, "one", at), "dropped");
    kill(0);
    assert_eq!(forget(1, "one", at), "dropped");
    kill(1);
    (0..3).for_each(|server| cluster.start(server));
    assert!(!kept(0) && !kept(1) && kept(2));
    kill(1);
    assert!(is_over(2), "the one that was away goes on");
    assert!(!kept(2) && is_over(2) && is_over(0));
    // Whoever still runs it is refused.
    let open = |token: &str, term| Open {
        machine: "m".into(),
        token: token.into(),
        term,
        on: "a".into(),
        keepers: Set::of(&cluster.keepers()),
        memory: Vec::new(),
        disks: Vec::new(),
    };
    let opens = |server: usize, token: &str, term| {
        let first = says(Kind::Open, 0, &open(token, term));
        let mut stream = call(&cluster.at(server), &first).unwrap();
        (receive(&mut stream).unwrap().0.kind, stream)
    };
    assert_eq!(opens(2, "one", at.term).0, Kind::Refused);
    cluster.start(1);

    // It is kept again, ends, and its worker drops it while one keeper is away.
    let monitor = again("two");
    assert_eq!(opens(1, "one", at.term).0, Kind::Refused);
    let at = last(&monitor);
    monitor.kill();
    kill(2);
    for server in 0..2 {
        let (kind, mut stream) = opens(server, "two", at.term);
        assert_eq!(kind, Kind::Opened);
        send(&mut stream, &frame(Kind::End, at.save, &[])).unwrap();
        let (head, _) = receive(&mut stream).unwrap();
        assert_eq!((head.kind, head.number), (Kind::End, at.save));
    }
    kill(1);
    assert!(
        cluster.client(0).forget("m").is_err(),
        "one keeper is not enough"
    );
    cluster.start(1);
    cluster.client(0).forget("m").unwrap();
    kill(1);
    cluster.start(2);
    assert!(is_over(2) && is_over(0));
    // The first keeper tells those that were away.
    cluster.start(1);
    sleep(ms(5500));
    kill(0);
    kill(2);
    assert!(is_over(1));
    cluster.start(0);
    cluster.start(2);

    // One keeper heard it, and somebody claims before the monitor goes on: it is over, for the monitor too.
    let monitor = again("three");
    let at = last(&monitor);
    kill(2);
    assert_eq!(forget(0, "three", at), "dropped");
    assert!(is_over(1));
    cluster.start(2);
    let start = Instant::now();
    while !monitor.over() {
        assert!(start.elapsed() < ms(5000), "the monitor goes on");
        sleep(ms(5));
    }
    again("four").kill();

    // A claim found it over, but no second keeper noted that, and the claim's server was gone. The two others go on, and the
    // first follows them again.
    let monitor = again("five");
    last(&monitor);
    monitor.kill();
    let promise = Ask::Promise {
        machine: "m".into(),
        token: "five".into(),
        term: 2,
        to: "a".into(),
        begin: false,
        silent: false,
        knows: (0, 0),
        only_asks: false,
        has: None,
    };
    assert_eq!(ask(&cluster.at(1), &promise).0, Kind::Answer);
    let of_the_claim = At {
        term: 2,
        save: u64::MAX,
    };
    assert_eq!(forget(0, "five", of_the_claim), "dropped");
    kill(0);
    cluster.run(1);
    cluster.goes_on("a claim by the two that did not note it");
    cluster.start(0);
    let whole = |server: usize, what: &str| {
        let start = Instant::now();
        let is_whole = || {
            let state = cluster.client(server).state().unwrap();
            state.iter().any(|it| it.whole)
        };
        while !is_whole() {
            assert!(start.elapsed() < ms(5000), "{what}");
            sleep(ms(5));
        }
    };
    whole(0, "the one that noted it refuses the monitor");
    let monitor = cluster.monitors.lock().unwrap().last().unwrap().clone();
    assert!(!monitor.over());

    // Only this keeper noted that it is over, and a late word of the monitor's changes nothing about that.
    let at = last(&monitor);
    monitor.kill();
    kill(1);
    kill(2);
    assert!(cluster.client(0).forget("m").is_err());
    let error = claim(0).unwrap_err();
    assert!(
        !error.is::<virtax_keeper::client::Dropped>(),
        "the other two would go on"
    );
    assert_eq!(forget(0, "five", at), "dropped");
    assert!(cluster.client(0).forget("m").is_err(), "one is not enough");
    cluster.start(1);
    assert!(is_over(0));
    cluster.start(2);
    cluster.client(0).forget("m").unwrap();
    sleep(ms(5500));

    // A keeper that was away as it began to be kept again joins the others.
    kill(2);
    let monitor = again("six");
    cluster.start(2);
    whole(2, "the one that was away is never a keeper again");
    monitor.kill();

    // It does not begin anew while the two others could go on with what was before.
    kill(1);
    kill(2);
    let begin = Begin {
        token: "seven".into(),
        keepers: cluster.keepers(),
    };
    let error = cluster.client(0).claim("m", Some(begin), ms(10_000));
    let error = format!("{:#}", error.unwrap_err());
    assert!(error.contains("only this keeper has noted"), "{error}");
    cluster.start(1);
    cluster.start(2);
    again("seven").kill();
}

/// What a keeper lost it does not say it never had, however often it starts and whoever spoke to it since.
#[test]
fn a_keeper_that_lost_what_it_had_promises_nothing_until_it_is_whole() {
    let root = Root::default();
    let never = "600000";
    let options = [
        "--silence-ms",
        never,
        "--closed-ms",
        never,
        "--taken-ms",
        never,
        "--started-ms",
        never,
    ];
    let cluster = Servers::new(root.path(), &options);
    (0..3).for_each(|server| cluster.start(server));
    let monitor = cluster.begin("one");
    cluster.goes_on("the beginning");
    let start = Instant::now();
    // Its files are laid up to where its last copy was whole, however late that was. The journal has what is newer.
    let data = cluster.servers[1].lock().unwrap().dir.join("data/m");
    let laid = || {
        let states = ["state-0", "state-1"].map(|name| {
            let bytes = std::fs::read(data.join(name)).ok()?;
            Some(Head::read(bytes.get(..HEAD)?.try_into().ok()?).ok()?.number)
        });
        states.into_iter().flatten().max()
    };
    while laid().is_none_or(|laid| monitor.have[1].load(Ordering::Acquire) < laid + 40) {
        assert!(start.elapsed() < ms(20_000));
        sleep(ms(5));
    }
    monitor.kill();
    sleep(ms(50));
    let kill = |server: usize| cluster.servers[server].lock().unwrap().kill();
    let promises = |term| {
        let (_, body) = ask(&cluster.at(1), &promise(term, "c"));
        match said::<Answer>(&body).unwrap() {
            Answer::Promised { newest, .. } => Some(newest),
            _ => None,
        }
    };
    // A monitor opens it, and gets as far as the first piece of a full copy.
    let begins_a_copy = |term| {
        let maps = || -> Vec<String> {
            let names = std::fs::read_dir(&data).into_iter().flatten();
            names
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .filter(|name| name.starts_with("map-0."))
                .collect()
        };
        let before = maps();
        let image = Image::new(PAGES, SECTORS);
        let open = Open {
            machine: "m".into(),
            token: "one".into(),
            term,
            on: "a".into(),
            keepers: Set::of(&cluster.keepers()),
            memory: image.memory_runs(),
            disks: image.disks(),
        };
        let piece = Piece {
            disk: 0,
            first: 0,
            count: 1,
            data: None,
        };
        let mut stream = call(&cluster.at(1), &says(Kind::Open, 0, &open)).unwrap();
        assert_eq!(receive(&mut stream).unwrap().0.kind, Kind::Opened);
        send(&mut stream, &piece.frame(Kind::Pages)).unwrap();
        let start = Instant::now();
        while maps().iter().all(|name| before.contains(name)) {
            assert!(start.elapsed() < ms(30_000), "no copy begins");
            sleep(ms(5));
        }
        stream
    };

    // Its journal rots in the middle: all but the newest save.
    kill(1);
    let path = data.join("journal-0");
    let mut journal = std::fs::read(&path).unwrap();
    let saves: Vec<(u64, usize)> = (0..journal.len())
        .step_by(4096)
        .filter_map(|at| {
            let head = Head::read(journal[at..at + HEAD].try_into().unwrap()).ok()?;
            Some((head.number, at))
        })
        .collect();
    let newest = saves.iter().max().unwrap().0;
    for (_, at) in saves.iter().filter(|(number, _)| *number != newest) {
        journal[at + 100] ^= 1;
    }
    std::fs::write(&path, journal).unwrap();
    cluster.start(1);
    assert_eq!(promises(5), None);
    drop(begins_a_copy(5));
    kill(1);
    cluster.start(1);
    assert_eq!(promises(6), None, "the damage is forgotten");

    // Its whole disk is another one.
    kill(1);
    std::fs::remove_dir_all(&data).unwrap();
    cluster.start(1);
    assert_eq!(promises(7), None);
    let copying = begins_a_copy(7);
    assert_eq!(promises(8), None, "it says that it never had anything");
    drop(copying);
    kill(1);
    cluster.start(1);
    assert_eq!(promises(9), None, "it forgot that it does not know");
}

/// A keeper whose files failed has the machine again once they no longer do, without being started again, and until then
/// says nothing of it.
#[test]
fn a_machine_that_was_given_up_comes_back_with_a_full_copy() {
    let root = Root::default();
    let options = ["--half-mb", "1", "--started-ms", "600000"];
    let mut server = Server::new(root.path(), "a", free_port(), &options);
    server.start();
    server.wait();
    let mut image = Image::new(1024, SECTORS);
    let mut dice = Dice(3);
    let open = Open {
        machine: "m".into(),
        token: "one".into(),
        term: 4,
        on: "b".into(),
        keepers: Set::of(&[Keeper {
            name: "a".into(),
            at: server.at.clone(),
        }]),
        memory: image.memory_runs(),
        disks: image.disks(),
    };
    let opens = || -> anyhow::Result<(TcpStream, Option<At>)> {
        let mut stream = call(&server.at, &says(Kind::Open, 0, &open))?;
        let (head, body) = receive(&mut stream)?;
        assert_eq!(head.kind, Kind::Opened);
        Ok((stream, said::<Opened>(&body)?.newest))
    };
    let number = |save| At { term: 4, save };
    let copy = |stream: &mut TcpStream, image: &mut Image, save: u64, dice: &mut Dice| {
        image.pieces(|piece| send(stream, &piece)).unwrap();
        let frame = image.save(number(save), number(save - 1), 0, 3, 3, dice);
        send(stream, &frame).unwrap();
        send(stream, &frame_of_whole(number(save))).unwrap();
        assert_eq!(receive(stream).unwrap().0.kind, Kind::Have);
    };
    let promises = |term| {
        let (kind, body) = ask(&server.at, &promise(term, "c"));
        (kind, said::<Answer>(&body).ok())
    };
    let (mut stream, _) = opens().unwrap();
    copy(&mut stream, &mut image, 1, &mut dice);

    // A save larger than a half has a file of its own, which cannot be made.
    let in_the_way = server.dir.join("data/m/journal-2");
    std::fs::create_dir(&in_the_way).unwrap();
    let large = image.save(number(2), number(1), 0, 3000, 64, &mut dice);
    send(&mut stream, &large).unwrap();
    assert!(receive(&mut stream).is_err());
    assert!(opens().is_err(), "it is left alone for a while");
    assert!(matches!(promises(5), (_, Some(Answer::No { .. }))));
    std::fs::remove_dir(&in_the_way).unwrap();

    let start = Instant::now();
    let (mut stream, newest) = loop {
        match opens() {
            Ok(opened) => break opened,
            Err(_) => assert!(start.elapsed() < ms(15_000), "it never comes back"),
        }
        sleep(ms(50));
    };
    assert_eq!(newest, None);
    let (_, answer) = promises(5);
    let Some(Answer::No { why }) = answer else {
        panic!("{answer:?}")
    };
    assert!(why.contains("lost"), "{why}");
    copy(&mut stream, &mut image, 3, &mut dice);
    drop(stream);
    assert_eq!(promises(4).0, Kind::Refused, "what it promised holds");
    server.kill();
    server.start();
    server.wait();
    assert_eq!(server.client().state().unwrap()[0].newest, Some(number(3)));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stops {
    /// The monitor alone.
    Monitor,
    /// A keeper alone.
    Keeper(usize),
    /// The whole server that the machine runs on.
    Server,
}

/// c is exchanged for d while the machine runs, and something is stopped at each step of it.
fn exchanged(stops: Stops, at: Step, c_is_gone: bool, seed: u64) {
    let what = format!("{stops:?} at {at:?}, c gone: {c_is_gone}");
    // Only programs are killed here, and so many keepers at once are too much for one disk.
    let root = Root::on("/dev/shm");
    let options = [
        ["--half-mb", "2"],
        ["--closed-ms", "300"],
        ["--taken-ms", "1500"],
        ["--started-ms", "1000"],
    ];
    let cluster = Servers::new(root.path(), &options.concat());
    cluster.all_work();
    cluster.begin("one");
    cluster.goes_on("the start");
    let stop = |server: usize| {
        cluster.up[server].store(false, Ordering::Release);
        cluster.servers[server].lock().unwrap().kill();
        cluster.kill_monitors(server);
    };
    if c_is_gone {
        stop(2);
        cluster.goes_on("c was killed");
    }
    let now = || {
        let monitors = cluster.monitors.lock().unwrap();
        monitors.iter().rfind(|monitor| !monitor.over()).cloned()
    };
    let exchanges = |monitor: &Monitor| {
        let there = monitor.step() == Step::Before;
        if there {
            *monitor.leaving.lock().unwrap() = Some("c".into());
        }
    };
    let start = Instant::now();
    let monitor = loop {
        // On a busy computer another one may run it by now.
        if let Some(monitor) = now() {
            exchanges(&monitor);
            let began = Instant::now();
            while monitor.step() < at && began.elapsed() < ms(100) {
                sleep(Duration::from_micros(100));
            }
            if monitor.step() >= at {
                break monitor;
            }
        }
        assert!(start.elapsed() < ms(15_000), "{what}: it never gets there");
    };
    let mut dice = Dice(seed * 2 + 1);
    sleep(Duration::from_micros(dice.below(3000) as u64));
    let back = match stops {
        Stops::Monitor => {
            monitor.kill();
            None
        }
        Stops::Keeper(server) => {
            cluster.servers[server].lock().unwrap().kill();
            Some(server)
        }
        Stops::Server => {
            stop(monitor.server);
            Some(monitor.server)
        }
    };
    // With two of the old three gone and the third one alone it has to wait for one of them. Or if one of the others had to begin
    // with a full copy again just then, as happens on a busy computer.
    let is_half = |server: &usize| {
        let state = cluster.client(*server).state().unwrap();
        state.first().is_some_and(|it| !it.whole)
    };
    let there = [0, 1, 2].into_iter();
    let mut there = there.filter(|it| back != Some(*it) && !(c_is_gone && *it == 2));
    let waits = at < Step::Through
        && (c_is_gone && matches!(back, Some(0 | 1))
            || back.is_some() && there.any(|it| is_half(&it)));
    if !waits {
        cluster.goes_on(&what);
    }
    if let Some(server) = back {
        cluster.start(server);
        cluster.up[server].store(true, Ordering::Release);
    }
    cluster.goes_on(&what);
    // Whoever runs it now goes through with it. What it began before it counted is asked for again.
    let start = Instant::now();
    loop {
        if let Some(monitor) = now() {
            exchanges(&monitor);
            if monitor.step() == Step::Through {
                break;
            }
        }
        assert!(
            start.elapsed() < ms(15_000),
            "{what}: c is never exchanged for d"
        );
        sleep(ms(5));
    }
    // c counts for nothing: it forgets the machine, which goes on, and then a's server is lost for good.
    if !c_is_gone && cluster.running() == Some(2) {
        // It took the machine over before anybody knew that it is to leave.
        stop(2);
    } else if !c_is_gone {
        cluster.client(2).leave("m").unwrap();
        assert!(cluster.client(2).state().unwrap().is_empty());
    }
    cluster.goes_on("c left");
    // d gets its copy, if it was down.
    let start = Instant::now();
    while !(cluster.is_whole(1) && cluster.is_whole(3)) {
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "{what}: b and d never follow"
        );
        sleep(ms(5));
    }
    cluster.goes_on("b and d follow");
    stop(0);
    if now().is_some_and(|monitor| monitor.server == 0) {
        panic!("{what}: it cannot run there");
    }
    cluster.goes_on("a was lost after c");
    // One alone, but for a moment in which the next one takes over.
    let start = Instant::now();
    loop {
        let monitors = cluster.monitors.lock().unwrap();
        let run = monitors.iter().filter(|monitor| !monitor.over());
        let run: Vec<usize> = run.map(|monitor| monitor.server).collect();
        assert!(!run.contains(&0) && !run.contains(&2), "{what}: {run:?}");
        if run.len() == 1 {
            break;
        }
        drop(monitors);
        assert!(start.elapsed() < ms(10_000), "{what}: {run:?}");
        sleep(ms(5));
    }
}

/// The keepers of a machine that runs on a change from a, b and c to a, b and d, and stop where it takes two of both.
fn stops_at_both(cluster: &Cluster, monitor: &Monitor) {
    monitor.stays.store(true, Ordering::Release);
    *monitor.leaving.lock().unwrap() = Some("c".into());
    let start = Instant::now();
    let all_know = || {
        let wrote = |it: &AtomicU64| it.load(Ordering::Acquire) > 1;
        monitor.wrote.iter().all(wrote)
    };
    while !(monitor.step() == Step::Both && all_know()) {
        assert!(start.elapsed() < ms(15_000), "the keepers never change");
        sleep(ms(1));
    }
    assert_eq!(cluster.running(), Some(0));
}

/// Its server is lost, and with c as well there are no two of the old three left. b and d would each promise the other one
/// something again and again, and then keep whoever can go on with the machine waiting for it.
#[test]
fn a_claim_that_comes_to_nothing_changes_nothing() {
    let root = Root::on("/dev/shm");
    let options = [
        ["--half-mb", "2"],
        ["--closed-ms", "300"],
        ["--taken-ms", "30000"],
    ];
    let cluster = Servers::new(root.path(), &options.concat());
    cluster.all_work();
    let monitor = cluster.begin("one");
    cluster.goes_on("the start");
    stops_at_both(&cluster, &monitor);
    for server in [2, 0] {
        cluster.up[server].store(false, Ordering::Release);
        cluster.servers[server].lock().unwrap().kill();
        cluster.kill_monitors(server);
    }
    sleep(ms(3000));
    for server in [1, 3] {
        let kept = cluster.client(server).state().unwrap();
        assert_eq!((kept[0].promised, kept[0].promised_to.as_str()), (1, "a"));
    }
    cluster.start(0);
    cluster.up[0].store(true, Ordering::Release);
    let took = cluster.goes_on("a is back");
    println!("it goes on {took:?} after a is back");
    assert!(took < ms(10_000), "{took:?}");
}

/// Two servers claim the machine at the same moment: each promises the term to the other one, neither can have it, and the
/// machine's own server is lost.
#[test]
fn two_that_promised_it_to_each_other_do_not_wait_for_each_other() {
    let (_root, _cluster, took) = loses_a("30000", |cluster| {
        for (server, to) in [(1, "c"), (2, "b")] {
            // On a busy computer one of them may have claimed it by then, and says no. Then it goes on too.
            ask(&cluster.at(server), &promise(2, to));
        }
    });
    println!("it goes on after {took:?}");
}

/// One keeper promised a far later term than the others know. A monitor of a lower one would be refused by it as soon as it
/// speaks, and end, again and again.
#[test]
fn a_claim_goes_above_all_that_was_promised() {
    let root = Root::default();
    let options = [
        ["--half-mb", "2"],
        ["--closed-ms", "300"],
        // Nobody here starts a monitor again that was refused, as a worker would.
        ["--taken-ms", "1000"],
    ];
    let cluster = Servers::new(root.path(), &options.concat());
    (0..3).for_each(|server| cluster.start(server));
    cluster.works();
    cluster.begin("one");
    cluster.goes_on("the start");
    let (kind, body) = ask(&cluster.at(2), &promise(40, "b"));
    assert!(kind == Kind::Answer && matches!(said(&body).unwrap(), Answer::Promised { .. }));
    // On a busy computer c may say so too late, and one monitor or two are started in vain.
    let start = Instant::now();
    loop {
        let term = cluster.world.confirmed.lock().unwrap().term;
        if term > 40 {
            break;
        }
        assert!(start.elapsed() < ms(8000), "it got to term {term}");
        sleep(ms(5));
    }
}

/// A server goes down while the keepers change, and the machine is claimed with the promises of two others. What each of them
/// promised before, for a try that failed, keeps it waiting neither where the same one asks again, nor where it never gets the
/// other promise and somebody else would.
#[test]
fn what_a_failed_claim_was_promised_keeps_nobody_from_a_machine_whose_keepers_change() {
    for out_of_reach in [false, true] {
        let root = Root::on("/dev/shm");
        // It would be this long, and in the second case for ever.
        let taken = if out_of_reach { "1500" } else { "30000" };
        let options = [
            ["--half-mb", "2"],
            // However busy this computer is, no other server claims the machine before that.
            ["--silence-ms", "5000"],
            ["--closed-ms", "300"],
            ["--line-ms", "400"],
            ["--taken-ms", taken],
        ];
        let cluster = Servers::new(root.path(), &options.concat());
        cluster.all_work();
        let monitor = cluster.begin("one");
        cluster.goes_on("the start");
        if out_of_reach {
            let nowhere = Keeper {
                name: "c".into(),
                at: format!("127.0.0.1:{}", free_port()),
            };
            *monitor.misled.lock().unwrap() = Some((1, nowhere));
        }
        stops_at_both(&cluster, &monitor);
        // b is the first to claim it, and needs c and d.
        cluster.up[0].store(false, Ordering::Release);
        cluster.servers[0].lock().unwrap().kill();
        cluster.kill_monitors(0);
        let promise = Ask::Promise {
            machine: "m".into(),
            token: "one".into(),
            term: 2,
            to: "b".into(),
            begin: false,
            silent: true,
            knows: (1, 1),
            only_asks: false,
            has: None,
        };
        // c promises, and d is not asked. Unless b was faster.
        let waits = || {
            let (kind, body) = ask(&cluster.at(2), &promise);
            kind == Kind::Answer && matches!(said(&body).unwrap(), Answer::No { .. })
        };
        if !out_of_reach {
            while waits() {
                sleep(ms(1));
            }
        }
        let took = cluster.goes_on("the server was lost as the keepers changed");
        println!("c out of b's reach: {out_of_reach}: it goes on after {took:?}");
        assert_eq!(cluster.running(), Some(if out_of_reach { 3 } else { 1 }));
    }
}

#[test]
fn a_keeper_is_exchanged_for_another_one_whatever_stops_at_each_step() {
    // Many keepers and monitors at once, each with its connections.
    let mut files = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: both calls get a whole rlimit that outlives them.
    unsafe {
        libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut files);
        files.rlim_cur = files.rlim_max;
        libc::setrlimit(libc::RLIMIT_NOFILE, &raw const files);
    }
    let mut all = Vec::new();
    for at in [Step::Copies, Step::Both, Step::Alone, Step::Through] {
        for c_is_gone in [true, false] {
            for stops in [
                Stops::Monitor,
                Stops::Keeper(0),
                Stops::Keeper(1),
                Stops::Keeper(2),
                Stops::Keeper(3),
                Stops::Server,
            ] {
                if !(c_is_gone && stops == Stops::Keeper(2)) {
                    all.push((stops, at, c_is_gone));
                }
            }
        }
    }
    // One of them alone: EXCHANGE=17.
    if let Ok(one) = std::env::var("EXCHANGE") {
        all = vec![all[one.parse::<usize>().unwrap()]];
    }
    let count = all.len();
    let next = &AtomicUsize::new(0);
    let all = &all;
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(move || {
                while let Some((stops, at, gone)) = all.get(next.fetch_add(1, Ordering::Relaxed)) {
                    exchanged(*stops, *at, *gone, next.load(Ordering::Relaxed) as u64);
                }
            });
        }
    });
    println!("{count} exchanges");
}
