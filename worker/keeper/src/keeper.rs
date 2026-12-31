//! The keeper of one server: who may speak to it, and how it takes a machine over for this server.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::io::Write;
use std::net::{IpAddr, Shutdown, TcpListener, TcpStream, ToSocketAddrs};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};

use crate::disk::Dir;
use crate::machine::{
    Claimed, FOR_GOOD, For, From, Intake, Machine, NotOpened, NotPromised, Sizes, Times, lock, now,
    read, send_since,
};
use crate::proof::{Key, Unproven};
use crate::rules;
use crate::store::{About, Shape, Store, word};
use crate::wire::{
    Answer, Ask, At, HEAD, Head, Keeper as Name, Kept, Kind, MOST, Open, Opened, Refused, Set,
    said, says,
};

/// The most that is read from somebody who has not shown a machine's token.
const STRANGER: u64 = 1 << 20;
const CONNECT: Duration = Duration::from_millis(300);
/// How long another keeper may take to answer: a write to its disk, and it may be at one already.
const ANSWER: Duration = Duration::from_secs(2);
/// How long a claim waits for a keeper that is a few saves behind to take them.
const PASS_ON: Duration = Duration::from_millis(500);
/// A monitor that says nothing for so long is gone, or opens again.
const MUTE: Duration = Duration::from_secs(30);
const TICK: Duration = Duration::from_millis(10);
/// How often it is looked how much room the disk has: no disk writes a tenth of what is left in between.
const ROOM: Duration = Duration::from_millis(100);
/// So many connections may be without proof at once. One more, and the oldest of them is closed.
const UNPROVEN: usize = 256;
/// So many different callers that are none of the cluster are told of.
const TOLD: usize = 100;

#[derive(Debug, Clone)]
pub struct Options {
    /// This server's name in the cluster.
    pub name: String,
    pub listen: String,
    pub data: PathBuf,
    pub socket: PathBuf,
    pub times: Times,
    pub sizes: Sizes,
    /// The cluster's node key, which whoever connects has to have.
    pub key: Key,
}

pub struct Keeper {
    options: Options,
    machines: Mutex<HashMap<String, Arc<Machine>>>,
    /// One machine at a time ends or begins to be kept.
    ending: Mutex<()>,
    watchers: Mutex<Vec<UnixStream>>,
    /// How many connections there are on which a worker waits to be told of claims.
    watching: AtomicUsize,
    /// The connections that gave no proof yet, oldest first, and the number of the next one.
    unproven: Mutex<(u64, VecDeque<(u64, TcpStream)>)>,
    /// Who was said not to be of the cluster, and why: once each, since they try again all the time.
    told: Mutex<HashSet<(IpAddr, Unproven)>>,
}

/// Reads back everything, then listens. Returns only when something fails that all machines need.
pub fn serve(options: Options) -> Result<()> {
    let _ = now();
    fs::create_dir_all(&options.data).context("the data directory cannot be made")?;
    fs::set_permissions(&options.data, fs::Permissions::from_mode(0o700))?;
    let keeper = Arc::new(Keeper {
        machines: Mutex::default(),
        ending: Mutex::default(),
        watchers: Mutex::default(),
        watching: AtomicUsize::new(0),
        unproven: Mutex::default(),
        told: Mutex::default(),
        options,
    });
    keeper.read_back()?;

    let options = &keeper.options;
    let listener = TcpListener::bind(&options.listen)
        .with_context(|| format!("nothing can listen on {}", options.listen))?;
    if let Some(parent) = options.socket.parent() {
        fs::create_dir_all(parent)?;
    }
    let _ = fs::remove_file(&options.socket);
    let socket = UnixListener::bind(&options.socket)
        .with_context(|| format!("nothing can listen on {}", options.socket.display()))?;
    fs::set_permissions(&options.socket, fs::Permissions::from_mode(0o600))?;
    crate::say!(
        "the keeper of {} listens on {} and {}",
        options.name,
        options.listen,
        options.socket.display()
    );

    if options.key.is_none() {
        crate::say!(
            "no node key was given: whoever reaches {} is believed",
            options.listen
        );
    }

    let of = keeper.clone();
    std::thread::spawn(move || of.watch_silence());
    let of = keeper.clone();
    std::thread::spawn(move || of.watch_room());
    let of = keeper.clone();
    std::thread::spawn(move || {
        loop {
            of.tell_forgotten(None);
            std::thread::sleep(Duration::from_secs(5));
        }
    });
    let of = keeper.clone();
    std::thread::spawn(move || {
        for stream in socket.incoming().flatten() {
            let of = of.clone();
            std::thread::spawn(move || of.hear_worker(stream));
        }
    });
    loop {
        // A caller that is gone by the time it is judged has no address any more: that is known only here.
        let Ok((stream, from)) = listener.accept() else {
            // Out of files, most likely: some of them close soon.
            std::thread::sleep(TICK);
            continue;
        };
        let Ok(number) = keeper.comes_in(&stream) else {
            continue;
        };
        let of = keeper.clone();
        let hears = std::thread::Builder::new().spawn(move || {
            if let Err(error) = of.hear(stream, number, from.ip())
                && !ended(&error)
            {
                crate::say!("from {from}: {error:#}");
            }
        });
        if hears.is_err() {
            keeper.came_in(number);
            std::thread::sleep(TICK);
        }
    }
}

/// Whether a connection just ended, which is nothing to write down.
fn ended(error: &anyhow::Error) -> bool {
    error.downcast_ref::<std::io::Error>().is_some_and(|error| {
        use std::io::ErrorKind as Kind;
        matches!(
            error.kind(),
            Kind::UnexpectedEof | Kind::ConnectionReset | Kind::BrokenPipe | Kind::WouldBlock
        )
    })
}

/// Connects to another keeper and says `first`. The keeper there proved that it is one.
fn connect(key: &Key, at: &str, wait: Duration, first: &[u8]) -> Result<TcpStream> {
    let address = at.to_socket_addrs()?.next().context("no address")?;
    let mut stream = TcpStream::connect_timeout(&address, CONNECT)?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(wait))?;
    stream.set_write_timeout(Some(wait))?;
    key.call(&mut stream, first)?;
    Ok(stream)
}

/// The body of a frame that carries a word as JSON.
fn body<'a>(head: &Head, blocks: &'a [u8]) -> Result<&'a [u8]> {
    let body = &blocks[HEAD..HEAD + head.length as usize];
    head.holds(body)?;
    Ok(body)
}

/// A pause that differs from one keeper to the next.
fn some(below: Duration) -> Duration {
    use std::hash::{BuildHasher, RandomState};
    let random = RandomState::new().hash_one(0) % 1000;
    below * random as u32 / 1000
}

impl Keeper {
    fn dir(&self, machine: &str) -> Result<PathBuf> {
        let plain = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte);
        ensure!(
            !machine.is_empty()
                && machine.len() <= 128
                && !machine.starts_with('.')
                && machine.bytes().all(plain),
            "that is no machine's name"
        );
        Ok(self.options.data.join(machine))
    }

    /// Reads every machine back, all at the same time.
    fn read_back(self: &Arc<Self>) -> Result<()> {
        let mut readers = Vec::new();
        for entry in fs::read_dir(&self.options.data)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            let of = self.clone();
            readers.push(std::thread::spawn(move || {
                let start = Instant::now();
                match of.read_machine(&name, &entry.path()) {
                    Ok(Some(newest)) => crate::say!(
                        "{name}: read back in {} ms, newest save {newest:?}",
                        start.elapsed().as_millis()
                    ),
                    Ok(None) => {}
                    Err(error) => crate::say!("{name}: DAMAGED, not used at all: {error:#}"),
                }
            }));
        }
        for reader in readers {
            reader
                .join()
                .map_err(|_| anyhow!("a machine could not be read back"))?;
        }
        Ok(())
    }

    fn read_machine(&self, name: &str, path: &Path) -> Result<Option<Option<At>>> {
        let place = Arc::new(Dir::new(path.to_owned())?);
        let Some(store) = Store::read(place.clone())? else {
            return Ok(None);
        };
        ensure!(
            store.known.now().machine == name,
            "it says it is another machine"
        );
        let newest = store.newest;
        let machine = Machine::new(name, place, store, self.options.sizes);
        lock(&self.machines).insert(name.to_owned(), machine);
        Ok(Some(newest))
    }

    fn machine(&self, name: &str) -> Option<Arc<Machine>> {
        lock(&self.machines).get(name).cloned()
    }

    /// The machine, made if there is nothing of it here. `lost`: it does not begin to be kept now, so there may have been
    /// something, on a disk that is no more.
    fn machine_or_new(
        &self,
        name: &str,
        token: &str,
        keepers: &Set,
        lost: bool,
    ) -> Result<Arc<Machine>> {
        let mut machines = lock(&self.machines);
        if let Some(machine) = machines.get(name) {
            return Ok(machine.clone());
        }
        let dir = self.dir(name)?;
        let place = Arc::new(Dir::new(dir)?);
        ensure!(
            Store::read(place.clone())?.is_none(),
            "there is something of this machine that is not used: see the log of when this keeper started"
        );
        let store = Store::begin(
            place.clone(),
            About {
                machine: name.to_owned(),
                token: token.to_owned(),
                keepers: keepers.clone(),
                term: 0,
                to: String::new(),
                ended: false,
                said: Shape::default(),
                shape: Shape::default(),
                turn: 0,
                laid: None,
                journal: crate::store::journal::FIRST,
                forgotten: None,
                lost,
                out: false,
                left: Vec::new(),
                past: Vec::new(),
            },
        )?;
        let machine = Machine::new(name, place, store, self.options.sizes);
        machines.insert(name.to_owned(), machine.clone());
        crate::say!("{name}: begins to be kept");
        Ok(machine)
    }

    // What comes over the network.

    /// Notes a connection that is to prove itself. Nobody keeps others out by opening many of them: the oldest makes room, and
    /// whoever has the key needs no time.
    fn comes_in(&self, stream: &TcpStream) -> Result<u64> {
        let stream = stream.try_clone()?;
        let mut held = lock(&self.unproven);
        let (next, all) = &mut *held;
        *next += 1;
        all.push_back((*next, stream));
        if all.len() > UNPROVEN
            && let Some((_, oldest)) = all.pop_front()
        {
            let _ = oldest.shutdown(Shutdown::Both);
        }
        Ok(*next)
    }

    /// It proved itself, or is over.
    fn came_in(&self, number: u64) {
        lock(&self.unproven).1.retain(|(of, _)| *of != number);
    }

    /// Says once why a connection from or to `at` is none between two of the cluster. Whether that is what is wrong.
    fn tells_of(&self, at: Option<IpAddr>, error: &anyhow::Error) -> bool {
        let Some(why) = error.downcast_ref::<Unproven>() else {
            return false;
        };
        let mut told = lock(&self.told);
        if let Some(at) = at
            && told.len() < TOLD
            && told.insert((at, *why))
        {
            crate::say!("{at}: {why}. This is said once");
        }
        true
    }

    fn hear(&self, mut stream: TcpStream, number: u64, from: IpAddr) -> Result<()> {
        stream.set_nodelay(true)?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        let proven = self.options.key.ask(&mut stream);
        self.came_in(number);
        if let Err(error) = proven {
            return if self.tells_of(Some(from), &error) {
                Ok(())
            } else {
                Err(error)
            };
        }
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let (head, blocks) = read(&mut stream, STRANGER, || ())?;
        let first = body(&head, &blocks)?;
        match head.kind {
            Kind::Open => self.hear_monitor(stream, &said(first)?),
            Kind::Ask => {
                self.answer_keeper(&mut stream, said(first)?)?;
                loop {
                    let (head, blocks) = read(&mut stream, STRANGER, || ())?;
                    ensure!(
                        head.kind == Kind::Ask,
                        "a {:?} where a question belongs",
                        head.kind
                    );
                    self.answer_keeper(&mut stream, said(body(&head, &blocks)?)?)?;
                }
            }
            kind => bail!("a {kind:?} is no way to begin"),
        }
    }

    fn hear_monitor(&self, mut stream: TcpStream, open: &Open) -> Result<()> {
        let known = self.machine(&open.machine);
        let machine = match known.filter(|known| known.known.now().token == open.token) {
            Some(known) => known,
            None => self.begin(&open.machine, &open.token, &open.keepers, true)?,
        };
        let about = machine.known.now();
        if about.past.iter().any(|past| past.token == open.token) {
            let refused = Refused {
                why: "this machine is protected no more under that token".into(),
                term: 0,
                to: String::new(),
            };
            stream.write_all(&says(Kind::Refused, 0, &refused))?;
            return Ok(());
        }
        // What was kept under the token here is not over. No word of refusal: which of two tokens is the newer one is not known here, and who is refused ends.
        ensure!(about.token == open.token, "{}: another token", open.machine);
        let machine = self.again(machine)?;
        let (number, opened) = match machine.open(open, &stream) {
            Ok(opened) => opened,
            Err(NotOpened::Refused(refused)) => {
                crate::say!(
                    "{}: refused term {} on {}: {}",
                    open.machine,
                    open.term,
                    open.on,
                    refused.why
                );
                stream.write_all(&says(Kind::Refused, 0, &refused))?;
                return Ok(());
            }
            Err(NotOpened::Later(error)) => {
                let why = format!("{error:#}");
                if machine.is_news(&why) {
                    crate::say!("{}: its monitor is not heard: {why}", open.machine);
                }
                return Ok(());
            }
        };
        crate::say!(
            "{}: hears term {} on {}, newest save here {:?}",
            open.machine,
            open.term,
            open.on,
            opened.newest
        );
        let shape = Shape {
            memory: open.memory.clone(),
            disks: open.disks.clone(),
        };
        let result = self.take_in(&machine, &mut stream, number, open.term, shape, &opened);
        machine.closed(number);
        if let Err(error) = &result {
            crate::say!(
                "{}: the connection of term {} is over: {error:#}",
                open.machine,
                open.term
            );
        }
        Ok(())
    }

    /// The machine, or if it was given up since its files failed, what can be read back of it: its promise. It says that the
    /// rest is lost until its monitor sent a full copy, into new files. Unless only room was wanting: then it is all there.
    fn again(&self, machine: Arc<Machine>) -> Result<Arc<Machine>> {
        if !machine.is_given_up() {
            return Ok(machine);
        }
        let _one = lock(&self.ending);
        let name = &machine.name;
        let there = self.machine(name).context("it is gone")?;
        if !Arc::ptr_eq(&there, &machine) || !machine.may_be_read_again() {
            return Ok(there);
        }
        let place = Arc::new(Dir::new(self.dir(name)?)?);
        let read = match machine.was_full() {
            true => Store::read(place.clone()).and_then(|it| it.context("nothing is known of it")),
            false => Store::read_lost(place.clone()),
        };
        let store = match read {
            Ok(store) => store,
            Err(error) => {
                crate::say!("{name}: its files still fail: {error:#}");
                return Ok(there);
            }
        };
        let machine = Machine::new(name, place, store, self.options.sizes);
        lock(&self.machines).insert(name.clone(), machine.clone());
        Ok(machine)
    }

    fn room(&self) -> Result<()> {
        let free = crate::disk::room(&self.options.data)?;
        ensure!(
            free >= self.options.sizes.room,
            "only {} MB are free on the disk of the keeper on {}",
            free >> 20,
            self.options.name
        );
        Ok(())
    }

    /// Whoever fills the disk, the past makes way for what is needed.
    fn watch_room(&self) {
        loop {
            std::thread::sleep(ROOM);
            let least = crate::store::past::least_room(self.options.sizes.room);
            if crate::disk::room(&self.options.data).is_ok_and(|free| free < least) {
                let machines: Vec<_> = lock(&self.machines).values().cloned().collect();
                machines.iter().for_each(|machine| machine.makes_way());
            }
        }
    }

    fn take_in(
        &self,
        machine: &Machine,
        stream: &mut TcpStream,
        number: u64,
        term: u64,
        shape: Shape,
        opened: &Opened,
    ) -> Result<()> {
        stream.write_all(&says(Kind::Opened, 0, opened))?;
        stream.set_read_timeout(Some(MUTE))?;
        let mut intake = Intake::new(machine, From::Monitor(number), term, shape);
        let mut full = false;
        loop {
            let (head, blocks) = read(stream, MOST, || machine.hears())?;
            // On a disk that is nearly full nothing is written down, and nothing answered. But the monitor is heard, or its
            // server would be taken for dead. Once there is room again it is asked for all that was missed.
            if full || matches!(head.kind, Kind::Save | Kind::Pages | Kind::Blocks) {
                match self.room() {
                    Ok(()) if full => bail!("there is room again on this keeper's disk"),
                    Ok(()) => {}
                    Err(why) => {
                        if !std::mem::replace(&mut full, true) {
                            crate::say!("{}: takes in no more: {why}", machine.name);
                        }
                        intake.speaks();
                        continue;
                    }
                }
            }
            machine.works(true);
            let taken = intake.take(&head, blocks);
            machine.works(false);
            if let Some(kind) = taken? {
                stream.write_all(&word(kind, head.number))?;
            }
        }
    }

    fn answer_keeper(&self, stream: &mut TcpStream, ask: Ask) -> Result<()> {
        let mine = |machine: &str, token: &str| {
            let found = self.machine(machine);
            found.filter(|machine| machine.known.now().token == token)
        };
        let answer = match ask {
            Ask::Promise {
                machine,
                token,
                term,
                to,
                begin,
                silent,
                knows,
                only_asks,
                has,
            } => {
                if begin {
                    if let Err(why) = self.room() {
                        let why = format!("{why:#}");
                        return Ok(stream.write_all(&says(
                            Kind::Answer,
                            0,
                            &Answer::No { why },
                        ))?);
                    }
                    self.begin(&machine, &token, &Set::default(), false)?;
                }
                let found = self.machine(&machine);
                let about = found.as_ref().map(|found| found.known.now());
                let over = about.as_ref().is_some_and(|about| {
                    about.past.iter().any(|past| past.token == token)
                        || about.token == token && about.forgotten == Some(FOR_GOOD)
                });
                if over {
                    return Ok(stream.write_all(&says(Kind::Answer, 0, &Answer::Dropped))?);
                }
                let Some(found) = mine(&machine, &token) else {
                    let why = "nothing is known here of such a machine with that token".into();
                    return Ok(stream.write_all(&says(Kind::Answer, 0, &Answer::No { why }))?);
                };
                let wanted = if silent {
                    For::Silence(&self.options.times)
                } else {
                    For::AClaim
                };
                let given = if only_asks {
                    found.would_promise(term, &to, knows, wanted)
                } else {
                    found.promise(term, &to, knows, wanted)
                };
                match given {
                    Ok(given) => {
                        if !only_asks {
                            crate::say!(
                                "{machine}: promised term {term} to {to}, newest save here {:?}",
                                given.newest
                            );
                        }
                        let made_of = found.known.now().said;
                        Answer::Promised {
                            newest: given.newest,
                            forgotten: given.forgotten,
                            keepers: given.keepers,
                            memory: made_of.memory,
                            disks: made_of.disks,
                            far: given.newest > has && found.since(has).is_none(),
                        }
                    }
                    Err(NotPromised::Promised(refused)) => {
                        return Ok(stream.write_all(&says(Kind::Refused, 0, &refused))?);
                    }
                    Err(NotPromised::No(why)) => Answer::No { why },
                }
            }
            Ask::Fetch {
                machine,
                token,
                after,
            } => match mine(&machine, &token) {
                Some(found) => {
                    send_since(&found, after, stream)?;
                    Answer::Promised {
                        newest: found.newest(),
                        forgotten: None,
                        keepers: Set::default(),
                        memory: Vec::new(),
                        disks: Vec::new(),
                        far: false,
                    }
                }
                None => Answer::No {
                    why: "nothing is known here of such a machine with that token".into(),
                },
            },
            Ask::Forget { machine, token, at } => {
                match self.forget(&machine, &token, at, Vec::new()) {
                    Ok(()) => Answer::Dropped,
                    Err(NotPromised::Promised(refused)) => {
                        return Ok(stream.write_all(&says(Kind::Refused, 0, &refused))?);
                    }
                    Err(NotPromised::No(why)) => Answer::No { why },
                }
            }
            _ => Answer::No {
                why: "only this server's worker may ask that, through the socket".into(),
            },
        };
        Ok(stream.write_all(&says(Kind::Answer, 0, &answer))?)
    }

    // A machine that is protected no more.

    /// Everything up to `at` is in the volumes: writes that down, with the keepers that are still to be told, and removes what
    /// was kept. A keeper that was away meanwhile, or asks later, is told so.
    fn forget(
        &self,
        name: &str,
        token: &str,
        at: At,
        left: Vec<String>,
    ) -> Result<(), NotPromised> {
        let failed = |error: anyhow::Error| NotPromised::No(format!("{error:#}"));
        let _one = lock(&self.ending);
        let found = self.machine(name);
        let Some(machine) = found.filter(|machine| machine.known.now().token == token) else {
            return Ok(());
        };
        if machine.known.now().forgotten == Some(at) && !machine.is_connected() {
            // Asked twice.
            return Ok(());
        }
        machine.forget(at, left)?;
        self.read_anew(name).map_err(failed)?;
        crate::say!("{name}: kept no more, everything up to {at:?} is in its volumes");
        Ok(())
    }

    /// Tells the keepers that were not told yet, of all machines or of one.
    fn tell_forgotten(&self, only: Option<&str>) {
        let machines: Vec<_> = lock(&self.machines).values().cloned().collect();
        std::thread::scope(|scope| {
            for machine in machines {
                if only.is_some_and(|only| only != machine.name) {
                    continue;
                }
                let about = machine.known.now();
                let now = about.forgotten.map(|at| (about.token, at, about.left));
                let past = about
                    .past
                    .into_iter()
                    .map(|past| (past.token, FOR_GOOD, past.left));
                for (token, at, left) in now.into_iter().chain(past) {
                    for keeper in left {
                        let ask = Ask::Forget {
                            machine: machine.name.clone(),
                            token: token.clone(),
                            at,
                        };
                        let machine = machine.clone();
                        scope.spawn(move || match question(&self.options.key, &keeper, &ask) {
                            Ok((Reply::Said(Answer::Dropped), _)) => machine.told(ask, &keeper),
                            Err(error) => {
                                let at = keeper.to_socket_addrs().ok();
                                let at = at.and_then(|mut at| at.next());
                                self.tells_of(at.map(|at| at.ip()), &error);
                            }
                            Ok(_) => {}
                        });
                    }
                }
            }
        });
    }

    fn others(&self, machine: &Machine) -> Vec<Name> {
        let keepers = machine.known.now().keepers;
        let others = keepers.all().filter(|it| it.name != self.options.name);
        others.cloned().collect()
    }

    /// The worker wrote everything to the volumes. That holds against whatever may still come only once two keepers noted it.
    fn drop_machine(&self, name: &str) -> Result<()> {
        let Some(machine) = self.machine(name) else {
            return Ok(());
        };
        let about = machine.known.now();
        if about.forgotten != Some(FOR_GOOD) {
            self.end(&machine, FOR_GOOD)?;
        } else {
            self.tell_forgotten(Some(name));
        }
        self.enough_forgot(name)
    }

    /// Forgets it here, and has the others forget it.
    fn end(&self, machine: &Machine, at: At) -> Result<()> {
        // Those that were keepers before may have what they kept, and are to know that nothing goes on from it.
        let others = self.others(machine).into_iter().map(|keeper| keeper.at);
        let before = machine.known.now().keepers.before;
        let left = others.chain(before).collect();
        self.forget(&machine.name, &machine.known.now().token, at, left)
            .map_err(|error| match error {
                NotPromised::Promised(refused) => anyhow!(refused.why),
                NotPromised::No(why) => anyhow!(why),
            })?;
        self.tell_forgotten(Some(&machine.name));
        Ok(())
    }

    fn enough_forgot(&self, name: &str) -> Result<()> {
        let Some(machine) = self.machine(name) else {
            return Ok(());
        };
        let about = machine.known.now();
        let noted = |name: &str| {
            let mut left = about.keepers.all().filter(|it| about.left.contains(&it.at));
            left.all(|left| left.name != name)
        };
        ensure!(
            about.keepers.keepers.is_empty() || rules::enough(&about.keepers, noted),
            "only this keeper has noted that the machine is protected no more: neither of the other two answers"
        );
        Ok(())
    }

    /// Other keepers have the machine now: removes what is kept of it here.
    fn leave(&self, name: &str) -> Result<()> {
        let _one = lock(&self.ending);
        let Some(machine) = self.machine(name) else {
            return Ok(());
        };
        let about = machine.known.now();
        if about.out || about.forgotten.is_some() {
            return Ok(());
        }
        machine.leave()?;
        self.read_anew(name)?;
        crate::say!("{name}: other keepers have it now");
        Ok(())
    }

    /// The protection it is kept here for is over, and all of the machine is in its volumes: it is forgotten, if it is that one.
    /// What is kept of the machine as it is protected now has another token, and stays.
    fn clear(&self, name: &str, known_as: &str) -> Result<()> {
        let Some(machine) = self.machine(name) else {
            return Ok(());
        };
        let token = machine.known.now().token;
        ensure!(
            crate::wire::known_as(&token) == known_as,
            "it is kept here for another protection by now"
        );
        // Under this token only, whatever begins meanwhile.
        self.forget(name, &token, FOR_GOOD, Vec::new())
            .map_err(|error| match error {
                NotPromised::Promised(refused) => anyhow!(refused.why),
                NotPromised::No(why) => anyhow!(why),
            })
    }

    /// What stays of a machine that is kept no more is the word that it is so.
    fn read_anew(&self, name: &str) -> Result<()> {
        let place = Arc::new(Dir::new(self.dir(name)?)?);
        let store = Store::read(place.clone())?.context("it cannot be read back")?;
        let machine = Machine::new(name, place, store, self.options.sizes);
        lock(&self.machines).insert(name.to_owned(), machine);
        Ok(())
    }

    // What this server's worker asks.

    fn hear_worker(self: &Arc<Self>, mut stream: UnixStream) {
        let mut watches = false;
        while let Ok((head, blocks)) = read(&mut stream, STRANGER, || ()) {
            let ask = body(&head, &blocks).and_then(|body| Ok(said::<Ask>(body)?));
            let answer = match ask {
                Ok(Ask::Watch) => {
                    // Its answers come as they happen.
                    if let Ok(watcher) = stream.try_clone() {
                        self.watch(watcher);
                        if !std::mem::replace(&mut watches, true) {
                            self.watching.fetch_add(1, Ordering::AcqRel);
                        }
                    }
                    continue;
                }
                Ok(Ask::Follow { machine }) => match self.pass_to(&machine, &mut stream) {
                    Ok(()) => break,
                    Err(error) => Err(error),
                },
                Ok(Ask::Moment { machine, until }) => {
                    match self.hand_moment(&machine, until, &mut stream) {
                        Ok(()) => break,
                        Err(error) => Err(error),
                    }
                }
                Ok(ask) => self.answer_worker(ask),
                Err(error) => Err(error),
            };
            let answer = answer.unwrap_or_else(|error| Answer::No {
                why: format!("{error:#}"),
            });
            if stream.write_all(&says(Kind::Answer, 0, &answer)).is_err() {
                break;
            }
        }
        if watches {
            self.watching.fetch_sub(1, Ordering::AcqRel);
        }
        let _ = stream.shutdown(Shutdown::Both);
    }

    /// Hands out the machine as it was, for as long as whoever asked stays.
    fn hand_moment(&self, name: &str, until: Option<u64>, stream: &mut UnixStream) -> Result<()> {
        let start = Instant::now();
        let machine = self
            .machine(name)
            .context("this keeper has nothing of that machine")?;
        let moment = machine.moment(until)?;
        crate::say!(
            "{name}: made as it was at save {:?}, in {} ms",
            moment.at,
            start.elapsed().as_millis()
        );
        let answer = Answer::Moment {
            at: moment.at,
            taken: moment.taken,
            dir: moment.dir.display().to_string(),
        };
        if stream.write_all(&says(Kind::Answer, 0, &answer)).is_ok() {
            let _ = std::io::Read::read(stream, &mut [0]);
        }
        Ok(())
    }

    /// Passes every save of the machine on to a monitor that stands by, until one of the two has enough.
    fn pass_to(&self, machine: &str, stream: &mut UnixStream) -> Result<()> {
        let machine = self
            .machine(machine)
            .context("this keeper has nothing of that machine")?;
        let following = machine.follow()?;
        stream.set_write_timeout(Some(ANSWER))?;
        let answer = Answer::Following {
            memory: following.memory.display().to_string(),
            at: following.at,
        };
        let at = following.at;
        crate::say!("{}: a monitor stands by, from {at:?} on", machine.name);
        let passed = stream
            .write_all(&says(Kind::Answer, 0, &answer))
            .and_then(|()| following.each(|frame| stream.write_all(frame)));
        crate::say!(
            "{}: a monitor stands by no more: {}",
            machine.name,
            passed.map_or_else(
                |error| error.to_string(),
                |()| "its row of saves broke".into()
            )
        );
        Ok(())
    }

    fn answer_worker(&self, ask: Ask) -> Result<Answer> {
        Ok(match ask {
            Ask::Claim { machine, begin } => {
                let begins = begin.is_some();
                let found = match begin {
                    Some(begin) => {
                        self.room()?;
                        ensure!(
                            begin.keepers.len() == 3
                                && begin.keepers.iter().any(|it| it.name == self.options.name),
                            "a machine has three keepers, and the one asked is among them"
                        );
                        if let Some(there) = self.machine(&machine) {
                            let about = there.known.now();
                            if about.token != begin.token && about.forgotten != Some(FOR_GOOD) {
                                // From when it was protected before. The worker speaks for the cluster, so the new token is
                                // the right one.
                                self.end(&there, FOR_GOOD)?;
                            }
                        }
                        self.tell_forgotten(Some(&machine));
                        let there = self.machine(&machine).map(|there| there.known.now());
                        // Under a token without a term nothing ever ran.
                        if there.is_some_and(|there| there.token != begin.token && there.term > 0) {
                            self.enough_forgot(&machine)?;
                        }
                        self.begin(&machine, &begin.token, &Set::of(&begin.keepers), false)?
                    }
                    None => self
                        .machine(&machine)
                        .context("this keeper has nothing of that machine")?,
                };
                let claimed = match self.claim(&found, begins, None)? {
                    Got::Claimed(claimed) => claimed,
                    Got::Over => return Ok(Answer::Dropped),
                    Got::Nothing(why) => return Ok(Answer::Nothing { why }),
                };
                let about = found.known.now();
                Answer::Claimed {
                    term: claimed.term,
                    at: claimed.at,
                    dir: claimed.dir,
                    token: about.token,
                    keepers: about.keepers.in_term(claimed.term),
                }
            }
            Ask::Drop { machine } => {
                self.drop_machine(&machine)?;
                Answer::Dropped
            }
            Ask::Leave { machine } => {
                self.leave(&machine)?;
                Answer::Dropped
            }
            Ask::Clear { machine, known_as } => {
                self.clear(&machine, &known_as)?;
                Answer::Dropped
            }
            Ask::State => {
                let machines: Vec<_> = lock(&self.machines).values().cloned().collect();
                // One that was forgotten is there again once a monitor speaks of it.
                let mut machines: Vec<_> = machines
                    .iter()
                    .filter(|it| {
                        let about = it.known.now();
                        about.forgotten.is_none() && !about.out || it.is_connected()
                    })
                    .map(|machine| Kept {
                        full: self.room().is_err(),
                        ..machine.state()
                    })
                    .collect();
                machines.sort_by(|a, b| a.machine.cmp(&b.machine));
                Answer::State { machines }
            }
            _ => bail!("only keepers ask each other that"),
        })
    }

    /// The machine under this token: the one that is here, a new one, or one that was forgotten and begins anew.
    /// `lost` as for [`Self::machine_or_new`].
    fn begin(&self, name: &str, token: &str, keepers: &Set, lost: bool) -> Result<Arc<Machine>> {
        let _one = lock(&self.ending);
        let machine = self.machine_or_new(name, token, keepers, lost)?;
        let about = machine.known.now();
        if about.token != token
            // A monitor's word is not enough for a machine that other keepers may still keep under the token that is known here.
            && (about.forgotten.is_some() || about.out && !lost)
            && about.past.iter().all(|past| past.token != token)
        {
            machine.begin_again(token, keepers)?;
            crate::say!("{name}: begins to be kept again");
        }
        Ok(machine)
    }

    fn watch(&self, watcher: UnixStream) {
        let _ = watcher.set_write_timeout(Some(Duration::from_secs(1)));
        let mut watchers = lock(&self.watchers);
        watchers.push(watcher);
        // What it missed: machines that were claimed and wait for a monitor.
        let machines: Vec<_> = lock(&self.machines).values().cloned().collect();
        for machine in machines {
            if let Some(claimed) = machine.claimed()
                && let Some(gone) = gone(&machine, &claimed)
                && let Some(watcher) = watchers.last_mut()
            {
                let _ = watcher.write_all(&gone);
            }
        }
    }

    // Silence.

    fn watch_silence(self: &Arc<Self>) {
        let (mut last, mut again) = (now(), 0);
        loop {
            std::thread::sleep(TICK);
            let at = now();
            if at - last > 100 {
                // This keeper stood still itself, and what it did not hear is no sign of anything.
                again = at + self.options.times.silence.as_millis() as u64;
            }
            last = at;
            let machines: Vec<_> = lock(&self.machines).values().cloned().collect();
            for machine in &machines {
                let awaited = machine.awaited(&self.options.name, &self.options.times);
                if awaited.is_some() && !machine.looking.swap(true, Ordering::AcqRel) {
                    let (of, machine) = (self.clone(), machine.clone());
                    std::thread::spawn(move || {
                        of.look(&machine);
                        machine.looking.store(false, Ordering::Release);
                    });
                }
            }
            // Without a worker nobody here would go on with a machine: a claim would only keep the other keeper from it.
            if at < again || self.watching.load(Ordering::Acquire) == 0 {
                continue;
            }
            for machine in machines {
                if let Some(was) = machine.silent(&self.options.name, &self.options.times)
                    && !machine.claiming.swap(true, Ordering::AcqRel)
                {
                    let of = self.clone();
                    std::thread::spawn(move || {
                        of.take_over(&machine, &was);
                        machine.claiming.store(false, Ordering::Release);
                    });
                }
            }
        }
    }

    /// Asks the server that a machine was promised to, for as long as no monitor speaks from there. It may have gone down in
    /// just that moment. Or its claim came to nothing: of two that claim at once each may promise what the other one lacks. Nobody
    /// else would say so.
    fn look(&self, machine: &Machine) {
        let (me, times) = (&self.options.name, &self.options.times);
        while let Some(server) = machine.awaited(me, times) {
            let (start, about) = (now(), machine.known.now());
            let ask = Ask::Promise {
                machine: machine.name.clone(),
                token: about.token,
                term: about.term,
                to: me.clone(),
                begin: false,
                silent: true,
                knows: about.keepers.date(),
                only_asks: true,
                has: None,
            };
            // Whoever has the machine promised that term to itself, last of all.
            let has_it = question(&self.options.key, &server.at, &ask).is_ok_and(
                |(reply, _)| matches!(reply, Reply::Refused(refused) if refused.to == server.name),
            );
            machine.looked(&server.name, start, has_it);
            std::thread::sleep(times.silence / 2);
        }
    }

    fn take_over(&self, machine: &Arc<Machine>, was: &str) {
        let (me, times, start) = (&self.options.name, &self.options.times, Instant::now());
        let mut pause = Duration::from_millis(100);
        loop {
            let got = self.claim(machine, false, Some(was));
            match got.and_then(|got| match got {
                Got::Nothing(why) => Err(anyhow!(why)),
                got => Ok(got),
            }) {
                Ok(Got::Claimed(claimed)) => {
                    crate::say!(
                        "{}: {was} fell silent, claimed for this server in term {} from save {:?} in {} ms",
                        machine.name,
                        claimed.term,
                        claimed.at,
                        start.elapsed().as_millis()
                    );
                    if let Some(gone) = gone(machine, &claimed) {
                        lock(&self.watchers).retain_mut(|watcher| watcher.write_all(&gone).is_ok());
                    }
                    return;
                }
                Ok(_) => return,
                Err(error) => {
                    let why = format!("{error:#}");
                    if machine.is_news(&why) {
                        crate::say!("{}: {was} is silent, not claimed: {why}", machine.name);
                    }
                }
            }
            if machine.is_given_up() {
                return;
            }
            let wait = pause + some(pause);
            if machine.known.now().to == *me {
                // From the first promise of its own on, nobody else sees to the machine: it goes on trying until somebody does.
                pause = (pause * 2).min(Duration::from_secs(2));
                std::thread::sleep(wait);
                continue;
            }
            std::thread::sleep(wait);
            if machine.silent(me, times).as_deref() != Some(was) {
                return;
            }
        }
    }

    // Claims: rule 4.

    /// `was`: the server that fell silent, if this keeper claims by itself for that.
    fn claim(&self, machine: &Arc<Machine>, begin: bool, was: Option<&str>) -> Result<Got> {
        let _one = lock(&machine.claim);
        let there = match was {
            Some(_) => machine.claimed(),
            None => machine.gives_claimed(),
        };
        if let Some(claimed) = there {
            return Ok(Got::Claimed(claimed));
        }
        if machine.known.now().forgotten == Some(FOR_GOOD) {
            if self.enough_forgot(&machine.name).is_err() {
                self.tell_forgotten(Some(&machine.name));
                self.enough_forgot(&machine.name)?;
            }
            return Ok(Got::Over);
        }
        let me = &self.options.name;
        let before = machine.known.now();
        let was_silent = was.is_some();
        let mut silent = was_silent;
        if silent && before.to == *me {
            // A claim for silence that got as far as its own promise, and failed then: it goes on, and may insist.
            ensure!(!machine.is_connected(), "its monitor runs here");
            silent = false;
        } else if silent {
            let still = machine.silent(me, &self.options.times).is_some();
            ensure!(still, "it is heard again");
        }
        ensure!(
            before.keepers.keepers.len() == 3,
            "its keepers are not known here yet"
        );
        ensure!(
            before.keepers.stays(me),
            "other keepers have the machine now"
        );
        let (mut above, mut asked) = (0, before.term);
        let mut why = anyhow!("nobody answered");
        for attempt in 0..8 {
            if attempt > 0 {
                std::thread::sleep(some(Duration::from_millis(20 << attempt.min(3))));
            }
            let about = machine.known.now();
            // A claim may take long, with a whole copy to fetch: whoever got a later term has the machine by now.
            if about.to != *me && (about.term > asked || silent && about.term != before.term) {
                bail!("term {} was promised to {} meanwhile", about.term, about.to);
            }
            if silent && about.term != before.term {
                return Err(why);
            }
            let term = above.max(about.term) + 1;
            asked = term;
            let was = was.map(str::to_owned);
            match self.try_claim(machine, term, begin, silent, was) {
                Ok(claimed) => {
                    if was_silent {
                        return Ok(Got::Claimed(claimed));
                    }
                    let given = machine.gives_claimed();
                    let given = given.context("somebody else was promised a later term")?;
                    return Ok(Got::Claimed(given));
                }
                Err(NotClaimed::Higher(there, error)) => {
                    above = above.max(there);
                    why = error;
                }
                Err(NotClaimed::Over(at)) => {
                    self.end(machine, at)?;
                    self.enough_forgot(&machine.name)?;
                    return Ok(Got::Over);
                }
                Err(NotClaimed::Nothing(why)) => return Ok(Got::Nothing(why)),
                Err(NotClaimed::Crossed(error)) => {
                    silent = false;
                    why = error;
                }
                Err(NotClaimed::No(error)) if silent => return Err(error),
                Err(NotClaimed::No(error)) => why = error,
            }
        }
        Err(why)
    }

    /// Asks everybody else who may count to promise `term` to this server or, if it `only_asks`, whether they would. It is
    /// done once enough of them say yes, with the promise given here next: nobody waits for a dead server.
    fn asks(
        &self,
        machine: &Machine,
        term: u64,
        begin: bool,
        silent: bool,
        only_asks: bool,
    ) -> Result<Asked, NotClaimed> {
        let me = &self.options.name;
        let About {
            token, mut keepers, ..
        } = machine.known.now();
        let has = machine.newest();
        let mut others: Vec<Name> = Vec::new();
        let (tell, answers) = channel();
        // Those that were not asked yet, and how many that are.
        let ask_those = |keepers: &Set, others: &mut Vec<Name>| {
            let before = others.len();
            for other in keepers.all().filter(|other| other.name != *me) {
                if others.iter().any(|asked| asked.name == other.name) {
                    continue;
                }
                let (tell, at, key) = (tell.clone(), other.at.clone(), self.options.key.clone());
                let ask = Ask::Promise {
                    machine: machine.name.clone(),
                    token: token.clone(),
                    term,
                    to: me.clone(),
                    begin,
                    silent,
                    knows: keepers.date(),
                    only_asks,
                    has,
                };
                let place = others.len();
                others.push(other.clone());
                std::thread::spawn(move || {
                    let _ = tell.send((place, question(&key, &at, &ask).map(|(reply, _)| reply)));
                });
            }
            others.len() - before
        };

        let start = Instant::now();
        let mut promised = Vec::new();
        let mut forgotten = Vec::new();
        let mut made_of = None;
        let mut ahead = None;
        let mut above = 0;
        let mut whys = Vec::new();
        let mut waits = ask_those(&keepers, &mut others);
        let mut until: Option<Instant> = None;
        while waits > 0 {
            let answer = if !self.are_enough(machine, &keepers, &others, &promised) {
                answers.recv().ok()
            } else if only_asks {
                // The last one gets as long again as the others took: it may have promised a later term, and would refuse this
                // server's monitor.
                let until =
                    *until.get_or_insert_with(|| Instant::now() + start.elapsed().min(TICK));
                let left = until.saturating_duration_since(Instant::now());
                answers.recv_timeout(left).ok()
            } else {
                None
            };
            let Some((place, reply)) = answer else {
                break;
            };
            waits -= 1;
            match reply {
                // Its worker, or this one's, wrote everything to the volumes.
                Ok(Reply::Said(Answer::Dropped)) => return Err(NotClaimed::Over(FOR_GOOD)),
                Ok(Reply::Said(Answer::Promised {
                    newest,
                    forgotten: at,
                    keepers: known,
                    memory,
                    disks,
                    far,
                })) => {
                    if far {
                        ahead = Some(others[place].name.clone());
                    }
                    if !memory.is_empty() {
                        made_of = Some(Shape { memory, disks });
                    }
                    promised.push((place, newest));
                    forgotten.push((newest, at));
                    if known.date() > keepers.date() {
                        // Whoever knows the newest ones decides whose word counts.
                        keepers = known;
                        waits += ask_those(&keepers, &mut others);
                    }
                }
                Ok(Reply::Refused(refused)) => {
                    above = above.max(refused.term);
                    whys.push(format!("{}: {}", others[place].name, refused.why));
                }
                Ok(Reply::Said(Answer::No { why })) => {
                    whys.push(format!("{}: {why}", others[place].name))
                }
                Ok(Reply::Said(_)) => whys.push(format!(
                    "{}: an answer to another question",
                    others[place].name
                )),
                Err(error) => whys.push(format!("{}: {error:#}", others[place].name)),
            }
        }
        if !keepers.stays(me) {
            return Err(NotClaimed::No(anyhow!(
                "other keepers have the machine now"
            )));
        }
        let enough = self.are_enough(machine, &keepers, &others, &promised);
        if enough && above == 0 {
            return Ok(Asked {
                keepers,
                others,
                promised,
                forgotten,
                made_of,
                ahead,
                whys,
                answers,
            });
        }
        whys.sort_unstable();
        let few = if enough { "not all" } else { "too few" };
        let error = anyhow!("{few} keepers promise term {term}: {}", whys.join("; "));
        Err(if above > 0 {
            NotClaimed::Higher(above, error)
        } else {
            NotClaimed::No(error)
        })
    }

    /// Whether those that `promised` are enough, with this keeper: one other mostly is. Unless what this one had is lost: then
    /// its own promise counts for nothing, and both others are needed. And while the keepers change it takes two of each three.
    fn are_enough(
        &self,
        machine: &Machine,
        keepers: &Set,
        others: &[Name],
        promised: &[(usize, Option<At>)],
    ) -> bool {
        let counts = !machine.is_damaged();
        rules::enough(keepers, |name| {
            let gave = |(place, _): &(usize, _)| others[*place].name == name;
            counts && name == self.options.name || promised.iter().any(gave)
        })
    }

    fn try_claim(
        &self,
        machine: &Arc<Machine>,
        term: u64,
        begin: bool,
        silent: bool,
        was: Option<String>,
    ) -> Result<Claimed, NotClaimed> {
        let me = &self.options.name;
        // The others are asked first. While they say no, nothing changed here, and a machine whose monitor only this keeper
        // lost goes on as it was. Nor did anything change there: whoever promises a term keeps everybody else waiting for this
        // server, and refuses every lower term from then on, which is not for a claim that comes to nothing. So they are asked
        // whether they would, and then to do it.
        if !begin {
            let asked = self.asks(machine, term, begin, silent, true)?;
            // This server came back just now, say, and is still getting its copy. The machine would stand still until all of that
            // is fetched, while somebody could go on with it at once, whose turn may only come a little later.
            if silent
                && let Some(ahead) = asked.ahead
                && machine.gives_way(&self.options.times)
            {
                let why = anyhow!("{ahead} has all of it, and may go first");
                return Err(NotClaimed::No(why));
            }
        }
        let Asked {
            mut keepers,
            others,
            mut promised,
            mut forgotten,
            made_of,
            ahead: _,
            whys,
            answers,
        } = self.asks(machine, term, begin, silent, false)?;
        let mine = match machine.promise(term, me, keepers.date(), For::Itself) {
            Ok(given) => {
                forgotten.push((given.newest, given.forgotten));
                if given.keepers.date() > keepers.date() {
                    keepers = given.keepers;
                }
                given.newest
            }
            Err(NotPromised::Promised(refused)) => {
                // Two keepers that promised the same term to each other: neither can have it. One of them goes on.
                let crossed = promised
                    .iter()
                    .any(|(place, _)| others[*place].name == refused.to);
                let error = anyhow!("{}", refused.why);
                return Err(if !silent || (crossed && *me < refused.to) {
                    NotClaimed::Crossed(error)
                } else {
                    NotClaimed::No(error)
                });
            }
            Err(NotPromised::No(why)) => return Err(NotClaimed::No(anyhow!(why))),
        };
        if !self.are_enough(machine, &keepers, &others, &promised) {
            // Its monitor named others just before this keeper promised.
            let error = anyhow!("its keepers changed meanwhile");
            return Err(NotClaimed::No(error));
        }
        machine.learns(&keepers).map_err(NotClaimed::No)?;
        if rules::is_over(&forgotten) {
            // A monitor ended it, or tried to, and nothing was confirmed since. Both that promised hear no lower term again;
            // once both note that it is over up to this term, nobody ever goes on.
            return Err(NotClaimed::Over(At {
                term,
                save: u64::MAX,
            }));
        }
        let from = rules::goes_on_from(mine, &promised);
        let from = from.ok_or_else(|| NotClaimed::No(anyhow!("too few promised")))?;
        let base = match from {
            rules::From::Mine(at) => at,
            rules::From::Theirs(place, at) => {
                let start = Instant::now();
                // Its monitor may never have spoken to this keeper.
                if let Some(made_of) = made_of
                    && machine.known.now().said.memory.is_empty()
                {
                    machine
                        .known
                        .change(|about| about.said = made_of)
                        .map_err(|error| NotClaimed::No(error.into()))?;
                }
                self.fetch(machine, term, &others[place])
                    .with_context(|| {
                        format!(
                            "save {at:?} could not be fetched from {}",
                            others[place].name
                        )
                    })
                    .map_err(NotClaimed::No)?;
                crate::say!(
                    "{}: fetched up to {at:?} from {} in {} ms",
                    machine.name,
                    others[place].name,
                    start.elapsed().as_millis()
                );
                Some(at)
            }
        };
        if base.is_some() && machine.newest() != base {
            return Err(NotClaimed::No(anyhow!("what was fetched is not {base:?}")));
        }
        if base.is_none() && !begin {
            return Err(NotClaimed::Nothing(format!(
                "neither this keeper nor {} has a save to go on from; {}",
                others[promised[0].0].name,
                whys.join("; ")
            )));
        }
        let dir = match base {
            Some(_) => machine
                .hand_out(term)
                .map_err(NotClaimed::No)?
                .display()
                .to_string(),
            None => String::new(),
        };
        // The other one may have answered since.
        let others = &others;
        while let Ok((place, reply)) = answers.try_recv() {
            match reply {
                Ok(Reply::Said(Answer::Promised { newest, .. })) => promised.push((place, newest)),
                // It would refuse the monitor too, which ends then.
                Ok(Reply::Refused(refused)) => {
                    let why = anyhow!("{}: {}", others[place].name, refused.why);
                    return Err(NotClaimed::Higher(refused.term, why));
                }
                _ => {}
            }
        }
        if let Some(at) = base {
            // The machine can speak again once two keepers follow it. One that is a few saves behind gets them now, and
            // needs no full copy from the monitor.
            std::thread::scope(|scope| {
                for (place, newest) in promised.iter().filter(|(_, newest)| *newest < base) {
                    scope.spawn(move || {
                        let other = &others[*place];
                        match self.pass_on(machine, term, other, *newest, at) {
                            Ok(()) => {
                                crate::say!("{}: brought {} up to {at:?}", machine.name, other.name)
                            }
                            Err(error) => crate::say!(
                                "{}: {} stays behind: {error:#}",
                                machine.name,
                                other.name
                            ),
                        }
                    });
                }
            });
        }
        let claimed = Claimed {
            term,
            at: base.unwrap_or_default(),
            dir,
            was,
        };
        machine.claims(me, &claimed).map_err(NotClaimed::No)?;
        Ok(claimed)
    }

    /// Gets what this keeper lacks from the one that has the newest save.
    fn fetch(&self, machine: &Machine, term: u64, from: &Name) -> Result<()> {
        let ask = Ask::Fetch {
            machine: machine.name.clone(),
            token: machine.known.now().token,
            after: machine.newest(),
        };
        let ask = says(Kind::Ask, 0, &ask);
        let mut stream = connect(&self.options.key, &from.at, Duration::from_secs(10), &ask)?;
        // Both keepers were told what the machine is made of by its monitor; the one that has the newest save knows best,
        // but a machine does not change while it is protected.
        let mut intake = Intake::new(machine, From::Claim, term, Self::shape(machine)?);
        loop {
            let (head, blocks) = read(&mut stream, MOST, || ())?;
            if head.kind == Kind::Answer {
                return match said(body(&head, &blocks)?)? {
                    Answer::Promised { .. } => Ok(()),
                    answer => bail!("{answer:?}"),
                };
            }
            intake.take(&head, blocks)?;
        }
    }

    fn shape(machine: &Machine) -> Result<Shape> {
        let shape = machine.known.now().said;
        ensure!(
            !shape.memory.is_empty(),
            "this keeper does not know what the machine is made of"
        );
        Ok(shape)
    }

    /// Sends a keeper that promised, and is behind, the saves it lacks: as the monitor of the new term would.
    fn pass_on(
        &self,
        machine: &Machine,
        term: u64,
        to: &Name,
        newest: Option<At>,
        at: At,
    ) -> Result<()> {
        let frames = machine
            .since(newest)
            .context("it is too far behind for the saves at hand")?;
        let about = machine.known.now();
        let open = Open {
            machine: machine.name.clone(),
            token: about.token,
            term,
            on: self.options.name.clone(),
            keepers: about.keepers.in_term(term),
            memory: about.said.memory,
            disks: about.said.disks,
        };
        let open = says(Kind::Open, 0, &open);
        let mut stream = connect(&self.options.key, &to.at, PASS_ON, &open)?;
        let (head, blocks) = read(&mut stream, STRANGER, || ())?;
        ensure!(
            head.kind == Kind::Opened,
            "it answered with a {:?}",
            head.kind
        );
        let opened: Opened = said(body(&head, &blocks)?)?;
        ensure!(opened.newest == newest, "it has another machine's shape");
        for frame in &frames {
            stream.write_all(frame.bytes())?;
        }
        loop {
            let (head, _) = read(&mut stream, STRANGER, || ())?;
            ensure!(
                head.kind == Kind::Have,
                "it answered with a {:?}",
                head.kind
            );
            if head.number == at.save {
                return Ok(());
            }
        }
    }
}

/// Those that were asked to promise a term, and what they said.
struct Asked {
    /// The machine's keepers, as the one says that knows the newest.
    keepers: Set,
    others: Vec<Name>,
    /// By their place among the others: the newest save of each that promised.
    promised: Vec<(usize, Option<At>)>,
    /// The same, and up to which save it forgot the machine.
    forgotten: Vec<(Option<At>, Option<At>)>,
    made_of: Option<Shape>,
    /// One that has more of the machine than this keeper could get without a whole copy.
    ahead: Option<String>,
    /// Why some did not.
    whys: Vec<String>,
    /// Somebody may still say something.
    answers: Receiver<(usize, Result<Reply>)>,
}

/// How a claim ended.
enum Got {
    Claimed(Claimed),
    /// The machine is kept no more.
    Over,
    /// Two keepers promised, and neither has a save to go on from.
    Nothing(String),
}

enum NotClaimed {
    /// Somebody promised this higher term.
    Higher(u64, anyhow::Error),
    /// Somebody else claimed at the same time, and this keeper goes on with a higher term.
    Crossed(anyhow::Error),
    /// The machine is kept no more, and everything up to this save is in its volumes.
    Over(At),
    /// Two promised, and neither has a save to go on from.
    Nothing(String),
    No(anyhow::Error),
}

/// What a watcher is told of a machine that was claimed because its server fell silent.
fn gone(machine: &Machine, claimed: &Claimed) -> Option<Vec<u8>> {
    let was = claimed.was.clone()?;
    let gone = Answer::Gone {
        machine: machine.name.clone(),
        was,
        term: claimed.term,
        at: claimed.at,
    };
    Some(says(Kind::Answer, 0, &gone))
}

enum Reply {
    Said(Answer),
    Refused(Refused),
}

/// Asks another keeper something that it answers with one frame.
fn question(key: &Key, at: &str, ask: &Ask) -> Result<(Reply, TcpStream)> {
    let mut stream = connect(key, at, ANSWER, &says(Kind::Ask, 0, ask))?;
    let (head, blocks) = read(&mut stream, STRANGER, || ())?;
    let body = body(&head, &blocks)?;
    let reply = match head.kind {
        Kind::Answer => Reply::Said(said(body)?),
        Kind::Refused => Reply::Refused(said(body)?),
        kind => bail!("a {kind:?} is no answer"),
    };
    Ok((reply, stream))
}
