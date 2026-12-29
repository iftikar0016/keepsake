//! The keeper of one server: who may speak to it, and how it takes a machine over for this server.

use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::net::{Shutdown, TcpListener, TcpStream, ToSocketAddrs};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::disk::Dir;
use crate::machine::{
    Claimed, For, From, Intake, Machine, NotOpened, NotPromised, Times, have, lock, now, read,
    send_since,
};
use crate::rules;
use crate::store::{About, Shape, Store};
use crate::wire::{
    Answer, Ask, At, Begin, HEAD, Head, Keeper as Name, Kind, MOST, Open, Opened, Refused, said,
    says,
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

#[derive(Debug, Clone)]
pub struct Options {
    /// This server's name in the cluster.
    pub name: String,
    pub listen: String,
    pub data: PathBuf,
    pub socket: PathBuf,
    pub times: Times,
    /// The size of each half of a machine's journal.
    pub half: u64,
}

/// A machine that is protected no more. Its token opens nothing again.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Forgotten {
    machine: String,
    token: String,
    /// Where keepers listen that have not been told yet.
    left: Vec<String>,
}

pub struct Keeper {
    options: Options,
    machines: Mutex<HashMap<String, Arc<Machine>>>,
    forgotten: Mutex<Vec<Forgotten>>,
    watchers: Mutex<Vec<UnixStream>>,
}

/// Reads back everything, then listens. Returns only when something fails that all machines need.
pub fn serve(options: Options) -> Result<()> {
    let _ = now();
    fs::create_dir_all(&options.data).context("the data directory cannot be made")?;
    fs::set_permissions(&options.data, fs::Permissions::from_mode(0o700))?;
    let forgotten = match fs::read(options.data.join("forgotten.json")) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("forgotten.json is damaged")?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error).context("forgotten.json cannot be read"),
    };
    let keeper = Arc::new(Keeper {
        machines: Mutex::default(),
        forgotten: Mutex::new(forgotten),
        watchers: Mutex::default(),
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

    let of = keeper.clone();
    std::thread::spawn(move || of.watch_silence());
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
    for stream in listener.incoming() {
        let Ok(stream) = stream else {
            // Out of files, most likely: some of them close soon.
            std::thread::sleep(TICK);
            continue;
        };
        let of = keeper.clone();
        std::thread::spawn(move || {
            let from = stream
                .peer_addr()
                .map_or_else(|_| "?".into(), |at| at.to_string());
            if let Err(error) = of.hear(stream)
                && !ended(&error)
            {
                crate::say!("from {from}: {error:#}");
            }
        });
    }
    Ok(())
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

fn connect(at: &str, wait: Duration) -> Result<TcpStream> {
    let address = at.to_socket_addrs()?.next().context("no address")?;
    let stream = TcpStream::connect_timeout(&address, CONNECT)?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(wait))?;
    stream.set_write_timeout(Some(wait))?;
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
                && machine != "forgotten.json"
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
            if name.starts_with(".gone-") {
                // Its removal was cut off.
                fs::remove_dir_all(entry.path())?;
                continue;
            }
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
        let machine = Machine::new(name, place, store, self.options.half);
        lock(&self.machines).insert(name.to_owned(), machine);
        Ok(Some(newest))
    }

    fn machine(&self, name: &str) -> Option<Arc<Machine>> {
        lock(&self.machines).get(name).cloned()
    }

    /// The machine, made if there is nothing of it here.
    fn machine_or_new(&self, name: &str, token: &str, keepers: &[Name]) -> Result<Arc<Machine>> {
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
                keepers: keepers.to_vec(),
                term: 0,
                to: String::new(),
                ended: false,
                said: Shape::default(),
                shape: Shape::default(),
                turn: 0,
                laid: None,
            },
        )?;
        let machine = Machine::new(name, place, store, self.options.half);
        machines.insert(name.to_owned(), machine.clone());
        crate::say!("{name}: begins to be kept");
        Ok(machine)
    }

    fn is_forgotten(&self, token: &str) -> bool {
        lock(&self.forgotten).iter().any(|it| it.token == token)
    }

    // What comes over the network.

    fn hear(&self, mut stream: TcpStream) -> Result<()> {
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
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
        if self.is_forgotten(&open.token) {
            let refused = Refused {
                why: "this machine is protected no more under that token".into(),
                term: 0,
                to: String::new(),
            };
            stream.write_all(&says(Kind::Refused, 0, &refused))?;
            return Ok(());
        }
        let machine = self.machine_or_new(&open.machine, &open.token, &open.keepers)?;
        // No word of refusal: which of two tokens is the newer one is not known here, and who is refused ends.
        ensure!(
            machine.known.now().token == open.token,
            "{}: another token",
            open.machine
        );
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
            Err(NotOpened::Later(error)) => return Err(error),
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
        let result = Self::take_in(&machine, &mut stream, number, open.term, shape, &opened);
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

    fn take_in(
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
        loop {
            let (head, blocks) = read(stream, MOST, || machine.hears())?;
            machine.works(true);
            let taken = intake.take(&head, blocks);
            machine.works(false);
            if let Some(number) = taken? {
                have(stream, number)?;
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
            } => {
                if begin && !self.is_forgotten(&token) && self.machine(&machine).is_none() {
                    self.machine_or_new(&machine, &token, &[])?;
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
                match found.promise(term, &to, wanted) {
                    Ok(newest) => {
                        crate::say!(
                            "{machine}: promised term {term} to {to}, newest save here {newest:?}"
                        );
                        Answer::Promised { newest }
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
                    }
                }
                None => Answer::No {
                    why: "nothing is known here of such a machine with that token".into(),
                },
            },
            Ask::Forget { machine, token } => {
                if mine(&machine, &token).is_some() {
                    self.forget(&machine, Vec::new())?;
                }
                Answer::Dropped
            }
            _ => Answer::No {
                why: "only this server's worker may ask that, through the socket".into(),
            },
        };
        Ok(stream.write_all(&says(Kind::Answer, 0, &answer))?)
    }

    // A machine that is protected no more.

    /// Removes everything of a machine here, and notes which keepers are still to be told.
    fn forget(&self, name: &str, left: Vec<String>) -> Result<()> {
        let mut machines = lock(&self.machines);
        let Some(machine) = machines.get(name).cloned() else {
            return Ok(());
        };
        {
            // Noted first: whatever happens next, it does not come back.
            let mut forgotten = lock(&self.forgotten);
            forgotten.push(Forgotten {
                machine: name.to_owned(),
                token: machine.known.now().token,
                left,
            });
            while forgotten.len() > 1000 {
                forgotten.remove(0);
            }
            self.write_forgotten(&forgotten)?;
        }
        machine.stop();
        let gone = self.options.data.join(format!(".gone-{name}-{}", now()));
        fs::rename(self.dir(name)?, &gone)?;
        fs::remove_dir_all(&gone)?;
        machines.remove(name);
        crate::say!("{name}: kept no more");
        Ok(())
    }

    fn write_forgotten(&self, forgotten: &[Forgotten]) -> Result<()> {
        let path = self.options.data.join("forgotten.json");
        let new = self.options.data.join("forgotten.new");
        let mut file = fs::File::create(&new)?;
        file.write_all(&serde_json::to_vec(forgotten)?)?;
        file.sync_all()?;
        fs::rename(&new, &path)?;
        fs::File::open(&self.options.data)?.sync_all()?;
        Ok(())
    }

    /// Tells the keepers that were not told yet, all of them or those of one machine.
    fn tell_forgotten(&self, machine: Option<&str>) {
        let mut asks = Vec::new();
        for it in lock(&self.forgotten).iter() {
            if machine.is_none_or(|machine| machine == it.machine) {
                asks.extend(
                    it.left
                        .iter()
                        .map(|at| (it.machine.clone(), it.token.clone(), at.clone())),
                );
            }
        }
        let told: Vec<_> = std::thread::scope(|scope| {
            let telling: Vec<_> = asks
                .iter()
                .map(|(machine, token, at)| {
                    scope.spawn(move || {
                        let ask = Ask::Forget {
                            machine: machine.clone(),
                            token: token.clone(),
                        };
                        matches!(question(at, &ask), Ok((Reply::Said(Answer::Dropped), _)))
                    })
                })
                .collect();
            telling
                .into_iter()
                .map(|it| it.join().unwrap_or(false))
                .collect()
        });
        if !told.contains(&true) {
            return;
        }
        let mut forgotten = lock(&self.forgotten);
        for ((_, token, at), _) in asks.iter().zip(told).filter(|(_, told)| *told) {
            for it in forgotten.iter_mut().filter(|it| it.token == *token) {
                it.left.retain(|left| left != at);
            }
        }
        if let Err(error) = self.write_forgotten(&forgotten) {
            crate::say!("forgotten.json cannot be written: {error:#}");
        }
    }

    fn others(&self, machine: &Machine) -> Vec<Name> {
        let mut keepers = machine.known.now().keepers;
        keepers.retain(|keeper| keeper.name != self.options.name);
        keepers
    }

    fn drop_machine(&self, name: &str) -> Result<()> {
        if let Some(machine) = self.machine(name) {
            let left = self
                .others(&machine)
                .into_iter()
                .map(|keeper| keeper.at)
                .collect();
            self.forget(name, left)?;
            self.tell_forgotten(Some(name));
        }
        Ok(())
    }

    // What this server's worker asks.

    fn hear_worker(self: &Arc<Self>, mut stream: UnixStream) {
        while let Ok((head, blocks)) = read(&mut stream, STRANGER, || ()) {
            let ask = body(&head, &blocks).and_then(|body| Ok(said::<Ask>(body)?));
            let answer = match ask {
                Ok(Ask::Watch) => {
                    // Its answers come as they happen.
                    if let Ok(watcher) = stream.try_clone() {
                        self.watch(watcher);
                    }
                    continue;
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
        let _ = stream.shutdown(Shutdown::Both);
    }

    fn answer_worker(&self, ask: Ask) -> Result<Answer> {
        Ok(match ask {
            Ask::Claim { machine, begin } => {
                let begins = begin.is_some();
                let found = match begin {
                    Some(begin) => self.begin(&machine, &begin)?,
                    None => self
                        .machine(&machine)
                        .context("this keeper has nothing of that machine")?,
                };
                let claimed = self.claim(&found, begins, None)?;
                let about = found.known.now();
                Answer::Claimed {
                    term: claimed.term,
                    at: claimed.at,
                    dir: claimed.dir,
                    token: about.token,
                    keepers: about.keepers,
                }
            }
            Ask::Drop { machine } => {
                self.drop_machine(&machine)?;
                Answer::Dropped
            }
            Ask::State => {
                let machines: Vec<_> = lock(&self.machines).values().cloned().collect();
                let mut machines: Vec<_> = machines.iter().map(|machine| machine.state()).collect();
                machines.sort_by(|a, b| a.machine.cmp(&b.machine));
                Answer::State { machines }
            }
            _ => bail!("only keepers ask each other that"),
        })
    }

    fn begin(&self, name: &str, begin: &Begin) -> Result<Arc<Machine>> {
        ensure!(
            begin.keepers.len() == 3 && begin.keepers.iter().any(|it| it.name == self.options.name),
            "a machine has three keepers, and the one asked is among them"
        );
        if let Some(there) = self.machine(name)
            && there.known.now().token != begin.token
        {
            // From when it was protected before. The worker speaks for the cluster, so the new token is the right one.
            self.drop_machine(name)?;
        }
        self.tell_forgotten(Some(name));
        self.machine_or_new(name, &begin.token, &begin.keepers)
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
            if at < again {
                continue;
            }
            let machines: Vec<_> = lock(&self.machines).values().cloned().collect();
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

    fn take_over(&self, machine: &Arc<Machine>, was: &str) {
        let start = Instant::now();
        let mut pause = Duration::from_millis(100);
        // From the first promise of its own on, nobody else sees to the machine: it goes on trying until somebody does.
        loop {
            match self.claim(machine, false, Some(was)) {
                Ok(claimed) => {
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
                Err(error) => {
                    crate::say!("{}: {was} is silent, not claimed: {error:#}", machine.name)
                }
            }
            let wait = pause + some(pause);
            pause = (pause * 2).min(Duration::from_secs(2));
            if machine.known.now().to != self.options.name {
                machine
                    .not_before
                    .store(now() + wait.as_millis() as u64, Ordering::Release);
                return;
            }
            std::thread::sleep(wait);
        }
    }

    // Claims: rule 4.

    /// `was`: the server that fell silent, if this keeper claims by itself for that.
    fn claim(&self, machine: &Arc<Machine>, begin: bool, was: Option<&str>) -> Result<Claimed> {
        let _one = lock(&machine.claim);
        if let Some(claimed) = machine.claimed() {
            return Ok(claimed);
        }
        let me = &self.options.name;
        let before = machine.known.now();
        let mut silent = was.is_some();
        if silent && before.to == *me {
            // A claim for silence that got as far as its own promise, and failed then: it goes on, and may insist.
            ensure!(!machine.is_connected(), "its monitor runs here");
            silent = false;
        } else if silent {
            let still = machine.silent(me, &self.options.times).is_some();
            ensure!(still, "it is heard again");
        }
        let others = self.others(machine);
        ensure!(others.len() == 2, "its keepers are not known here yet");
        let mut above = 0;
        let mut why = anyhow!("nobody answered");
        for attempt in 0..8 {
            if attempt > 0 {
                std::thread::sleep(some(Duration::from_millis(20 << attempt.min(3))));
            }
            let about = machine.known.now();
            if silent && about.term != before.term {
                bail!("term {} was promised to {} meanwhile", about.term, about.to);
            }
            let term = above.max(about.term) + 1;
            let was = was.map(str::to_owned);
            match self.try_claim(machine, term, &others, begin, silent, was) {
                Ok(claimed) => return Ok(claimed),
                Err(NotClaimed::Higher(there, error)) => {
                    above = above.max(there);
                    why = error;
                }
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

    fn try_claim(
        &self,
        machine: &Arc<Machine>,
        term: u64,
        others: &[Name],
        begin: bool,
        silent: bool,
        was: Option<String>,
    ) -> Result<Claimed, NotClaimed> {
        let me = &self.options.name;
        let token = machine.known.now().token;
        let (tell, answers) = channel();
        for (place, other) in others.iter().enumerate() {
            let (tell, at) = (tell.clone(), other.at.clone());
            let ask = Ask::Promise {
                machine: machine.name.clone(),
                token: token.clone(),
                term,
                to: me.clone(),
                begin,
                silent,
            };
            std::thread::spawn(move || {
                let _ = tell.send((place, question(&at, &ask).map(|(reply, _)| reply)));
            });
        }
        drop(tell);

        // The others are asked first. While they say no, nothing changed here, and a machine whose monitor only this keeper
        // lost goes on as it was. One promise is enough, with the one given here next: nobody waits for a dead server.
        // Unless what this one had is lost: then its own promise counts for nothing, and both others are needed.
        let needed = if machine.is_damaged() { 2 } else { 1 };
        let mut promised = Vec::new();
        let mut above = 0;
        let mut whys = Vec::new();
        for (place, reply) in &answers {
            match reply {
                Ok(Reply::Said(Answer::Promised { newest })) => {
                    promised.push((place, newest));
                    if promised.len() == needed {
                        break;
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
        if promised.len() < needed {
            let error = anyhow!("too few keepers promised term {term}: {}", whys.join("; "));
            return Err(if above > 0 {
                NotClaimed::Higher(above, error)
            } else {
                NotClaimed::No(error)
            });
        }
        let mine = match machine.promise(term, me, For::Itself) {
            Ok(mine) => mine,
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
        let from = rules::goes_on_from(mine, &promised);
        let from = from.ok_or_else(|| NotClaimed::No(anyhow!("too few promised")))?;
        let base = match from {
            rules::From::Mine(at) => at,
            rules::From::Theirs(place, at) => {
                let start = Instant::now();
                self.fetch(machine, term, &token, &others[place])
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
        if machine.newest() != base {
            return Err(NotClaimed::No(anyhow!("what was fetched is not {base:?}")));
        }
        if base.is_none() && !begin {
            return Err(NotClaimed::No(anyhow!(
                "neither this keeper nor {} has a whole copy; {}",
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
        while let Ok((place, reply)) = answers.try_recv() {
            if let Ok(Reply::Said(Answer::Promised { newest })) = reply {
                promised.push((place, newest));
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
    fn fetch(&self, machine: &Machine, term: u64, token: &str, from: &Name) -> Result<()> {
        let mut stream = connect(&from.at, Duration::from_secs(10))?;
        let ask = Ask::Fetch {
            machine: machine.name.clone(),
            token: token.to_owned(),
            after: machine.newest(),
        };
        stream.write_all(&says(Kind::Ask, 0, &ask))?;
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
        let mut stream = connect(&to.at, PASS_ON)?;
        let open = Open {
            machine: machine.name.clone(),
            token: about.token,
            term,
            on: self.options.name.clone(),
            keepers: about.keepers,
            memory: about.said.memory,
            disks: about.said.disks,
        };
        stream.write_all(&says(Kind::Open, 0, &open))?;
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

enum NotClaimed {
    /// Somebody promised this higher term.
    Higher(u64, anyhow::Error),
    /// Somebody else claimed at the same time, and this keeper goes on with a higher term.
    Crossed(anyhow::Error),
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
fn question(at: &str, ask: &Ask) -> Result<(Reply, TcpStream)> {
    let mut stream = connect(at, ANSWER)?;
    stream.write_all(&says(Kind::Ask, 0, ask))?;
    let (head, blocks) = read(&mut stream, STRANGER, || ())?;
    let body = body(&head, &blocks)?;
    let reply = match head.kind {
        Kind::Answer => Reply::Said(said(body)?),
        Kind::Refused => Reply::Refused(said(body)?),
        kind => bail!("a {kind:?} is no answer"),
    };
    Ok((reply, stream))
}
