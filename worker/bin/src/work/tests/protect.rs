//! Protected machines: what the worker does with its keeper, its vmms and its disks, against a stand-in of each. The three
//! keepers are one here: what one promised, all did.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use virtax_keeper::wire::{Answer, Ask, At, HEAD, Head, Kept, Kind, said, says};
use virtax_machine::proto as model;

use super::*;
use crate::state::{LiveLeft, Protected};

mod entrances;
mod moves;
mod past;

const NODES: [&str; 3] = ["worker-0", "worker-1", "worker-2"];

#[derive(Default)]
struct Kept3 {
    machines: BTreeMap<String, Saves>,
    asked: Vec<(String, Ask)>,
    /// The machines it forgot, and how many disks each worker had let go when it was asked to.
    forgot: BTreeMap<String, usize>,
    /// No other keeper is in reach: this one forgets a machine, and cannot say that it is over.
    alone: bool,
    /// Why every claim is refused, while it is.
    no: Option<String>,
    /// The keepers that have m from another protection than the others, by its token.
    before: BTreeMap<String, String>,
}

#[derive(Default)]
struct Saves {
    begun: Option<virtax_keeper::wire::Begin>,
    term: u64,
    to: String,
    /// Another worker's keeper claimed it, and its worker has not asked yet.
    claimed: bool,
    never_whole: bool,
}

#[derive(Clone, Default)]
struct Keepers {
    has: Arc<Mutex<Kept3>>,
    gone: Arc<Mutex<BTreeMap<String, Vec<mpsc::UnboundedSender<Answer>>>>>,
    dir: PathBuf,
    disks: Arc<Mutex<Vec<Arc<Mutex<Here>>>>>,
}

impl Keepers {
    fn serve(&self, node: &str) -> PathBuf {
        let at = self.dir.join(format!("{node}.keeper"));
        let _ = std::fs::remove_file(&at);
        let listens = tokio::net::UnixListener::bind(&at).unwrap();
        let (keepers, node) = (self.clone(), node.to_owned());
        tokio::spawn(async move {
            while let Ok((mut worker, _)) = listens.accept().await {
                let (keepers, node) = (keepers.clone(), node.clone());
                tokio::spawn(async move {
                    let mut head = [0; HEAD];
                    if worker.read_exact(&mut head).await.is_err() {
                        return;
                    }
                    let head = Head::read(&head).unwrap();
                    let mut body = vec![0; head.length as usize];
                    worker.read_exact(&mut body).await.unwrap();
                    let ask: Ask = said(&body).unwrap();
                    if ask == Ask::Watch {
                        let (tell, mut told) = mpsc::unbounded_channel();
                        keepers
                            .gone
                            .lock()
                            .unwrap()
                            .entry(node)
                            .or_default()
                            .push(tell);
                        let mut hung_up = [0; 1];
                        loop {
                            tokio::select! {
                                Some(gone) = told.recv() => {
                                    let gone = says(Kind::Answer, 0, &gone);
                                    if worker.write_all(&gone).await.is_err() {
                                        return;
                                    }
                                }
                                _ = worker.read(&mut hung_up) => return,
                            }
                        }
                    }
                    let answer = keepers.answer(&node, ask);
                    let _ = worker.write_all(&says(Kind::Answer, 0, &answer)).await;
                });
            }
        });
        at
    }

    fn answer(&self, node: &str, ask: Ask) -> Answer {
        let mut has = self.has.lock().unwrap();
        has.asked.push((node.to_owned(), ask.clone()));
        let no = has.no.clone();
        match ask {
            Ask::Claim { .. } if no.is_some() => Answer::No {
                why: no.unwrap_or_default(),
            },
            Ask::Claim { machine, begin } => {
                if let Some(begin) = begin {
                    has.forgot.remove(&machine);
                    has.machines.insert(
                        machine.clone(),
                        Saves {
                            begun: Some(begin),
                            term: 1,
                            to: node.to_owned(),
                            ..Default::default()
                        },
                    );
                    return self.claimed(&has.machines[&machine], At::default());
                }
                if has.forgot.contains_key(&machine) {
                    return match has.alone {
                        true => Answer::No {
                            why: String::from("no other keeper is in reach"),
                        },
                        false => Answer::Dropped,
                    };
                }
                let Some(saves) = has
                    .machines
                    .get_mut(&machine)
                    .filter(|saves| !saves.never_whole)
                else {
                    return Answer::Nothing {
                        why: String::from("no keeper has it whole"),
                    };
                };
                if !(std::mem::take(&mut saves.claimed) && saves.to == node) {
                    saves.term += 1;
                    saves.to = node.to_owned();
                }
                let at = At {
                    term: saves.term - 1,
                    save: 7,
                };
                self.claimed(saves, at)
            }
            Ask::Clear { machine, known_as } => {
                let token = has.before.get(node).cloned().unwrap_or_else(|| {
                    let saves = &has.machines[&machine];
                    saves.begun.as_ref().unwrap().token.clone()
                });
                assert_eq!(known_as, virtax_keeper::wire::known_as(&token));
                assert!(has.before.remove(node).is_some(), "it counts");
                Answer::Dropped
            }
            // The other two have it still.
            Ask::Leave { .. } => Answer::Dropped,
            Ask::Drop { machine } => {
                has.machines.remove(&machine);
                let let_go = self
                    .disks
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|here| here.lock().unwrap().dropped.len())
                    .sum();
                has.forgot.insert(machine, let_go);
                match has.alone {
                    true => Answer::No {
                        why: String::from("no other keeper is in reach"),
                    },
                    false => Answer::Dropped,
                }
            }
            Ask::State => Answer::State {
                machines: has
                    .machines
                    .iter()
                    .map(|(machine, saves)| Kept {
                        machine: machine.clone(),
                        on: saves.to.clone(),
                        promised: saves.term,
                        promised_to: saves.to.clone(),
                        newest: None,
                        whole: !saves.never_whole,
                        connected: true,
                        silent_ms: 0,
                        journal_bytes: 0,
                        flush_p50_us: 0,
                        flush_p99_us: 0,
                        known_as: has
                            .before
                            .get(node)
                            .or(saves.begun.as_ref().map(|begun| &begun.token))
                            .map(|token| virtax_keeper::wire::known_as(token))
                            .unwrap_or_default(),
                        ..Default::default()
                    })
                    .collect(),
            },
            Ask::Moment { .. } if self.dir.join("moment").exists() => Answer::Moment {
                at: At { term: 1, save: 4 },
                taken: 4,
                dir: self.dir.join("moment").display().to_string(),
            },
            other => Answer::No {
                why: format!("{other:?} is not for a worker to ask"),
            },
        }
    }

    fn claimed(&self, saves: &Saves, at: At) -> Answer {
        let begun = saves.begun.clone().unwrap();
        Answer::Claimed {
            term: saves.term,
            at,
            dir: self.dir.display().to_string(),
            token: begun.token,
            keepers: virtax_keeper::wire::Set::of(&begun.keepers),
        }
    }

    /// The keeper of `to` claims `machine`, whose server `was` fell silent.
    fn claims(&self, to: &str, machine: &str, was: &str) {
        let term = {
            let mut has = self.has.lock().unwrap();
            let saves = has.machines.get_mut(machine).unwrap();
            saves.term += 1;
            saves.to = to.to_owned();
            saves.claimed = true;
            saves.term
        };
        for worker in &self.gone.lock().unwrap()[to] {
            let _ = worker.send(Answer::Gone {
                machine: machine.to_owned(),
                was: was.to_owned(),
                term,
                at: At::default(),
            });
        }
    }

    /// How many workers of `node` listen to their keeper: a real one claims nothing while none does.
    fn listening(&self, node: &str) -> usize {
        let gone = self.gone.lock().unwrap();
        gone.get(node).map_or(0, |workers| {
            workers.iter().filter(|to| !to.is_closed()).count()
        })
    }

    fn claims_of(&self, node: &str) -> usize {
        self.has
            .lock()
            .unwrap()
            .asked
            .iter()
            .filter(|(of, ask)| of == node && matches!(ask, Ask::Claim { .. }))
            .count()
    }

    fn has(&self, machine: &str) -> bool {
        self.has.lock().unwrap().machines.contains_key(machine)
    }
}

/// One worker with its storage server and its vmms.
struct Side {
    local: Arc<Local>,
    processes: Arc<FakeProcesses>,
    here: Arc<Mutex<Here>>,
    storage: FakeStorage,
    keeper: PathBuf,
    memory: FakeMemory,
    directory: PathBuf,
    replaced_after: Option<Duration>,
    shared: Option<Arc<Shared<Local, FakeProcesses>>>,
    working: Option<(
        CancellationToken,
        tokio::task::JoinHandle<anyhow::Result<()>>,
    )>,
}

impl Side {
    async fn start(&mut self) {
        let stop = CancellationToken::new();
        let link_at = self.directory.join("link.sock");
        let _ = std::fs::remove_file(&link_at);
        let (at, serving, storage) = (link_at.clone(), stop.clone(), self.storage.clone());
        tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder().add_service(StorageLinkServer::new(storage)),
                &at,
                serving,
            )
            .await
        });
        let worker = Worker::new(Parts {
            cluster: self.local.clone(),
            link: Link::open(link_at, self.local.clone()),
            memory: Arc::new(self.memory.clone()),
            processes: self.processes.clone(),
            paths: Paths {
                vmm: "virtax-vmm".into(),
                vmms: self.directory.join("vmm"),
                blocks: self.directory.join("blocks.sock"),
                held: self.directory.join("held.json"),
                taps: "vx".into(),
            },
            spare: 1,
            sockets: Sockets::default(),
            maker: Some(Arc::new(FakeMaker)),
            network: None,
            nets: nets(),
        })
        .unwrap()
        .with_keeper(self.keeper.clone())
        .with_replaced_after(self.replaced_after)
        .with_node_key(toml::Value::from("a node key").try_into().unwrap())
        .answering(self.local.asked());
        self.shared = Some(Arc::clone(&worker.shared));
        self.working = Some((stop.clone(), tokio::spawn(worker.work(stop))));
    }

    async fn stop(&mut self) {
        if let Some((stop, working)) = self.working.take() {
            stop.cancel();
            let _ = tokio::time::timeout(Duration::from_secs(10), working).await;
        }
    }

    /// How each vmm here that has `machine` keeps it, while it does.
    fn vmms(&self, machine: &str) -> Vec<Option<vmm::Kept>> {
        self.processes
            .running
            .lock()
            .unwrap()
            .values()
            .map(|(_, vmm)| vmm.0.lock().unwrap())
            .filter(|held| {
                held.holding
                    .as_ref()
                    .is_some_and(|(holding, _)| holding.id == machine)
            })
            .filter(|held| !held.stands_by)
            .map(|held| held.kept.clone())
            .collect()
    }

    /// How many vmms here stand by for `machine`, and whether the one that has it went on with it after it did.
    fn standbys(&self, machine: &str) -> (usize, bool) {
        let running = self.processes.running.lock().unwrap();
        let of: Vec<_> = running
            .values()
            .map(|(_, vmm)| vmm.0.lock().unwrap())
            .filter(|held| {
                held.holding
                    .as_ref()
                    .is_some_and(|(holding, _)| holding.id == machine)
            })
            .map(|held| (held.stands_by, held.went_on))
            .collect();
        (
            of.iter().filter(|(stands_by, _)| *stands_by).count(),
            of.iter().any(|(_, went_on)| *went_on),
        )
    }

    /// The vmm of `machine` ends by itself, as one that is killed, or that its keepers refuse.
    fn vmm_dies(&self, machine: &str) {
        self.processes
            .running
            .lock()
            .unwrap()
            .retain(|_, (stop, vmm)| {
                let its = vmm
                    .0
                    .lock()
                    .unwrap()
                    .holding
                    .as_ref()
                    .is_some_and(|(holding, _)| holding.id == machine);
                if its {
                    stop.cancel();
                }
                !its
            });
    }

    fn disk_orders(&self) -> Vec<(&'static str, String)> {
        self.here.lock().unwrap().disks.clone()
    }

    fn drops(&self) -> usize {
        self.here.lock().unwrap().dropped.len()
    }
}

struct Three {
    _directory: tempfile::TempDir,
    local: Arc<Local>,
    keepers: Keepers,
    sides: Vec<Side>,
}

impl Three {
    /// Three workers, the first with machine "m" running on it.
    async fn new() -> Self {
        Self::replacing_after(None).await
    }

    async fn replacing_after(replaced_after: Option<Duration>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let local = Arc::new(
            Local::open(
                "worker-0".into(),
                directory.path().join("record.json"),
                || State::new(64 * MIB, Vec::new()),
            )
            .unwrap(),
        );
        let keepers = Keepers {
            dir: directory.path().to_owned(),
            ..Default::default()
        };
        let mut sides = Vec::new();
        for node in NODES {
            let own = directory.path().join(node);
            std::fs::create_dir_all(&own).unwrap();
            let local = match node {
                "worker-0" => local.clone(),
                _ => Arc::new(local.beside(node.into())),
            };
            let here: Arc<Mutex<Here>> = Arc::default();
            keepers.disks.lock().unwrap().push(here.clone());
            let mut side = Side {
                storage: FakeStorage {
                    cluster: local.clone(),
                    kept: Arc::default(),
                    here: here.clone(),
                    lives: Arc::default(),
                },
                local,
                processes: Arc::new(FakeProcesses::default()),
                here,
                keeper: keepers.serve(node),
                memory: FakeMemory::default(),
                directory: own,
                replaced_after,
                shared: None,
                working: None,
            };
            side.start().await;
            sides.push(side);
        }
        let three = Self {
            _directory: directory,
            local,
            keepers,
            sides,
        };
        want(
            &three.local,
            Want::Volume {
                volume: "m.root".into(),
                size: 64 * MIB,
                over: Vec::new(),
            },
        )
        .await;
        want(
            &three.local,
            Want::Create {
                machine: "m".into(),
                shape: Shape {
                    cpus: 1,
                    memory: 64 * MIB,
                    boot: "root".into(),
                    nets: eth0("10.64.0.3"),
                },
                boot: Boot::Kernel {
                    kernel: "/kernel".into(),
                    command_line: String::new(),
                    assets: None,
                },
                disks: vec![Disk {
                    name: "root".into(),
                    volume: "m.root".into(),
                }],
                begin: None,
            },
        )
        .await;
        want(&three.local, phase_of("m", Phase::Running)).await;
        three
            .until("every worker listens to its keeper", |three| {
                NODES.iter().all(|node| three.keepers.listening(node) == 1)
            })
            .await;
        three
    }

    async fn protected() -> Self {
        Self::new().await.once_protected().await
    }

    async fn once_protected(self) -> Self {
        let three = self;
        three.protect();
        three
            .until("it is protected", |three| three.term() > 0)
            .await;
        three
    }

    /// The cluster wants it protected, and chose its keepers.
    fn protect(&self) {
        self.change(|m| {
            m.protected = Some(Protected {
                keepers: NODES.map(NodeName::from).to_vec(),
                ..Default::default()
            });
        });
    }

    fn change(&self, change: impl FnOnce(&mut Machine)) {
        self.local
            .change(|state| change(state.machines.get_mut(&MachineId::from("m")).unwrap()))
            .unwrap();
    }

    fn m(&self) -> Machine {
        self.local.state().machines[&MachineId::from("m")].clone()
    }

    fn term(&self) -> u64 {
        self.m().protected.map_or(0, |kept| kept.term)
    }

    async fn until(&self, what: &str, holds: impl Fn(&Self) -> bool) {
        let waited = tokio::time::timeout(Duration::from_secs(10), async {
            while !holds(self) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        if waited.await.is_err() {
            panic!(
                "waited 10 s until {what}; the machine: {:?}; its vmms: {:?}",
                self.m(),
                self.sides
                    .iter()
                    .map(|side| side.vmms("m"))
                    .collect::<Vec<_>>()
            );
        }
    }

    /// Every vmm of the machine, on whichever worker, must be one that keeps it: a boot would lose what was promised.
    #[track_caller]
    fn never_booted(&self) {
        for side in &self.sides {
            for kept in side.vmms("m") {
                let kept = kept.expect("the machine was booted from its volumes");
                assert_eq!(kept.node_key.as_deref(), Some("a node key"));
            }
        }
    }

    async fn end(mut self) {
        for side in &mut self.sides {
            side.stop().await;
        }
    }
}

#[tokio::test]
async fn a_machine_wanted_protected_is_begun_with_its_three_keepers_and_its_disks_stand_still() {
    let three = Three::protected().await;
    let m = three.m().protected.unwrap();
    assert_eq!(m.term, 1);
    let live = three.local.state().volumes[&VolumeName::from("m.root")]
        .live
        .clone()
        .unwrap();
    assert_eq!(
        m.volumes,
        [(
            VolumeName::from("m.root"),
            LiveLeft {
                layer: live,
                end: 0,
                sequence: 0
            }
        )]
    );
    let kept = three.sides[0].vmms("m")[0].clone().unwrap();
    assert_eq!((kept.term, kept.on.as_str()), (1, "worker-0"));
    assert_eq!(kept.goes_on, None, "it ran on while it was begun");
    assert_eq!(
        kept.keepers
            .iter()
            .map(|keeper| (keeper.name.as_str(), keeper.at.as_str()))
            .collect::<Vec<_>>(),
        NODES.map(|node| (node, "127.0.0.1:7410"))
    );
    assert_eq!(three.sides[0].here.lock().unwrap().released, ["m.root"]);
    three
        .until("the other two follow its disk", |three| {
            three.sides[1..].iter().all(|side| {
                side.disk_orders()
                    .contains(&("follow", String::from("m.root")))
            })
        })
        .await;
    assert!(
        three.sides[0]
            .disk_orders()
            .iter()
            .all(|(what, _)| *what != "resume"),
        "nothing lets its disk take writes while it is protected"
    );
    three.end().await;
}

#[tokio::test]
async fn a_vmm_that_ends_alone_is_followed_at_once_by_one_that_goes_on_from_the_newest_save() {
    let three = Three::protected().await;
    let since = Instant::now();
    three.sides[0].vmm_dies("m");
    three
        .until("it goes on", |three| {
            three.never_booted();
            three.term() == 2
        })
        .await;
    assert!(
        since.elapsed() < Duration::from_millis(900),
        "another keeper claims it after a second: {:?}",
        since.elapsed()
    );
    let kept = three.sides[0].vmms("m")[0].clone().unwrap();
    let from = kept.goes_on.unwrap();
    assert_eq!((kept.term, from.term, from.save), (2, 1, 7));
    assert_eq!(from.from, three.keepers.dir.display().to_string());
    assert!(
        three.sides[0].processes.taken_states().is_empty(),
        "the vmm reads the state where it goes on from: it is not in the form of a saved one"
    );
    assert_eq!(three.m().phase, Phase::Running);
    assert_eq!(three.sides[0].drops(), 0, "its disks stay");
    three.end().await;
}

#[tokio::test]
async fn a_worker_started_again_keeps_the_vmm_it_finds_and_goes_on_with_a_machine_that_has_none() {
    let mut three = Three::protected().await;
    three.sides[0].stop().await;
    three.sides[0].start().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(three.sides[0].vmms("m").len(), 1);
    assert_eq!(three.keepers.claims_of("worker-0"), 1, "nothing began anew");
    three.sides[0].stop().await;
    three.sides[0].vmm_dies("m");
    three.sides[0].start().await;
    three
        .until("it goes on", |three| {
            three.never_booted();
            three.term() == 2
        })
        .await;
    three.end().await;
}

/// The one hook: a protected machine is never booted, however long its keepers cannot say what its newest save is.
#[tokio::test]
async fn while_its_keepers_say_no_a_protected_machine_waits_and_says_why_and_is_not_booted() {
    let three = Three::protected().await;
    three.keepers.has.lock().unwrap().no = Some(String::from("only one of three is there"));
    three.sides[0].vmm_dies("m");
    let until = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < until {
        three.never_booted();
        assert!(three.sides[0].vmms("m").is_empty());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    says_why(&three, "only one of three is there").await;
    assert_eq!(three.m().phase, Phase::Running, "it is not said stopped");
    assert_eq!(
        three.sides[0].drops(),
        0,
        "and its disk is not let go as idle"
    );
    three.keepers.has.lock().unwrap().no = None;
    three
        .until("it goes on", |three| {
            three.never_booted();
            three.term() == 2
        })
        .await;
    three.end().await;
}

#[tokio::test]
async fn a_silent_servers_machine_goes_on_at_the_keeper_that_claimed_it_and_ends_where_it_was() {
    let mut three = Three::protected().await;
    let since = Instant::now();
    three.keepers.claims("worker-2", "m", "worker-0");
    three
        .until("it runs there", |three| {
            three.sides[2]
                .vmms("m")
                .iter()
                .flatten()
                .any(|kept| kept.goes_on.is_some())
        })
        .await;
    assert!(
        since.elapsed() < Duration::from_millis(500),
        "{:?}",
        since.elapsed()
    );
    assert_eq!(three.m().on, Some("worker-2".into()));
    assert_eq!(three.sides[2].vmms("m")[0].as_ref().unwrap().term, 2);
    assert!(
        three.sides[2].here.lock().unwrap().held.contains("m.root"),
        "its disk is opened there as one that takes no write"
    );
    assert!(
        !crate::work::redirect::flips::tapped("worker-2", "m").is_empty(),
        "what is sent to it goes to its tap there, before it runs"
    );
    // The first worker was there all the time: it ends what it has, gives its disk up as it is, and says nothing.
    three
        .until("nothing is left where it was", |three| {
            three.sides[0].vmms("m").is_empty()
                && three.sides[0]
                    .disk_orders()
                    .contains(&("give up", String::from("m.root")))
        })
        .await;
    assert_eq!(three.sides[0].drops(), 0);
    assert_eq!(three.m().phase, Phase::Running);
    assert_eq!(three.keepers.claims_of("worker-0"), 1);
    // And from there it goes on to a third.
    three.sides[2].stop().await;
    three.sides[2].vmm_dies("m");
    three.keepers.claims("worker-1", "m", "worker-2");
    three
        .until("it runs on the third", |three| {
            three.never_booted();
            three.term() == 3 && !three.sides[1].vmms("m").is_empty()
        })
        .await;
    // The one that was away when it was taken over leaves it alone too.
    three.sides[2].start().await;
    three
        .until("the returning worker gives its disk up", |three| {
            three.sides[2]
                .disk_orders()
                .contains(&("give up", String::from("m.root")))
        })
        .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(three.sides[2].vmms("m").is_empty());
    assert_eq!(three.sides[2].drops(), 0);
    assert_eq!(three.m().on, Some("worker-1".into()));
    three.end().await;
}

/// The server that fell silent may have claimed the machine itself and never come to run it: the cluster still has the machine
/// where it ran before.
#[tokio::test]
async fn a_takeover_is_from_the_server_the_cluster_knows_whoever_claimed_the_machine_meanwhile() {
    let mut three = Three::protected().await;
    three.sides[0].stop().await;
    three.sides[0].vmm_dies("m");
    three.keepers.claims("worker-1", "m", "worker-2");
    three
        .until("it runs on the other", |three| {
            three.never_booted();
            !three.sides[1].vmms("m").is_empty()
        })
        .await;
    assert_eq!(three.m().on, Some("worker-1".into()));
    three.end().await;
}

#[tokio::test]
async fn a_takeover_the_cluster_refuses_runs_nothing() {
    let three = Three::protected().await;
    three.change(|m| m.protected.as_mut().unwrap().keepers = vec!["worker-0".into()]);
    three.keepers.claims("worker-1", "m", "worker-0");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(three.sides[1].vmms("m").is_empty());
    assert_eq!(three.m().on, Some("worker-0".into()));
    three.end().await;
}

/// Waited for: the reasons are the program's own, and other tests here have a machine of this name too.
async fn says_why(three: &Three, why: &str) {
    three
        .until(&format!("the machine says {why:?}"), |_| {
            crate::waiting::reason(&"m".into(), crate::waiting::Source::Worker)
                .is_some_and(|said| said.contains(why))
        })
        .await;
}

fn stop(three: &Three) {
    three.change(|m| m.wanted = Phase::Stopped);
}

async fn stopped(three: &Three) {
    three
        .until("it is stopped", |three| {
            three.m().phase == Phase::Stopped && !three.keepers.has("m")
        })
        .await;
    let settled = three.sides[0].processes.settled.lock().unwrap().clone();
    let last = settled
        .last()
        .expect("what was kept is written to its disk");
    assert_eq!(
        (last.volume.as_str(), last.block.as_str()),
        ("m.root", "root")
    );
    assert!(last.data.ends_with("disk-0") && last.map.ends_with("disk-0.map"));
    let orders = three.sides[0].disk_orders();
    assert!(
        orders.contains(&("resume", String::from("m.root"))),
        "its disk takes writes again before: {orders:?}"
    );
    assert!(three.sides[0].drops() > 0, "and it is let go after");
    assert_eq!(
        three.keepers.has.lock().unwrap().forgot["m"],
        0,
        "its keepers forget it before anybody else may write its disk"
    );
    assert_eq!(three.term(), 0, "nobody opens it from its old end");
}

#[tokio::test]
async fn a_stop_writes_what_was_kept_to_the_disks_before_they_are_let_go() {
    let three = Three::protected().await;
    stop(&three);
    stopped(&three).await;
    // Wanted again it boots, from volumes that have everything, and is protected anew.
    three.protect();
    three.change(|m| {
        m.wanted = Phase::Running;
        m.on = Some("worker-0".into());
    });
    three
        .until("it is protected anew", |three| three.term() == 1)
        .await;
    assert_eq!(three.sides[0].vmms("m")[0].as_ref().unwrap().goes_on, None);
    three.end().await;
}

#[tokio::test]
async fn a_stop_that_is_cut_off_is_done_from_its_beginning_and_lets_nothing_go_before() {
    let mut three = Three::protected().await;
    let fails = three.sides[0].processes.settles_fail.clone();
    fails.store(true, std::sync::atomic::Ordering::SeqCst);
    stop(&three);
    three
        .until("it is tried", |three| {
            !three.sides[0].processes.settled.lock().unwrap().is_empty()
        })
        .await;
    assert_eq!(three.sides[0].drops(), 0);
    assert_ne!(three.m().phase, Phase::Stopped);
    assert!(three.keepers.has("m"), "what is not written yet stays kept");
    three.sides[0].stop().await;
    fails.store(false, std::sync::atomic::Ordering::SeqCst);
    three.sides[0].start().await;
    stopped(&three).await;
    three.end().await;
}

#[tokio::test]
async fn a_machine_stopped_while_its_vmm_is_gone_or_its_keepers_are_away_loses_nothing() {
    let three = Three::protected().await;
    three.keepers.has.lock().unwrap().no = Some(String::from("only one of three is there"));
    three.sides[0].vmm_dies("m");
    three
        .until("its vmm is gone", |three| {
            three.sides[0].vmms("m").is_empty()
        })
        .await;
    stop(&three);
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_ne!(
        three.m().phase,
        Phase::Stopped,
        "its last writes are not here"
    );
    assert_eq!(three.sides[0].drops(), 0);
    three.keepers.has.lock().unwrap().no = None;
    stopped(&three).await;
    three.end().await;
}

#[tokio::test]
async fn a_machine_unprotected_runs_on_with_its_disks_taking_writes_and_no_keeper_has_it() {
    let three = Three::protected().await;
    three.change(|m| m.protected.as_mut().unwrap().ending = true);
    three
        .until("it is protected no more", |three| {
            three.m().protected.is_none()
        })
        .await;
    assert_eq!(
        three.sides[0].vmms("m"),
        [None],
        "its vmm runs on, keeping nothing"
    );
    assert!(!three.keepers.has("m"));
    assert!(
        three.sides[0]
            .disk_orders()
            .contains(&("resume", String::from("m.root")))
    );
    // From here on it is a machine like any other: its volumes have everything.
    three.sides[0].vmm_dies("m");
    let claims = three.keepers.claims_of("worker-0");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(three.keepers.claims_of("worker-0"), claims);
    three.end().await;
}

/// Its server dies after it was asked for and before the cluster knows that its volumes are written to: another one of its
/// keepers goes on with it and ends its protection there. The first one comes back, and writes nothing.
#[tokio::test]
async fn a_machine_whose_server_dies_as_it_is_to_be_unprotected_goes_on_elsewhere_and_is_so_there()
{
    for lifted in [false, true] {
        let mut three = Three::protected().await;
        let resumed = |three: &Three, side: usize| {
            let orders = three.sides[side].disk_orders();
            orders.contains(&("resume", String::from("m.root")))
        };
        three.sides[0].stop().await;
        three.change(|m| {
            let kept = m.protected.as_mut().unwrap();
            kept.ending = true;
            kept.lifted_for = lifted.then(|| String::from("a resize"));
        });
        three.keepers.claims("worker-1", "m", "worker-0");
        three
            .until("its protection ends where it went on", |three| {
                three.m().protected.is_none_or(|kept| !kept.ending)
            })
            .await;
        assert_eq!(three.m().on, Some("worker-1".into()));
        assert_eq!(three.m().protected.is_some(), lifted);
        assert_eq!(three.sides[1].vmms("m"), [None], "it runs on there");
        let kept_before = {
            let running = three.sides[1].processes.running.lock().unwrap();
            let mut vmms = running.values().map(|(_, vmm)| vmm.0.lock().unwrap());
            vmms.find_map(|held| held.kept_before.clone())
        };
        let kept_before = kept_before.expect("it was kept there first");
        assert_eq!(kept_before.term, 2);
        assert!(kept_before.goes_on.is_some(), "it was not booted");
        assert!(resumed(&three, 1));
        // Its vmm still has everything it kept, and its worker what it was told: it is let go as it is.
        three.sides[0].start().await;
        three
            .until("nothing is left where it was", |three| {
                three.sides[0].vmms("m").is_empty()
                    && three.sides[0]
                        .disk_orders()
                        .contains(&("give up", String::from("m.root")))
            })
            .await;
        assert!(!resumed(&three, 0), "its disk took no write there");
        assert!(three.sides[0].processes.settled.lock().unwrap().is_empty());
        assert_eq!(three.sides[0].drops(), 0);
        three.end().await;
    }
}

/// The word of the worker it was on comes too late: the cluster refuses it, and nothing is written.
#[tokio::test]
async fn a_worker_whose_machine_goes_on_elsewhere_does_not_end_its_protection() {
    let mut three = Three::protected().await;
    three.sides[1].stop().await;
    three.sides[0].stop().await;
    let before = three.m();
    let over = crate::state::TakeOver {
        machine: MachineId::from("m"),
        from: "worker-0".into(),
        to: "worker-1".into(),
        term: 2,
    };
    three.change(|m| m.protected.as_mut().unwrap().ending = true);
    three.local.take_over(over.clone()).await.unwrap().unwrap();
    let late = |term| Change::Protected {
        machine: MachineId::from("m"),
        term,
        volumes: Vec::new(),
        token: String::new(),
        behind: Vec::new(),
        keepers: Default::default(),
    };
    assert!(three.sides[0].local.decide(late(0)).await.is_err());
    let shared = three.sides[0].shared.clone().unwrap();
    let id = MachineId::from("m");
    assert!(shared.write_back_kept(&id, &before).await.is_err());
    assert!(three.sides[0].processes.settled.lock().unwrap().is_empty());
    assert_eq!(three.term(), 2);

    // From the word of the one that has it on, nobody takes it over.
    three.sides[1].local.decide(late(0)).await.unwrap();
    let (from, to) = ("worker-1".into(), "worker-2".into());
    let over = crate::state::TakeOver {
        from,
        to,
        term: 3,
        ..over
    };
    assert!(three.local.take_over(over).await.unwrap().is_err());
    three.end().await;
}

#[tokio::test]
async fn a_machine_that_ended_before_its_keepers_had_it_whole_boots() {
    let mut three = Three::protected().await;
    three.sides[0].stop().await;
    three.sides[0].vmm_dies("m");
    // As it is when its server dies between the vmm's beginning and its first whole save.
    three.change(|m| {
        let kept = m.protected.as_mut().unwrap();
        (kept.term, kept.volumes) = (0, Vec::new());
    });
    let held = three.sides[0].directory.join("held.json");
    let was = std::fs::read_to_string(&held).unwrap();
    assert!(was.contains("\"kept\": true"), "{was}");
    std::fs::write(&held, was.replace("\"kept\": true", "\"kept\": false")).unwrap();
    three
        .keepers
        .has
        .lock()
        .unwrap()
        .machines
        .get_mut("m")
        .unwrap()
        .never_whole = true;
    three.sides[0].start().await;
    three
        .until("it is protected anew", |three| three.term() == 1)
        .await;
    assert_eq!(three.sides[0].vmms("m")[0].as_ref().unwrap().goes_on, None);
    // At once, and not at a second try some seconds later: its last run's memory was not in the way.
    let taken = three.sides[0].memory.0.lock().unwrap().taken_places;
    assert_eq!(taken, 0, "made where something else was still");
    three.end().await;
}

/// Every server lost its power just after the machine was first saved, and its own one is back before the others: its keeper has
/// nothing yet, and they may have a save that callers were answered from. It waits for one of them, and has nobody forget it.
#[tokio::test]
async fn a_machine_only_its_other_keepers_may_have_whole_waits_for_one_of_them() {
    let mut three = Three::protected().await;
    three.sides[0].stop().await;
    three.sides[0].vmm_dies("m");
    three.change(|m| {
        let kept = m.protected.as_mut().unwrap();
        (kept.term, kept.volumes) = (0, Vec::new());
    });
    let held = three.sides[0].directory.join("held.json");
    let was = std::fs::read_to_string(&held).unwrap();
    std::fs::write(&held, was.replace("\"kept\": true", "\"kept\": false")).unwrap();
    let keepers = three.keepers.clone();
    let others = |away: bool| {
        let mut has = keepers.has.lock().unwrap();
        has.no = away.then(|| String::from("too few keepers promised"));
        has.machines.get_mut("m").unwrap().never_whole = away;
    };
    others(true);
    let claims = three.keepers.claims_of("worker-0");
    three.sides[0].start().await;
    let start = Instant::now();
    while three.keepers.claims_of("worker-0") < claims + 2 {
        assert!(start.elapsed() < Duration::from_secs(20), "it asks again");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(three.sides[0].vmms("m").is_empty(), "it waits");
    assert!(three.keepers.has("m"), "and nobody is to forget it");
    others(false);
    three
        .until("it goes on from its newest save", |three| {
            let vmms = three.sides[0].vmms("m");
            vmms.iter().flatten().any(|kept| kept.goes_on.is_some())
        })
        .await;
    three.end().await;
}

/// What the keepers forgot is all in the volumes: the one case besides a machine never whole in which one that was protected
/// boots, and nothing is written over its volumes.
#[tokio::test]
async fn a_machine_its_keepers_forgot_boots_or_has_its_disks_let_go_and_nothing_is_written_back() {
    for wanted in [Phase::Running, Phase::Stopped] {
        let mut three = Three::protected().await;
        three.sides[0].stop().await;
        three.sides[0].vmm_dies("m");
        three.keepers.answer(
            "worker-0",
            Ask::Drop {
                machine: String::from("m"),
            },
        );
        three.change(|m| m.wanted = wanted);
        three.sides[0].start().await;
        match wanted {
            Phase::Running => {
                three
                    .until("it is protected anew", |three| {
                        three.term() == 1
                            && three.sides[0]
                                .vmms("m")
                                .iter()
                                .flatten()
                                .any(|kept| kept.goes_on.is_none())
                    })
                    .await;
            }
            _ => {
                three
                    .until("it is stopped", |three| three.m().phase == Phase::Stopped)
                    .await;
                assert!(three.sides[0].drops() > 0);
            }
        }
        assert!(three.sides[0].processes.settled.lock().unwrap().is_empty());
        three.end().await;
    }
}

#[tokio::test]
async fn a_keeper_forgets_a_machine_the_cluster_does_not_have_it_keep_and_no_other() {
    let three = Three::protected().await;
    {
        let mut has = three.keepers.has.lock().unwrap();
        has.machines.insert(
            String::from("m-removed"),
            Saves {
                term: 4,
                to: String::from("worker-1"),
                ..Default::default()
            },
        );
    }
    three
        .until("the one that was removed is forgotten", |three| {
            !three.keepers.has("m-removed")
        })
        .await;
    assert!(three.keepers.has("m"));
    three.end().await;
}

/// What a keeper has from an earlier protection it holds against the machine as it is protected now: that goes. What it has of
/// this one stays, also while the record does not say which one that is.
#[tokio::test]
async fn a_keeper_forgets_what_it_has_of_a_machine_from_an_earlier_protection_only() {
    let mut three = Three::protected().await;
    let cleared = |three: &Three| {
        let has = three.keepers.has.lock().unwrap();
        let goes = |ask: &&(String, Ask)| {
            let ask = &ask.1;
            matches!(
                ask,
                Ask::Clear { .. } | Ask::Drop { .. } | Ask::Leave { .. }
            )
        };
        has.asked.iter().filter(goes).cloned().collect::<Vec<_>>()
    };
    let sweeps = || tokio::time::sleep(Duration::from_secs(3));
    sweeps().await;
    assert_eq!(cleared(&three), [], "all have it as it is protected now");

    // The worker that would say the token again is away.
    three.sides[0].stop().await;
    let token = three.m().protected.unwrap().token;
    assert!(!token.is_empty());
    let says =
        |token: &str| three.change(|m| m.protected.as_mut().unwrap().token = token.to_owned());
    says("");
    let earlier = (String::from("worker-2"), String::from("earlier"));
    three.keepers.has.lock().unwrap().before.extend([earlier]);
    sweeps().await;
    assert_eq!(cleared(&three), [], "the record does not say which it is");
    says(&token);
    three
        .until("what it had is forgotten", |three| {
            three.keepers.has.lock().unwrap().before.is_empty()
        })
        .await;
    sweeps().await;
    let known_as = virtax_keeper::wire::known_as("earlier");
    let machine = String::from("m");
    let asked = Ask::Clear { machine, known_as };
    assert_eq!(cleared(&three), [(String::from("worker-2"), asked)]);
    three.sides[0].start().await;
    three.end().await;
}

#[tokio::test]
async fn a_stop_lets_no_disk_go_while_only_one_keeper_forgot_the_machine_and_says_so() {
    let three = Three::protected().await;
    three.keepers.has.lock().unwrap().alone = true;
    stop(&three);
    three
        .until("one keeper forgot it", |three| !three.keepers.has("m"))
        .await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_ne!(three.m().phase, Phase::Stopped);
    assert_eq!(three.sides[0].drops(), 0);
    says_why(&three, "no other keeper is in reach").await;
    three.keepers.has.lock().unwrap().alone = false;
    stopped(&three).await;
    three.end().await;
}

#[tokio::test]
async fn a_machine_whose_first_save_is_not_confirmed_is_not_said_protected() {
    let three = Three::new().await;
    let late = &three.sides[0].processes.starts.saves_late;
    late.store(true, std::sync::atomic::Ordering::SeqCst);
    three.protect();
    three
        .until("it is being saved", |three| {
            three.sides[0].vmms("m").iter().flatten().count() == 1
        })
        .await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(three.term(), 0);
    assert!(three.sides[0].here.lock().unwrap().released.is_empty());
    for (_, vmm) in three.sides[0].processes.running.lock().unwrap().values() {
        vmm.0.lock().unwrap().confirmed = 1;
    }
    three
        .until("it is protected", |three| three.term() == 1)
        .await;
    assert_eq!(three.keepers.claims_of("worker-0"), 1, "begun once");
    three.end().await;
}

impl Three {
    /// The machine protected, with a copy standing by at each of the other two.
    async fn standing_by() -> Self {
        let three = Self::protected().await;
        three
            .until("a copy stands by at the other two", |three| {
                three.sides[1..]
                    .iter()
                    .all(|side| side.standbys("m") == (1, false))
            })
            .await;
        three
    }

    /// The first server is gone, and the keeper of `to` claims the machine.
    async fn goes_to(&mut self, to: usize) {
        self.sides[0].stop().await;
        self.sides[0].vmm_dies("m");
        self.until("the worker listens to its keeper", |three| {
            three.keepers.listening(NODES[to]) == 1
        })
        .await;
        self.keepers.claims(NODES[to], "m", "worker-0");
        self.until("it runs there", |three| {
            three.never_booted();
            !three.sides[to].vmms("m").is_empty() && three.m().on == Some(NODES[to].into())
        })
        .await;
    }

    /// Nothing of the machine is left at `side`: no vmm, no memory, no tap, and nothing written down.
    async fn nothing_left(&self, side: usize) {
        self.until("nothing of it is left there", |three| {
            let side = &three.sides[side];
            side.vmms("m").is_empty()
                && side.standbys("m") == (0, false)
                && side.memory.0.lock().unwrap().regions.is_empty()
                && side.processes.taps.lock().unwrap().is_empty()
                && !std::fs::read_to_string(side.directory.join("held.json"))
                    .unwrap_or_default()
                    .contains("\"m\"")
        })
        .await;
    }
}

#[tokio::test]
async fn a_copy_stands_by_at_each_other_keeper_and_is_no_machine_of_that_worker() {
    let three = Three::standing_by().await;
    let regions = |side: &Side| -> Vec<_> {
        let memory = side.memory.0.lock().unwrap();
        memory.regions.keys().cloned().collect()
    };
    let made: Vec<_> = three.sides[1..].iter().map(regions).collect();
    // Pass after pass it is the same one: none takes it for something a machine left here.
    for _ in 0..5 {
        three.change(|_| {});
        for side in &three.sides[1..] {
            side.shared.as_ref().unwrap().look_at_once(&"m".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for (side, made) in three.sides[1..].iter().zip(made) {
        assert_eq!(regions(side), made);
        assert_eq!(side.standbys("m"), (1, false));
        assert!(side.processes.ended_within.lock().unwrap().is_empty());
    }
    for side in &three.sides[1..] {
        assert_eq!(side.memory.0.lock().unwrap().regions.len(), 1);
        assert!(side.local.registered().iter().all(|change| !matches!(
            change,
            Change::Transition { .. } | Change::Regions { .. } | Change::Waiting { .. }
        )));
        assert!(side.vmms("m").is_empty());
        assert!(
            side.disk_orders()
                .iter()
                .all(|(what, _)| ["follow"].contains(what)),
            "its disks are only followed: {:?}",
            side.disk_orders()
        );
    }
    assert_eq!(three.sides[0].standbys("m"), (0, false));
    assert_eq!(three.m().on, Some("worker-0".into()));
    three.end().await;
}

#[tokio::test]
async fn a_machine_taken_over_goes_on_in_the_vmm_that_stood_by_with_its_memory_and_taps() {
    let mut three = Three::standing_by().await;
    let made = three.sides[2]
        .processes
        .taps_made
        .load(std::sync::atomic::Ordering::SeqCst);
    let regions: Vec<_> = three.sides[2]
        .memory
        .0
        .lock()
        .unwrap()
        .regions
        .keys()
        .cloned()
        .collect();
    three.goes_to(2).await;
    assert_eq!(three.sides[2].standbys("m"), (0, true));
    let kept = three.sides[2].vmms("m")[0].clone().unwrap();
    let from = kept.goes_on.unwrap();
    assert_eq!((kept.term, from.term, from.save), (2, 1, 7));
    assert_eq!(
        three.sides[2]
            .memory
            .0
            .lock()
            .unwrap()
            .regions
            .keys()
            .cloned()
            .collect::<Vec<_>>(),
        regions,
        "no other memory was made"
    );
    assert_eq!(
        three.sides[2]
            .processes
            .taps_made
            .load(std::sync::atomic::Ordering::SeqCst),
        made
    );
    let orders = three.sides[2].disk_orders();
    assert_eq!(
        orders
            .iter()
            .map(|(what, _)| *what)
            .filter(|what| *what != "follow")
            .collect::<Vec<_>>(),
        ["take over"],
        "its disk is opened from what was followed, once"
    );
    assert!(three.sides[2].here.lock().unwrap().warmed.is_empty());
    // It is a machine of this worker's like any other now, also for one that is started again.
    three.sides[2].stop().await;
    three.sides[2].start().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(three.sides[2].vmms("m").len(), 1);
    // The server it ran on is back: a copy stands by there from now on.
    three.sides[0].start().await;
    three
        .until("a copy stands by where it ran", |three| {
            three.sides[0].standbys("m") == (1, false)
        })
        .await;
    assert_eq!(three.sides[1].standbys("m"), (1, false), "it stayed");
    three.end().await;
}

/// Whatever is wrong with a copy, the machine goes on without it, and at once.
#[tokio::test]
async fn a_copy_that_is_not_ready_or_fails_is_ended_and_another_vmm_goes_on() {
    for fails in [false, true] {
        let mut three = Three::standing_by().await;
        let starts = &three.sides[1].processes.starts;
        match fails {
            true => &starts.standby_fails,
            false => &starts.standby_late,
        }
        .store(true, std::sync::atomic::Ordering::SeqCst);
        let since = Instant::now();
        three.goes_to(1).await;
        assert!(
            since.elapsed() < Duration::from_millis(700),
            "{:?}",
            since.elapsed()
        );
        assert_eq!(three.sides[1].standbys("m"), (0, false), "fails: {fails}");
        assert!(
            three.sides[1].vmms("m")[0]
                .as_ref()
                .unwrap()
                .goes_on
                .is_some()
        );
        assert_eq!(three.sides[1].memory.0.lock().unwrap().regions.len(), 1);
        three.end().await;
    }
}

#[tokio::test]
async fn a_copy_of_an_earlier_protection_is_never_gone_on_in() {
    let mut three = Three::standing_by().await;
    // As if this worker had not seen yet that the machine was unprotected and protected anew.
    three
        .keepers
        .has
        .lock()
        .unwrap()
        .machines
        .get_mut("m")
        .unwrap()
        .begun
        .as_mut()
        .unwrap()
        .token = String::from("another one");
    three.goes_to(1).await;
    assert_eq!(three.sides[1].standbys("m"), (0, false));
    three.end().await;
    // And once it has seen it, another copy stands by.
    let mut three = Three::standing_by().await;
    let first = three.m().protected.unwrap().token;
    // Its worker would say again which protection it is.
    three.sides[0].stop().await;
    three.change(|m| m.protected.as_mut().unwrap().token = String::from("another one"));
    three
        .until(
            "the first copy is ended and another one stands by",
            |three| {
                let ended = three.sides[1].processes.ended_within.lock().unwrap().len();
                ended == 1 && three.sides[1].standbys("m") == (1, false)
            },
        )
        .await;
    assert_ne!(first, "another one");
    three.end().await;
}

#[tokio::test]
async fn no_copy_is_left_once_the_machine_is_stopped_or_protected_no_more() {
    for stops in [true, false] {
        let three = Three::standing_by().await;
        three.change(|m| match stops {
            true => m.wanted = Phase::Stopped,
            false => m.protected.as_mut().unwrap().ending = true,
        });
        for side in [1, 2] {
            three.nothing_left(side).await;
        }
        three
            .until("it is done", |three| match stops {
                true => three.m().phase == Phase::Stopped,
                false => three.m().protected.is_none(),
            })
            .await;
        for side in [1, 2] {
            three.nothing_left(side).await;
        }
        three.end().await;
    }
}

#[tokio::test]
async fn a_copy_that_dies_or_whose_worker_starts_again_is_made_anew_and_once() {
    let mut three = Three::standing_by().await;
    three.sides[1].vmm_dies("m");
    three
        .until("another one stands by", |three| {
            three.sides[1].standbys("m") == (1, false)
        })
        .await;
    three.sides[2].stop().await;
    assert_eq!(three.sides[2].standbys("m"), (1, false), "it lives on");
    three.sides[2].start().await;
    three
        .until("the one it found is ended", |three| {
            !three.sides[2]
                .processes
                .ended_within
                .lock()
                .unwrap()
                .is_empty()
        })
        .await;
    three
        .until("another one stands by", |three| {
            three.sides[2].standbys("m") == (1, false)
        })
        .await;
    for side in &three.sides[1..] {
        assert_eq!(side.memory.0.lock().unwrap().regions.len(), 1);
    }
    three.sides[2].stop().await;
    three.change(|m| m.wanted = Phase::Stopped);
    three.sides[2].start().await;
    three.nothing_left(2).await;
    three.end().await;
}

/// A server that started again has none of the memory its worker had written down, and names regions from the beginning: what
/// a machine had here before is by name another one's now, and nobody takes it away for that or waits for it.
#[tokio::test]
async fn memory_from_before_its_server_started_again_is_not_taken_for_anothers() {
    for (starts_again, regions) in [(true, 0), (false, 1)] {
        let mut three = Three::standing_by().await;
        let side = &mut three.sides[1];
        side.stop().await;
        side.memory.0.lock().unwrap().life = Some("one".into());
        side.start().await;
        three
            .until("a copy stands by again", |three| {
                three.sides[1].standbys("m") == (1, false)
            })
            .await;
        let side = &mut three.sides[1];
        side.stop().await;
        side.vmm_dies("m");
        // A machine that ran here before, and runs nowhere now, had memory of the name the next copy's will get.
        let next = match starts_again {
            true => 1,
            false => side.memory.0.lock().unwrap().counter,
        };
        let held_at = side.directory.join("held.json");
        let mut held: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&held_at).unwrap()).unwrap();
        let mut before = held["m"].clone();
        before["standby"] = false.into();
        before["taps"] = serde_json::Value::Array(Vec::new());
        before["regions"][0]["name"] = format!("region-{next}").into();
        held["before"] = before;
        std::fs::write(&held_at, held.to_string()).unwrap();
        if starts_again {
            *side.memory.0.lock().unwrap() = Module {
                life: Some("two".into()),
                ..Default::default()
            };
        }
        let mut held = crate::work::Held::load(&held_at).unwrap();
        let mut left = super::super::left_over::LeftOvers::default();
        super::super::forget_another_life(&side.memory, &held_at, &mut held, &mut left).unwrap();
        assert!(held.0.values().all(|held| held.regions.len() == regions));
        if starts_again {
            side.start().await;
            three
                .until("a copy stands by, and what was before is gone", |three| {
                    three.sides[1].standbys("m") == (1, false)
                        && !std::fs::read_to_string(&held_at)
                            .unwrap()
                            .contains("\"before\"")
                })
                .await;
            let module = three.sides[1].memory.0.lock().unwrap();
            assert_eq!((module.regions.len(), module.removed), (1, 0));
        }
        three.end().await;
    }
}

/// While the cluster decides, which takes long when its leader died too, everything nobody outside sees is done.
#[tokio::test]
async fn the_disks_are_open_and_the_claim_answered_before_the_cluster_agrees_and_given_up_when_it_refuses()
 {
    let mut three = Three::standing_by().await;
    // The cluster refuses, since the machine runs in a higher term, and says so only after a while.
    three.sides[0].stop().await;
    three.change(|m| m.protected.as_mut().unwrap().term = 99);
    three.sides[1]
        .local
        .decides_after(Duration::from_millis(400));
    three.keepers.claims("worker-1", "m", "worker-0");
    three
        .until("its disk is open", |three| {
            three.sides[1]
                .disk_orders()
                .contains(&("take over", String::from("m.root")))
        })
        .await;
    assert_eq!(three.keepers.claims_of("worker-1"), 1);
    assert!(three.sides[1].vmms("m").is_empty(), "nothing runs before");
    assert!(
        !three.sides[1]
            .disk_orders()
            .contains(&("give up", String::from("m.root")))
    );
    three
        .until("its disk is given up as it is", |three| {
            three.sides[1]
                .disk_orders()
                .contains(&("give up", String::from("m.root")))
        })
        .await;
    assert_eq!(three.sides[1].drops(), 0);
    assert!(three.sides[1].vmms("m").is_empty());
    three.end().await;
}

/// The connections callers have open to the machine go on only where they are known: what it sends on one nobody here saw
/// opened is dropped, and a caller that only listens never opens it anew.
#[tokio::test]
async fn open_connections_told_before_a_takeover_are_known_before_the_machine_runs_also_when_its_first_start_fails()
 {
    // With a copy that stands by; with one that fails; with none ready and a first start that fails; and after every worker
    // was started again since, as after a power cut of all servers: then they are only on the disks.
    for (late, fails, refuses, restarts) in [
        (false, false, false, false),
        (false, true, false, false),
        (true, false, true, false),
        (false, false, false, true),
    ] {
        let mut three = Three::standing_by().await;
        let connection = crate::proto::PublicFlow::default();
        three.sides[1]
            .shared
            .as_ref()
            .unwrap()
            .carried_here(&crate::proto::CarryRequest {
                machine: String::from("m"),
                from: String::from("worker-0"),
                connections: Some(crate::proto::Connections {
                    public: vec![connection],
                    ..Default::default()
                }),
                left_behind_ms: 1000,
                addresses: vec![String::from("10.64.0.3")],
            })
            .unwrap();
        if restarts {
            let noted = three.sides[1].directory.join("flows").join("m");
            three
                .until("they are on the disk", |_| noted.exists())
                .await;
            for side in &mut three.sides {
                side.stop().await;
            }
            for side in &mut three.sides {
                side.start().await;
            }
            three
                .until("another copy stands by", |three| {
                    let processes = &three.sides[1].processes;
                    !processes.ended_within.lock().unwrap().is_empty()
                        && three.sides[1].standbys("m") == (1, false)
                })
                .await;
        }
        let starts = three.sides[1].processes.starts.clone();
        let set = |flag: &std::sync::atomic::AtomicBool, to: bool| {
            flag.store(to, std::sync::atomic::Ordering::SeqCst);
        };
        set(&starts.standby_late, late);
        set(&starts.standby_fails, fails);
        set(&starts.refusing, refuses);
        let trying = async {
            let since = Instant::now();
            if refuses {
                while since.elapsed() < Duration::from_secs(5)
                    && !starts
                        .events
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|did| did == "start")
                {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                set(&starts.refusing, false);
            }
        };
        tokio::join!(three.goes_to(1), trying);
        if refuses {
            // The vmm that fails to start it counts as one that has it.
            three
                .until("it was started again", |_| {
                    let events = starts.events.lock().unwrap();
                    events.iter().filter(|did| *did == "start").count() > 1
                })
                .await;
        }
        let events = starts.events.lock().unwrap().clone();
        let mut known = false;
        for did in &events {
            match did.as_str() {
                "m: 1 connections known" => known = true,
                "start" | "go on" => {
                    assert!(
                        known,
                        "it runs, and its connections are not known: {events:?}"
                    )
                }
                other => panic!("{other}: {events:?}"),
            }
        }
        if refuses {
            let starts = events.iter().filter(|did| *did == "start").count();
            assert!(starts > 1, "it was tried again: {events:?}");
            assert_eq!(
                events.last().map(String::as_str),
                Some("start"),
                "{events:?}"
            );
            assert!(
                events.iter().filter(|did| did.contains("known")).count() > 1,
                "made known again to a start that is tried again: {events:?}"
            );
        }
        three.end().await;
    }
}

/// A keeper claims for silence only while its worker listens: one that cannot go on with a machine must not, or the machine
/// would wait for it though another could run it.
#[tokio::test]
async fn a_worker_listens_to_its_keeper_only_once_it_could_go_on_with_a_machine() {
    let mut three = Three::protected().await;
    let listening = |three: &Three| three.keepers.listening("worker-1");
    assert_eq!(listening(&three), 1);
    three.sides[1].stop().await;
    three
        .until("it listens no more", |three| listening(three) == 0)
        .await;
    three.sides[1].here.lock().unwrap().never_sized = true;
    three.sides[1].start().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(listening(&three), 0, "its storage server says nothing yet");
    three.sides[1].stop().await;
    three.sides[1].here.lock().unwrap().never_sized = false;
    three.sides[1].start().await;
    three
        .until("it listens", |three| listening(three) == 1)
        .await;
    // Held up, it follows the cluster no more.
    three.sides[1].local.hold(Some("its build is too old"));
    three
        .until("it listens no more", |three| listening(three) == 0)
        .await;
    three.sides[1].local.hold(None);
    three
        .until("it listens again", |three| listening(three) == 1)
        .await;
    three.end().await;
}

/// A machine that is to go on here has no connection in this server's network yet. That says nothing about the machine, and
/// must not be told or written over what its last server told.
#[tokio::test]
async fn the_connections_of_a_machine_are_told_only_from_where_it_runs() {
    let mut three = Three::protected().await;
    let knows = |three: &Three, side: usize| {
        let shared = three.sides[side].shared.as_ref().unwrap();
        shared.knows_flows(&"m".into(), &three.m())
    };
    assert!(knows(&three, 0));
    three.keepers.has.lock().unwrap().no = Some(String::from("only one of three is there"));
    three.sides[0].stop().await;
    three.sides[0].vmm_dies("m");
    three.sides[0].start().await;
    let until = Instant::now() + Duration::from_millis(500);
    while Instant::now() < until {
        assert!(!knows(&three, 0), "it is here, and does not run");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    three.keepers.has.lock().unwrap().no = None;
    three
        .until("it goes on, and they are told", |three| knows(three, 0))
        .await;
    three.end().await;
}

/// A worker that ends after the cluster took the machine as protected, and before it wrote that down, still knows that the
/// machine's volumes stand still: what was kept is written to them in the order every stop has.
#[tokio::test]
async fn a_machine_the_cluster_was_told_of_is_stopped_as_one_though_that_was_not_written_down() {
    let mut three = Three::protected().await;
    three.sides[0].stop().await;
    let held = three.sides[0].directory.join("held.json");
    let was = std::fs::read_to_string(&held).unwrap();
    std::fs::write(&held, was.replace("\"kept\": true", "\"kept\": false")).unwrap();
    // Its storage server goes on, and tells the new worker what it let go.
    let released = String::from("m.root");
    three.sides[0].here.lock().unwrap().released_on_connect = vec![released];
    stop(&three);
    three.sides[0].start().await;
    stopped(&three).await;
    three.end().await;
}

/// The machine was stopped where it went on before the server it ran on came back, with a storage server that knows nothing.
#[tokio::test]
async fn a_worker_that_comes_back_lets_no_disk_go_of_a_machine_that_went_on_and_stopped_elsewhere()
{
    let mut three = Three::standing_by().await;
    three.goes_to(1).await;
    stop(&three);
    three
        .until("it is stopped there", |three| {
            three.m().phase == Phase::Stopped
        })
        .await;
    {
        let mut here = three.sides[0].here.lock().unwrap();
        here.held.clear();
        here.released.clear();
        here.disks.clear();
        here.dropped.clear();
    }
    three.sides[0].start().await;
    three
        .until("its disk is given up", |three| {
            three.sides[0]
                .disk_orders()
                .contains(&("give up", String::from("m.root")))
        })
        .await;
    three.nothing_left(0).await;
    assert_eq!(three.sides[0].drops(), 0);
    three.end().await;
}

/// The keeper says a claim again to a worker that listens anew. The answer to it is not what the machine goes on from the next
/// time.
#[tokio::test]
async fn a_claim_that_is_told_twice_is_gone_on_from_once() {
    let mut three = Three::standing_by().await;
    three.goes_to(1).await;
    three
        .until("it is in its new term", |three| three.term() == 2)
        .await;
    // Its vmm has not spoken to the keeper yet: until then a claim is answered with what the first one got.
    let not_heard = |yet: bool| {
        let mut has = three.keepers.has.lock().unwrap();
        has.machines.get_mut("m").unwrap().claimed = yet;
    };
    not_heard(true);
    for worker in &three.keepers.gone.lock().unwrap()["worker-1"] {
        let _ = worker.send(Answer::Gone {
            machine: String::from("m"),
            was: String::from("worker-0"),
            term: 2,
            at: At::default(),
        });
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    not_heard(false);
    three.sides[1].vmm_dies("m");
    three
        .until("it goes on in a term of its own", |three| {
            three.never_booted();
            three.term() == 3
        })
        .await;
    three.end().await;
}

/// The cluster agreed to a takeover, and the machine is not here any more when this worker comes to it.
#[tokio::test]
async fn disks_opened_for_a_machine_that_went_on_to_another_worker_are_given_up() {
    let three = Three::standing_by().await;
    let shared = three.sides[1].shared.as_ref().unwrap();
    shared.make_ready(&"m".into(), 2);
    three
        .until("its disk is open", |three| {
            three.sides[1]
                .disk_orders()
                .contains(&("take over", String::from("m.root")))
        })
        .await;
    shared.agreed_to(&"m".into(), 2);
    shared.look_at_once(&"m".into());
    three
        .until("its disk is given up", |three| {
            three.sides[1]
                .disk_orders()
                .contains(&("give up", String::from("m.root")))
        })
        .await;
    assert!(shared.volumes_coming_over().is_empty());
    three.end().await;
}

/// Each look at a machine that waits asks for the next one. Those that other changes bring do not add up.
#[tokio::test]
async fn a_machine_that_waits_for_its_keepers_asks_them_no_more_often_the_longer_it_waits() {
    let three = Three::protected().await;
    three.keepers.has.lock().unwrap().no = Some(String::from("only one of three is there"));
    three.sides[0].vmm_dies("m");
    let shared = three.sides[0].shared.as_ref().unwrap();
    for _ in 0..30 {
        shared.look_at_once(&"m".into());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let before = three.keepers.claims_of("worker-0");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let asked = three.keepers.claims_of("worker-0") - before;
    assert!((1..=8).contains(&asked), "{asked} times in 1.5 s");
    three.end().await;
}

/// Else the machine's disks are read from the pool when it goes on here, however long ago the storage server started again.
#[tokio::test]
async fn a_storage_server_that_started_again_follows_the_disks_of_kept_machines_again() {
    let three = Three::standing_by().await;
    let follows = |three: &Three| {
        let orders = three.sides[1].disk_orders();
        orders.iter().filter(|(what, _)| *what == "follow").count()
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = follows(&three);
    restart_storage(&three.sides[1].here);
    three
        .until("they are followed again", |three| follows(three) > before)
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(follows(&three), before + 1, "and once");
    three.end().await;
}

/// What a machine's init is told, as a new reading of the machine's record has it: the environment in it is in another order
/// each time.
fn begins() -> Vec<u8> {
    struct None;
    impl crate::inside::Secrets for None {
        fn secret(&self, _: &model::SecretRef) -> Result<Option<Vec<u8>>, crate::inside::Gone> {
            Ok(Option::None)
        }

        fn store(&self, _: &str) -> Result<Vec<(String, Vec<u8>)>, crate::inside::Gone> {
            Ok(Vec::new())
        }
    }
    let value = |value: &str| model::EnvValue {
        env_value: Some(model::env_value::EnvValue::Value(value.to_owned())),
    };
    let inside = model::Inside {
        environment: Some(model::Environment {
            env: ["PATH", "LANG", "GPG_KEY", "PYTHON_VERSION", "HOME", "TERM"]
                .map(|name| (name.to_owned(), value(name)))
                .into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    crate::inside::begin("m", "memory", &inside, Vec::new(), &None).bytes
}

/// The server that died led the cluster too: the first proposal of the takeover gets no answer, the second is agreed. The copy
/// that stood by all the while is what the machine goes on in, however the record reads by then.
#[tokio::test]
async fn a_takeover_agreed_only_at_the_second_try_goes_on_in_the_copy_that_stood_by() {
    let mut three = Three::standing_by().await;
    three.change(|m| m.begin = Some(begins()));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let anew = begins();
    three.sides[1].local.loses_an_answer(anew.clone());
    three.goes_to(1).await;
    assert_eq!(three.m().begin, Some(anew));
    assert_eq!(three.sides[1].standbys("m"), (0, true));
    assert!(
        three.sides[1]
            .processes
            .ended_within
            .lock()
            .unwrap()
            .is_empty()
    );
    three.end().await;
}

#[tokio::test]
async fn a_copy_stays_when_only_the_words_of_the_machines_record_change() {
    let three = Three::standing_by().await;
    for lags in [false, true, false, true] {
        three.change(|m| {
            m.begin = Some(begins());
            m.protected.as_mut().unwrap().behind = match lags {
                true => vec!["worker-2".into()],
                false => Vec::new(),
            };
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    for side in &three.sides[1..] {
        assert_eq!(side.standbys("m"), (1, false));
        assert!(side.processes.ended_within.lock().unwrap().is_empty());
    }
    three.end().await;
}

#[tokio::test]
async fn the_record_names_a_keeper_that_is_behind_for_seconds_and_only_that_one() {
    let mut three = Three::protected().await;
    let away = |three: &Three, away: bool| {
        let mut all = three.sides[0].processes.starts.away.lock().unwrap();
        match away {
            true => all.insert(String::from("worker-2")),
            false => all.remove("worker-2"),
        };
    };
    let look = |three: &Three| {
        let shared = three.sides[0].shared.as_ref().unwrap();
        shared.look_at_once(&"m".into());
    };
    let behind = |three: &Three| three.m().protected.unwrap().behind;
    // One that is back at once is not worth a word.
    away(&three, true);
    look(&three);
    for step in 0..320 {
        if step == 70 {
            away(&three, false);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(behind(&three).is_empty());
    }
    let since = Instant::now();
    away(&three, true);
    look(&three);
    three
        .until("the record says who is behind", |three| {
            behind(three) == ["worker-2".into()]
        })
        .await;
    assert!(since.elapsed() >= Duration::from_secs(2));
    assert!(three.term() > 0, "it is protected all the same");
    away(&three, false);
    look(&three);
    three
        .until("the record says it no more", |three| {
            behind(three).is_empty()
        })
        .await;
    assert!(since.elapsed() >= Duration::from_secs(4));
    // Even with one that is behind another one goes on with it.
    three.change(|m| m.protected.as_mut().unwrap().behind = vec!["worker-1".into()]);
    three.goes_to(1).await;
    three.end().await;
}

/// As after a power cut of the worker's server: a copy is written down, and wanted still. There is one then, not two of which
/// one is known to nobody, and it is what the machine goes on in.
#[tokio::test]
async fn a_worker_that_starts_again_with_a_copy_written_down_has_one_and_the_machine_goes_on_in_it()
{
    for vmm_lives in [true, false] {
        let mut three = Three::standing_by().await;
        three.sides[1].stop().await;
        if !vmm_lives {
            three.sides[1].vmm_dies("m");
        }
        three.sides[1].start().await;
        three
            .until("a new copy is ready", |three| {
                let shared = three.sides[1].shared.as_ref().unwrap();
                three.sides[1].standbys("m") == (1, false)
                    && shared.asked_to_stand_by.lock().unwrap().len() == 1
            })
            .await;
        // As long as it takes for a second one to be made, if any is.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(three.sides[1].standbys("m"), (1, false));
        three.goes_to(1).await;
        assert_eq!(three.sides[1].standbys("m"), (0, true));
        assert_eq!(three.sides[1].vmms("m").len(), 1);
        assert_eq!(three.sides[1].memory.0.lock().unwrap().regions.len(), 1);
        three.end().await;
    }
}

/// Whatever the books say: a copy that nobody knows any more is ended before the machine is made where it stood by.
#[tokio::test]
async fn a_copy_that_was_forgotten_is_ended_before_the_machine_is_made_here() {
    let mut three = Three::standing_by().await;
    let shared = Arc::clone(three.sides[1].shared.as_ref().unwrap());
    let starts = three.sides[1].processes.starts.clone();
    let forgotten = shared
        .standbys
        .lock()
        .unwrap()
        .remove(&MachineId::from("m"));
    three.goes_to(1).await;
    assert_eq!(three.sides[1].standbys("m"), (0, false));
    assert_eq!(three.sides[1].vmms("m").len(), 1);
    assert_eq!(
        three.sides[1].processes.ended_within.lock().unwrap().len(),
        1
    );
    assert_eq!(*starts.events.lock().unwrap(), ["start"]);
    drop(forgotten);
    three.end().await;
}

/// While its guest starts again, the vmm of a protected machine may say that it keeps nothing. That is no reason to begin with
/// it anew, nor to have it forgotten, not even when it is being unprotected.
#[tokio::test]
async fn a_protected_machine_whose_vmm_does_not_say_so_for_a_while_is_neither_begun_anew_nor_forgotten()
 {
    for (ends, written_down) in [(false, true), (false, false), (true, true)] {
        let three = Three::protected().await;
        let begun = |three: &Three| {
            let has = three.keepers.has.lock().unwrap();
            has.machines
                .get("m")
                .map(|saves| (saves.begun.as_ref().unwrap().token.clone(), saves.term))
        };
        let before = begun(&three);
        assert!(before.is_some());
        let (starts, shared) = (
            three.sides[0].processes.starts.clone(),
            Arc::clone(three.sides[0].shared.as_ref().unwrap()),
        );
        starts
            .restarting
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if !written_down {
            // Its keeper heard that it has the machine whole before anybody else did.
            shared
                .held
                .lock()
                .unwrap()
                .0
                .get_mut(&MachineId::from("m"))
                .unwrap()
                .kept = Some(false);
            three.change(|m| m.protected.as_mut().unwrap().term = 0);
        }
        if ends {
            three.change(|m| m.protected.as_mut().unwrap().ending = true);
        }
        for _ in 0..10 {
            shared.look_at_once(&"m".into());
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(begun(&three), before);
            assert!(
                shared.held.lock().unwrap().0[&MachineId::from("m")]
                    .kept
                    .is_some()
            );
            assert_eq!(three.term() > 0, written_down);
        }
        starts
            .restarting
            .store(false, std::sync::atomic::Ordering::SeqCst);
        shared.look_at_once(&"m".into());
        three
            .until("it goes on as it was", |three| match ends {
                true => three.m().protected.is_none() && begun(three).is_none(),
                false => three.term() > 0,
            })
            .await;
        if !ends {
            assert_eq!(begun(&three), before);
        }
        three.end().await;
    }
}

#[tokio::test]
async fn a_keeper_away_for_too_long_is_exchanged_for_the_one_the_cluster_chooses() {
    let after = Duration::from_millis(1500);
    let three = Three::replacing_after(Some(after))
        .await
        .once_protected()
        .await;
    let starts = &three.sides[0].processes.starts;
    let away = |who: &[&str]| {
        *starts.away.lock().unwrap() = who.iter().map(|it| String::from(*it)).collect();
        let shared = three.sides[0].shared.as_ref().unwrap();
        shared.look_at_once(&"m".into());
    };
    let kept = |three: &Three| three.m().protected.unwrap();
    // Back in time, it stays.
    away(&["worker-2"]);
    tokio::time::sleep(after / 2).await;
    away(&[]);
    tokio::time::sleep(after).await;
    assert_eq!(kept(&three).leaving, None);
    let since = Instant::now();
    away(&["worker-2"]);
    three
        .until("another one is to take its place", |three| {
            kept(three).leaving == Some("worker-2".into())
        })
        .await;
    assert!(since.elapsed() >= after);
    assert_eq!(starts.exchange.lock().unwrap().1, 0, "there is none yet");

    let comes = |who: &str| {
        three.change(|m| m.protected.as_mut().unwrap().coming = Some(who.into()));
    };
    let asked = |three: &Three| {
        let exchange = three.sides[0].processes.starts.exchange.lock().unwrap();
        exchange.0.clone()
    };
    let pair = |who: &str| Some((String::from("worker-2"), String::from(who)));
    comes("worker-8");
    three
        .until("its vmm gives it a copy", |three| {
            asked(three) == pair("worker-8")
        })
        .await;
    // That one never comes: it is given up, and the next one is asked.
    three
        .until("it is given up", |three| {
            kept(three).coming.is_none() && asked(three).is_none()
        })
        .await;
    comes("worker-9");
    three
        .until("its vmm gives it a copy", |three| {
            asked(three) == pair("worker-9")
        })
        .await;
    let before = kept(&three);
    assert_eq!(before.keepers, NODES.map(NodeName::from), "until it counts");
    assert_eq!(before.term, 1);
    starts.exchange.lock().unwrap().2 = true;
    three
        .until("the cluster has the three it has now", |three| {
            kept(three).keepers == ["worker-0", "worker-1", "worker-9"].map(NodeName::from)
        })
        .await;
    // The one that left forgets the machine, and has nobody else forget it. The machine is protected all the while.
    three
        .until("its keeper has nothing of it", |three| {
            let asked = &three.keepers.has.lock().unwrap().asked;
            asked.iter().any(|(node, ask)| {
                node == "worker-2" && matches!(ask, Ask::Leave { machine } if machine == "m")
            })
        })
        .await;
    let drops = |ask: &(String, Ask)| matches!(ask.1, Ask::Drop { .. });
    assert!(!three.keepers.has.lock().unwrap().asked.iter().any(drops));
    assert_eq!(kept(&three).term, 1);
    three.never_booted();
    three.end().await;
}
