//! A protected machine: its monitor saves it again and again to three keepers, one on each of three workers. This worker
//! begins and ends that, goes on with a machine from its newest save where any other would be booted, takes over one whose
//! server fell silent, and puts what was kept of a stopped one into its volumes.

pub(super) mod heal;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use virtax_keeper::wire::{Answer, Ask, At, Begin, Keeper, Set};
use virtax_vmm as vmm;

use super::entrances::by_ingress;
use super::redirect::Toward;
use super::standby::StandsBy;
use super::{Hand, LEFT_BEHIND, Shared, durable, fresh, lock, refused, unless_stopped};
use crate::cluster::Cluster;
use crate::link::Order;
use crate::names::*;
use crate::state::{Change, Keepers, Layer, LiveLeft, Machine, Phase, Protected, State, TakeOver};
use crate::vmm::{Processes, Settles};
use crate::waiting;

/// The longest the storage server takes to push what a volume still has of its own, before the volume stands still.
const HOLDING: Duration = Duration::from_secs(30);
/// How often it is looked whether a protected machine's vmm is still there.
const LISTENED: Duration = Duration::from_millis(50);
/// How often the keeper is asked whether it has a machine it is to keep no more.
const SWEPT_EVERY: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });
/// How soon a machine that waits for its keepers is looked at again.
const AGAIN: Duration = Duration::from_millis(300);
/// The longest a takeover waits for a cluster without a leader.
const TAKING_OVER: Duration = Duration::from_secs(60);
/// The longest the disks of a machine that goes on may take to be opened from what was followed, before they are read from the
/// pool instead.
const OPENING: Duration = Duration::from_secs(1);
/// How often it is looked whether this worker could go on with a machine, and how long it may be unable to before its keeper
/// is to claim none.
const READY: Duration = Duration::from_millis(50);
const UNREADY: Duration = Duration::from_secs(2);
/// How long a keeper of a machine is away or without its copy before the cluster's record says so, and there again before it
/// says that no more.
const LAGS: Duration = Duration::from_secs(2);
/// How often the other two keepers' workers are told of a machine's open connections. Those opened since are lost when its
/// server dies.
const FLOWS_EVERY: Duration = Duration::from_millis(100);
/// They are told again after this long though nothing changed: one that started again since has none of them.
const FLOWS_AGAIN: Duration = Duration::from_secs(5);

/// How a new run of a machine begins.
pub(super) enum Begins<P: Processes> {
    /// From its volumes, as any machine.
    Booted,
    /// From its newest save.
    From(Box<GoesOn<P>>),
    /// Not now: its keepers cannot say yet which save is the newest. It says so.
    Waits,
}

/// What a keeper answered a claim with, for a machine that goes on.
pub(super) struct GoesOn<P: Processes> {
    term: u64,
    at: At,
    dir: PathBuf,
    pub(super) token: String,
    keepers: Set,
    /// The copy that stood by here for the machine, when it is ready.
    pub(super) standing: Option<StandsBy<P>>,
    /// What is sent to the machine comes to that copy's taps already, and its open connections are known.
    pointed: bool,
}

/// A machine this worker's keeper claimed: what of a takeover nobody outside sees is done while the cluster decides.
pub(super) struct ComingOver {
    pub(super) term: u64,
    pub(super) volumes: Vec<VolumeName>,
    /// What the keeper answers the claim with, once the disks are open too or cannot be from here.
    pub(super) ready: tokio::task::JoinHandle<Option<Answer>>,
    /// The cluster agreed.
    pub(super) agreed: bool,
}

impl ComingOver {
    /// One that nobody claimed yet.
    pub(super) fn new(term: u64, volumes: Vec<VolumeName>) -> Self {
        Self {
            term,
            volumes,
            ready: tokio::spawn(std::future::ready(None)),
            agreed: false,
        }
    }
}

fn to_the_vmm(keepers: &[Keeper]) -> Vec<vmm::Keeper> {
    keepers
        .iter()
        .map(|keeper| vmm::Keeper {
            name: keeper.name.clone(),
            at: keeper.at.clone(),
        })
        .collect()
}

pub(super) fn claim_of(id: &MachineId) -> Ask {
    Ask::Claim {
        machine: id.0.clone(),
        begin: None,
    }
}

pub(super) fn volumes_of(wanted: &Machine) -> Vec<VolumeName> {
    wanted
        .disks
        .iter()
        .map(|disk| disk.volume.clone())
        .collect()
}

/// The open connections of machine `id`, which runs on `node`, as they are told to others and written down.
fn carried(
    id: &MachineId,
    node: &NodeName,
    nets: &[(String, std::net::Ipv4Addr, virtax_network::Scope)],
    connections: crate::proto::Connections,
) -> crate::proto::CarryRequest {
    crate::proto::CarryRequest {
        machine: id.0.clone(),
        from: node.0.clone(),
        connections: Some(connections),
        left_behind_ms: u64::try_from(LEFT_BEHIND.as_millis()).unwrap_or(u64::MAX),
        addresses: nets
            .iter()
            .map(|(_, address, _)| address.to_string())
            .collect(),
    }
}

/// Who is told of the open connections here.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum To {
    Keeper(NodeName),
    Ingress(std::net::Ipv4Addr),
}

/// Whether `machine` is protected, runs elsewhere, and has the keeper of `node`.
pub(super) fn kept_ahead(machine: &Machine, node: &NodeName) -> bool {
    machine.on.as_ref().is_some_and(|on| on != node)
        && machine
            .protected
            .as_ref()
            .is_some_and(|kept| kept.term > 0 && kept.keeps(node))
}

/// Whether another worker went on with machine `id`, so that whatever `node` still has of it is nobody's. `kept`: it is
/// written down on `node` as kept, which it stays until this worker ends that itself or loses the machine. The one that went
/// on with it may have stopped or unprotected it since.
pub(super) fn superseded(state: &State, id: &MachineId, node: &NodeName, kept: bool) -> bool {
    state.machines.get(id).is_some_and(|machine| {
        machine.on.as_ref() != Some(node)
            && (kept
                || machine.on.is_some()
                    && machine.protected.as_ref().is_some_and(|kept| kept.term > 0))
    })
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    pub(super) async fn keeper(&self, ask: &Ask) -> anyhow::Result<Answer> {
        let at = self
            .keeper
            .as_ref()
            .context("this worker was started without a keeper")?;
        crate::keeper::ask(at, ask).await
    }

    fn node_key(&self) -> Option<String> {
        self.node_key.as_ref().map(|key| key.expose().to_owned())
    }

    /// What is written down here of machine `id` being kept: none when it is not; whether the cluster was told of it, so
    /// that only its newest save will do.
    fn kept_here(&self, id: &MachineId) -> Option<bool> {
        lock(&self.held).0.get(id).and_then(|held| held.kept)
    }

    pub(super) fn is_kept_here(&self, id: &MachineId) -> bool {
        self.kept_here(id).is_some()
    }

    fn keep_kept(&self, id: &MachineId, kept: Option<bool>) {
        if self.kept_here(id) == kept {
            return;
        }
        lock(&self.held).0.entry(id.clone()).or_default().kept = kept;
        self.keep_held(durable::Keeping::Synced);
    }

    /// Which protection of machine `id` this worker has here, as its keepers know it.
    fn kept_as(&self, id: &MachineId) -> String {
        lock(&self.held)
            .0
            .get(id)
            .map(|held| held.kept_as.clone())
            .unwrap_or_default()
    }

    /// Notes that the machine is kept as `token`; written down with [`Self::keep_kept`], which follows.
    fn note_kept_as(&self, id: &MachineId, token: &str) {
        token.clone_into(&mut lock(&self.held).0.entry(id.clone()).or_default().kept_as);
    }

    fn scratch(&self, id: &MachineId) -> PathBuf {
        self.parts.paths.held.with_file_name("kept").join(&id.0)
    }

    /// A directory with nothing in it for what the machine's disks are told to write.
    fn fresh_scratch(&self, id: &MachineId) -> anyhow::Result<String> {
        let scratch = self.scratch(id);
        self.forget_scratch(id);
        std::fs::create_dir_all(&scratch)
            .with_context(|| format!("{} cannot be made", scratch.display()))?;
        Ok(scratch.display().to_string())
    }

    fn forget_scratch(&self, id: &MachineId) {
        let scratch = self.scratch(id);
        if let Err(error) = std::fs::remove_dir_all(&scratch)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%id, at = %scratch.display(), "what a kept machine's disks were told to write stays: {error}");
        }
    }

    /// The machine is kept no more: its keeper forgets it, once another one did too. Alone it says no, and is asked again:
    /// what only one forgot, the other two could still go on from.
    async fn forget_kept(self: &Arc<Self>, id: &MachineId) -> anyhow::Result<()> {
        if !self.is_kept_here(id) {
            return Ok(());
        }
        let machine = id.0.clone();
        match self.keeper(&Ask::Drop { machine }).await? {
            Answer::Dropped => {}
            other => {
                self.look_again(id, AGAIN);
                bail!(
                    "two of its three keepers are to forget what they kept of it, and do not yet: {other:?}"
                )
            }
        }
        self.keep_kept(id, None);
        self.forget_scratch(id);
        Ok(())
    }

    /// Whether this worker's keeper has anything of machine `id`.
    async fn keeper_has(&self, id: &MachineId) -> anyhow::Result<bool> {
        match self.keeper(&Ask::State).await? {
            Answer::State { machines } => Ok(machines.iter().any(|kept| kept.machine == id.0)),
            other => bail!("its keeper does not say what it has: {other:?}"),
        }
    }

    /// Whether this worker's keeper has machine `id` whole. The other two may have it whole before that.
    async fn has_whole(&self, id: &MachineId) -> anyhow::Result<bool> {
        match self.keeper(&Ask::State).await? {
            Answer::State { machines } => Ok(machines
                .iter()
                .any(|kept| kept.machine == id.0 && kept.whole)),
            other => bail!("its keeper does not say what it has: {other:?}"),
        }
    }

    /// Which keepers of machine `id` the cluster's record is to have as behind, if that is other than what it has, `known`:
    /// those `lacking` now, once it was the same ones for [`LAGS`]. So the record changes no more often than that.
    fn behind_by_now(
        self: &Arc<Self>,
        id: &MachineId,
        lacking: Vec<NodeName>,
        known: &[NodeName],
    ) -> Option<Vec<NodeName>> {
        let mut lagging = lock(&self.lagging);
        if lacking == known {
            lagging.remove(id);
            return None;
        }
        let now = Instant::now();
        let (seen, since) = lagging
            .entry(id.clone())
            .or_insert_with(|| (lacking.clone(), now));
        if *seen != lacking {
            (*seen, *since) = (lacking, now);
        } else if since.elapsed() >= LAGS {
            lagging.remove(id);
            return Some(lacking);
        }
        self.look_again(id, LAGS / 4);
        None
    }

    /// Looks at machine `id` again after `wait`, though nothing of it changed.
    pub(super) fn look_again(self: &Arc<Self>, id: &MachineId, wait: Duration) {
        // One look is enough, however often it is asked for: each look may ask for the next one.
        if !lock(&self.looking_again).insert(id.clone()) {
            return;
        }
        let (shared, id) = (Arc::clone(self), id.clone());
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            lock(&shared.looking_again).remove(&id);
            shared.look_at_once(&id);
        });
    }

    pub(super) fn look_at_once(&self, id: &MachineId) {
        lock(&self.try_now).insert(id.clone());
        lock(&self.look_now).insert(id.clone());
        let _ = self.wake.send(());
    }

    /// Has the machine looked at the moment its vmm ends: waiting for the next look would take longer than the other two
    /// keepers wait before one of them claims it.
    fn watch_vmm(self: &Arc<Self>, id: &MachineId, socket: &std::path::Path) {
        if !lock(&self.watched).insert(socket.to_owned()) {
            return;
        }
        let (shared, id, socket) = (Arc::clone(self), id.clone(), socket.to_owned());
        tokio::spawn(async move {
            // Asked anew each time: a connection kept open would hold up a vmm that ends in order.
            while crate::vmm::listened(&socket) {
                tokio::time::sleep(LISTENED).await;
            }
            lock(&shared.watched).remove(&socket);
            shared.look_at_once(&id);
        });
    }

    /// Before anything of what was kept is written to the machine's volumes: the cluster is to know that they no longer end
    /// where it was told, so that nobody opens them from there (rule 6). Refused, another worker has the machine.
    async fn stands_still_no_more(&self, id: &MachineId, wanted: &Machine) -> anyhow::Result<()> {
        if wanted.protected.is_none() {
            return Ok(());
        }
        self.parts
            .cluster
            .decide(Change::Protected {
                machine: id.clone(),
                term: 0,
                volumes: Vec::new(),
                token: String::new(),
                behind: Vec::new(),
                keepers: Keepers::default(),
            })
            .await
            .map_err(|why| anyhow!("the cluster does not let its volumes be written: {why}"))
    }

    /// Lets the volumes of a kept machine take writes again.
    async fn resume_kept(&self, wanted: &Machine) -> anyhow::Result<()> {
        let still: Vec<VolumeName> = self.parts.link.heard.read(|heard| {
            volumes_of(wanted)
                .into_iter()
                .filter(|volume| heard.held.contains(volume) || heard.released.contains_key(volume))
                .collect()
        });
        match still.is_empty() {
            true => Ok(()),
            false => {
                lock(&self.opened_kept).retain(|volume, _| !still.contains(volume));
                self.resume_disks(&still).await
            }
        }
    }

    /// The end of being kept, of a machine that ended: everything kept is written to its volumes, then its keepers forget
    /// it, and only then may its disks be let go to others. Cut off anywhere, it is done again from its beginning. Writing
    /// the same twice changes nothing, and once the keepers forgot the machine nothing is ever written again.
    pub(super) async fn write_back_kept(
        self: &Arc<Self>,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        let promised = match (self.kept_here(id), &wanted.protected) {
            (Some(told), kept) => told || kept.as_ref().is_some_and(|kept| kept.term > 0),
            (None, Some(kept)) if kept.term > 0 => true,
            (None, _) => return Ok(()),
        };
        // Taken over, and stopped before it began here: its disks are this machine's now, and let go as its disks are.
        lock(&self.coming_over).remove(id);
        self.stands_still_no_more(id, wanted).await?;
        let dir = match self.keeper(&claim_of(id)).await? {
            Answer::Claimed { dir, at, .. } if at.save > 0 => PathBuf::from(dir),
            // It is all in its volumes already.
            Answer::Dropped => {
                self.resume_kept(wanted).await?;
                return self.forget_kept(id).await;
            }
            _ if !promised && !self.has_whole(id).await? => {
                tracing::warn!(%id, "the machine ended as it only began to be protected: its volumes have everything it wrote");
                self.resume_kept(wanted).await?;
                return self.forget_kept(id).await;
            }
            Answer::No { why } => {
                self.look_again(id, AGAIN);
                bail!("its last writes are with its keepers, and cannot be had yet: {why}")
            }
            other => bail!("its last writes are with its keepers, and cannot be had: {other:?}"),
        };
        self.warm(id, &wanted.disks).await?;
        self.resume_kept(wanted).await?;
        let started = Instant::now();
        for (at, disk) in wanted.disks.iter().enumerate() {
            self.parts
                .processes
                .settle(&Settles {
                    machine: id.0.clone(),
                    volume: disk.volume.0.clone(),
                    block: disk.name.0.clone(),
                    data: dir.join(format!("disk-{at}")),
                    map: dir.join(format!("disk-{at}.map")),
                })
                .await
                .with_context(|| {
                    format!("what was kept of disk {} is not written to it", disk.volume)
                })?;
        }
        tracing::info!(%id, disks = wanted.disks.len(), took_ms = started.elapsed().as_millis(), "what was kept of the machine's disks is written to them");
        self.forget_kept(id).await.context(
            "its disks have everything, and are let go once its keepers forgot what they kept",
        )
    }

    /// Whether this worker could go on with a machine now: it follows the cluster, does not drain, and the storage server said
    /// what it holds.
    fn could_go_on(&self) -> bool {
        self.parts.cluster.follows_now()
            && !self.parts.cluster.draining()
            && !self.parts.link.heard.read(crate::link::Heard::warms_wait)
    }

    /// Hears of the machines this worker's keeper claims, for as long as this worker could go on with them, and no longer: a
    /// keeper that nobody listens to claims none for silence, and leaves them to one whose worker is ready.
    async fn watch_the_keeper(self: &Arc<Self>, at: &std::path::Path) {
        loop {
            while !self.could_go_on() {
                tokio::time::sleep(READY).await;
            }
            let no_more = async {
                // A storage server that starts again is back in a moment.
                let mut since = Instant::now();
                while since.elapsed() < UNREADY {
                    tokio::time::sleep(READY).await;
                    if self.could_go_on() {
                        since = Instant::now();
                    }
                }
            };
            tokio::select! {
                () = crate::keeper::watch(at, |answer| self.gone(answer)) => {}
                () = no_more => {
                    tracing::warn!("this worker cannot go on with machines for now: its keeper claims none");
                }
            }
        }
    }

    /// Goes on with a machine whose server fell silent, once the cluster agrees.
    pub(super) fn gone(self: &Arc<Self>, answer: Answer) {
        let Answer::Gone {
            machine,
            was,
            term,
            at,
        } = answer
        else {
            tracing::warn!(?answer, "the keeper tells of something else than a claim");
            return;
        };
        let id = MachineId::from(machine.as_str());
        let from = NodeName::from(was.as_str());
        tracing::warn!(%id, %from, term, ?at, "the machine's server fell silent, and this worker's keeper claimed the machine");
        // The keeper says it again to a worker that listens anew before the machine's vmm has spoken. By then the machine may
        // be here, and what was made ready for it used.
        let on = self.parts.cluster.placed_where(&id).and_then(|(on, _)| on);
        if on.as_ref() == Some(&self.node()) {
            self.look_at_once(&id);
            return;
        }
        self.make_ready(&id, term);
        let shared = Arc::clone(self);
        tokio::spawn(async move {
            let node = shared.node();
            let placed = || {
                let placed = shared.parts.cluster.placed_where(&id);
                placed.and_then(|(on, _)| on)
            };
            let since = Instant::now();
            while since.elapsed() < TAKING_OVER {
                // The cluster knows best where the machine is: the server that fell silent may have claimed it and never
                // come to run it.
                let on = placed();
                if on.as_ref() == Some(&node) {
                    shared.agreed_to(&id, term);
                    shared.look_at_once(&id);
                    return;
                }
                let over = TakeOver {
                    machine: id.clone(),
                    from: on.clone().unwrap_or_else(|| from.clone()),
                    to: node.clone(),
                    term,
                };
                match shared.parts.cluster.take_over(over).await {
                    Ok(Ok(())) => {
                        tracing::warn!(%id, term, agreed_ms = since.elapsed().as_millis(), "the machine goes on here");
                        shared.agreed_to(&id, term);
                        shared.look_at_once(&id);
                        return;
                    }
                    Ok(Err(why)) => {
                        // Refused for where this worker's view had the machine, maybe: then it is asked again with a newer one.
                        if shared.parts.cluster.seen_agreed().await && placed() != on {
                            continue;
                        }
                        tracing::warn!(%id, term, "the machine does not go on here: {why}");
                        shared.not_coming_over(&id, term).await;
                        return;
                    }
                    Err(why) => {
                        tracing::info!(%id, term, "the takeover is not decided yet: {why}");
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            }
            tracing::error!(%id, term, "the cluster decided nothing about the takeover: the machine does not go on here");
            shared.not_coming_over(&id, term).await;
        });
    }

    /// Does ahead what of a takeover nobody outside can see, while the cluster decides, which takes long when its leader died
    /// with the machine's server: the claim's answer is had, and the disks are opened. They take no write until the machine is
    /// protected no more, so if the cluster refuses they are given up as they are.
    pub(super) fn make_ready(self: &Arc<Self>, id: &MachineId, term: u64) {
        let state = self.parts.cluster.state();
        let ends = state
            .machines
            .get(id)
            .and_then(|machine| machine.protected.as_ref())
            .map(|kept| kept.volumes.clone())
            .unwrap_or_default();
        let volumes = ends.iter().map(|(volume, _)| volume.clone()).collect();
        let (shared, of) = (Arc::clone(self), id.clone());
        let ready = tokio::spawn(async move {
            let claim = claim_of(&of);
            let (claimed, opened) =
                tokio::join!(shared.keeper(&claim), shared.open_from_ends(&of, &ends));
            if let Err(error) = opened {
                tracing::info!(id = %of, "the disks of a machine that is to go on here are not opened ahead: {error:#}");
            }
            claimed.ok()
        });
        lock(&self.coming_over).insert(
            id.clone(),
            ComingOver {
                term,
                volumes,
                ready,
                agreed: false,
            },
        );
    }

    /// What was made ready of machine `id`, if the cluster agreed to the takeover of `term`.
    fn came_over(&self, id: &MachineId, term: u64) -> Option<ComingOver> {
        let mut coming = lock(&self.coming_over);
        match coming.get(id).is_some_and(|coming| coming.term == term) {
            true => coming.remove(id),
            false => None,
        }
    }

    pub(super) fn agreed_to(&self, id: &MachineId, term: u64) {
        if let Some(coming) = lock(&self.coming_over).get_mut(id)
            && coming.term == term
        {
            coming.agreed = true;
        }
    }

    /// Lets go of what was made ready for takeovers the cluster agreed to, where the machine is not to go on here in that term
    /// any more: it was stopped, or another worker took it over, before it began here.
    fn forget_coming_over(self: &Arc<Self>) {
        let agreed: Vec<(MachineId, u64)> = lock(&self.coming_over)
            .iter()
            .filter(|(_, coming)| coming.agreed)
            .map(|(id, coming)| (id.clone(), coming.term))
            .collect();
        if agreed.is_empty() {
            return;
        }
        // Looked at after that, so that it has every takeover above.
        let (state, node) = (self.parts.cluster.state(), self.node());
        for (id, term) in agreed {
            let still = state.machines.get(&id).is_some_and(|machine| {
                machine.on.as_ref() == Some(&node)
                    && machine
                        .protected
                        .as_ref()
                        .is_some_and(|kept| kept.term == term)
            });
            if still {
                continue;
            }
            let shared = Arc::clone(self);
            tokio::spawn(async move { shared.not_coming_over(&id, term).await });
        }
    }

    /// The takeover of `term` does not happen: the disks opened for it are let go, and followed again.
    pub(super) async fn not_coming_over(&self, id: &MachineId, term: u64) {
        let Some(coming) = self.came_over(id, term) else {
            return;
        };
        let _ = coming.ready.await;
        let opened: Vec<VolumeName> = {
            let mut opened = lock(&self.opened_kept);
            coming
                .volumes
                .into_iter()
                .filter(|volume| opened.remove(volume).is_some())
                .collect()
        };
        if !opened.is_empty()
            && let Err(error) = self.give_up_disks(&opened).await
        {
            tracing::warn!(%id, "the disks opened for a machine that does not go on here are not given up: {error:#}");
        }
        lock(&self.followed_kept).remove(id);
        let _ = self.wake.send(());
    }

    /// The disks opened, or being opened, for machines that may go on here: in use, though the cluster has them elsewhere.
    pub(super) fn volumes_coming_over(&self) -> Vec<VolumeName> {
        lock(&self.coming_over)
            .values()
            .flat_map(|coming| coming.volumes.iter().cloned())
            .collect()
    }

    /// Opens a protected machine's disks from where they ended, `ends`, by what was followed of them here: nothing of their logs is
    /// read again. They take no write until they are resumed. Fails when one was not followed to its end.
    pub(super) async fn open_from_ends(
        &self,
        id: &MachineId,
        ends: &[(VolumeName, LiveLeft)],
    ) -> anyhow::Result<()> {
        if ends.is_empty() {
            bail!("the cluster does not say where they ended");
        }
        let still = |volume: &VolumeName, left: &LiveLeft| {
            let opened = lock(&self.opened_kept).get(volume) == Some(left);
            self.parts.link.heard.read(|heard| {
                heard.warm.contains(volume)
                    && (opened && heard.held.contains(volume)
                        || heard.released.get(volume).is_some_and(|released| {
                            (&released.live, released.end, released.sequence)
                                == (&left.layer, left.end, left.sequence)
                        }))
            })
        };
        let lacking: Vec<&(VolumeName, LiveLeft)> = ends
            .iter()
            .filter(|(volume, left)| !still(volume, left))
            .collect();
        if lacking.is_empty() {
            return Ok(());
        }
        {
            let mut coming = lock(&self.coming_disks);
            self.parts.link.heard.read(|heard| {
                for (volume, left) in &lacking {
                    if heard.warm.contains(volume) {
                        bail!("disk {volume} is open here from elsewhere than its end");
                    }
                    if !heard.followed.get(volume).is_some_and(|followed| {
                        followed.ready
                            && followed.at >= left.end
                            && followed.sequence == left.sequence
                    }) {
                        bail!("disk {volume} is not followed here to its end");
                    }
                }
                Ok(())
            })?;
            for (volume, left) in &lacking {
                // No longer coming before the order is given, and the order ends the following: the pass that ends stray
                // follows never comes between.
                coming.remove(volume);
                lock(&self.opened_kept).insert(volume.clone(), left.clone());
                self.parts.link.order(Order::TakeOver {
                    volume: volume.clone(),
                    live: left.layer.clone(),
                    end: left.end,
                    sequence: left.sequence,
                    newest: None,
                });
            }
        }
        let started = Instant::now();
        self.until_heard(
            OPENING,
            "its disks to be opened from what was followed",
            |order| {
                matches!(order, Order::TakeOver { volume, .. } if lacking.iter().any(|(of, _)| of == volume))
            },
            |heard| lacking.iter().all(|(volume, _)| heard.warm.contains(volume)),
        )
        .await?;
        tracing::info!(%id, disks = lacking.len(), took_us = started.elapsed().as_micros(), "the disks of a machine that goes on here are opened from what was followed");
        Ok(())
    }

    /// At a keeper of a machine that runs elsewhere, its volumes are read ahead, as a coming machine's are: a takeover then
    /// opens them from what is here. And followed no more once it is not one.
    pub(super) fn follow_kept(self: &Arc<Self>, state: &State) {
        self.forget_coming_over();
        let node = self.node();
        self.forget_away(&state.here(&node).map(|(id, _)| id).collect());
        let serves = !self.parts.cluster.draining();
        let ahead = |machine: &Machine| serves && kept_ahead(machine, &node);
        let now: BTreeSet<MachineId> = state
            .machines
            .iter()
            .filter(|(_, machine)| ahead(machine))
            .map(|(id, _)| id.clone())
            .collect();
        let before = std::mem::replace(&mut *lock(&self.followed_kept), now.clone());
        // A storage server that started again follows nothing: it is told anew, once it says what it holds.
        let heard = &self.parts.link.heard;
        let talks = heard.conversations();
        let anew = !heard.read(crate::link::Heard::warms_wait)
            && std::mem::replace(&mut *lock(&self.followed_on), talks) != talks;
        for id in now.iter().filter(|id| anew || !before.contains(*id)) {
            if let Some(machine) = state.machines.get(id) {
                self.follow_disks(id, &volumes_of(machine));
            }
        }
        let here = |id: &MachineId| {
            state
                .machines
                .get(id)
                .is_some_and(|machine| machine.on.as_ref() == Some(&node))
        };
        for id in before.difference(&now) {
            // Taken over here, its disks are opened from what was followed, which ends that by itself.
            if !here(id) {
                self.unfollow_coming(id);
            }
        }
        // One taken over here is about to need them.
        lock(&self.kept_flows).retain(|id, _| now.contains(id) || here(id));
    }

    /// Has this worker's keeper forget each machine it still has that the cluster does not have it keep: one removed while
    /// this worker was away, say. And one it has from an earlier protection only.
    async fn sweep_keeper(&self) {
        let Ok(Answer::State { machines }) = self.keeper(&Ask::State).await else {
            return;
        };
        self.tell_past(&machines);
        self.forget_flows(&self.parts.cluster.state());
        let node = self.node();
        let stray = |state: &State| -> Vec<(MachineId, Ask)> {
            let mut stray = Vec::new();
            for has in &machines {
                let id = MachineId::from(has.machine.as_str());
                if self.is_kept_here(&id) {
                    continue;
                }
                let machine = has.machine.clone();
                let ask = match state.machines.get(&id).and_then(|it| it.protected.as_ref()) {
                    // It has the machine from a protection that is over, and refuses it as it is protected now. What it has
                    // under the token of the record is never touched, and neither is anything while the record has none.
                    Some(kept) if kept.keeps(&node) => {
                        let known_as = has.known_as.clone();
                        let is_known = !kept.token.is_empty() && !known_as.is_empty();
                        if !is_known || known_as == virtax_keeper::wire::known_as(&kept.token) {
                            continue;
                        }
                        Ask::Clear { machine, known_as }
                    }
                    // While others keep it, it goes on being protected: only this one forgets it, and tells nobody.
                    Some(kept) if !kept.keepers.is_empty() => Ask::Leave { machine },
                    _ => Ask::Drop { machine },
                };
                stray.push((id, ask));
            }
            stray
        };
        // Judged by everything the cluster agreed before the keeper was asked, never by a view behind that: a machine is
        // given its keepers first, and kept only then.
        if stray(&self.parts.cluster.state()).is_empty() || !self.parts.cluster.seen_agreed().await
        {
            return;
        }
        for (id, ask) in stray(&self.parts.cluster.state()) {
            match self.keeper(&ask).await {
                Ok(Answer::Dropped) => {
                    tracing::info!(%id, "a machine that is kept here no more is forgotten by this worker's keeper")
                }
                Ok(other) => {
                    tracing::warn!(%id, "a machine that is kept here no more is not forgotten yet by two of its keepers: {other:?}")
                }
                Err(error) => {
                    tracing::warn!(%id, "a machine that is kept here no more stays with the keeper: {error:#}")
                }
            }
        }
    }

    fn flows_of(&self, id: &MachineId) -> PathBuf {
        self.parts.paths.held.with_file_name("flows").join(&id.0)
    }

    /// Notes the open connections of a kept machine here, on the disk too: after a power cut of every server nobody has them
    /// in memory any more, and any of the three may be the one that goes on.
    fn note_flows(self: &Arc<Self>, id: &MachineId, request: crate::proto::CarryRequest) {
        let now = request.connections.clone();
        let before = lock(&self.kept_flows).insert(id.clone(), request);
        if before.is_some_and(|before| before.connections == now) {
            return;
        }
        let (shared, id) = (Arc::clone(self), id.clone());
        tokio::task::spawn_blocking(move || {
            // One after the other, and each writes what is newest by then.
            let _one = lock(&shared.noting_flows);
            let Some(newest) = lock(&shared.kept_flows).get(&id).cloned() else {
                return;
            };
            let at = shared.flows_of(&id);
            let written = std::fs::create_dir_all(at.with_file_name(""))
                .map_err(durable::NotKept::Unchanged)
                .and_then(|()| {
                    durable::replace(
                        &durable::Disk,
                        &at,
                        &prost::Message::encode_to_vec(&newest),
                        durable::Keeping::Synced,
                    )
                });
            if let Err(error) = written {
                tracing::warn!(%id, "the machine's open connections are not written down here: {error}");
            }
        });
    }

    /// The open connections of a machine as they were last told or written down here.
    pub(super) fn noted_flows(&self, id: &MachineId) -> Option<crate::proto::CarryRequest> {
        let told = lock(&self.kept_flows).get(id).cloned();
        told.or_else(|| {
            let bytes = durable::read_kept(&self.flows_of(id)).ok()??;
            <crate::proto::CarryRequest as prost::Message>::decode(&bytes[..]).ok()
        })
    }

    /// Removes what was written down of the connections of machines that are kept here no more.
    fn forget_flows(&self, state: &State) {
        let node = self.node();
        let Ok(files) = std::fs::read_dir(self.flows_of(&MachineId::from("-")).with_file_name(""))
        else {
            return;
        };
        for file in files.flatten() {
            let name = file.file_name();
            let id = name.to_string_lossy();
            let id = MachineId::from(id.split('.').next().unwrap_or_default());
            let kept = state
                .machines
                .get(&id)
                .and_then(|machine| machine.protected.as_ref())
                .is_some_and(|kept| kept.keeps(&node));
            if !kept && !self.is_kept_here(&id) {
                let _ = std::fs::remove_file(file.path());
            }
        }
    }

    /// Tells the other two keepers' workers of the open connections of each protected machine here, for as long as this
    /// worker works: they are nowhere else, and without them what the machine sends on one is dropped after a takeover. And
    /// each ingress node of those that came by it, which may have lost its power.
    pub(super) async fn tell_flows(self: Arc<Self>) {
        let mut told: BTreeMap<(MachineId, To), (crate::proto::Connections, Instant)> =
            BTreeMap::new();
        // One telling at a time to each, and none waits for another's: a server that is dead takes a second to say
        // nothing.
        let mut telling: BTreeMap<To, tokio::task::JoinHandle<Vec<_>>> = BTreeMap::new();
        loop {
            tokio::time::sleep(FLOWS_EVERY).await;
            let over: Vec<To> = telling
                .iter()
                .filter(|(_, telling)| telling.is_finished())
                .map(|(to, _)| to.clone())
                .collect();
            for to in over {
                if let Some(telling) = telling.remove(&to) {
                    told.extend(telling.await.unwrap_or_default());
                }
            }
            let mut to_tell: BTreeMap<To, Vec<_>> = BTreeMap::new();
            let (state, node) = (self.parts.cluster.state(), self.node());
            told.retain(|(id, _), _| state.machines.contains_key(id));
            for (id, machine) in state.here(&node) {
                let Some(kept) = machine
                    .protected
                    .as_ref()
                    .filter(|_| self.knows_flows(id, machine))
                else {
                    continue;
                };
                let nets = self.nets_of(id, machine);
                let Ok(Some(connections)) = self.connections_on(&nets) else {
                    continue;
                };
                self.note_flows(id, carried(id, &node, &nets, connections.clone()));
                let keepers = kept
                    .keepers
                    .iter()
                    .chain(&kept.coming)
                    .filter(|to| **to != node);
                let keepers = keepers.map(|to| (To::Keeper(to.clone()), connections.clone()));
                let ingresses = by_ingress(&connections).into_iter();
                let ingresses = ingresses.map(|(at, its)| (To::Ingress(at), its));
                for (to, connections) in keepers.chain(ingresses) {
                    let key = (id.clone(), to.clone());
                    if telling.contains_key(&to)
                        || told.get(&key).is_some_and(|(before, at)| {
                            // An ingress node that is up learns of new ones from the callers. One that was away did not
                            // answer, and is told as soon as it does.
                            let news = matches!(to, To::Keeper(_)) && *before != connections;
                            !news && at.elapsed() < FLOWS_AGAIN
                        })
                    {
                        continue;
                    }
                    to_tell
                        .entry(to)
                        .or_default()
                        .push((id.clone(), nets.clone(), connections));
                }
            }
            for (to, machines) in to_tell {
                let (shared, name) = (Arc::clone(&self), to.clone());
                let task = tokio::spawn(async move {
                    let mut told = Vec::new();
                    for (id, nets, connections) in machines {
                        let answered = match &to {
                            To::Keeper(to) => {
                                shared
                                    .tell_flows_to(&id, &nets, to, connections.clone())
                                    .await
                            }
                            To::Ingress(at) => shared.tell_ingress(&id, *at, &connections).await,
                        };
                        match answered {
                            Ok(()) => {
                                told.push(((id, to.clone()), (connections, Instant::now())));
                            }
                            Err(error) => {
                                tracing::debug!(%id, ?to, "the machine's connections are not told: {error:#}");
                                if error.is::<tokio::time::error::Elapsed>() {
                                    break;
                                }
                            }
                        }
                    }
                    told
                });
                telling.insert(name, task);
            }
        }
    }

    /// Whether this worker's network knows the open connections of `machine`: while it runs here protected. Placed here is not
    /// running here: after a power cut this worker knows none until the machine goes on, and that word would take the place of
    /// what the three servers wrote down.
    pub(super) fn knows_flows(&self, id: &MachineId, machine: &Machine) -> bool {
        let runs = |sockets: std::sync::RwLockReadGuard<'_, BTreeMap<MachineId, PathBuf>>| {
            sockets.contains_key(id)
        };
        machine.protected.as_ref().is_some_and(|kept| kept.term > 0)
            && self.parts.sockets.read().is_ok_and(runs)
    }

    async fn tell_flows_to(
        &self,
        id: &MachineId,
        nets: &[(String, std::net::Ipv4Addr, virtax_network::Scope)],
        to: &NodeName,
        connections: crate::proto::Connections,
    ) -> anyhow::Result<()> {
        let mut peer = self
            .parts
            .cluster
            .peer(to)
            .with_context(|| format!("{to} is not known here"))?;
        let telling = peer.carry(carried(id, &self.node(), nets, connections));
        tokio::time::timeout(Duration::from_secs(1), telling).await??;
        Ok(())
    }

    /// Keeps the connections of a machine this worker's keeper keeps, as the worker it runs on tells them. Whether it is one.
    pub(super) fn keeps_flows(
        self: &Arc<Self>,
        id: &MachineId,
        request: &crate::proto::CarryRequest,
    ) -> bool {
        let state = self.parts.cluster.state();
        let ours = state.machines.get(id).is_some_and(|machine| {
            machine
                .on
                .as_ref()
                .is_some_and(|on| on.0 == request.from && *on != self.node())
                && machine
                    .protected
                    .as_ref()
                    .is_some_and(|kept| kept.keeps(&self.node()))
        });
        if ours {
            self.note_flows(id, request.clone());
        }
        ours
    }

    /// Before the first processor of a machine taken over runs here: its open connections are known here, and what is sent
    /// to it comes here. A connection answered before would be dropped as one nobody opened.
    pub(super) fn point_here(
        self: &Arc<Self>,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        let nets = self.nets_of(id, wanted);
        // Left there: a start that fails is tried again.
        let told = self.noted_flows(id);
        if let Some(connections) = told.as_ref().and_then(|told| told.connections.as_ref()) {
            self.tell_ingresses_at_once(id, connections);
        }
        #[cfg(test)]
        if let Some(connections) = told.as_ref().and_then(|told| told.connections.as_ref()) {
            let count = connections.public.len() + connections.outside.len();
            self.parts.processes.connections_known(&id.0, count);
        }
        if let (Some(network), Some(told)) = (&self.parts.network, told) {
            let addresses = super::redirect::carried_for(id, &told.from, &told.addresses, &nets);
            let public = told
                .connections
                .as_ref()
                .map_or(0, |connections| connections.public.len());
            tracing::info!(%id, from = %told.from, public, "the open connections of the machine are known here");
            network
                .lock()
                .expect("the network is not poisoned")
                .carry_for(
                    &addresses,
                    &crate::peers::connections_of(&told.connections.unwrap_or_default()),
                    Duration::from_millis(told.left_behind_ms),
                )
                .context("its open connections are not known here")?;
        }
        for (tap, address, scope) in nets {
            let here = Toward::Tap(tap);
            // The routes applied last left this net out: its tap was not made then.
            if self.point(id, scope, address, &here).is_err() {
                self.route_now()?;
                self.point(id, scope, address, &here)
                    .context("what is sent to it does not come here")?;
            }
        }
        Ok(())
    }

    /// Applies the routes as they are now, without waiting for the loop's next pass.
    fn route_now(&self) -> anyhow::Result<()> {
        let (Some(routes), Some(network)) = (self.routes_now(), &self.parts.network) else {
            return Ok(());
        };
        let applied = network
            .lock()
            .expect("the network is not poisoned")
            .apply(&routes);
        match applied {
            Ok(()) => *lock(&self.routed) = Some(routes),
            // Another machine's, which the loop sees to.
            Err(virtax_network::Error::NoTap(_)) => {}
            Err(error) => return Err(anyhow!(error).context("the routes are not applied")),
        }
        Ok(())
    }

    /// Whether machine `id` is one that goes on from its newest save. Callers wait for it with their connections open, and it
    /// is never given up: its start is tried again soon, and for as long as it takes.
    pub(super) fn is_waited_for(&self, id: &MachineId) -> bool {
        self.is_kept_here(id)
            || self
                .parts
                .cluster
                .state()
                .machines
                .get(id)
                .and_then(|machine| machine.protected.as_ref())
                .is_some_and(|kept| kept.term > 0)
    }
}

impl<C: Cluster, P: Processes> Hand<C, P> {
    /// How the machine's vmm keeps it; none while it does not.
    async fn kept_now(&mut self) -> anyhow::Result<Option<vmm::KeptNow>> {
        let running = self.running.as_mut().context("it has no vmm here")?;
        let holding = running
            .orders
            .holding(vmm::HoldingRequest::default())
            .await
            .map_err(refused("say whether it keeps the machine"))?
            .into_inner()
            .holding;
        Ok(match holding {
            Some(vmm::holding_answer::Holding::Busy(busy)) => busy.kept,
            _ => None,
        })
    }

    /// Makes a machine that runs here as protected as it is wanted.
    /// Whether machine `id`, which runs here, is protected as far as anybody knows: the cluster, this worker, or the keeper,
    /// which may have heard that it has the machine whole before this worker did.
    async fn is_promised(&self, id: &MachineId, kept: &Protected) -> anyhow::Result<bool> {
        Ok(match self.shared.kept_here(id) {
            _ if kept.term > 0 => true,
            Some(true) => true,
            Some(false) => self.shared.has_whole(id).await?,
            None => false,
        })
    }

    pub(super) async fn keep_protected(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        let Some(kept) = &wanted.protected else {
            return Ok(());
        };
        let now = self.kept_now().await?;
        if now.is_none() && self.is_promised(id, kept).await? {
            // Its vmm may be building the guest's next run. Whoever takes that for a machine that is not kept begins with it
            // anew, or has its keepers forget it, and everything it wrote since is lost. So it is asked until it says so.
            // Only when it was to be protected no more may it have done that already, and then its keeper has nothing of it.
            if !kept.ending || self.shared.keeper_has(id).await? {
                bail!(
                    "its vmm does not say that it keeps the machine, which is protected: it is asked again"
                );
            }
        }
        if kept.ending {
            return self.unprotect(id, wanted, now.is_some()).await;
        }
        if kept.keepers.is_empty() {
            return Ok(());
        }
        let lacking: Vec<NodeName> = now
            .iter()
            // A vmm of a build before this does not say it.
            .filter(|now| !now.follow.is_empty())
            .flat_map(|now| {
                let follows = |keeper: &&NodeName| !now.follow.contains(&keeper.0);
                kept.keepers.iter().filter(follows).cloned()
            })
            .collect();
        let mut word = Keepers::default();
        let term = match now {
            // Being saved is not being protected: what is not confirmed can still be lost. It may take long, or have been
            // begun before this worker was started again.
            Some(now) if now.confirmed == 0 => {
                self.shared.look_again(id, AGAIN);
                return Ok(());
            }
            Some(now) => {
                word = self.minds_keepers(id, kept, &now).await?;
                now.term
            }
            None => self.begin(id, kept).await?,
        };
        if let Some(running) = &self.running {
            self.shared.watch_vmm(id, &running.socket);
        }
        let volumes = self.stand_still(id, wanted, kept).await?;
        let token = self.shared.kept_as(id);
        let known = (kept.term, &kept.volumes, &kept.token) == (term, &volumes, &token);
        let behind = match known {
            true => {
                // Told before, by a worker that ended before it wrote that down, or never heard that the cluster took it.
                self.shared.keep_kept(id, Some(true));
                self.shared.behind_by_now(id, lacking, &kept.behind)
            }
            false => Some(Vec::new()),
        };
        if behind.is_none() && word.is_empty() {
            return Ok(());
        }
        let was = behind.is_none();
        let behind = behind.unwrap_or_else(|| kept.behind.clone());
        self.parts
            .cluster
            .decide(Change::Protected {
                machine: id.clone(),
                term,
                volumes,
                token,
                behind: behind.clone(),
                keepers: word.clone(),
            })
            .await
            .map_err(|why| anyhow!("the cluster does not take it as protected yet: {why}"))?;
        if !word.keepers.is_empty() {
            tracing::info!(%id, keepers = ?word.keepers, "other keepers have the machine from now on");
        }
        if known && was {
            return Ok(());
        }
        if known {
            tracing::warn!(%id, ?behind, "which of the machine's keepers are away or still get their copy is another now");
            return Ok(());
        }
        self.shared.keep_kept(id, Some(true));
        tracing::info!(%id, term, "the machine is protected");
        Ok(())
    }

    /// Has the machine's vmm begin to save it. Answers the term, once two keepers have the first save.
    async fn begin(&mut self, id: &MachineId, kept: &Protected) -> anyhow::Result<u64> {
        let keepers =
            kept.keepers
                .iter()
                .map(|name| {
                    let at =
                        self.parts.cluster.worker_at(name).with_context(|| {
                            format!("where worker {name} is, is not known here")
                        })?;
                    Ok(Keeper {
                        name: name.0.clone(),
                        at: format!("{at}:{}", crate::keeper::PORT),
                    })
                })
                .collect::<anyhow::Result<Vec<Keeper>>>()?;
        let claim = Ask::Claim {
            machine: id.0.clone(),
            begin: Some(Begin {
                token: fresh(&id.0),
                keepers,
            }),
        };
        let (term, token, keepers) = match self.shared.keeper(&claim).await? {
            Answer::Claimed {
                term,
                token,
                keepers,
                ..
            } => (term, token, keepers),
            Answer::No { why } => bail!("its keeper does not begin with it: {why}"),
            other => bail!("its keeper does not begin with it: {other:?}"),
        };
        let request = vmm::ProtectRequest {
            kept: Some(vmm::Kept {
                term,
                on: self.node().0,
                keepers: to_the_vmm(&keepers.keepers),
                next: to_the_vmm(&keepers.next),
                before: keepers.before,
                token: token.clone(),
                scratch: self.shared.fresh_scratch(id)?,
                goes_on: None,
                pace: None,
                node_key: self.shared.node_key(),
                looks_at: 0,
            }),
        };
        // Written down first: from here on the machine's volumes may lack what it wrote.
        self.shared.note_kept_as(id, &token);
        self.shared.keep_kept(id, Some(false));
        let started = Instant::now();
        let stopping = self.stopping.clone();
        let running = self.running.as_mut().context("it has no vmm here")?;
        let begun = unless_stopped(&stopping, async {
            running
                .orders
                .protect(request)
                .await
                .map_err(refused("begin to save the machine"))
        })
        .await;
        if let Err(error) = begun {
            // Only a vmm that says it does not keep the machine writes to the volumes itself: then what the keepers have
            // is old, and must never be gone on from.
            if self.kept_now().await?.is_none() && !self.shared.has_whole(id).await? {
                self.shared.forget_kept(id).await?;
            }
            return Err(error);
        }
        tracing::info!(%id, term, took_ms = started.elapsed().as_millis(), "the machine is saved to its keepers from now on");
        Ok(term)
    }

    /// Has the machine's volumes stand still, all of them in the pool, and answers where each ends.
    async fn stand_still(
        &self,
        id: &MachineId,
        wanted: &Machine,
        kept: &Protected,
    ) -> anyhow::Result<Vec<(VolumeName, LiveLeft)>> {
        self.warm_as(id, &wanted.disks, true).await?;
        let volumes = volumes_of(wanted);
        let known = |volume: &VolumeName| {
            kept.volumes
                .iter()
                .find(|(known, _)| known == volume)
                .map(|(_, left)| left.clone())
        };
        let heard = &self.parts.link.heard;
        let ended =
            |heard: &crate::link::Heard, volume: &VolumeName| match heard.released.get(volume) {
                Some(released) => Some(LiveLeft {
                    layer: released.live.clone(),
                    end: released.end,
                    sequence: released.sequence,
                }),
                // Opened here from its end, and still where it was.
                None => known(volume).filter(|_| heard.held.contains(volume)),
            };
        let moving: Vec<VolumeName> = heard.read(|heard| {
            volumes
                .iter()
                .filter(|volume| ended(heard, volume).is_none())
                .cloned()
                .collect()
        });
        self.freeze_written(id, &moving).await?;
        for volume in &moving {
            self.parts.link.order(Order::Hold(volume.clone()));
        }
        self.until_heard(
            HOLDING,
            "its disks to stand still, all of them in the pool",
            |order| matches!(order, Order::Hold(volume) if moving.contains(volume)),
            |heard| volumes.iter().all(|volume| ended(heard, volume).is_some()),
        )
        .await?;
        Ok(heard.read(|heard| {
            volumes
                .iter()
                .filter_map(|volume| Some((volume.clone(), ended(heard, volume)?)))
                .collect()
        }))
    }

    /// Freezes what the machine wrote to these volumes, whose live layers have nothing from then on. So the disks of a point of its
    /// past are layers over those the volumes have, and for no point a volume is touched while the machine is protected. The
    /// pool has to have them, as it has to have all that another worker opens.
    async fn freeze_written(&self, id: &MachineId, volumes: &[VolumeName]) -> anyhow::Result<()> {
        if volumes.is_empty() {
            return Ok(());
        }
        let heard = &self.parts.link.heard;
        let lives: Vec<(VolumeName, LayerName)> = volumes
            .iter()
            .map(|volume| (volume.clone(), LayerName::from(fresh(&volume.0))))
            .collect();
        for (volume, live) in &lives {
            heard.forget_unwritten(volume);
            self.parts.link.order(Order::Freeze {
                volume: volume.clone(),
                live: live.clone(),
                if_written: true,
            });
        }
        self.until_heard(
            HOLDING,
            "its disks to be frozen",
            |order| matches!(order, Order::Freeze { live, .. } if lives.iter().any(|(_, of)| of == live)),
            |heard| {
                lives.iter().all(|(volume, live)| {
                    heard.frozen.get(volume) == Some(live) || heard.unwritten.contains_key(volume)
                })
            },
        )
        .await?;
        // The record has the freeze, and the pool what was frozen. The state is read once for all of them.
        let is_whole = |heard: &crate::link::Heard| {
            let state = self.parts.cluster.state();
            volumes.iter().all(|volume| {
                let Some(known) = state.volumes.get(volume) else {
                    return false;
                };
                let whole = |layer| state.layers.get(layer).is_some_and(Layer::is_whole);
                heard
                    .frozen
                    .get(volume)
                    .is_none_or(|live| known.live.as_ref() == Some(live))
                    && known.frozen.iter().all(whole)
            })
        };
        self.until_cluster(
            HOLDING,
            "what its disks have to be in the pool",
            |_| false,
            is_whole,
        )
        .await?;
        tracing::info!(%id, disks = volumes.len(), "what the machine wrote before it was protected is frozen");
        Ok(())
    }

    async fn unprotect(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
        kept_by_its_vmm: bool,
    ) -> anyhow::Result<()> {
        self.shared.stands_still_no_more(id, wanted).await?;
        self.shared.resume_kept(wanted).await?;
        if kept_by_its_vmm {
            let running = self.running.as_mut().context("it has no vmm here")?;
            running
                .orders
                .unprotect(vmm::UnprotectRequest {})
                .await
                .map_err(refused("write what it kept to the machine's disks"))?;
        }
        // The vmm had the keepers forget it before it wrote to the disks itself: this tidies up here.
        self.shared.forget_kept(id).await?;
        self.parts
            .cluster
            .decide(Change::Unprotected {
                machine: id.clone(),
            })
            .await
            .map_err(|why| anyhow!("the cluster still has it as protected: {why}"))?;
        tracing::info!(%id, "the machine is protected no more");
        Ok(())
    }

    /// Before a machine is stopped that only begins to be protected: its vmm gives that up. If it was about to be through with
    /// it, it writes to the machine's disks what they lack.
    pub(super) async fn unkeep_unfinished(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<()> {
        // What the cluster has as protected is whole, whatever is written down here: its volumes stand still (rule 6).
        if wanted.protected.as_ref().is_some_and(|kept| kept.term > 0)
            || self.shared.kept_here(id) != Some(false)
            || self.kept_now().await?.is_none()
        {
            return Ok(());
        }
        let running = self.running.as_mut().context("it has no vmm here")?;
        let done = running
            .orders
            .unprotect(vmm::UnprotectRequest {})
            .await
            .map_err(refused("write what it kept to the machine's disks"));
        // It may say that its last save is not confirmed, which nobody waits for: what counts is that it keeps nothing.
        if self.kept_now().await?.is_some() {
            done?;
        }
        self.shared.forget_kept(id).await
    }

    /// Whether a machine without a vmm goes on from its newest save rather than from its volumes, which lack everything it
    /// wrote since it is protected.
    pub(super) fn may_go_on(&self, id: &MachineId, wanted: &Machine) -> bool {
        self.shared.is_kept_here(id) || wanted.protected.as_ref().is_some_and(|kept| kept.term > 0)
    }

    /// The disks of a machine that goes on here, open and standing still: from what was followed of them, else as the pool has
    /// them.
    pub(super) async fn open_kept(&self, id: &MachineId, wanted: &Machine) -> anyhow::Result<()> {
        let ends = wanted
            .protected
            .as_ref()
            .map(|kept| kept.volumes.as_slice())
            .unwrap_or_default();
        let Err(why) = self.shared.open_from_ends(id, ends).await else {
            return Ok(());
        };
        tracing::info!(%id, "the machine's disks are read from the pool: {why:#}");
        let volumes = volumes_of(wanted);
        let elsewhere: Vec<VolumeName> = {
            let mut opened = lock(&self.opened_kept);
            volumes
                .iter()
                .filter(|volume| opened.remove(*volume).is_some())
                .cloned()
                .collect()
        };
        if !elsewhere.is_empty() {
            self.give_up_disks(&elsewhere).await?;
        }
        self.give_up_let_go(id, wanted, &volumes).await?;
        self.warm_as(id, &wanted.disks, true).await?;
        lock(&self.opened_kept).extend(ends.iter().cloned());
        Ok(())
    }

    /// How the machine begins here. A machine the cluster was told is protected is never booted: it goes on from its newest
    /// save, or waits until its keepers can say which that is.
    pub(super) async fn begins(
        &mut self,
        id: &MachineId,
        wanted: &Machine,
    ) -> anyhow::Result<Begins<P>> {
        if !self.may_go_on(id, wanted) {
            return Ok(Begins::Booted);
        }
        let promised = self.shared.kept_here(id) == Some(true)
            || wanted.protected.as_ref().is_some_and(|kept| kept.term > 0);
        // This worker's keeper claimed it, and the cluster agreed: the claim's answer is here, and nobody else goes on.
        let term = wanted.protected.as_ref().map_or(0, |kept| kept.term);
        let claimed = match self.shared.came_over(id, term) {
            Some(coming) => coming.ready.await.ok().flatten(),
            None => None,
        }
        // Terms begin anew with each protection: an answer of an earlier one says nothing of this one.
        .filter(|answer| match answer {
            Answer::Claimed { token, .. } => wanted
                .protected
                .as_ref()
                .is_some_and(|kept| kept.token == *token),
            _ => true,
        });
        let claimed = match claimed {
            Some(answer) => Ok(answer),
            None => {
                // A claim ends whoever runs the machine now. So first everything the cluster agreed meanwhile: a worker that
                // was away may see the machine here though another one goes on with it.
                if !self.parts.cluster.seen_agreed().await {
                    self.wait_for_keepers(
                        id,
                        "the cluster does not say yet that it is still this worker's",
                    );
                    return Ok(Begins::Waits);
                }
                if self
                    .parts
                    .cluster
                    .placed_where(id)
                    .is_none_or(|(on, _)| on.as_ref() != Some(&self.node()))
                {
                    return Ok(Begins::Waits);
                }
                self.shared.keeper(&claim_of(id)).await
            }
        };
        let why = match claimed {
            Ok(Answer::Claimed {
                term,
                at,
                dir,
                token,
                keepers,
            }) if at.save > 0 => {
                let dir = PathBuf::from(dir);
                let standing = self.standing_for(id, wanted, &token).await?;
                // Its taps are there: what is sent to it waits on them from now on, while its disks are still being opened.
                let pointed = standing.is_some()
                    && self
                        .shared
                        .point_here(id, wanted)
                        .inspect_err(|error| {
                            tracing::info!(%id, "what is sent to the machine does not come here yet: {error:#}");
                        })
                        .is_ok();
                if standing.is_none() {
                    // What an earlier run left here of it is not this run's.
                    self.give_up_machine(id, super::Leaving::Stays, super::VmmLog::Kept)
                        .await?;
                }
                self.shared.note_kept_as(id, &token);
                self.shared.keep_kept(id, Some(promised));
                tracing::info!(%id, term, ?at, stood_by = standing.is_some(), "the machine goes on here from its newest save");
                return Ok(Begins::From(Box::new(GoesOn {
                    term,
                    at,
                    dir,
                    token,
                    keepers,
                    standing,
                    pointed,
                })));
            }
            Ok(Answer::Dropped) => {
                tracing::info!(%id, "everything that was kept of the machine is in its volumes: it boots from them");
                return self.boots_again(id, wanted).await;
            }
            // This worker's own keeper having nothing would not be enough: the other two may have had the machine whole before it.
            Ok(Answer::Nothing { why }) if !promised => {
                tracing::warn!(%id, "the machine ended as it only began to be protected: it boots from its volumes, which have everything it wrote: {why}");
                return self.boots_again(id, wanted).await;
            }
            Ok(Answer::No { why } | Answer::Nothing { why }) => why,
            Ok(other) => format!("its keeper has no save of it: {other:?}"),
            Err(error) => format!("{error:#}"),
        };
        self.wait_for_keepers(id, &why);
        Ok(Begins::Waits)
    }

    /// A machine that was protected boots from its volumes, which take writes from here on.
    async fn boots_again(&mut self, id: &MachineId, wanted: &Machine) -> anyhow::Result<Begins<P>> {
        // What its last run left here is in the way of this one's: its memory has the place that the next one is made for.
        self.give_up_machine(id, super::Leaving::Stays, super::VmmLog::Kept)
            .await?;
        self.shared.stands_still_no_more(id, wanted).await?;
        self.shared.resume_kept(wanted).await?;
        self.shared.forget_kept(id).await?;
        Ok(Begins::Booted)
    }

    fn wait_for_keepers(&self, id: &MachineId, why: &str) {
        waiting::says(
            id,
            waiting::Source::Worker,
            format!(
                "it goes on from its newest save once two of its three keepers can say which that is: {why}"
            ),
        );
        self.shared.look_again(id, AGAIN);
    }

    /// What the vmm of a machine that goes on is told: it reads the machine's state and memory there itself. From here on what
    /// is sent to the machine comes to the taps it has here. `stood_by`: those a copy had before, and has still.
    pub(super) fn goes_on(
        &self,
        id: &MachineId,
        wanted: &Machine,
        from: &GoesOn<P>,
        stood_by: bool,
    ) -> anyhow::Result<vmm::Kept> {
        if !(stood_by && from.pointed) {
            self.shared.point_here(id, wanted)?;
        }
        Ok(vmm::Kept {
            term: from.term,
            on: self.node().0,
            keepers: to_the_vmm(&from.keepers.keepers),
            next: to_the_vmm(&from.keepers.next),
            before: from.keepers.before.clone(),
            token: from.token.clone(),
            scratch: self.shared.fresh_scratch(id)?,
            goes_on: Some(vmm::GoesOn {
                term: from.at.term,
                save: from.at.save,
                from: from.dir.display().to_string(),
            }),
            pace: None,
            node_key: self.shared.node_key(),
            looks_at: 0,
        })
    }

    /// Leaves a machine that another worker goes on with: its vmm ends at once, and nothing is said of it or let go of its
    /// disks, which are that worker's.
    pub(super) async fn leave_to_its_keeper(&mut self, id: &MachineId) -> anyhow::Result<()> {
        tracing::warn!(%id, "another worker goes on with the machine: what is left of it here ends");
        self.give_up_machine(id, super::Leaving::Superseded, super::VmmLog::Kept)
            .await?;
        self.shared.forget_scratch(id);
        Ok(())
    }

    /// The machine's vmm is gone, and it was not told to go: whether the machine goes on rather than counts as stopped.
    pub(super) fn vmm_gone(&self, id: &MachineId, wanted: &Machine) -> bool {
        self.gone && wanted.wanted == Phase::Running && self.may_go_on(id, wanted)
    }
}

impl<C: Cluster, P: Processes> super::Worker<C, P> {
    /// Listens to this worker's keeper from the start of the work on.
    pub(super) fn listen_to_the_keeper(&self, stop: &tokio_util::sync::CancellationToken) {
        let Some(at) = self.shared.keeper.clone() else {
            return;
        };
        let (gone, flows, swept, stop) = (
            Arc::clone(&self.shared),
            Arc::clone(&self.shared),
            Arc::clone(&self.shared),
            stop.clone(),
        );
        let sweeping = async move {
            loop {
                tokio::time::sleep(SWEPT_EVERY).await;
                swept.sweep_keeper().await;
            }
        };
        tokio::spawn(async move {
            tokio::select! {
                () = gone.watch_the_keeper(&at) => {}
                () = flows.tell_flows() => {}
                () = sweeping => {}
                () = stop.cancelled() => {}
            }
        });
    }
}
