//! Points of the past of a protected machine. This worker's keeper has the machine as it was at each save of the last while,
//! and hands one of them out. What is in it becomes what virtax's own capture makes of a machine: a frozen layer of memory, a
//! state, and a frozen layer for each disk, over those its volume has already. The machine, its vmm and its volumes are not
//! touched, and nothing here holds up what is done for the machine.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use anyhow::{Context, anyhow, bail, ensure};
use virtax_keeper::wire::{Answer, Ask, Kept as OnKeeper};

use super::{
    Hand, Marked, SAVING, Shared, blocking, durable, fresh, give_back_unmade, lock, memory_name,
    seen_by,
};
use crate::cluster::Cluster;
use crate::maker::{ClusterHooks, NotWanted, Unsettled};
use crate::memory::Memory;
use crate::names::*;
use crate::state::{AnyLayer, Change, Disk, Kept, Point, Region, Saved, Source, State, Taken};
use crate::vmm::Processes;

/// How much of a point's memory one thread lays at a time, and how many there are.
const PIECE: u64 = 4 << 20;
const THREADS: usize = 8;
const PAGE: usize = 4096;
/// The record says from when on a machine can be had. It says a time so much later than that is, of what there is, that it
/// stays true for a while though the past goes on: at most this long, in seconds.
const AHEAD: u64 = 60;

/// Lays what `file` has into the memory named `name`, which is all zeros. How many bytes were not.
pub(super) fn fill(memory: &dyn Memory, name: &str, file: &File) -> anyhow::Result<u64> {
    let size = file.metadata()?.len();
    let (next, laid) = (AtomicU64::new(0), AtomicU64::new(0));
    let lays = || -> anyhow::Result<()> {
        let mut piece = vec![0; usize::try_from(PIECE)?];
        loop {
            let at = next.fetch_add(PIECE, Ordering::Relaxed);
            if at >= size {
                return Ok(());
            }
            let piece = &mut piece[..usize::try_from(PIECE.min(size - at))?];
            file.read_exact_at(piece, at)?;
            let is_zero = |page: &[u8]| page.iter().all(|byte| *byte == 0);
            let pages: Vec<&[u8]> = piece.chunks(PAGE).collect();
            let mut from = 0;
            for run in pages.chunk_by(|one, next| is_zero(one) == is_zero(next)) {
                let length = run.iter().map(|page| page.len()).sum::<usize>();
                if !is_zero(run[0]) {
                    memory.write(name, at + from as u64, &piece[from..from + length])?;
                    laid.fetch_add(length as u64, Ordering::Relaxed);
                }
                from += length;
            }
        }
    };
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS).map(|_| scope.spawn(lays)).collect();
        threads.into_iter().try_for_each(|thread| {
            thread
                .join()
                .map_err(|_| anyhow!("laying the memory panicked"))?
        })
    })?;
    Ok(laid.into_inner())
}

impl<C: Cluster, P: Processes> Shared<C, P> {
    /// Makes each point asked for of the past of a machine that runs here.
    pub(super) fn make_moments(self: &Arc<Self>, state: &State) {
        let node = self.node();
        let is_open = |found: &Point| found.taken.is_none() && !found.failed && !found.ready;
        let mut moments = lock(&self.moments);
        moments.retain(|point| state.points.get(point).is_some_and(is_open));
        for (point, found) in &state.points {
            let Kept::Moment(until) = found.kept else {
                continue;
            };
            let is_here = state
                .machines
                .get(&found.of)
                .is_some_and(|machine| machine.on.as_ref() == Some(&node));
            if !is_open(found) || !is_here || !moments.insert(point.clone()) {
                continue;
            }
            let (shared, point, found) = (Arc::clone(self), point.clone(), found.clone());
            tokio::spawn(async move {
                if let Err(error) = shared.make_moment(&point, &found, until).await {
                    let why = format!("{error:#}");
                    tracing::warn!(%point, machine = %found.of, "a point of the machine's past cannot be made: {why}");
                    shared
                        .parts
                        .cluster
                        .register(Change::NotTaken { point, why });
                }
            });
        }
    }

    async fn make_moment(
        self: &Arc<Self>,
        point: &PointId,
        found: &Point,
        until: Option<u64>,
    ) -> anyhow::Result<()> {
        let began = Instant::now();
        let id = &found.of;
        let keeper = self
            .keeper
            .as_ref()
            .context("this worker was started without a keeper")?;
        let ask = Ask::Moment {
            machine: id.0.clone(),
            until,
        };
        // What it hands out is there for as long as the connection.
        let (answer, _held) = crate::keeper::ask_and_stay(keeper, &ask).await?;
        let (at, was, dir) = match answer {
            Answer::Moment { at, taken, dir } => (at, taken, std::path::PathBuf::from(dir)),
            Answer::No { why } => bail!("{why}"),
            other => bail!("the keeper answers with {other:?}"),
        };
        let handed_ms = began.elapsed().as_millis();
        let kept = std::fs::read(dir.join("state")).context("its state is not there")?;
        let ordinary = virtax_vmm::vm::kept::past::ordinary(&kept)?;
        let seen = {
            let sockets = self.parts.sockets.read().map_err(|_| anyhow!("poisoned"))?;
            sockets.get(id).cloned()
        };
        let seen = seen.context("the machine has no vmm here")?;
        let seen = seen_by(crate::vmm::orders(&seen)).await?;
        // Both to their end: neither leaves anything behind then.
        let (memory, tops) = tokio::join!(
            self.moment_memory(point, found, &dir, ordinary.memory),
            self.moment_disks(found, &dir),
        );
        let memory = memory?;
        let tops = match tops {
            Ok(tops) => tops,
            Err(error) => {
                self.give_up_copy(point).await;
                return Err(error);
            }
        };
        // Nothing gives the layer up until the pool has it.
        let layers = memory.layers.clone();
        let _used = Marked::new(&self.using, layers.iter().cloned());
        self.give_up_copy(point).await;
        let taken = Taken {
            of: Some(id.clone()),
            on: self.node(),
            state: Saved(ordinary.state),
            memory: vec![memory],
            disks: found.disks.clone(),
            tops,
        };
        self.parts.cluster.register(Change::MomentTaken {
            point: point.clone(),
            machine: id.clone(),
            taken: taken.clone(),
            was,
        });
        for layer in &layers {
            self.parts.cluster.register(Change::Here {
                layer: layer.clone(),
                on: self.node(),
            });
        }
        self.save(&taken);
        let hand = Hand::new(self, self.parts.cluster.position());
        hand.keep(point, &taken, seen).await;
        tracing::info!(%point, machine = %id, ?at, handed_ms, took_ms = began.elapsed().as_millis(), "a point is made of the machine as it was");
        let saved = self
            .until_cluster(
                SAVING,
                "the point's memory to be in the pool",
                |_| false,
                |_| self.whole(&layers),
            )
            .await;
        if let Err(error) = saved {
            tracing::warn!(%point, "{error:#}");
        }
        Ok(())
    }

    /// What this worker holds of a point while its memory is made has the point's name, as if it was a machine's copy that
    /// stands by: a worker that starts again lets go of it as of those.
    fn copy_of(point: &PointId) -> MachineId {
        MachineId::from(point.0.as_str())
    }

    pub(super) fn is_moment(&self, id: &MachineId) -> bool {
        lock(&self.moments).contains(&PointId::from(id.0.as_str()))
    }

    async fn give_up_copy(self: &Arc<Self>, point: &PointId) {
        let copy = Self::copy_of(point);
        self.parts.memory.unmap(&memory_name(&copy));
        self.clear_standby(&copy).await;
    }

    /// The point's memory, in one layer of its own.
    async fn moment_memory(
        self: &Arc<Self>,
        point: &PointId,
        found: &Point,
        dir: &Path,
        more: Vec<(u64, [u8; 2])>,
    ) -> anyhow::Result<Region> {
        let made = self.lay_memory(point, found, dir, more).await;
        if made.is_err() {
            self.give_up_copy(point).await;
        }
        made
    }

    async fn lay_memory(
        self: &Arc<Self>,
        point: &PointId,
        found: &Point,
        dir: &Path,
        more: Vec<(u64, [u8; 2])>,
    ) -> anyhow::Result<Region> {
        let file = File::open(dir.join("memory")).context("its memory is not there")?;
        let state = self.parts.cluster.state();
        let machine = state.machines.get(&found.of).context("it is gone")?;
        let size = machine.most().memory.max(file.metadata()?.len());
        if let Some(why) = self.too_little_for(&found.of, size, [], false) {
            bail!("{why}");
        }
        let copy = Self::copy_of(point);
        let mut bare = machine.clone();
        bare.shape.nets.clear();
        bare.disks.clear();
        lock(&self.held).0.entry(copy.clone()).or_default().standby = true;
        let whole = Region {
            at: 0,
            size,
            layers: Vec::new(),
        };
        let mut hand = Hand::new(self, self.parts.cluster.position());
        // Nobody starts a machine from a point whose newest layer is not named after the point's machine.
        let held = hand.make_of(&copy, &found.of, &bare, &[whole], durable::Keeping::Synced)?;
        let region = held.regions.first().context("no region was made")?;
        let (memory, name) = (Arc::clone(&self.parts.memory), memory_name(&copy));
        let (of, own) = (
            region.name.clone(),
            MemoryLayerName::from(fresh(&found.of.0)),
        );
        let frozen = blocking(move || {
            fill(&*memory, &name, &file)?;
            for (at, bytes) in more {
                memory.write(&name, at, &bytes)?;
            }
            memory.unmap(&name);
            memory.freeze(&of, &own)
        })
        .await?;
        if let Some(entry) = lock(&self.held).0.get_mut(&copy)
            && let Some(region) = entry.regions.first_mut()
        {
            region.under.clone_from(&frozen.under);
            region.own = frozen.own;
        }
        self.keep_held(durable::Keeping::Synced);
        Ok(Region {
            at: 0,
            size,
            layers: frozen.under,
        })
    }

    /// Makes a layer of what the machine wrote to each of its disks since it is protected. The record names it already, on top of
    /// the frozen layers the disk had then.
    async fn moment_disks(
        self: &Arc<Self>,
        found: &Point,
        dir: &Path,
    ) -> anyhow::Result<BTreeMap<BlockName, LayerName>> {
        let state = self.parts.cluster.state();
        let machine = state.machines.get(&found.of).context("it is gone")?;
        let mut making = tokio::task::JoinSet::new();
        for (number, of) in machine.disks.iter().enumerate() {
            let disk = found.disks.iter().find(|disk| disk.name == of.name);
            let disk = disk.with_context(|| format!("the point has no disk {}", of.name))?;
            let layer = state
                .volumes
                .get(&disk.volume)
                .and_then(|volume| volume.frozen.last())
                .context("the cluster names no layer for a disk of the point")?;
            // Whoever began with it was cut off, and may have written any part of it.
            ensure!(
                state
                    .layers
                    .get(layer)
                    .is_none_or(|layer| layer.segments.is_empty() && !layer.is_whole()),
                "its worker stopped, or its server died, while the point was made: ask for it again"
            );
            let source = Source::Written {
                data: dir.join(format!("disk-{number}")),
                map: dir.join(format!("disk-{number}.map")),
            };
            let (shared, disk, layer) = (Arc::clone(self), disk.clone(), layer.clone());
            making.spawn(async move {
                shared.make_layer(&disk, &layer, source).await?;
                anyhow::Ok((disk.name, layer))
            });
        }
        let mut tops = BTreeMap::new();
        let mut failed = Ok(());
        // All of them are waited for: each gives back what it was granted.
        while let Some(made) = making.join_next().await {
            match made.context("making a disk's layer stopped")? {
                Ok((name, layer)) => {
                    tops.insert(name, layer);
                }
                Err(error) => failed = failed.and(Err(error)),
            }
        }
        failed.map(|()| tops)
    }

    async fn make_layer(
        &self,
        disk: &Disk,
        layer: &LayerName,
        source: Source,
    ) -> anyhow::Result<()> {
        let maker = self.parts.maker.clone();
        let maker = maker.context("this worker cannot make disks")?;
        let any = AnyLayer::Disk(layer.clone());
        let heard = &self.parts.link.heard;
        heard.writes(any.clone());
        let hooks = Arc::new(ClusterHooks {
            cluster: Arc::clone(&self.parts.cluster),
            wanted: Arc::new(AtomicBool::new(true)),
            runtime: tokio::runtime::Handle::current(),
            disk: disk.volume.clone(),
            meanwhile: None,
            short: AtomicBool::new(false),
            asked_again: AtomicBool::new(false),
            granted: std::sync::Mutex::default(),
        });
        let (making, name) = (Arc::clone(&hooks), layer.clone());
        let made = blocking(move || maker.make(&source, &name, making)).await;
        hooks.done();
        let settled = match &made {
            Ok(made) => made.settled,
            Err(error) => {
                error
                    .downcast_ref::<NotWanted>()
                    .is_none_or(|ended| ended.settled)
                    && error.downcast_ref::<Unsettled>().is_none()
            }
        };
        if settled {
            heard.wrote(&any);
        }
        if made.is_err() {
            let own = std::mem::take(&mut *lock(&hooks.granted));
            let cluster = &*self.parts.cluster;
            give_back_unmade(cluster, &disk.volume, layer, settled, &own, false).await;
        }
        made.with_context(|| format!("what was written to disk {} is not in the pool", disk.name))
            .map(|_| ())
    }

    /// Tells the cluster from when on the past of each machine here can be had, where what it knows is true no more or is far
    /// from what there is. `kept`: what this worker's keeper has.
    pub(super) fn tell_past(&self, kept: &[OnKeeper]) {
        let (state, node) = (self.parts.cluster.state(), self.node());
        let now = std::time::UNIX_EPOCH
            .elapsed()
            .unwrap_or_default()
            .as_nanos();
        let now = u64::try_from(now).unwrap_or(u64::MAX);
        let here: BTreeSet<&MachineId> = state.here(&node).map(|(id, _)| id).collect();
        for kept in kept {
            let id = MachineId::from(kept.machine.as_str());
            let Some(known) = here
                .get(&id)
                .and_then(|id| state.machines.get(*id))
                .and_then(|machine| machine.protected.as_ref())
                .filter(|known| known.term > 0)
            else {
                continue;
            };
            let ahead =
                |since: u64| since + (now.saturating_sub(since) / 4).min(AHEAD * 1_000_000_000);
            let is_right = match (known.past_from, kept.past_since) {
                (None, None) => true,
                (Some(known), Some(since)) => known >= since && known <= ahead(ahead(since)),
                _ => false,
            };
            if !is_right {
                self.parts.cluster.register(Change::PastFrom {
                    machine: id,
                    from: kept.past_since.map(ahead),
                });
            }
        }
    }
}
