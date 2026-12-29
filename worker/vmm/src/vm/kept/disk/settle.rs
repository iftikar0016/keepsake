//! The way back: what a kept machine wrote goes into its volume, through the storage server, once the machine is kept no
//! more. Writing the same again changes nothing, so a way back that was cut off is just gone again.

use std::path::Path;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use virtax_machine::{BlockName, VolumeName};
use vm_memory::Bytes;

use super::map::Map;
use super::request::{FLUSH, OUT};
use super::store::Store;
use super::volume::{PART, Ring, Volume};
use super::{SECTOR, Shared};
use crate::storage::Storage;

/// How long the volume may answer nothing before the way back is given up. Its writes may wait for room in the pool.
const PATIENCE: Duration = if cfg!(test) {
    Duration::from_secs(5)
} else {
    Duration::from_secs(60)
};
/// How long the way back waits for a save to be confirmed before it writes anything.
const CONFIRMED_WITHIN: Duration = Duration::from_secs(10);

impl Shared {
    /// While the machine goes on and is still being saved: writes into the volume what is in a confirmed save. Rule 6 bends
    /// here and does not break: whoever goes on from that save or a later one reads those sectors from the save, never from
    /// the volume. Does nothing where the storage server has no ring to spare.
    pub(super) fn begin_settling(&self) -> anyhow::Result<()> {
        let Some(ring) = self.volume.rings().get(self.lanes.len()) else {
            return Ok(());
        };
        let (number, before) = self.store.begin_back();
        let until = Instant::now() + CONFIRMED_WITHIN;
        while !self.store.back_confirmed() {
            if Instant::now() > until {
                self.store.give_up_back();
                anyhow::bail!("no save was confirmed in {CONFIRMED_WITHIN:?}");
            }
            self.store.wait();
        }
        let mut ring = ring.lock().unwrap_or_else(PoisonError::into_inner);
        copy(&mut ring, &self.store, Some(&before)).inspect_err(|_| self.store.give_up_back())?;
        self.store.back_is_through(number);
        Ok(())
    }

    /// With the disk quiesced and its machine's last save confirmed: writes what is left, and flushes. From then on the
    /// volume holds what the machine sees.
    ///
    /// Before the machine writes to the volume itself, its keepers must have dropped it: what they have is older from then
    /// on, and settling from it would put it over what is newer.
    pub(super) fn settle(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (0..self.lanes.len()).all(|index| self.lane(index).is_none()),
            "a disk is settled only once its queues are stopped"
        );
        let mut ring = self.volume.rings()[0]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // Until the first save that is not open the volume has everything already.
        if !self.through.on.load(Ordering::SeqCst) {
            copy(&mut ring, &self.store, self.store.since().as_ref())?;
        }
        flush(&mut ring)
    }
}

/// `virtax-vmm settle`: writes into a volume what a keeper has of a stopped machine's disk.
pub fn settle(
    storage: Storage,
    volume: VolumeName,
    block: BlockName,
    data: &Path,
    map: &Path,
) -> anyhow::Result<()> {
    let lease = storage.attach(&volume, &block)?;
    let volume = Volume::join(lease, block, 1)?;
    let store = Store::handed_over(data, map, volume.sectors())?;
    let mut ring = volume.rings()[0]
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    copy(&mut ring, &store, None)?;
    flush(&mut ring)
}

/// Writes every written sector into the volume, or only those `only` marks.
fn copy(ring: &mut Ring, store: &Store, only: Option<&Map>) -> anyhow::Result<()> {
    let most = PART as u64 / SECTOR;
    let mut buffer = vec![0; PART];
    let mut at = 0;
    while let Some((place, start, mut upto)) = store.next_written(at, most) {
        if let Some(only) = only {
            let (wanted, same) = only.run(start, upto);
            upto = same;
            if !wanted {
                at = upto;
                continue;
            }
        }
        let part = loop {
            match ring.part() {
                Some(part) => break part,
                None => answers(ring)?,
            }
        };
        let data = &mut buffer[..((upto - start) * SECTOR) as usize];
        store.read(place, start, data)?;
        ring.memory().write_slice(data, ring.data(part))?;
        ring.ask(part, OUT, start, data.len(), Some(0))?;
        ring.tell();
        at = upto;
    }
    while !ring.quiet() {
        answers(ring)?;
    }
    Ok(())
}

fn flush(ring: &mut Ring) -> anyhow::Result<()> {
    let part = ring
        .part()
        .ok_or_else(|| anyhow::anyhow!("the volume's ring is full"))?;
    ring.ask(part, FLUSH, 0, 0, Some(0))?;
    ring.tell();
    while !ring.quiet() {
        answers(ring)?;
    }
    Ok(())
}

/// Waits until some of what the volume was asked is answered.
fn answers(ring: &mut Ring) -> anyhow::Result<()> {
    let until = Instant::now() + PATIENCE;
    let mut any = false;
    while !any {
        while let Some(done) = ring.done() {
            ring.give_back(done.part);
            // One without an asker is a read of the machine's that was given up.
            anyhow::ensure!(
                done.well || done.asker.is_none(),
                "the volume refused a write of what its machine wrote"
            );
            any = true;
        }
        if any {
            break;
        }
        anyhow::ensure!(
            Instant::now() < until,
            "the volume answered nothing for {PATIENCE:?}"
        );
        if ring.wait_for_more() {
            super::lane::wait([ring.fd(), -1, -1]);
        }
        ring.hear();
    }
    Ok(())
}
