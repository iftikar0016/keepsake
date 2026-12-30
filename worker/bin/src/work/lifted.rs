//! A machine whose protection was lifted for something that cannot be done to a protected one. Its worker says once it ran for
//! a moment with nothing changed, and then the cluster has it protected again. Not at once: one change often follows another,
//! and each time the machine would be copied in full.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{Shared, lock};
use crate::cluster::Cluster;
use crate::names::MachineId;
use crate::state::{Change, Machine};
use crate::vmm::Processes;

const A_MOMENT: Duration = Duration::from_millis(if cfg!(test) { 400 } else { 10_000 });

impl<C: Cluster, P: Processes> Shared<C, P> {
    pub(super) async fn settles(self: &Arc<Self>, id: &MachineId, machine: &Machine) {
        let lifted = machine
            .protected
            .as_ref()
            .is_some_and(|kept| kept.lifted_for.is_some() && !kept.ending);
        let since = {
            let mut settling = lock(&self.settling);
            if !lifted {
                settling.remove(id);
                return;
            }
            let same = |before: &Machine| {
                (&before.shape, &before.most, &before.disks)
                    == (&machine.shape, &machine.most, &machine.disks)
            };
            match settling.get(id) {
                Some((before, since)) if same(before) => *since,
                _ => {
                    let now = Instant::now();
                    settling.insert(id.clone(), (machine.clone(), now));
                    now
                }
            }
        };
        let left = A_MOMENT.saturating_sub(since.elapsed());
        if !left.is_zero() {
            self.look_again(id, left);
            return;
        }
        lock(&self.settling).remove(id);
        let settled = Change::Settled {
            machine: id.clone(),
        };
        match self.parts.cluster.decide(settled).await {
            Ok(()) => {
                tracing::info!(%id, "the machine is as it is for a moment, and is to be protected again")
            }
            Err(why) => {
                tracing::info!(%id, "the machine is not protected again yet: {why}");
                self.look_again(id, A_MOMENT);
            }
        }
    }
}
