//! Changes that cannot be made to a protected machine: its protection is lifted for them, and is there again by itself.

use std::time::Duration;

use prost::Message;
use tonic::{Code, Status};
use virtax_cluster::proto::{LiftProtection, MachineProtected, Placed, change::Change};

use crate::api::Agrees;
use crate::failure;

/// The longest the machine's worker is waited for: it writes what was kept of the machine to its disks.
const LIFTING: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 60 });
const LOOKED: Duration = Duration::from_millis(10);
/// How often somebody else may come in between, who protects the machine again.
const TRIES: u32 = 3;

/// Proposes `change`. When a machine's protection is in its way, that is lifted for `why`, and it is proposed again. The
/// cluster judges a change before it says so: one that would be refused anyway lifts nothing.
pub async fn proposed<A: Message + Default + Send>(
    agrees: &impl Agrees,
    why: &str,
    change: Change,
) -> Result<A, Status> {
    for _ in 0..TRIES {
        let refused = match agrees.propose(change.clone()).await {
            Err(status) => status,
            done => return done,
        };
        let Some(MachineProtected { machine }) = failure::detail_of(&refused) else {
            return Err(refused);
        };
        let _: Placed = agrees
            .propose(Change::LiftProtection(LiftProtection {
                machine: machine.clone(),
                why: why.to_owned(),
            }))
            .await?;
        let lifted = async {
            while virtax_cluster::apply::is_kept(&agrees.state(), &machine) {
                tokio::time::sleep(LOOKED).await;
            }
        };
        if tokio::time::timeout(LIFTING, lifted).await.is_err() {
            return Err(failure::failure(
                Code::Unavailable,
                &format!(
                    "nothing was changed: machine {machine} is protected, and its protection could not be lifted within {} s; ask again",
                    LIFTING.as_secs()
                ),
                <MachineProtected as virtax_cluster::apply::Named>::NAME,
                &MachineProtected { machine },
            ));
        }
    }
    agrees.propose(change).await
}

#[cfg(test)]
#[path = "lifting_tests.rs"]
mod tests;
