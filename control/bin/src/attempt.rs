//! An attempt: the machine's vmm runs it and says what became of it. When its word does not come, the machine itself is asked:
//! its init knows the command by name in every save that has what the command did, and in no other.

use std::time::Duration;

use tokio::time::Instant;
use tokio_stream::StreamExt;
use tonic::{Code, Status};
use virtax_control_api::inside::AttemptRequest;
use virtax_init_proto::init;
use virtax_machine::proto::attempted::Outcome;
use virtax_machine::proto::{Attempt, Attempted};

use crate::api::{Api, random_hex};
use crate::failure;

/// How long a machine may take to answer again, on another worker as it may be.
const BACK: Duration = Duration::from_secs(20);
const AGAIN: Duration = Duration::from_millis(100);
const WITHIN: u64 = 30;

impl Api {
    pub async fn attempt(&self, asked: AttemptRequest) -> Result<Attempted, Status> {
        let machine = asked.machine;
        let name = format!("attempt-{}", random_hex(10)?);
        let attempt = Attempt {
            command: asked.command,
            cwd: asked.cwd,
            env: asked.env,
            user: asked.user,
            within: asked.within.unwrap_or(WITHIN),
            name: name.clone(),
        };
        let until = Instant::now() + BACK;
        let told = loop {
            let told: Result<Attempted, Status> = self
                .unary(&machine, "/virtax.vmm.Attempt/Run", &attempt)
                .await;
            match told {
                // Its worker has it no more, or not yet, and asked nothing of it: it is on its way back.
                Err(status)
                    if status.code() == Code::NotFound
                        && self.has(&machine)
                        && Instant::now() < until =>
                {
                    tokio::time::sleep(AGAIN).await;
                }
                told => break told,
            }
        };
        let mut said = match told {
            Ok(said) => said,
            // An older vmm passes it on to init, which has no such service.
            Err(status) if status.code() == Code::Unimplemented => {
                return Err(Status::failed_precondition(
                    "the machine runs on a build of virtax that knows no attempts",
                ));
            }
            Err(status) if status.code() != Code::Unavailable => return Err(status),
            Err(status) => Attempted {
                why: format!("its word did not come: {}", status.message()),
                ..Attempted::default()
            },
        };
        if said.outcome() != Outcome::Counts {
            // After a failure this waits until the machine is back.
            let knows = self.knows(&machine, &name).await;
            if said.outcome() == Outcome::Unknown {
                said.set_outcome(match knows {
                    Some(true) => Outcome::Counts,
                    Some(false) => Outcome::Failed,
                    None => Outcome::Unknown,
                });
            }
        }
        Ok(said)
    }

    fn has(&self, machine: &str) -> bool {
        let state = self.state();
        let machines = state.table::<virtax_cluster::state::Machines>();
        machines.get(&String::from(machine)).is_some()
    }

    /// Whether the machine's init knows a command of that name. While an attempt is under way its answer is held back with all
    /// else, so none comes that is not to stay.
    async fn knows(&self, machine: &str, name: &str) -> Option<bool> {
        let until = Instant::now() + BACK;
        let asked = init::JoinRequest {
            exec: name.to_owned(),
            // It has had nothing: init forgets a command that ended once all it wrote was told, and this may have to ask twice.
            had: Some(0),
            ..init::JoinRequest::default()
        };
        while Instant::now() < until {
            let first = Ok(prost::Message::encode_to_vec(&asked));
            let asking = async {
                let said = Box::pin(tokio_stream::iter([first]));
                let mut answers = self.call(machine, "/virtax.init.Init/Join", said).await?;
                answers.next().await.transpose()
            };
            match tokio::time::timeout_at(until, asking).await {
                Ok(Ok(Some(_))) => return Some(true),
                Ok(Err(status)) => match failure::detail_name(&status).as_deref() {
                    Some("virtax.init.NoSuchExec") => return Some(false),
                    // It was stopped, and nobody in it will ever say.
                    Some("virtax.machine.WrongPhase") => return None,
                    _ => {}
                },
                _ => {}
            }
            tokio::time::sleep(AGAIN).await;
        }
        None
    }
}
