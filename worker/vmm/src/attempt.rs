//! An attempt as whoever asks for it sees it: one command run by init in the machine, whose end decides, and the word on it.
//! What the command wrote is said together with that, and never before.

use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio_stream::StreamExt;
use tonic::Status;
use tonic::transport::{Channel, Endpoint, Uri};
use virtax_init_proto::init::init_client::InitClient;
use virtax_init_proto::init::{ExecRequest, Typed, exited, typed, written};
use virtax_machine::proto::attempted::Outcome;
use virtax_machine::proto::{Attempt as Asked, Attempted};

use crate::call::PORT;
use crate::vm::kept::saver::attempt::{Attempt, Counts, UNHEARD, falls_back};
use crate::vm::virtio::vsock::Connector;

/// It is asked for as init's calls are, and never gets there.
pub const METHOD: &str = "/virtax.vmm.Attempt/Run";
/// How long its save may take to two keepers, which may be one of 1 GB, until nobody can say what became of it.
const CONFIRMED: Duration = Duration::from_secs(60);
/// How often it is looked at whether it did too much.
const LOOKED: Duration = Duration::from_millis(10);
/// The most that is kept of what the command wrote, of its output and of its errors each.
const WROTE: usize = 1 << 20;

fn wrote(into: &mut Vec<u8>, bytes: &[u8], missed: &mut u64) {
    into.extend_from_slice(bytes);
    let over = into.len().saturating_sub(WROTE);
    into.drain(..over);
    *missed += over as u64;
}

/// Runs the command. An error means that nothing was attempted. If the attempt failed it is handed back: the machine goes back
/// once that is dropped, which is to be when the word on it was said.
pub async fn run(
    attempt: Attempt,
    connector: &Connector,
    asked: Asked,
) -> Result<(Attempted, Option<Attempt>), Status> {
    let mut attempt = blocking(move || attempt.begins())
        .await?
        .map_err(|error| Status::failed_precondition(format!("{error:#}")))?;
    let channel = match connect(connector).await {
        Ok(channel) => channel,
        Err(error) => {
            attempt.never_began();
            return Err(Status::failed_precondition(format!(
                "nothing in the machine takes the command, and nothing was attempted: {error}"
            )));
        }
    };
    let mut said = Attempted::default();
    let within = Duration::from_secs(asked.within);
    let ended = {
        let command = command(channel, asked, &mut said);
        tokio::pin!(command);
        let over = tokio::time::sleep(within);
        tokio::pin!(over);
        let mut look = tokio::time::interval(LOOKED);
        loop {
            tokio::select! {
                ended = &mut command => break ended,
                () = &mut over => break Err(format!("it was not over within {} s", within.as_secs())),
                _ = look.tick() => if let Some(why) = attempt.failed() {
                    break Err(why);
                },
            }
        }
    };
    let counts = match ended {
        Err(why) => Counts::No(why),
        Ok(()) => {
            let (counts, back) = blocking(move || (attempt.counts(CONFIRMED), attempt)).await?;
            attempt = back;
            counts
        }
    };
    match counts {
        Counts::Yes => said.set_outcome(Outcome::Counts),
        Counts::Unknown => {
            said.why = format!("two keepers did not say within {CONFIRMED:?} that they have it");
        }
        Counts::No(why) => {
            // Should nobody take the word on it, the machine goes back all the same.
            std::thread::spawn(|| {
                std::thread::sleep(UNHEARD);
                falls_back();
            });
            said.set_outcome(Outcome::Failed);
            said.why = why;
            return Ok((said, Some(attempt)));
        }
    }
    Ok((said, None))
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Status> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| Status::internal(format!("an attempt broke off: {error}")))
}

/// The one connection that is heard before the attempt is over.
async fn connect(connector: &Connector) -> Result<Channel, Box<dyn std::error::Error>> {
    let mut stream = Some(connector.connect_heard(PORT).await?);
    let connector = tower::service_fn(move |_: Uri| {
        let stream = stream.take().map(TokioIo::new);
        async { stream.ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotConnected)) }
    });
    Ok(Endpoint::from_static("http://machine")
        .connect_with_connector(connector)
        .await?)
}

/// Runs it to its end, and says why that is a failure if it is one.
async fn command(channel: Channel, asked: Asked, said: &mut Attempted) -> Result<(), String> {
    let first = ExecRequest {
        command: asked.command,
        cwd: asked.cwd,
        env: asked.env,
        user: asked.user,
        // It has no input.
        typed: Some(Typed {
            typed: Some(typed::Typed::End(true)),
        }),
        // Known by its name in every save that has the attempt, and in no other: so init can always say what became of it.
        keep: Some(true),
        name: Some(asked.name),
        ..ExecRequest::default()
    };
    let gone = |status: Status| format!("the command was lost: {}", status.message());
    let said_to_it = tokio_stream::once(first).chain(tokio_stream::pending());
    let mut answers = InitClient::new(channel)
        .exec(said_to_it)
        .await
        .map_err(|status| format!("it could not be run: {}", status.message()))?
        .into_inner();
    while let Some(answer) = answers.message().await.map_err(gone)? {
        match answer.written {
            Some(written::Written::Output(bytes)) => {
                wrote(&mut said.output, &bytes, &mut said.missed);
            }
            Some(written::Written::Errors(bytes)) => {
                wrote(&mut said.errors, &bytes, &mut said.missed);
            }
            Some(written::Written::Exited(exited)) => {
                return match exited.exited {
                    Some(exited::Exited::Code(0)) => Ok(()),
                    Some(exited::Exited::Code(code)) => Err(format!("it ended with {code}")),
                    Some(exited::Exited::Signal(signal)) => {
                        Err(format!("it was ended by the signal {signal}"))
                    }
                    None => Err("nobody knows how it ended".to_owned()),
                };
            }
            _ => {}
        }
    }
    Err("the command was lost".to_owned())
}
