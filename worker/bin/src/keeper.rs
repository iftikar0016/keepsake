//! This server's keeper, asked over its socket: `virtax_keeper::wire` says what is said.

use std::path::Path;
use std::time::Duration;

use anyhow::{Context, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use virtax_keeper::wire::{Answer, Ask, HEAD, Head, Kind, said, says};

pub const SOCKET: &str = "/run/virtax/keeper.sock";
/// Where every worker's keeper listens for the others.
pub const PORT: u16 = 7410;

/// The longest an answer may take: a claim may fetch what another keeper has first.
const ANSWERING: Duration = Duration::from_secs(60);
/// How soon a keeper that went away, or is not up yet, is asked again to tell of the machines it claims.
const AGAIN: Duration = Duration::from_millis(200);

pub async fn ask(at: &Path, ask: &Ask) -> anyhow::Result<Answer> {
    tokio::time::timeout(ANSWERING, async {
        let mut keeper = open(at, ask).await?;
        next(&mut keeper).await
    })
    .await
    .context("the keeper did not answer in time")?
}

/// The same for what is answered only for as long as the connection stays, which is answered with it.
pub async fn ask_and_stay(at: &Path, ask: &Ask) -> anyhow::Result<(Answer, UnixStream)> {
    tokio::time::timeout(ANSWERING, async {
        let mut keeper = open(at, ask).await?;
        Ok((next(&mut keeper).await?, keeper))
    })
    .await
    .context("the keeper did not answer in time")?
}

/// Hands on every machine the keeper claims because the server it ran on fell silent, for as long as `gone` listens.
pub async fn watch(at: &Path, gone: impl Fn(Answer)) {
    loop {
        let told = async {
            let mut keeper = open(at, &Ask::Watch).await?;
            loop {
                gone(next(&mut keeper).await?);
            }
            #[expect(unreachable_code, reason = "it names the error's kind")]
            anyhow::Ok(())
        };
        if let Err(error) = told.await {
            tracing::debug!(
                "the keeper does not tell of what it claims, and is asked again: {error:#}"
            );
        }
        tokio::time::sleep(AGAIN).await;
    }
}

async fn open(at: &Path, ask: &Ask) -> anyhow::Result<UnixStream> {
    let mut keeper = UnixStream::connect(at)
        .await
        .with_context(|| format!("no keeper answers on {}", at.display()))?;
    keeper.write_all(&says(Kind::Ask, 0, ask)).await?;
    Ok(keeper)
}

async fn next(keeper: &mut UnixStream) -> anyhow::Result<Answer> {
    let mut head = [0; HEAD];
    keeper.read_exact(&mut head).await?;
    let head = Head::read(&head)?;
    if head.kind != Kind::Answer {
        bail!("the keeper says {:?} where it answers", head.kind);
    }
    let mut body = vec![0; usize::try_from(head.length)?];
    keeper.read_exact(&mut body).await?;
    head.holds(&body)?;
    Ok(said(&body)?)
}
