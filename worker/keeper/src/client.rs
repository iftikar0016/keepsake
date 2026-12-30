//! How this server's worker speaks with its keeper. Every call opens a connection of its own and waits for the answer.

use std::io::Write;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};

use crate::machine::read;
use crate::wire::{Answer, Ask, At, Begin, HEAD, Kept, Kind, Set, said, says};

pub const SOCKET: &str = "/run/virtax/keeper.sock";
/// No answer of a keeper is larger.
const MOST: u64 = 16 << 20;
/// How long the answer to a [`Client::follow`] is waited for.
const FOLLOWED: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub struct Client(PathBuf);

/// The error of a claim for a machine that is kept no more: everything it wrote is in its volumes, and it starts from there.
/// `error.is::<Dropped>()` tells it from the others.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the machine is protected no more, and everything it wrote is in its volumes")]
pub struct Dropped;

/// The error of a claim for a machine that only began to be kept: two keepers promised, and neither has a save to go on from.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("nothing was ever confirmed of the machine: {0}")]
pub struct Nothing(pub String);

/// What a machine goes on from: `Answer::Claimed`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claimed {
    pub term: u64,
    pub at: At,
    /// Empty for a machine that begins to be kept.
    pub dir: PathBuf,
    pub token: String,
    pub keepers: Set,
}

/// A machine whose server fell silent, claimed for this one: `Answer::Gone`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gone {
    pub machine: String,
    pub was: String,
    pub term: u64,
    pub at: At,
}

impl Default for Client {
    fn default() -> Self {
        Self::new(SOCKET)
    }
}

impl Client {
    #[must_use]
    pub fn new(socket: impl AsRef<Path>) -> Self {
        Self(socket.as_ref().to_owned())
    }

    /// Claims a machine for this server. With `begin` it begins to be kept. It takes a few milliseconds, or as long as a
    /// full copy from another keeper takes: seconds for each gigabyte. To ask again after `within` is over is right: the
    /// claim goes on meanwhile, and the answer is the same one.
    pub fn claim(&self, machine: &str, begin: Option<Begin>, within: Duration) -> Result<Claimed> {
        let machine = machine.to_owned();
        match self.ask(&Ask::Claim { machine, begin }, within)? {
            Answer::Claimed {
                term,
                at,
                dir,
                token,
                keepers,
            } => Ok(Claimed {
                term,
                at,
                dir: dir.into(),
                token,
                keepers,
            }),
            Answer::Dropped => Err(Dropped.into()),
            Answer::Nothing { why } => Err(Nothing(why).into()),
            answer => bail!("the keeper answered with {answer:?}"),
        }
    }

    /// The machine is protected no more, or is no more, and everything it wrote is in its volumes. Done once two keepers noted
    /// it: an error means that this one has, and that it is to be asked again. The third is told as soon as it can be.
    pub fn forget(&self, machine: &str) -> Result<()> {
        let machine = machine.to_owned();
        match self.ask(&Ask::Drop { machine }, Duration::from_secs(30))? {
            Answer::Dropped => Ok(()),
            answer => bail!("the keeper answered with {answer:?}"),
        }
    }

    /// Other keepers have the machine now: what this one kept of it goes. Nobody else is told, and the machine goes on being
    /// protected.
    pub fn leave(&self, machine: &str) -> Result<()> {
        let machine = machine.to_owned();
        match self.ask(&Ask::Leave { machine }, Duration::from_secs(30))? {
            Answer::Dropped => Ok(()),
            answer => bail!("the keeper answered with {answer:?}"),
        }
    }

    /// What is kept here of the machine under the token that [`Kept::known_as`] stands for is from a protection that is over: it
    /// goes. An error, and nothing goes, if it is kept under another one by now.
    pub fn clear(&self, machine: &str, known_as: &str) -> Result<()> {
        let (machine, known_as) = (machine.to_owned(), known_as.to_owned());
        match self.ask(&Ask::Clear { machine, known_as }, Duration::from_secs(30))? {
            Answer::Dropped => Ok(()),
            answer => bail!("the keeper answered with {answer:?}"),
        }
    }

    pub fn state(&self) -> Result<Vec<Kept>> {
        match self.ask(&Ask::State, Duration::from_secs(10))? {
            Answer::State { machines } => Ok(machines),
            answer => bail!("the keeper answered with {answer:?}"),
        }
    }

    /// Hears of every machine that is claimed because its server fell silent, those first that still wait for a monitor.
    pub fn watch(&self) -> Result<Watch> {
        let mut stream = self.connect()?;
        stream.write_all(&says(Kind::Ask, 0, &Ask::Watch))?;
        Ok(Watch(stream))
    }

    /// Follows a machine that runs elsewhere: the file of its memory, the save that is whole in it, and the connection on which
    /// every later save comes as a frame. To be read from the start: whoever is slow is left behind, and the connection ends.
    pub fn follow(&self, machine: &str) -> Result<(PathBuf, At, UnixStream)> {
        let machine = machine.to_owned();
        let mut stream = self.connect()?;
        // Whoever stands by is waited for when it is to go on or to end.
        stream.set_read_timeout(Some(FOLLOWED))?;
        stream.write_all(&says(Kind::Ask, 0, &Ask::Follow { machine }))?;
        match answer(&mut stream).context("the keeper did not answer")? {
            Answer::Following { memory, at } => Ok((memory.into(), at, stream)),
            Answer::No { why } => bail!("the keeper says no: {why}"),
            answer => bail!("the keeper answered with {answer:?}"),
        }
    }

    /// The machine as of the newest save that two keepers have and that was taken at `until` or before, in nanoseconds since
    /// 1970: which save that is, when it was taken, and the directory it is in, for as long as the connection is kept.
    pub fn moment(
        &self,
        machine: &str,
        until: Option<u64>,
        within: Duration,
    ) -> Result<(At, u64, PathBuf, UnixStream)> {
        let machine = machine.to_owned();
        let mut stream = self.connect()?;
        stream.set_read_timeout(Some(within))?;
        stream.write_all(&says(Kind::Ask, 0, &Ask::Moment { machine, until }))?;
        match answer(&mut stream).context("the keeper did not answer")? {
            Answer::Moment { at, taken, dir } => Ok((at, taken, dir.into(), stream)),
            Answer::No { why } => bail!("the keeper says no: {why}"),
            answer => bail!("the keeper answered with {answer:?}"),
        }
    }

    fn connect(&self) -> Result<UnixStream> {
        UnixStream::connect(&self.0)
            .with_context(|| format!("no keeper listens on {}", self.0.display()))
    }

    fn ask(&self, ask: &Ask, within: Duration) -> Result<Answer> {
        let mut stream = self.connect()?;
        stream.set_read_timeout(Some(within))?;
        stream.write_all(&says(Kind::Ask, 0, ask))?;
        match answer(&mut stream).context("the keeper did not answer")? {
            Answer::No { why } => bail!("the keeper says no: {why}"),
            answer => Ok(answer),
        }
    }
}

/// An open ear: see [`Client::watch`].
pub struct Watch(UnixStream);

impl Watch {
    /// Waits for the next one. An error means that the keeper is gone, or starts again: watch anew.
    pub fn hear(&mut self) -> Result<Gone> {
        match answer(&mut self.0)? {
            Answer::Gone {
                machine,
                was,
                term,
                at,
            } => Ok(Gone {
                machine,
                was,
                term,
                at,
            }),
            answer => bail!("the keeper answered with {answer:?}"),
        }
    }
}

fn answer(stream: &mut UnixStream) -> Result<Answer> {
    let (head, blocks) = read(stream, MOST, || ())?;
    let body = &blocks[HEAD..HEAD + head.length as usize];
    head.holds(body)?;
    Ok(said(body)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_keeper_that_never_answers_is_not_followed_for_ever() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("socket");
        let _hangs = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        let (done, is_done) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(Client::new(socket).follow("mch_try").is_err()));
        assert_eq!(is_done.recv_timeout(4 * FOLLOWED), Ok(true));
    }
}
