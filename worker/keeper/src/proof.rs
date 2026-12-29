//! Who may speak to a keeper over the network: whoever has the cluster's node key, as with the calls between virtax's nodes.
//!
//! The keeper speaks first: [`ASKS`] and 32 random bytes. The caller answers with 32 random bytes of its own and a MAC over
//! both, and sends its first word right behind. The keeper answers with a MAC of its own, which the caller checks before it
//! believes anything it hears. Both MACs are HMAC-SHA256 with the node key, and say which of the two sides made them.
//!
//! This proves who is there as a connection begins. What is sent after that is neither hidden nor sealed, as with virtax's pool
//! over NVMe/TCP: whoever can change what is under way between two servers is not kept out by it.

use std::fmt;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use hmac::{Hmac, KeyInit, Mac};
use serde::Deserialize;
use sha2::Sha256;

use crate::wire::{ASKS, MAGIC};

const RANDOM: usize = 32;
const MAC: usize = 32;
/// How long a keeper waits for a caller's proof.
const PATIENCE: Duration = Duration::from_secs(1);
/// In place of the keeper's proof: the caller's was none.
const NO: [u8; MAC] = [0; MAC];

/// The cluster's node key, or none: then no proof is asked or given.
#[derive(Clone, Default)]
pub struct Key(Option<Arc<str>>);

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.is_none() { "no key" } else { "Key(..)" })
    }
}

/// Why a connection is not one between two of the cluster. Each is said in the same words every time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
pub enum Unproven {
    #[error("it was started without the cluster's node key, and this keeper asks for proof of it")]
    NoKey,
    #[error("what it gave is no proof: its node key is another one than this keeper's")]
    Another,
    #[error("it gave no proof of the cluster's node key in time")]
    Silent,
    #[error(
        "it asks for no proof of the cluster's node key: that keeper was started without it, or hangs"
    )]
    NotAsked,
    #[error("it does not take this one's proof: its node key is another one, or it ended just now")]
    Refused,
    #[error("it did not prove itself: its node key is another one")]
    NotTheKeeper,
}

#[derive(Deserialize)]
struct Configuration {
    common: Common,
}

#[derive(Deserialize)]
struct Common {
    node_key: String,
}

impl Key {
    pub fn new(key: &str) -> Result<Self> {
        ensure!(!key.is_empty(), "the node key is empty");
        Ok(Self(Some(key.into())))
    }

    /// The key of a node's configuration: `node_key` in `[common]`.
    pub fn read(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("{} cannot be read", path.display()))?;
        // Not why, in the parser's words: they show the line, and the key may be in it.
        let read: Configuration = toml::from_str(&text)
            .ok()
            .with_context(|| format!("{} has no node_key in [common]", path.display()))?;
        Self::new(&read.common.node_key).with_context(|| path.display().to_string())
    }

    #[must_use]
    pub fn is_none(&self) -> bool {
        self.0.is_none()
    }

    fn mac(key: &str, side: &[u8], first: &[u8], second: &[u8]) -> Hmac<Sha256> {
        #[expect(clippy::expect_used, reason = "HMAC takes a key of any length")]
        let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).expect("a key");
        mac.update(side);
        mac.update(first);
        mac.update(second);
        mac
    }

    /// The caller's side: sends `first`, its first word, and returns once the keeper proved itself. What is read from then on is
    /// the keeper's. It waits as long as the stream's own read timeout says.
    pub fn call(&self, stream: &mut TcpStream, first: &[u8]) -> Result<()> {
        let Some(key) = &self.0 else {
            return Ok(stream.write_all(first)?);
        };
        let patience = stream.read_timeout()?;
        let until = Instant::now() + patience.unwrap_or(2 * PATIENCE);
        let mut asks = [0; ASKS.len() + RANDOM];
        read_until(stream, &mut asks, until).map_err(|error| or(error, Unproven::NotAsked))?;
        let theirs = asks
            .strip_prefix(&ASKS)
            .context("what listens there is no keeper")?;
        let mine = random()?;
        let mut answer = mine.to_vec();
        answer.extend(
            Self::mac(key, CALLER, theirs, &mine)
                .finalize()
                .into_bytes(),
        );
        answer.extend_from_slice(first);
        stream
            .write_all(&answer)
            .map_err(|error| or(error, Unproven::Refused))?;
        let mut proof = [0; MAC];
        read_until(stream, &mut proof, until).map_err(|error| or(error, Unproven::Refused))?;
        ensure!(proof != NO, Unproven::Refused);
        Self::mac(key, KEEPER, &mine, theirs)
            .verify_slice(&proof)
            .map_err(|_| Unproven::NotTheKeeper)?;
        stream.set_read_timeout(patience)?;
        Ok(())
    }

    /// The keeper's side: returns once the caller proved itself. Nothing else is read before.
    pub fn ask(&self, stream: &mut TcpStream) -> Result<()> {
        let Some(key) = &self.0 else {
            return Ok(());
        };
        let until = Instant::now() + PATIENCE;
        let mine = random()?;
        stream.write_all(&[&ASKS[..], &mine].concat())?;
        let (mut theirs, mut proof) = ([0; RANDOM], [0; MAC]);
        read_until(stream, &mut theirs, until).map_err(|error| or(error, Unproven::Silent))?;
        // A caller without a key does not wait to be asked: this is the head of its first word.
        ensure!(!theirs.starts_with(&MAGIC), Unproven::NoKey);
        read_until(stream, &mut proof, until).map_err(|error| or(error, Unproven::Silent))?;
        if Self::mac(key, CALLER, &mine, &theirs)
            .verify_slice(&proof)
            .is_err()
        {
            // Never the keeper's own proof: with that, the caller could pass for this keeper elsewhere.
            let _ = stream.write_all(&NO);
            return Err(Unproven::Another.into());
        }
        let proof = Self::mac(key, KEEPER, &theirs, &mine)
            .finalize()
            .into_bytes();
        Ok(stream.write_all(&proof)?)
    }
}

const CALLER: &[u8] = b"virtax-keeper caller\0";
const KEEPER: &[u8] = b"virtax-keeper keeper\0";

fn random() -> Result<[u8; RANDOM]> {
    let mut random = [0; RANDOM];
    getrandom::fill(&mut random).context("no random bytes")?;
    Ok(random)
}

/// What an error means at this point, if it is that the other side said nothing or closed the connection.
fn or(error: io::Error, why: Unproven) -> anyhow::Error {
    use io::ErrorKind as Kind;
    match error.kind() {
        Kind::WouldBlock
        | Kind::TimedOut
        | Kind::UnexpectedEof
        | Kind::ConnectionReset
        | Kind::BrokenPipe => why.into(),
        _ => error.into(),
    }
}

/// Fills `into`, however slowly it comes, but not after `until`.
fn read_until(stream: &mut TcpStream, mut into: &mut [u8], until: Instant) -> io::Result<()> {
    while !into.is_empty() {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        stream.set_read_timeout(Some(left))?;
        match stream.read(into) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => into = &mut into[read..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn a_key_is_read_from_a_nodes_configuration_and_never_said() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("worker.toml");
        let read = |text: &str| {
            std::fs::write(&path, text).unwrap();
            Key::read(&path)
        };
        let key = read("[common]\nkek = \"k\"\nnode_key = \"hush\"\n[own]\nname = \"a\"\n");
        let key = key.unwrap();
        assert_eq!(key.0.as_deref(), Some("hush"));
        assert_eq!(format!("{key:?}"), "Key(..)");
        for text in [
            "[common]\nnode_key = \"hush",
            "[common]\nnode_key = [\"hush\"]",
            "node_key = \"hush\"",
            "[common]\nnode_key = \"\"",
        ] {
            let error = format!("{:?}", read(text).unwrap_err());
            assert!(!error.contains("hush"), "{error}");
        }
        std::fs::remove_file(&path).unwrap();
        assert!(Key::read(&path).is_err());
    }
}
