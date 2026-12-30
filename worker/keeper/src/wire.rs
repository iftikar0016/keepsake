//! What a protected machine's monitor and its keepers say to each other. A keeper's journal holds the same bytes, so a
//! save is written down exactly as it came.
//!
//! Everything is little-endian. A frame is a head of [`HEAD`] bytes and a body. The head names the frame's kind, a number
//! (the save's, where there is one) and the body's length, with a CRC32C of the body and one of the head itself: a frame
//! that was cut off by a power cut is told from a whole one.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const HEAD: usize = 32;
pub const PAGE: usize = 4096;
/// A page's change is sent in pieces of this size: a page has 64 of them, one bit each.
pub const CHUNK: usize = 64;
pub const SECTOR: usize = 512;
/// The largest body a frame may have: more is a broken frame, never memory to be made for it.
pub const MOST: u64 = 1 << 30;

pub(crate) const MAGIC: [u8; 4] = *b"vxkp";
/// What a keeper that asks for proof says before anything else: see `proof.rs`.
pub(crate) const ASKS: [u8; 4] = *b"vxkn";
const VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum Kind {
    /// Monitor to keeper, first on a connection: an [`Open`].
    Open = 1,
    /// A run of whole pages of a full copy: a [`Pages`].
    Pages = 2,
    /// A run of sectors of a full copy: a [`Blocks`].
    Blocks = 3,
    /// A save: a [`Save`]. Its number is the head's.
    Save = 4,
    /// The machine lives. No body; the number is the newest save its monitor knows to be confirmed.
    Beat = 5,
    /// The full copy is all there, up to and with the save of this number. No body.
    Whole = 6,
    /// The machine ended by itself or was stopped; this number was its last save. No body. Nobody takes it over. The keeper
    /// answers with the same frame once it has that on its disk, flushed.
    End = 7,
    /// Other keepers count for the machine from now on: a [`Set`], after every save its monitor took before it. The keeper
    /// answers with a frame of the same kind and number, without a body, once it has that on its disk, flushed.
    Set = 8,

    /// Keeper to monitor, the answer to `Open`: an [`Opened`].
    Opened = 20,
    /// The keeper has every save up to this number on its disk, flushed. No body.
    Have = 21,
    /// Another monitor may run the machine now, in a higher term: a [`Refused`]. The one that reads this ends at once.
    Refused = 22,

    /// Between keepers, and from this server's worker: an [`Ask`].
    Ask = 40,
    /// An [`Answer`].
    Answer = 41,
}

impl Kind {
    fn read(kind: u16) -> Option<Self> {
        Some(match kind {
            1 => Self::Open,
            2 => Self::Pages,
            3 => Self::Blocks,
            4 => Self::Save,
            5 => Self::Beat,
            6 => Self::Whole,
            7 => Self::End,
            8 => Self::Set,
            20 => Self::Opened,
            21 => Self::Have,
            22 => Self::Refused,
            40 => Self::Ask,
            41 => Self::Answer,
            _ => return None,
        })
    }
}

/// Why bytes are not a frame, or not the body their head says.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Broken {
    #[error("no frame starts here")]
    NoFrame,
    #[error(
        "it asks for proof of the cluster's node key, and this one was started without that key"
    )]
    Asks,
    #[error("a frame of version {0}, where this speaks {VERSION}")]
    Version(u16),
    #[error("a frame of kind {0}, which this does not know")]
    Kind(u16),
    #[error("a frame of {0} bytes, more than any has")]
    TooLong(u64),
    #[error("the body is not what its head says")]
    Body,
    #[error("a save whose parts do not add up: {0}")]
    Save(&'static str),
    #[error("what the frame says cannot be read: {0}")]
    Said(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Head {
    pub kind: Kind,
    pub number: u64,
    pub length: u64,
    /// CRC32C of the body.
    pub body: u32,
}

impl Head {
    #[must_use]
    pub fn write(&self) -> [u8; HEAD] {
        let mut head = [0; HEAD];
        head[0..4].copy_from_slice(&MAGIC);
        head[4..6].copy_from_slice(&(self.kind as u16).to_le_bytes());
        head[6..8].copy_from_slice(&VERSION.to_le_bytes());
        head[8..16].copy_from_slice(&self.length.to_le_bytes());
        head[16..24].copy_from_slice(&self.number.to_le_bytes());
        head[24..28].copy_from_slice(&self.body.to_le_bytes());
        let check = crc32c::crc32c(&head[..28]);
        head[28..32].copy_from_slice(&check.to_le_bytes());
        head
    }

    pub fn read(head: &[u8; HEAD]) -> Result<Self, Broken> {
        if head[0..4] == ASKS {
            return Err(Broken::Asks);
        }
        if head[0..4] != MAGIC || crc32c::crc32c(&head[..28]) != u32_at(head, 28) {
            return Err(Broken::NoFrame);
        }
        let version = u16_at(head, 6);
        if version != VERSION {
            return Err(Broken::Version(version));
        }
        let kind = u16_at(head, 4);
        let length = u64_at(head, 8);
        if length > MOST {
            return Err(Broken::TooLong(length));
        }
        Ok(Self {
            kind: Kind::read(kind).ok_or(Broken::Kind(kind))?,
            number: u64_at(head, 16),
            length,
            body: u32_at(head, 24),
        })
    }

    /// Whether `body` is the one this head was written for.
    pub fn holds(&self, body: &[u8]) -> Result<(), Broken> {
        if body.len() as u64 == self.length && crc32c::crc32c(body) == self.body {
            Ok(())
        } else {
            Err(Broken::Body)
        }
    }
}

/// A whole frame, head and body, in one piece.
#[must_use]
pub fn frame(kind: Kind, number: u64, body: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(HEAD + body.len());
    frame.resize(HEAD, 0);
    frame.extend_from_slice(body);
    seal(kind, number, &mut frame);
    frame
}

/// A frame whose body is `said` as JSON.
#[must_use]
pub fn says<T: Serialize>(kind: Kind, number: u64, said: &T) -> Vec<u8> {
    frame(kind, number, &serde_json::to_vec(said).unwrap_or_default())
}

pub fn said<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T, Broken> {
    serde_json::from_slice(body).map_err(|error| Broken::Said(error.to_string()))
}

/// Writes the head of a frame whose body already follows the room left for it.
fn seal(kind: Kind, number: u64, frame: &mut [u8]) {
    let (head, body) = frame.split_at_mut(HEAD);
    head.copy_from_slice(
        &Head {
            kind,
            number,
            length: body.len() as u64,
            body: crc32c::crc32c(body),
        }
        .write(),
    );
}

/// A save of a machine: in which term, and which of that machine's saves. Numbers only go up, across terms too.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct At {
    pub term: u64,
    pub save: u64,
}

impl At {
    /// None is later.
    pub const MOST: Self = Self {
        term: u64::MAX,
        save: u64::MAX,
    };
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Keeper {
    /// The server's name in the cluster.
    pub name: String,
    /// Where it listens, such as 10.0.0.4:7410.
    pub at: String,
}

/// Who keeps a machine. Three do. While one of them is exchanged for another there are two threes for a moment, and what is to
/// count takes two of each: any two of the new three may have none in common with some two of the old ones.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Set {
    pub keepers: Vec<Keeper>,
    /// The three they are about to become; none if they stay.
    #[serde(default)]
    pub next: Vec<Keeper>,
    /// Where those listen that were the machine's keepers before: they are told too once it is protected no more.
    #[serde(default)]
    pub before: Vec<String>,
    /// Which monitor said so, by its term, and which of its words that is. The newest counts.
    #[serde(default)]
    pub term: u64,
    #[serde(default)]
    pub number: u64,
}

/// A run of the machine's memory. Pages are numbered through all of its runs, in this order, from 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    pub at: u64,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Disk {
    pub name: String,
    pub sectors: u64,
}

/// A monitor's first word to a keeper.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Open {
    pub machine: String,
    pub token: String,
    /// The term this monitor may run the machine in. A keeper that promised a higher one refuses it.
    pub term: u64,
    /// The server the machine runs on.
    pub on: String,
    /// The machine's keepers as they are now, whatever the one spoken to was told before. It need not be among them: it may
    /// still get the copy with which it can become one.
    pub keepers: Set,
    pub memory: Vec<Run>,
    pub disks: Vec<Disk>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Opened {
    /// The newest save the keeper has, open or not, if it has the machine whole. The monitor goes on right after it when it can: when it
    /// is the one the monitor's machine went on from, or one of its own it still has at hand. Otherwise a full copy comes
    /// first.
    /// One of the monitor's own term that it never took is another monitor's: this one was started twice, and ends.
    pub newest: Option<At>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refused {
    pub why: String,
    /// The term promised, and to which server.
    pub term: u64,
    pub to: String,
}

/// Between keepers, and from this server's worker through a socket of its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ask {
    /// Between keepers: that nobody but `to` runs the machine in `term` or below. Kept on disk before it is answered.
    Promise {
        machine: String,
        token: String,
        term: u64,
        to: String,
        /// The machine begins to be kept: a keeper that knows nothing of it promises too. Otherwise that one says no, since
        /// it may have lost what it had.
        #[serde(default)]
        begin: bool,
        /// The one who asks heard nothing from the monitor for a while. A keeper that does hear it says no, so that a
        /// machine whose link to one keeper broke stays where it is.
        #[serde(default)]
        silent: bool,
        /// Of which date the keepers are that the one who asks knows: term and number of its `Set`.
        #[serde(default)]
        knows: (u64, u64),
    },
    /// From a monitor that ends being protected, on a connection of its own, and between keepers: everything the machine
    /// wrote up to the save `at` is in its volumes, flushed. For a monitor that is its last save, in its own term: a keeper
    /// that promised a later term answers `Refused`, since another server may run the machine by then. Everything kept of it
    /// goes, and that it is over is written down before `Dropped` is answered. A monitor that two keepers did not answer goes
    /// on protected: it opens the machine again, and those that forgot it get a full copy.
    Forget {
        machine: String,
        token: String,
        at: At,
    },
    /// Between keepers: every save after `after`, as `Save` frames, or a full copy where the journal no longer goes back
    /// that far. Ends with an `Answer`.
    Fetch {
        machine: String,
        token: String,
        after: Option<At>,
    },
    /// From the worker: this server runs the machine next. Answered once two keepers promised it and this one has their
    /// newest save.
    /// `begin` is for a machine that no keeper has yet, as it is first protected.
    Claim {
        machine: String,
        begin: Option<Begin>,
    },
    /// From the worker: tell it, for as long as this connection lasts, of each machine this keeper claimed because its
    /// server fell silent.
    Watch,
    /// From the worker: the machine is protected no more, or is no more. Everything kept of it goes.
    Drop { machine: String },
    /// From the worker: other keepers have the machine now, which goes on being protected. What is kept of it here goes, and
    /// nobody else is told.
    Leave { machine: String },
    /// From the worker: what is kept of the machine here is from a protection that is over, and goes. But only if it is still
    /// the one that `State` said, which has a digest of its token as `known_as`. Nobody else is told.
    Clear { machine: String, known_as: String },
    /// From a monitor on this server that stands by for the machine: where the machine's memory is kept, and then every save,
    /// as `Save` frames, for as long as the connection lasts and the row of them does not break.
    Follow { machine: String },
    /// From the worker: the machine as it was at the newest save that two keepers had and that was taken at `until` or before,
    /// in nanoseconds since 1970, or at the newest of all. It is in a directory as that of a claim, for as long as the
    /// connection lasts. The machine that runs notices nothing.
    Moment { machine: String, until: Option<u64> },
    /// What this keeper has, for people and for tests.
    State,
}

/// How a machine begins to be kept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Begin {
    /// Made anew each time a machine begins to be kept: a monitor from before knows another one, and is refused.
    pub token: String,
    /// All three, this server's own among them.
    pub keepers: Vec<Keeper>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answer {
    /// The newest save this keeper has whole, unless that is an open one.
    Promised {
        newest: Option<At>,
        /// It forgot the machine, and has no whole copy since: everything up to this save is in the volumes.
        #[serde(default)]
        forgotten: Option<At>,
        /// The machine's keepers, as this one was told last.
        #[serde(default)]
        keepers: Set,
        /// What the machine is made of, for a keeper that no monitor told it yet.
        #[serde(default)]
        memory: Vec<Run>,
        #[serde(default)]
        disks: Vec<Disk>,
    },
    /// The machine may run here, in `term`, with these keepers. `dir` holds what it goes on from; nothing, and `at` 0, for
    /// one that begins to be kept.
    /// The save it goes on from may be one that was never confirmed: its packets go out only once the first save of the new
    /// term is confirmed, like everything the machine says from now on.
    Claimed {
        term: u64,
        at: At,
        dir: String,
        token: String,
        keepers: Set,
    },
    /// The server a machine ran on fell silent, and this keeper claimed the machine for this server.
    Gone {
        machine: String,
        was: String,
        term: u64,
        at: At,
    },
    /// To `Drop` and `Forget`: done, and written down. To `Claim` and `Promise`: the machine is kept no more, and everything it
    /// wrote is in its volumes. Nobody goes on from anything a keeper has.
    Dropped,
    /// To `Claim`: two keepers promised the term, and neither has a save that anybody may go on from. So none was ever confirmed,
    /// and what the machine said is in its volumes. One keeper alone never says this: the other two may have such a save.
    Nothing {
        why: String,
    },
    /// The file of the machine's memory: all of its runs, one after the other. It has every save up to `at`, and any part of
    /// those after it, which follow this answer as frames. Whoever reads it now and then lays those frames, in their order,
    /// has the machine exactly.
    Following {
        memory: String,
        at: At,
    },
    /// The machine as it was at the save `at`, taken then, in nanoseconds since 1970 by its server's clock.
    Moment {
        at: At,
        taken: u64,
        dir: String,
    },
    State {
        machines: Vec<Kept>,
    },
    No {
        why: String,
    },
}

/// Tells one protection of a machine from another without saying its token, which who has it could speak to a keeper with.
#[must_use]
pub fn known_as(token: &str) -> String {
    use std::fmt::Write;
    let digest = Sha256::digest(format!("a machine is kept as {token}"));
    digest.iter().fold(String::new(), |mut all, byte| {
        let _ = write!(all, "{byte:02x}");
        all
    })
}

/// What a keeper has of one machine.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kept {
    pub machine: String,
    /// The server it runs on, as its monitor said.
    pub on: String,
    pub promised: u64,
    pub promised_to: String,
    pub newest: Option<At>,
    /// The machine can go on from that one.
    pub whole: bool,
    pub connected: bool,
    /// Since the last word from its monitor, in milliseconds.
    pub silent_ms: u64,
    pub journal_bytes: u64,
    /// The last thousand flushes, in microseconds: half took at most this, and 99 in 100.
    pub flush_p50_us: u64,
    pub flush_p99_us: u64,
    /// Of the last thousand saves: how many came a second, how large they were, and how long the machine stood still.
    pub saves_a_second: u64,
    pub bytes_each: u64,
    pub still_p50_us: u64,
    pub still_p99_us: u64,
    /// From when on its past can be had, in nanoseconds since 1970, and the bytes of saves that are kept for that.
    #[serde(default)]
    pub past_since: Option<u64>,
    #[serde(default)]
    pub past_bytes: u64,
    /// The keeper's disk is nearly full: it takes in no more, and has what it has.
    #[serde(default)]
    pub full: bool,
    /// Which protection of the machine this is: [`known_as`]. Empty from a keeper of a build before this.
    #[serde(default)]
    pub known_as: String,
}

/// One changed page: its number, and which of its 64 chunks follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageHead {
    pub page: u64,
    pub chunks: u64,
}

/// What a disk was told to write, in whole sectors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Write {
    pub disk: u16,
    pub sector: u64,
    pub data: Vec<u8>,
}

/// What a net device was told to send, with the virtio net header the guest put before it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packet {
    pub net: u16,
    pub data: Vec<u8>,
}

/// What a save says of itself, before its parts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SaveHead {
    pub term: u64,
    /// The save before this one. A keeper whose newest is another one cannot use this save.
    pub after: At,
    /// The newest save its monitor knows to be confirmed.
    pub confirmed: u64,
    /// When it was taken, in nanoseconds since 1970 by its server's clock: for figures, never for a decision.
    pub taken: u64,
    /// How long the machine stood still for it.
    pub held_us: u32,
    /// The guest began anew: just before this save's pages, all of its memory was zeros. Its disks go on as they are. So a
    /// reboot is a save like any other, and there is never a moment without a whole copy.
    pub wiped: bool,
    /// The machine only begins to be protected: what it says goes out at once, and its disks write to its volumes. Nobody goes
    /// on from this save, and a machine that ends now starts from its volumes. None that follows one that is not open is.
    pub open: bool,
}

const SAVE_HEAD: usize = 88;

/// Puts a save's frame together. `pages` and `chunks` are lists of pieces, as several threads make them: the chunks of all
/// pages follow each other in the order of the pages' heads.
#[must_use]
pub fn save(
    number: u64,
    head: &SaveHead,
    state: &[u8],
    pages: &[&[PageHead]],
    chunks: &[&[u8]],
    writes: &[Write],
    packets: &[Packet],
) -> Vec<u8> {
    let count: usize = pages.iter().map(|pages| pages.len()).sum();
    let changed: usize = chunks.iter().map(|chunks| chunks.len()).sum();
    let written: usize = writes.iter().map(|write| write.data.len()).sum();
    let said: usize = packets.iter().map(|packet| packet.data.len()).sum();
    let mut out = Vec::with_capacity(
        HEAD + SAVE_HEAD
            + state.len()
            + count * 16
            + changed
            + writes.len() * 16
            + written
            + packets.len() * 8
            + said,
    );
    out.resize(HEAD, 0);
    for value in [
        head.term,
        head.after.term,
        head.after.save,
        head.confirmed,
        head.taken,
    ] {
        out.extend_from_slice(&value.to_le_bytes());
    }
    for value in [
        head.held_us,
        state.len() as u32,
        count as u32,
        writes.len() as u32,
        packets.len() as u32,
        u32::from(head.wiped) | u32::from(head.open) << 1,
    ] {
        out.extend_from_slice(&value.to_le_bytes());
    }
    for value in [changed as u64, written as u64, said as u64] {
        out.extend_from_slice(&value.to_le_bytes());
    }
    out.extend_from_slice(state);
    for page in pages.iter().copied().flatten() {
        out.extend_from_slice(&page.page.to_le_bytes());
        out.extend_from_slice(&page.chunks.to_le_bytes());
    }
    chunks
        .iter()
        .for_each(|chunks| out.extend_from_slice(chunks));
    for write in writes {
        out.extend_from_slice(&write.sector.to_le_bytes());
        out.extend_from_slice(&((write.data.len() / SECTOR) as u32).to_le_bytes());
        out.extend_from_slice(&write.disk.to_le_bytes());
        out.extend_from_slice(&[0; 2]);
    }
    writes
        .iter()
        .for_each(|write| out.extend_from_slice(&write.data));
    for packet in packets {
        out.extend_from_slice(&(packet.data.len() as u32).to_le_bytes());
        out.extend_from_slice(&packet.net.to_le_bytes());
        out.extend_from_slice(&[0; 2]);
    }
    packets
        .iter()
        .for_each(|packet| out.extend_from_slice(&packet.data));
    seal(Kind::Save, number, &mut out);
    out
}

/// A save as it is read back, borrowed from its frame's body. Its parts were all found to add up.
#[derive(Debug, Clone, Copy)]
pub struct Save<'a> {
    pub head: SaveHead,
    pub state: &'a [u8],
    pages: &'a [u8],
    chunks: &'a [u8],
    writes: &'a [u8],
    written: &'a [u8],
    packets: &'a [u8],
    said: &'a [u8],
}

impl<'a> Save<'a> {
    pub fn read(body: &'a [u8]) -> Result<Self, Broken> {
        let head = body
            .get(..SAVE_HEAD)
            .ok_or(Broken::Save("its head is cut off"))?;
        let mut rest = &body[SAVE_HEAD..];
        let mut take = |length: usize, what: &'static str| -> Result<&'a [u8], Broken> {
            let (part, left) = rest.split_at_checked(length).ok_or(Broken::Save(what))?;
            rest = left;
            Ok(part)
        };
        let count = |at: usize| u32_at(head, at) as usize;
        let size = |at: usize| {
            usize::try_from(u64_at(head, at)).map_err(|_| Broken::Save("a part too long"))
        };
        let state = take(count(44), "its state is cut off")?;
        let pages = take(count(48) * 16, "its pages are cut off")?;
        let chunks = take(size(64)?, "its changes are cut off")?;
        let writes = take(count(52) * 16, "its writes are cut off")?;
        let written = take(size(72)?, "its written data is cut off")?;
        let packets = take(count(56) * 8, "its packets are cut off")?;
        let said = take(size(80)?, "its packets' data is cut off")?;
        if !rest.is_empty() {
            return Err(Broken::Save("more follows than it says"));
        }
        let save = Self {
            head: SaveHead {
                term: u64_at(head, 0),
                after: At {
                    term: u64_at(head, 8),
                    save: u64_at(head, 16),
                },
                confirmed: u64_at(head, 24),
                taken: u64_at(head, 32),
                held_us: u32_at(head, 40),
                wiped: u32_at(head, 60) & 1 != 0,
                open: u32_at(head, 60) & 2 != 0,
            },
            state,
            pages,
            chunks,
            writes,
            written,
            packets,
            said,
        };
        let changed: usize = save
            .page_heads()
            .map(|page| page.chunks.count_ones() as usize * CHUNK)
            .sum();
        let sectors: usize = writes
            .as_chunks::<16>()
            .0
            .iter()
            .map(|write| u32_at(write, 8) as usize * SECTOR)
            .sum();
        let bytes: usize = packets
            .as_chunks::<8>()
            .0
            .iter()
            .map(|packet| u32_at(packet, 0) as usize)
            .sum();
        if changed != chunks.len() || sectors != written.len() || bytes != said.len() {
            return Err(Broken::Save(
                "its heads name other lengths than its data has",
            ));
        }
        Ok(save)
    }

    pub fn page_heads(&self) -> impl Iterator<Item = PageHead> + use<'a> {
        self.pages.as_chunks::<16>().0.iter().map(|page| PageHead {
            page: u64_at(page, 0),
            chunks: u64_at(page, 8),
        })
    }

    /// Each changed page with its changed chunks, one after the other.
    pub fn pages(&self) -> impl Iterator<Item = (PageHead, &'a [u8])> + use<'a> {
        let mut left = self.chunks;
        self.page_heads().map(move |page| {
            let (chunks, rest) = left.split_at(page.chunks.count_ones() as usize * CHUNK);
            left = rest;
            (page, chunks)
        })
    }

    /// Each write as disk, first sector and data, oldest first.
    pub fn writes(&self) -> impl Iterator<Item = (u16, u64, &'a [u8])> + use<'a> {
        let mut left = self.written;
        self.writes.as_chunks::<16>().0.iter().map(move |write| {
            let (data, rest) = left.split_at(u32_at(write, 8) as usize * SECTOR);
            left = rest;
            (u16_at(write, 12), u64_at(write, 0), data)
        })
    }

    /// Each packet as net device and data, oldest first.
    pub fn packets(&self) -> impl Iterator<Item = (u16, &'a [u8])> + use<'a> {
        let mut left = self.said;
        self.packets.as_chunks::<8>().0.iter().map(move |packet| {
            let (data, rest) = left.split_at(u32_at(packet, 0) as usize);
            left = rest;
            (u16_at(packet, 4), data)
        })
    }
}

/// Brings `page` up to a save: lays each of its changed chunks in its place.
pub fn lay(page: &mut [u8; PAGE], chunks: u64, data: &[u8]) {
    let mut left = chunks;
    for chunk in data.as_chunks::<CHUNK>().0 {
        let at = left.trailing_zeros() as usize * CHUNK;
        page[at..at + CHUNK].copy_from_slice(chunk);
        left &= left - 1;
    }
}

/// A run of a full copy: `count` pages from `first` on, or sectors of `disk`. Without data, all of them are zeros.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Piece<'a> {
    pub disk: u16,
    pub first: u64,
    pub count: u32,
    pub data: Option<&'a [u8]>,
}

const PIECE: usize = 16;

impl<'a> Piece<'a> {
    /// The frame of this run: `Kind::Pages` or `Kind::Blocks`.
    #[must_use]
    pub fn frame(&self, kind: Kind) -> Vec<u8> {
        let data = self.data.unwrap_or_default();
        let mut out = Vec::with_capacity(HEAD + PIECE + data.len());
        out.resize(HEAD, 0);
        out.extend_from_slice(&self.first.to_le_bytes());
        out.extend_from_slice(&self.count.to_le_bytes());
        out.extend_from_slice(&self.disk.to_le_bytes());
        out.extend_from_slice(&u16::from(self.data.is_none()).to_le_bytes());
        out.extend_from_slice(data);
        seal(kind, 0, &mut out);
        out
    }

    pub fn read(kind: Kind, body: &'a [u8]) -> Result<Self, Broken> {
        let (head, data) = body
            .split_at_checked(PIECE)
            .ok_or(Broken::Save("a run's head is cut off"))?;
        let count = u32_at(head, 8);
        let each = if kind == Kind::Pages { PAGE } else { SECTOR };
        let zeros = u16_at(head, 14) != 0;
        if data.len() != if zeros { 0 } else { count as usize * each } {
            return Err(Broken::Save("a run is not as long as it says"));
        }
        Ok(Self {
            disk: u16_at(head, 12),
            first: u64_at(head, 0),
            count,
            data: (!zeros).then_some(data),
        })
    }
}

fn u16_at(bytes: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([bytes[at], bytes[at + 1]])
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from(u32_at(bytes, at)) | u64::from(u32_at(bytes, at + 4)) << 32
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a_save() -> Vec<u8> {
        let first = [PageHead {
            page: 3,
            chunks: 0b101,
        }];
        let second = [
            PageHead {
                page: 70_000,
                chunks: 1 << 63,
            },
            PageHead { page: 9, chunks: 0 },
        ];
        let (one, two) = (
            [vec![1u8; CHUNK], vec![2u8; CHUNK]].concat(),
            vec![3u8; CHUNK],
        );
        save(
            41,
            &SaveHead {
                term: 7,
                after: At { term: 6, save: 40 },
                confirmed: 39,
                taken: 1 << 60,
                held_us: 512,
                wiped: true,
                open: true,
            },
            b"thirteen byte",
            &[&first, &[], &second],
            &[&one, &[], &two],
            &[
                Write {
                    disk: 1,
                    sector: 1 << 33,
                    data: vec![8; 2 * SECTOR],
                },
                Write {
                    disk: 0,
                    sector: 5,
                    data: vec![9; SECTOR],
                },
            ],
            &[
                Packet {
                    net: 0,
                    data: b"hello".to_vec(),
                },
                Packet {
                    net: 2,
                    data: Vec::new(),
                },
            ],
        )
    }

    #[test]
    fn a_save_is_read_back_as_it_was_written() {
        let bytes = a_save();
        let head = Head::read(bytes[..HEAD].try_into().unwrap()).unwrap();
        assert_eq!(
            (head.kind, head.number, head.length),
            (Kind::Save, 41, (bytes.len() - HEAD) as u64)
        );
        head.holds(&bytes[HEAD..]).unwrap();
        let read = Save::read(&bytes[HEAD..]).unwrap();
        assert_eq!(
            read.head,
            SaveHead {
                term: 7,
                after: At { term: 6, save: 40 },
                confirmed: 39,
                taken: 1 << 60,
                held_us: 512,
                wiped: true,
                open: true,
            }
        );
        assert_eq!(read.state, b"thirteen byte");
        let mut page = [0u8; PAGE];
        let pages: Vec<_> = read.pages().collect();
        lay(&mut page, pages[0].0.chunks, pages[0].1);
        assert_eq!((page[0], page[64], page[128], page[192]), (1, 0, 2, 0));
        lay(&mut page, pages[1].0.chunks, pages[1].1);
        assert_eq!(
            (pages[1].0.page, page[4031], page[4032], page[4095]),
            (70_000, 0, 3, 3)
        );
        assert_eq!((pages[2].0.page, pages[2].1.len(), pages.len()), (9, 0, 3));
        let writes: Vec<_> = read
            .writes()
            .map(|(disk, sector, data)| (disk, sector, data.len(), data[0]))
            .collect();
        assert_eq!(writes, [(1, 1 << 33, 1024, 8), (0, 5, 512, 9)]);
        assert_eq!(
            read.packets().collect::<Vec<_>>(),
            [(0, &b"hello"[..]), (2, &b""[..])]
        );
    }

    /// Whatever byte of a frame is lost or changed, and wherever it is cut off, it is not taken for a save.
    #[test]
    fn no_damaged_frame_is_taken_for_a_whole_one() {
        let good = a_save();
        let whole = |bytes: &[u8]| {
            let head = Head::read(bytes.get(..HEAD)?.try_into().ok()?).ok()?;
            let body = bytes.get(HEAD..HEAD + usize::try_from(head.length).ok()?)?;
            head.holds(body).ok()?;
            Save::read(body).ok().map(|_| ())
        };
        assert!(whole(&good).is_some());
        for at in 0..good.len() {
            let mut bad = good.clone();
            bad[at] ^= 0x10;
            assert!(whole(&bad).is_none(), "byte {at} changed unnoticed");
            assert!(whole(&good[..at]).is_none(), "cut off at {at} unnoticed");
        }
    }

    /// A body with a right checksum and wrong lengths (another version's, or a hostile one) is refused, never followed.
    #[test]
    fn lengths_that_lie_are_refused() {
        let good = a_save()[HEAD..].to_vec();
        for at in (44..88).step_by(4) {
            for value in [1u32, 0xffff, u32::MAX] {
                let mut bad = good.clone();
                let was = u32_at(&bad, at);
                bad[at..at + 4].copy_from_slice(&was.wrapping_add(value).to_le_bytes());
                if at == 60 {
                    continue; // Not used.
                }
                assert!(
                    Save::read(&bad).is_err(),
                    "the length at {at} made {value} longer was believed"
                );
            }
        }
    }

    #[test]
    fn a_run_of_a_full_copy_is_read_back() {
        let data = vec![7u8; 2 * PAGE];
        for piece in [
            Piece {
                disk: 0,
                first: 12,
                count: 2,
                data: Some(&data),
            },
            Piece {
                disk: 0,
                first: 99,
                count: 262_144,
                data: None,
            },
        ] {
            let bytes = piece.frame(Kind::Pages);
            assert_eq!(Piece::read(Kind::Pages, &bytes[HEAD..]).unwrap(), piece);
        }
        let bytes = Piece {
            disk: 3,
            first: 1,
            count: 16,
            data: Some(&data),
        }
        .frame(Kind::Blocks);
        assert_eq!(Piece::read(Kind::Blocks, &bytes[HEAD..]).unwrap().disk, 3);
        assert!(Piece::read(Kind::Pages, &bytes[HEAD..]).is_err());
    }

    #[test]
    fn what_is_said_is_read_back() {
        let ask = Ask::Promise {
            machine: "mch_1".into(),
            token: "t".into(),
            term: 4,
            to: "b".into(),
            begin: false,
            silent: true,
            knows: (3, 1),
        };
        let bytes = says(Kind::Ask, 0, &ask);
        assert_eq!(said::<Ask>(&bytes[HEAD..]).unwrap(), ask);
        assert!(said::<Ask>(b"{\"promise\":1}").is_err());
    }
}
