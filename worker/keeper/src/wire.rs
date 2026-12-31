//! What a protected machine's monitor and its keepers say to each other. A keeper's journal holds the same bytes, so a
//! save is written down exactly as it came.
//!
//! Everything is little-endian. A frame is a head of [`HEAD`] bytes and a body. The head names the frame's kind, a number
//! (the save's, where there is one) and the body's length, with a CRC32C of the body and one of the head itself: a frame
//! that was cut off by a power cut is told from a whole one.
//!
//! What a save changes in memory comes in blocks, each of so many of its pages: a block's chunks are as they are, or packed
//! (LZ4) where its data is shorter than what its pages have. A machine that changes a lot waits for its keepers' networks and
//! disks above all, and what programs write is mostly a quarter as large then. Nobody makes more room for a packed block than
//! [`BLOCK_MOST`], whatever is said of it.

use std::borrow::Cow;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const HEAD: usize = 32;
pub const PAGE: usize = 4096;
/// A page's change is sent in pieces of this size: a page has 64 of them, one bit each.
pub const CHUNK: usize = 64;
pub const SECTOR: usize = 512;
/// The largest body a frame may have: more is a broken frame, never memory to be made for it.
pub const MOST: u64 = 1 << 30;

/// So much is packed at a time, at most: what is not unpacked in one go needs no more room than this.
pub const BLOCK_MOST: usize = 256 << 10;

/// Where a save's size stands for the work it is, it counts as no less than its changes by this: however well they are packed,
/// they are compared, unpacked and laid one by one. On average packing makes them this much smaller.
pub const PACKED: usize = 4;

pub(crate) const MAGIC: [u8; 4] = *b"vxkp";
/// What a keeper that asks for proof says before anything else: see `proof.rs`.
pub(crate) const ASKS: [u8; 4] = *b"vxkn";
const VERSION: u16 = 2;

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
        /// Whether it would promise that. It says the same as if it did, and nothing changes.
        #[serde(default)]
        only_asks: bool,
        /// The newest save that the one who asks has itself.
        #[serde(default)]
        has: Option<At>,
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
        /// This keeper has a newer save than the one who asks, and the saves in between are not at hand any more: to go on from
        /// it, that one would need a whole copy.
        #[serde(default)]
        far: bool,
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

impl PageHead {
    /// How many bytes its chunks have.
    #[must_use]
    pub fn size(&self) -> usize {
        self.chunks.count_ones() as usize * CHUNK
    }
}

/// What changed of some pages: the chunks of all of them follow each other in the order of the heads.
#[derive(Debug, Clone, Default)]
pub struct Changes {
    pub heads: Vec<PageHead>,
    /// Once they are packed, one block's data after the other.
    pub chunks: Vec<u8>,
    /// How many pages and how many bytes each block has, once they are packed.
    blocks: Vec<(u32, u32)>,
}

impl Changes {
    #[must_use]
    pub fn new(heads: Vec<PageHead>, chunks: Vec<u8>) -> Self {
        Self {
            heads,
            chunks,
            blocks: Vec::new(),
        }
    }

    /// How many bytes changed, packed or not.
    #[must_use]
    pub fn size(&self) -> usize {
        self.heads.iter().map(PageHead::size).sum()
    }

    /// Packs the chunks that are not packed yet, if there are `least` bytes of them or more. Others may follow them: a thread
    /// that is late packs what is still being filled for the next save.
    pub fn pack(&mut self, least: usize) {
        let (packed, bytes) = self.packed();
        if packed == self.heads.len() || self.chunks.len() - bytes < least {
            return;
        }
        let chunks = self.chunks.split_off(bytes);
        let mut left = &chunks[..];
        let mut room = vec![0; lz4_flex::block::get_maximum_output_size(BLOCK_MOST)];
        let (mut pages, mut size) = (0, 0);
        let mut heads = self.heads[packed..].iter().peekable();
        while let Some(head) = heads.next() {
            pages += 1;
            size += head.size();
            if heads
                .peek()
                .is_some_and(|next| size + next.size() <= BLOCK_MOST)
            {
                continue;
            }
            let (block, rest) = left.split_at(size);
            let data = match lz4_flex::block::compress_into(block, &mut room) {
                Ok(length) if length < size - size / 8 => &room[..length],
                // Hardly smaller: not worth unpacking it.
                _ => block,
            };
            self.chunks.extend_from_slice(data);
            self.blocks.push((pages, data.len() as u32));
            (left, pages, size) = (rest, 0, 0);
        }
    }

    /// How many pages the blocks have, and how many bytes.
    fn packed(&self) -> (usize, usize) {
        let blocks = self.blocks.iter();
        blocks.fold((0, 0), |(pages, bytes), (more, length)| {
            (pages + *more as usize, bytes + *length as usize)
        })
    }

    /// How many pages and how many bytes each block has: what is not packed is the last one, as it is.
    fn blocks(&self) -> impl Iterator<Item = (u32, u32)> {
        let (pages, bytes) = self.packed();
        let left = (self.heads.len() - pages, self.chunks.len() - bytes);
        let left = (left.0 > 0).then_some((left.0 as u32, left.1 as u32));
        self.blocks.iter().copied().chain(left)
    }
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
/// Of a block of chunks: how many pages it has, and how many bytes follow.
const BLOCK_HEAD: usize = 8;

/// Puts a save's frame together. `changes` are as several threads found them.
#[must_use]
pub fn save(
    number: u64,
    head: &SaveHead,
    state: &[u8],
    changes: &[Changes],
    writes: &[Write],
    packets: &[Packet],
) -> Vec<u8> {
    let count: usize = changes.iter().map(|changes| changes.heads.len()).sum();
    let changed: usize = changes
        .iter()
        .map(|changes| changes.blocks().count() * BLOCK_HEAD + changes.chunks.len())
        .sum();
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
    for page in changes.iter().flat_map(|changes| &changes.heads) {
        out.extend_from_slice(&page.page.to_le_bytes());
        out.extend_from_slice(&page.chunks.to_le_bytes());
    }
    for changes in changes {
        let mut left = &changes.chunks[..];
        for (pages, length) in changes.blocks() {
            let (data, rest) = left.split_at(length as usize);
            left = rest;
            out.extend_from_slice(&pages.to_le_bytes());
            out.extend_from_slice(&length.to_le_bytes());
            out.extend_from_slice(data);
        }
    }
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
        let (mut heads, mut blocks) = (pages, chunks);
        while Came::next(&mut heads, &mut blocks)?.is_some() {}
        let sizes = writes.as_chunks::<16>().0.iter();
        let mut sizes = sizes.map(|write| u32_at(write, 8) as usize * SECTOR);
        let lengths = packets.as_chunks::<8>().0.iter();
        let mut lengths = lengths.map(|packet| u32_at(packet, 0) as usize);
        // Whoever sent it may have it say anything.
        let sectors = sizes.try_fold(0, usize::checked_add);
        let bytes = lengths.try_fold(0, usize::checked_add);
        if sectors != Some(written.len()) || bytes != Some(said.len()) {
            return Err(Broken::Save(
                "its heads name other lengths than its data has",
            ));
        }
        Ok(save)
    }

    pub fn page_heads(&self) -> impl Iterator<Item = PageHead> + use<'a> {
        heads_in(self.pages)
    }

    /// The changed pages, a block at a time. Only what does not unpack is an error: all else was looked at as this was read.
    pub fn blocks(&self) -> impl Iterator<Item = Result<Block<'a>, Broken>> + use<'a> {
        let (mut heads, mut blocks) = (self.pages, self.chunks);
        std::iter::from_fn(move || Came::next(&mut heads, &mut blocks).transpose())
            .map(|came| came?.unpacked())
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

fn heads_in(bytes: &[u8]) -> impl Iterator<Item = PageHead> + use<'_> {
    bytes.as_chunks::<16>().0.iter().map(|page| PageHead {
        page: u64_at(page, 0),
        chunks: u64_at(page, 8),
    })
}

/// Some of a save's pages, and their chunks as they came: packed if they are fewer bytes than `size`.
struct Came<'a> {
    heads: &'a [u8],
    data: &'a [u8],
    size: usize,
}

impl<'a> Came<'a> {
    /// Takes the next block off the heads and the blocks that are left. `None`: nothing is left of either.
    fn next(heads: &mut &'a [u8], blocks: &mut &'a [u8]) -> Result<Option<Self>, Broken> {
        if heads.is_empty() && blocks.is_empty() {
            return Ok(None);
        }
        let short = Broken::Save("its changes are not as many as its pages say");
        let taken = blocks
            .split_at_checked(BLOCK_HEAD)
            .and_then(|(head, rest)| {
                let (of, others) = heads.split_at_checked(u32_at(head, 0) as usize * 16)?;
                let (data, rest) = rest.split_at_checked(u32_at(head, 4) as usize)?;
                Some((of, others, data, rest))
            });
        let Some((of, others, data, rest)) = taken else {
            return Err(short);
        };
        let size = heads_in(of).map(|page| page.size()).sum();
        if data.len() > size || data.len() < size && size > BLOCK_MOST {
            return Err(short);
        }
        (*heads, *blocks) = (others, rest);
        Ok(Some(Self {
            heads: of,
            data,
            size,
        }))
    }

    fn unpacked(self) -> Result<Block<'a>, Broken> {
        let chunks = if self.data.len() == self.size {
            Cow::Borrowed(self.data)
        } else {
            let unpacked = lz4_flex::block::decompress(self.data, self.size).ok();
            let whole = unpacked.filter(|chunks| chunks.len() == self.size);
            Cow::Owned(whole.ok_or(Broken::Save("its changes cannot be unpacked"))?)
        };
        Ok(Block {
            heads: self.heads,
            chunks,
        })
    }
}

/// Some of a save's pages with their changes, not packed.
pub struct Block<'a> {
    heads: &'a [u8],
    chunks: Cow<'a, [u8]>,
}

impl Block<'_> {
    /// Each changed page with its changed chunks, one after the other.
    pub fn pages(&self) -> impl Iterator<Item = (PageHead, &[u8])> {
        let mut left = &self.chunks[..];
        heads_in(self.heads).map(move |page| {
            let (chunks, rest) = left.split_at(page.size());
            left = rest;
            (page, chunks)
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
        let first = vec![PageHead {
            page: 3,
            chunks: 0b101,
        }];
        let second = vec![
            PageHead {
                page: 70_000,
                chunks: 1 << 63,
            },
            PageHead { page: 9, chunks: 0 },
        ];
        let one = [vec![1u8; CHUNK], vec![2u8; CHUNK]].concat();
        let two = vec![3u8; CHUNK];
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
            &[
                Changes::new(first, one),
                Changes::default(),
                Changes::new(second, two),
            ],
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
        let blocks: Vec<_> = read.blocks().map(Result::unwrap).collect();
        let pages: Vec<_> = blocks.iter().flat_map(Block::pages).collect();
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

    /// Changes of many kinds, by several threads, some of them packed: all come back, and never more than a block at a time.
    #[test]
    fn what_was_packed_is_read_back() {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut roll = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let (mut packed, mut whole) = (0, 0);
        for round in 0..60 {
            let mut all = Vec::new();
            let mut changes = Vec::new();
            for _ in 0..1 + roll() % 3 {
                let (mut heads, mut chunks) = (Vec::new(), Vec::new());
                for _ in 0..roll() % 300 {
                    let page = PageHead {
                        page: roll() % 1_000_000,
                        chunks: if roll() % 3 == 0 {
                            u64::MAX
                        } else {
                            roll() & roll()
                        },
                    };
                    let kind = roll() % 3;
                    let data: Vec<u8> = (0..page.size() / 8)
                        .flat_map(|at| {
                            match kind {
                                0 => 0,
                                1 => at as u64 / 5,
                                _ => roll(),
                            }
                            .to_le_bytes()
                        })
                        .collect();
                    chunks.extend_from_slice(&data);
                    heads.push(page);
                    all.push((page, data));
                }
                let mut some = Changes::new(heads, chunks);
                let size = some.size();
                some.pack([0, 100_000, usize::MAX][round % 3]);
                if round % 3 == 0 {
                    // Once is enough.
                    let once = some.clone();
                    some.pack(0);
                    assert!(some.chunks == once.chunks && some.blocks == once.blocks);
                }
                assert_eq!(some.size(), size);
                changes.push(some);
            }
            let bytes = save(1, &SaveHead::default(), b"", &changes, &[], &[]);
            let read = Save::read(&bytes[HEAD..]).unwrap();
            let mut left = all.iter();
            for block in read.blocks() {
                let block = block.unwrap();
                match &block.chunks {
                    Cow::Owned(chunks) => {
                        assert!(chunks.len() <= BLOCK_MOST);
                        packed += 1;
                    }
                    Cow::Borrowed(_) => whole += 1,
                }
                for (page, data) in block.pages() {
                    let (was, chunks) = left.next().unwrap();
                    assert_eq!((page, data), (*was, &chunks[..]));
                }
            }
            assert!(left.next().is_none());
        }
        assert!(packed > 50 && whole > 5, "{packed} packed, {whole} not");
    }

    /// What is found after some was packed is in the save too, whether it is packed next or not.
    #[test]
    fn what_is_found_after_the_packing_is_read_back() {
        for last_is_packed in [false, true] {
            let (mut changes, mut all) = (Changes::default(), Vec::new());
            for part in 0..4_u8 {
                // More than one block in each.
                for page in 0..100 {
                    let head = PageHead {
                        page: u64::from(part) * 100 + page,
                        chunks: u64::MAX >> part,
                    };
                    let data = vec![part * 50 + page as u8 % 50; head.size()];
                    changes.heads.push(head);
                    changes.chunks.extend_from_slice(&data);
                    all.push((head, data));
                }
                if part < 3 || last_is_packed {
                    changes.pack(0);
                }
            }
            let bytes = save(1, &SaveHead::default(), b"", &[changes], &[], &[]);
            let read = Save::read(&bytes[HEAD..]).unwrap();
            let blocks: Vec<_> = read.blocks().map(Result::unwrap).collect();
            let pages = blocks.iter().flat_map(Block::pages);
            assert!(pages.eq(all.iter().map(|(head, data)| (*head, &data[..]))));
            let last = blocks.last().unwrap();
            assert_eq!(matches!(last.chunks, Cow::Owned(_)), last_is_packed);
        }
    }

    /// A block that says it holds more than any may, or does not unpack to what its pages have, is refused: never followed, and
    /// never given room for.
    #[test]
    fn a_block_that_lies_is_refused() {
        let pages = |count: u64| -> Vec<PageHead> {
            (0..count)
                .map(|page| PageHead {
                    page,
                    chunks: u64::MAX,
                })
                .collect()
        };
        let read = |(changes, says): (Changes, u32)| {
            let at = HEAD + SAVE_HEAD + changes.heads.len() * 16;
            let mut bytes = save(1, &SaveHead::default(), b"", &[changes], &[], &[]);
            bytes[at..at + 4].copy_from_slice(&says.to_le_bytes());
            let read = Save::read(&bytes[HEAD..]).map(|_| ());
            let unpacked = Save::read(&bytes[HEAD..])
                .and_then(|save| save.blocks().try_for_each(|block| block.map(drop)));
            (read.is_ok(), unpacked.is_ok())
        };
        let data = lz4_flex::block::compress(&[7; 4 * PAGE]);
        let lies = |count: u64, says: u32, data: &[u8]| {
            let changes = Changes {
                heads: pages(count),
                chunks: data.to_vec(),
                blocks: vec![(count as u32, data.len() as u32)],
            };
            (changes, says)
        };
        assert_eq!(read(lies(4, 4, &data)), (true, true));
        assert_eq!(read(lies(5, 5, &data)), (true, false), "a page more");
        assert_eq!(read(lies(3, 3, &data)), (true, false), "a page less");
        assert_eq!(read(lies(4, 4, &data[1..])), (true, false), "cut off");
        assert_eq!(
            read(lies(4, 3, &data)),
            (false, false),
            "a page of no block"
        );
        assert_eq!(read(lies(4, 5, &data)), (false, false), "too few pages");
        assert_eq!(read(lies(4, 4, &[0; 5 * PAGE])), (false, false), "too long");
        let large = (BLOCK_MOST / PAGE) as u64 + 1;
        let data = lz4_flex::block::compress(&vec![7; BLOCK_MOST + PAGE]);
        assert_eq!(
            read(lies(large, large as u32, &data)),
            (false, false),
            "too large"
        );
    }

    /// No fewer heads get there: each says less than 2^41 bytes.
    #[test]
    fn writes_that_add_up_past_the_end_of_all_numbers_are_none() {
        let sectors = |all: u64| {
            let heads = all.div_ceil(u64::from(u32::MAX)) as usize;
            let mut body = vec![0; SAVE_HEAD + heads * 16];
            body[52..56].copy_from_slice(&(heads as u32).to_le_bytes());
            let mut left = all;
            for head in body[SAVE_HEAD..].as_chunks_mut::<16>().0 {
                let some = left.min(u64::from(u32::MAX)) as u32;
                head[8..12].copy_from_slice(&some.to_le_bytes());
                left -= u64::from(some);
            }
            Save::read(&body).is_ok()
        };
        assert!(sectors(0), "a save without any");
        assert!(!sectors(1 << (64 - SECTOR.ilog2())), "2^64 bytes are none");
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
            only_asks: false,
            has: None,
        };
        let bytes = says(Kind::Ask, 0, &ask);
        assert_eq!(said::<Ask>(&bytes[HEAD..]).unwrap(), ask);
        assert!(said::<Ask>(b"{\"promise\":1}").is_err());
    }
}
