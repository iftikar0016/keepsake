//! A machine as of one save, in files: its memory, its disks, and what else the save said.

use std::collections::VecDeque;
use std::io;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::disk::{File, Place};
use crate::wire::{
    At, Broken, CHUNK, Disk, Kind, PAGE, Packet, Piece, Run, SECTOR, Save, SaveHead,
};

/// How much is read at once for a full copy.
const PART: usize = 1 << 20;
/// Packets are kept for whoever goes on from here, but never more than this: a network may lose any of them.
const PACKETS: usize = 16 << 20;

/// What a machine is made of. A machine of another shape begins with a full copy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shape {
    pub memory: Vec<Run>,
    pub disks: Vec<Disk>,
}

impl Shape {
    fn pages(&self) -> u64 {
        self.memory
            .iter()
            .map(|run| run.size / PAGE as u64)
            .fold(0, u64::saturating_add)
    }

    /// The bytes of its memory.
    #[must_use]
    pub fn size(&self) -> u64 {
        self.pages().saturating_mul(PAGE as u64)
    }

    fn has(&self, disk: u16, sector: u64, count: u64) -> bool {
        self.disks
            .get(usize::from(disk))
            .is_some_and(|disk| within(sector, count, disk.sectors))
    }

    /// Whether everything a save says is of this machine. Asked before it is written down: what is in the journal is laid.
    pub fn takes(&self, save: &Save<'_>) -> Result<(), Broken> {
        let pages = self.pages();
        if save.page_heads().any(|page| page.page >= pages) {
            return Err(Broken::Save("a page past the end of memory"));
        }
        if save
            .writes()
            .any(|(disk, sector, data)| !self.has(disk, sector, (data.len() / SECTOR) as u64))
        {
            return Err(Broken::Save("a write past the end of a disk"));
        }
        Ok(())
    }

    fn takes_piece(&self, kind: Kind, piece: &Piece<'_>) -> bool {
        if kind == Kind::Pages {
            within(piece.first, u64::from(piece.count), self.pages())
        } else {
            self.has(piece.disk, piece.first, u64::from(piece.count))
        }
    }
}

fn within(first: u64, count: u64, size: u64) -> bool {
    first.checked_add(count).is_some_and(|end| end <= size)
}

/// Which pages of a file were written since they were last brought to the disk: one bit each.
#[derive(Default)]
struct Dirty(Vec<u64>);

/// The pages of 64 times 4 words: 1 MiB, written to the disk in one go.
const REGION: usize = 4;

impl Dirty {
    fn mark(&mut self, at: u64, length: u64) {
        let (first, last) = (at / PAGE as u64, (at + length).div_ceil(PAGE as u64));
        if self.0.len() * 64 < last as usize {
            self.0.resize((last as usize).div_ceil(64), 0);
        }
        for page in first..last {
            self.0[(page / 64) as usize] |= 1 << (page % 64);
        }
    }

    /// The regions with such pages, each with the number of runs that they make. None of them is dirty afterwards.
    fn take(&mut self, file: &Arc<dyn File>) -> Vec<Region> {
        let mut regions = Vec::new();
        for (number, words) in self.0.chunks_mut(REGION).enumerate() {
            let runs = words
                .iter()
                .map(|word| (word & !(word << 1)).count_ones())
                .sum();
            if runs != 0 {
                regions.push(Region {
                    file: file.clone(),
                    at: (number * PART) as u64,
                    runs,
                });
                words.fill(0);
            }
        }
        regions
    }
}

/// A part of a file that is to be brought to the disk.
pub struct Region {
    file: Arc<dyn File>,
    at: u64,
    runs: u32,
}

/// From so many runs on, a disk writes the whole region sooner than each of them.
const SCATTERED: u32 = 48;

impl Region {
    /// Brings it to the disk. Nothing else writes to the file meanwhile.
    pub fn write_out(&self) -> io::Result<()> {
        if self.runs >= SCATTERED {
            let mut all = vec![0; PART.min((self.file.size()? - self.at) as usize)];
            self.file.read_at(self.at, &mut all)?;
            self.file.write_at(self.at, &all)?;
        }
        self.file.ahead(self.at, PART as u64)
    }
}

struct Sectors {
    dirty: Dirty,
    data: Arc<dyn File>,
    map: Arc<dyn File>,
    /// What `map` holds: one bit for each sector that `data` has.
    bits: Vec<u64>,
}

impl Sectors {
    fn write(&mut self, sector: u64, count: u64, data: Option<&[u8]>) -> io::Result<()> {
        if count == 0 {
            return Ok(());
        }
        let at = sector * SECTOR as u64;
        match data {
            Some(data) => {
                self.dirty.mark(at, data.len() as u64);
                self.data.write_at(at, data)?;
            }
            None => clear(&*self.data, at, count * SECTOR as u64)?,
        }
        let (first, last) = (
            (sector / 64) as usize,
            (sector + count).div_ceil(64) as usize,
        );
        let mut changed = false;
        let mut start = first as u64 * 64;
        for word in &mut self.bits[first..last] {
            let from = sector.max(start) - start;
            let until = (sector + count).min(start + 64) - start;
            let mask = (u64::MAX >> (64 - (until - from))) << from;
            changed |= *word & mask != mask;
            *word |= mask;
            start += 64;
        }
        if changed {
            self.map
                .write_at(first as u64 * 8, &bytes_of(&self.bits[first..last]))?;
        }
        Ok(())
    }

    /// The next run of written sectors at `from` or after it, at most a part long.
    fn run(&self, from: u64, sectors: u64) -> Option<(u64, u64)> {
        let set = |sector: u64| self.bits[(sector / 64) as usize] >> (sector % 64) & 1 != 0;
        let mut first = from;
        while first < sectors && !set(first) {
            // Whole words of nothing are the most of a large disk.
            let rest = self.bits[(first / 64) as usize] >> (first % 64);
            first += if rest == 0 {
                64 - first % 64
            } else {
                u64::from(rest.trailing_zeros())
            };
        }
        if first >= sectors {
            return None;
        }
        let most = (first + (PART / SECTOR) as u64).min(sectors);
        let mut end = first + 1;
        while end < most && set(end) {
            end += 1;
        }
        Some((first, end - first))
    }
}

fn bytes_of(words: &[u64]) -> Vec<u8> {
    words.iter().flat_map(|word| word.to_le_bytes()).collect()
}

/// Makes a run of a file zeros, and writes only where it is not: the rest stays without blocks.
fn clear(file: &dyn File, at: u64, length: u64) -> io::Result<()> {
    let mut part = vec![0; PART.min(length as usize)];
    let mut done = 0;
    while done < length {
        let now = (length - done).min(PART as u64) as usize;
        file.read_at(at + done, &mut part[..now])?;
        if part[..now].iter().any(|byte| *byte != 0) {
            part[..now].fill(0);
            file.write_at(at + done, &part[..now])?;
        }
        done += now as u64;
    }
    Ok(())
}

pub struct Files {
    /// Each full copy goes into files of its own, named by this number: what was there stays whole until the new one is, and
    /// a monitor that still reads the files of its claim goes on reading what it was promised.
    pub turn: u64,
    pub shape: Shape,
    /// The save that these files are as of.
    pub at: At,
    /// When that one was taken.
    pub taken: u64,
    /// That one is open: nobody goes on from it.
    pub open: bool,
    memory: Arc<dyn File>,
    dirty: Dirty,
    disks: Vec<Sectors>,
    state: Vec<u8>,
    confirmed: u64,
    /// The packets of the last saves, each with its save's number.
    packets: VecDeque<(u64, Packet)>,
    packets_size: usize,
}

/// Files as they are at one moment, for whoever copies them while more saves are laid into them.
pub struct Shown {
    pub turn: u64,
    pub shape: Shape,
    /// Everything up to this save is laid.
    pub at: At,
    taken: u64,
    memory: Arc<dyn File>,
    /// The data and the map of each disk.
    disks: Vec<[Arc<dyn File>; 2]>,
    state: Vec<u8>,
}

impl Shown {
    /// The most that a copy of them takes on the disk.
    pub fn size(&self) -> io::Result<u64> {
        let mut size = self.shape.size();
        for [_, map] in &self.disks {
            let mut bits = vec![0; map.size()? as usize];
            map.read_at(0, &mut bits)?;
            let sectors: u64 = bits.iter().map(|byte| u64::from(byte.count_ones())).sum();
            size += sectors * SECTOR as u64;
        }
        Ok(size)
    }
}

fn memory_name(turn: u64) -> String {
    format!("memory.{turn}")
}

fn disk_name(number: usize, turn: u64) -> String {
    format!("disk-{number}.{turn}")
}

fn map_name(number: usize, turn: u64) -> String {
    format!("map-{number}.{turn}")
}

impl Files {
    /// New files, all zeros.
    pub fn create(place: &dyn Place, turn: u64, shape: Shape) -> io::Result<Self> {
        Self::with(turn, shape, |name, size| place.create(name, size, false))
    }

    pub fn open(place: &dyn Place, turn: u64, shape: Shape) -> io::Result<Self> {
        let mut files = Self::with(turn, shape, |name, size| {
            let file = place
                .open(name, false)?
                .ok_or_else(|| io::Error::other(format!("its file {name} is not there")))?;
            if file.size()? != size {
                return Err(io::Error::other(format!(
                    "its file {name} has {} bytes, and should have {size}",
                    file.size()?
                )));
            }
            Ok(file)
        })?;
        files.read_maps()?;
        Ok(files)
    }

    fn read_maps(&mut self) -> io::Result<()> {
        for disk in &mut self.disks {
            let mut bytes = vec![0; disk.bits.len() * 8];
            disk.map.read_at(0, &mut bytes)?;
            for (bits, bytes) in disk.bits.iter_mut().zip(bytes.as_chunks().0) {
                *bits = u64::from_le_bytes(*bytes);
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn shown(&self) -> Shown {
        let disks = self.disks.iter();
        Shown {
            turn: self.turn,
            shape: self.shape.clone(),
            at: self.at,
            taken: self.taken,
            memory: self.memory.clone(),
            disks: disks.map(|it| [it.data.clone(), it.map.clone()]).collect(),
            state: self.state.clone(),
        }
    }

    /// New files in `place` with everything up to the save that `of` is as of, and any part of what is laid into those
    /// meanwhile. `step` is called for each piece written: the file, where in it, and how long.
    pub fn copy_of(
        place: &dyn Place,
        of: &Shown,
        step: &dyn Fn(&dyn File, u64, u64) -> io::Result<()>,
    ) -> io::Result<Self> {
        let mut files = Self::create(place, 0, of.shape.clone())?;
        let from = std::iter::once(&of.memory).chain(of.disks.iter().flatten());
        for (from, to) in from.zip(files.all_files()) {
            from.copy_to(&*to, &|at, length| step(&*to, at, length))?;
        }
        files.read_maps()?;
        (files.at, files.taken) = (of.at, of.taken);
        files.state.clone_from(&of.state);
        Ok(files)
    }

    fn with(
        turn: u64,
        shape: Shape,
        file: impl Fn(&str, u64) -> io::Result<Arc<dyn File>>,
    ) -> io::Result<Self> {
        let mut disks = Vec::new();
        for (number, disk) in shape.disks.iter().enumerate() {
            let words = disk.sectors.div_ceil(64);
            // What a connection says. Memory that cannot be had for it is an error, and not the end of the keeper.
            let size = disk.sectors.checked_mul(SECTOR as u64);
            let size = size.ok_or_else(|| io::Error::other("a disk larger than any is"))?;
            Vec::<u64>::new()
                .try_reserve_exact(words as usize)
                .map_err(io::Error::other)?;
            disks.push(Sectors {
                dirty: Dirty::default(),
                data: file(&disk_name(number, turn), size)?,
                map: file(&map_name(number, turn), words * 8)?,
                bits: vec![0; words as usize],
            });
        }
        Ok(Self {
            memory: file(&memory_name(turn), shape.pages() * PAGE as u64)?,
            turn,
            shape,
            at: At::default(),
            taken: 0,
            open: false,
            dirty: Dirty::default(),
            disks,
            state: Vec::new(),
            confirmed: 0,
            packets: VecDeque::new(),
            packets_size: 0,
        })
    }

    /// Whether a file of this name belongs to a copy, and to another one than `turn`.
    #[must_use]
    pub fn of_another(name: &str, turn: u64) -> bool {
        ["memory.", "disk-", "map-"]
            .iter()
            .any(|kind| name.starts_with(kind))
            && name.rsplit('.').next() != Some(&turn.to_string())
    }

    /// Removes them: a copy that was never whole.
    pub fn remove(&self, place: &dyn Place) -> io::Result<()> {
        place.remove(&memory_name(self.turn))?;
        for number in 0..self.disks.len() {
            place.remove(&disk_name(number, self.turn))?;
            place.remove(&map_name(number, self.turn))?;
        }
        Ok(())
    }

    /// Lays a run of a full copy.
    pub fn piece(&mut self, kind: Kind, piece: &Piece<'_>) -> io::Result<()> {
        if !self.shape.takes_piece(kind, piece) {
            return Err(io::Error::other("a run past the end of the machine"));
        }
        if kind == Kind::Blocks {
            return self.disks[usize::from(piece.disk)].write(
                piece.first,
                u64::from(piece.count),
                piece.data,
            );
        }
        let at = piece.first * PAGE as u64;
        match piece.data {
            Some(data) => self.memory.write_at(at, data),
            None => clear(&*self.memory, at, u64::from(piece.count) * PAGE as u64),
        }
    }

    /// Lays a save. Every change is content at a place, never a difference: a row of saves laid again over files that some of
    /// them, or parts of them, had reached already ends the same. That holds for a guest that began anew too: whatever is
    /// lost by emptying the memory early is emptied again at that same save.
    pub fn lay(&mut self, at: At, save: &Save<'_>) -> io::Result<()> {
        if save.head.wiped {
            self.memory.wipe()?;
        }
        for block in save.blocks() {
            for (page, mut data) in block.map_err(io::Error::other)?.pages() {
                self.dirty.mark(page.page * PAGE as u64, PAGE as u64);
                let mut left = page.chunks;
                while left != 0 {
                    let first = left.trailing_zeros() as usize;
                    let count = (left >> first).trailing_ones() as usize;
                    let (run, rest) = data.split_at(count * CHUNK);
                    let at = page.page * PAGE as u64 + (first * CHUNK) as u64;
                    self.memory.write_at(at, run)?;
                    data = rest;
                    left &= !((u64::MAX >> (64 - count)) << first);
                }
            }
        }
        for (disk, sector, data) in save.writes() {
            let count = (data.len() / SECTOR) as u64;
            self.disks[usize::from(disk)].write(sector, count, Some(data))?;
        }
        self.say(at, save);
        Ok(())
    }

    /// Takes over what a save says besides memory and disks.
    pub fn say(&mut self, at: At, save: &Save<'_>) {
        self.at = at;
        self.open = save.head.open;
        self.taken = save.head.taken;
        self.state.clear();
        self.state.extend_from_slice(save.state);
        self.confirmed = save.head.confirmed;
        for (net, data) in save.packets() {
            self.packets_size += data.len();
            let data = data.to_vec();
            self.packets.push_back((at.save, Packet { net, data }));
        }
        // A packet may go out once its save is confirmed, and the monitor said which ones are. A few more, for those that
        // were let go but had not left yet.
        while let Some((save, packet)) = self.packets.front()
            && (save + 4 <= self.confirmed || self.packets_size > PACKETS)
        {
            self.packets_size -= packet.data.len();
            self.packets.pop_front();
        }
    }

    /// What these files are as of, as a save that changes nothing: its state and the last packets.
    #[must_use]
    pub fn as_save(&self) -> Vec<u8> {
        let packets: Vec<Packet> = self
            .packets
            .iter()
            .map(|(_, packet)| packet.clone())
            .collect();
        crate::wire::save(
            self.at.save,
            &SaveHead {
                term: self.at.term,
                confirmed: self.confirmed,
                taken: self.taken,
                open: self.open,
                ..SaveHead::default()
            },
            &self.state,
            &[],
            &[],
            &packets,
        )
    }

    /// What was laid since this was last asked, in the order of its places.
    pub fn regions(&mut self) -> Vec<Region> {
        let mut regions = self.dirty.take(&self.memory);
        for disk in &mut self.disks {
            regions.extend(disk.dirty.take(&disk.data));
        }
        regions
    }

    /// All files, each to be flushed.
    pub fn all_files(&self) -> Vec<Arc<dyn File>> {
        let mut files = vec![self.memory.clone()];
        for disk in &self.disks {
            files.push(disk.data.clone());
            files.push(disk.map.clone());
        }
        files
    }

    pub fn sync(&self) -> io::Result<()> {
        self.all_files().iter().try_for_each(|file| file.sync())
    }

    /// Where the memory is, for whoever follows the machine.
    pub fn memory_at(&self, place: &dyn Place) -> std::path::PathBuf {
        place.path(&memory_name(self.turn))
    }

    /// The files of a claim: see PLAN.md, section 3.
    pub fn hand_out(&self, place: &dyn Place, to: &str) -> io::Result<std::path::PathBuf> {
        let mut links = vec![(memory_name(self.turn), "memory".to_owned())];
        let mut packets = Vec::new();
        for (_, packet) in &self.packets {
            packets.extend_from_slice(&(packet.data.len() as u32).to_le_bytes());
            packets.extend_from_slice(&packet.net.to_le_bytes());
            packets.extend_from_slice(&[0; 2]);
            packets.extend_from_slice(&packet.data);
        }
        let mut files = vec![
            ("state".to_owned(), self.state.clone()),
            ("packets".to_owned(), packets),
        ];
        for (number, disk) in self.disks.iter().enumerate() {
            links.push((disk_name(number, self.turn), format!("disk-{number}")));
            files.push((format!("disk-{number}.map"), bytes_of(&disk.bits)));
        }
        place.hand_out(to, &links, &files)
    }

    /// Everything as the frames of a full copy.
    pub fn copy(&self, mut send: impl FnMut(&[u8]) -> io::Result<()>) -> io::Result<()> {
        let mut part = vec![0; PART];
        let pages = self.shape.pages();
        let mut first = 0;
        while first < pages {
            let count = (pages - first).min((PART / PAGE) as u64);
            let data = &mut part[..count as usize * PAGE];
            self.memory.read_at(first * PAGE as u64, data)?;
            let zeros = data.iter().all(|byte| *byte == 0);
            let piece = Piece {
                disk: 0,
                first,
                count: count as u32,
                data: (!zeros).then_some(data),
            };
            send(&piece.frame(Kind::Pages))?;
            first += count;
        }
        for (number, disk) in self.disks.iter().enumerate() {
            let sectors = self.shape.disks[number].sectors;
            let mut from = 0;
            while let Some((first, count)) = disk.run(from, sectors) {
                let data = &mut part[..count as usize * SECTOR];
                disk.data.read_at(first * SECTOR as u64, data)?;
                let piece = Piece {
                    disk: number as u16,
                    first,
                    count: count as u32,
                    data: Some(data),
                };
                send(&piece.frame(Kind::Blocks))?;
                from = first + count;
            }
        }
        send(&self.as_save())?;
        send(&crate::wire::frame(Kind::Whole, self.at.save, &[]))
    }

    /// All of memory and of each disk with its map, for a test to compare.
    #[cfg(test)]
    pub fn all(&self) -> io::Result<All> {
        let read = |file: &Arc<dyn File>| {
            let mut all = vec![0; file.size()? as usize];
            file.read_at(0, &mut all)?;
            io::Result::Ok(all)
        };
        let mut disks = Vec::new();
        for disk in &self.disks {
            disks.push((read(&disk.data)?, disk.bits.clone()));
        }
        Ok(All {
            memory: read(&self.memory)?,
            disks,
            state: self.state.clone(),
        })
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct All {
    pub memory: Vec<u8>,
    /// Each disk's data and map.
    pub disks: Vec<(Vec<u8>, Vec<u64>)>,
    pub state: Vec<u8>,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    /// What a machine is made of comes from a connection: no size in it ends the keeper, or is taken for a smaller one.
    #[test]
    fn a_disk_larger_than_any_is_refused() {
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let place = crate::disk::Dir::new(dir.path().to_owned()).unwrap();
        for sectors in [(1 << 54) - 1, 1 << 55, u64::MAX] {
            let shape = Shape {
                memory: Vec::new(),
                disks: vec![Disk {
                    name: "d".into(),
                    sectors,
                }],
            };
            assert!(Files::create(&place, 1, shape).is_err(), "{sectors}");
        }
    }
}
