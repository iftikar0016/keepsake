//! A request as the machine's ring has it.

use virtio_queue::Queue;
use virtio_queue::QueueT;
use virtio_queue::desc::split::Descriptor;
use vm_memory::{Bytes, GuestAddress, GuestMemoryBackend};

use super::SECTOR;
use crate::vm::memory::GuestMemoryMmap;

const HEADER: u64 = 16;
/// The most one request may move, as the storage server has it.
const LARGEST: u64 = 32 << 20;
const RANGE: usize = 16;
const RANGES_MOST: usize = 16;
const UNMAP: u32 = 1;

pub const IN: u32 = 0;
pub const OUT: u32 = 1;
pub const FLUSH: u32 = 4;
const ID: u32 = 8;
const DISCARD: u32 = 11;
const WRITE_ZEROES: u32 = 13;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Done = 0,
    Failed = 1,
    Unsupported = 2,
}

/// Where a request's data is in the machine's memory, in order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Runs(Vec<(u64, u64)>);

impl Runs {
    pub fn length(&self) -> u64 {
        self.0.iter().map(|(_, length)| length).sum()
    }

    /// The `length` bytes from `from` on, piece by piece: what of them came before, and the piece.
    fn each<E>(
        &self,
        from: u64,
        length: u64,
        mut each: impl FnMut(usize, GuestAddress, usize) -> Result<(), E>,
    ) -> Result<(), E> {
        let (end, mut start, mut done) = (from + length, 0, 0);
        for (at, size) in &self.0 {
            let (first, last) = (from.max(start), end.min(start + size));
            if first < last {
                let piece = (last - first) as usize;
                each(done, GuestAddress(at + (first - start)), piece)?;
                done += piece;
            }
            start += size;
        }
        Ok(())
    }

    pub fn gather(
        &self,
        memory: &GuestMemoryMmap,
        from: u64,
        into: &mut [u8],
    ) -> Result<(), Status> {
        self.each(from, into.len() as u64, |done, at, length| {
            memory.read_slice(&mut into[done..done + length], at)
        })
        .map_err(|_| Status::Failed)
    }

    pub fn scatter(&self, memory: &GuestMemoryMmap, from: u64, data: &[u8]) -> Result<(), Status> {
        self.each(from, data.len() as u64, |done, at, length| {
            memory.write_slice(&data[done..done + length], at)
        })
        .map_err(|_| Status::Failed)
    }

    /// Copies `length` bytes at `at` of `source` straight into the machine's memory.
    pub fn scatter_from(
        &self,
        memory: &GuestMemoryMmap,
        from: u64,
        source: &GuestMemoryMmap,
        at: GuestAddress,
        length: u64,
    ) -> Result<(), Status> {
        self.each(from, length, |done, to, length| {
            // A run may go from one region of the machine's memory into the next.
            let mut moved = 0;
            while moved < length {
                let to = memory.get_slice(GuestAddress(to.0 + moved as u64), length - moved)?;
                let data =
                    source.get_slice(GuestAddress(at.0 + (done + moved) as u64), to.len())?;
                data.copy_to_volatile_slice(to);
                moved += to.len();
            }
            Ok::<_, vm_memory::GuestMemoryError>(())
        })
        .map_err(|_| Status::Failed)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Request {
    In {
        sector: u64,
        data: Runs,
    },
    Out {
        sector: u64,
        data: Runs,
    },
    /// Runs of sectors to be zero, each a sector and a count.
    Zero(Vec<(u64, u64)>),
    /// Answered as it is: how, and how much of the machine's memory was written before the status.
    Answered(Status, u32),
}

pub struct Asked {
    pub request: Request,
    pub status: GuestAddress,
}

/// Reads what a request asks for: `None` for one that has no header the device reads or no status it writes, which is given
/// back with nothing written into the machine.
pub fn read(
    memory: &GuestMemoryMmap,
    chain: &[Descriptor],
    sectors: u64,
    id: &[u8],
) -> Option<Asked> {
    let runs = |written: bool| {
        Runs(
            chain
                .iter()
                .filter(|part| part.is_write_only() == written && part.len() > 0)
                .map(|part| (part.addr().0, u64::from(part.len())))
                .collect(),
        )
    };
    let (mut out, mut into) = (runs(false), runs(true));
    let mut header = [0; HEADER as usize];
    if out.length() < HEADER || chain.first()?.is_write_only() {
        return None;
    }
    out.gather(memory, 0, &mut header).ok()?;
    out.0 = after(&out.0, HEADER);
    let last = into.0.last_mut()?;
    last.1 -= 1;
    let status = GuestAddress(last.0.checked_add(last.1)?);
    memory.address_in_range(status).then_some(())?;
    into.0.retain(|(_, length)| *length > 0);

    let kind = u32::from_le_bytes(*header.first_chunk()?);
    let sector = u64::from_le_bytes(*header.last_chunk()?);
    let fits = |data: &Runs, other: &Runs| {
        let length = data.length();
        other.0.is_empty()
            && length <= LARGEST
            && length.is_multiple_of(SECTOR)
            && sector
                .checked_add(length / SECTOR)
                .is_some_and(|end| end <= sectors)
            && data
                .0
                .iter()
                .all(|(at, length)| at.checked_add(*length).is_some())
    };
    let answered = |status| Request::Answered(status, 0);
    let request = match kind {
        IN if fits(&into, &out) => Request::In { sector, data: into },
        OUT if fits(&out, &into) => Request::Out { sector, data: out },
        IN | OUT => answered(Status::Failed),
        // What is written is in the next save, and nothing the machine says after this answer leaves before two keepers have
        // that save on their disks (rule 2): more than a flush promises.
        FLUSH => answered(Status::Done),
        ID => {
            let length = into.length().min(id.len() as u64) as usize;
            match into.scatter(memory, 0, &id[..length]) {
                Ok(()) if length > 0 => Request::Answered(Status::Done, length as u32),
                _ => answered(Status::Failed),
            }
        }
        DISCARD | WRITE_ZEROES => match ranges(memory, &out, sectors, kind == DISCARD) {
            Ok(ranges) if kind == WRITE_ZEROES => Request::Zero(ranges),
            // A discarded sector may hold anything: it is left as it is, so that no save has to carry it.
            Ok(_) => answered(Status::Done),
            Err(status) => answered(status),
        },
        _ => answered(Status::Unsupported),
    };
    Some(Asked { request, status })
}

fn after(runs: &[(u64, u64)], mut skip: u64) -> Vec<(u64, u64)> {
    let mut left = Vec::with_capacity(runs.len());
    for (at, length) in runs {
        let here = skip.min(*length);
        skip -= here;
        if here < *length {
            left.push((at + here, length - here));
        }
    }
    left
}

fn ranges(
    memory: &GuestMemoryMmap,
    data: &Runs,
    sectors: u64,
    discard: bool,
) -> Result<Vec<(u64, u64)>, Status> {
    let length = usize::try_from(data.length()).map_err(|_| Status::Failed)?;
    if length == 0 || !length.is_multiple_of(RANGE) || length > RANGE * RANGES_MOST {
        return Err(Status::Failed);
    }
    let mut bytes = vec![0; length];
    data.gather(memory, 0, &mut bytes)?;
    let mut ranges = Vec::new();
    for range in bytes.as_chunks::<RANGE>().0 {
        let sector = u64::from_le_bytes(*range.first_chunk().ok_or(Status::Failed)?);
        let [_, _, _, _, _, _, _, _, count @ .., f0, f1, f2, f3] = *range;
        let (count, flags) = (
            u64::from(u32::from_le_bytes(count)),
            u32::from_le_bytes([f0, f1, f2, f3]),
        );
        if sector.checked_add(count).is_none_or(|end| end > sectors) {
            return Err(Status::Failed);
        }
        if flags & !(if discard { 0 } else { UNMAP }) != 0 {
            return Err(Status::Unsupported);
        }
        ranges.push((sector, count));
    }
    Ok(ranges)
}

/// The parts of the request at `head`, taken again from the machine's memory as the ring gave them the first time: at most as
/// many as the ring has places. `None` for what is no chain.
pub fn again(memory: &GuestMemoryMmap, queue: &Queue, head: u16) -> Option<Vec<Descriptor>> {
    let (mut table, mut entries, mut at) = (queue.desc_table(), queue.size(), head);
    let (mut chain, mut indirect) = (Vec::new(), false);
    while at < entries && chain.len() < usize::from(queue.size()) {
        let place = table.checked_add(u64::from(at) * 16)?;
        let part: Descriptor = memory.read_obj(GuestAddress(place)).ok()?;
        if part.refers_to_indirect_table() {
            if indirect || !part.len().is_multiple_of(16) {
                return None;
            }
            (table, entries, at, indirect) =
                (part.addr().0, u16::try_from(part.len() / 16).ok()?, 0, true);
            continue;
        }
        chain.push(part);
        if !part.has_next() {
            return Some(chain);
        }
        at = part.next();
    }
    None
}
