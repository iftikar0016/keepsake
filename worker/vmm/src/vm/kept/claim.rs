//! What a machine goes on from: the directory in which its server's keeper laid down the newest save.

use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Context;
use vm_memory::{GuestMemoryBackend, GuestMemoryRegion};

use super::copy::Copy;
use crate::proto::saved;
use crate::vm::memory::GuestMemoryMmap;

/// How much of the memory a thread looks at at a time.
const PIECE: usize = 256 << 10;
const PAGE: usize = 4096;
static ZEROS: [u8; PAGE] = [0; PAGE];
/// More than these only wait for the memory itself.
const THREADS: usize = 8;

pub struct Claim {
    dir: PathBuf,
    /// Whether this vmm tried before to have the machine ready, so that its memory may hold something of it.
    pub after_a_try: bool,
}

impl Claim {
    pub fn new(from: &str) -> Self {
        Self {
            dir: PathBuf::from(from),
            after_a_try: false,
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }

    pub fn state(&self) -> anyhow::Result<saved::State> {
        let path = self.path("state");
        let bytes =
            std::fs::read(&path).with_context(|| format!("cannot read {}", path.display()))?;
        let mut state = <saved::State as prost::Message>::decode(&bytes[..])
            .with_context(|| format!("{} is not a machine's state", path.display()))?;
        super::state::whole(&mut state);
        Ok(state)
    }

    /// What disk `number` was told to write, and the map of it.
    pub fn disk(&self, number: usize) -> (PathBuf, PathBuf) {
        (
            self.path(&format!("disk-{number}")),
            self.path(&format!("disk-{number}.map")),
        )
    }

    /// The packets of the last saves, those of each net in its place, oldest first.
    pub fn packets(&self, nets: usize) -> anyhow::Result<Vec<Vec<Vec<u8>>>> {
        let path = self.path("packets");
        let bytes =
            std::fs::read(&path).with_context(|| format!("cannot read {}", path.display()))?;
        packets(&bytes, nets).with_context(|| format!("{} is broken", path.display()))
    }

    /// The machine's memory: as of the claimed save until the first save of whoever goes on.
    pub fn memory(&self) -> anyhow::Result<File> {
        let path = self.path("memory");
        File::open(&path).with_context(|| format!("cannot open {}", path.display()))
    }

    /// Fills the machine's memory, which is all zeros. The pages are not marked as written: the keepers have them. How many
    /// bytes are on pages that are not zeros.
    pub fn fill(&self, guest: &GuestMemoryMmap) -> anyhow::Result<u64> {
        fill(&self.memory()?, guest)
    }
}

fn fill(file: &File, guest: &GuestMemoryMmap) -> anyhow::Result<u64> {
    let mut copy = Copy::new(guest);
    copy.read(file, u64::MAX)?;
    Ok(copy.bytes())
}

fn packets(mut bytes: &[u8], nets: usize) -> anyhow::Result<Vec<Vec<Vec<u8>>>> {
    let mut packets = vec![Vec::new(); nets];
    while !bytes.is_empty() {
        let (head, rest) = bytes
            .split_first_chunk::<8>()
            .context("a packet's head is cut off")?;
        let [a, b, c, d, net, high, _, _] = *head;
        let length = usize::try_from(u32::from_le_bytes([a, b, c, d]))?;
        let net = usize::from(u16::from_le_bytes([net, high]));
        let (data, rest) = rest
            .split_at_checked(length)
            .context("a packet is cut off")?;
        packets
            .get_mut(net)
            .with_context(|| format!("a packet is of net {net}, and the machine has {nets}"))?
            .push(data.to_vec());
        bytes = rest;
    }
    Ok(packets)
}

/// Makes a machine's memory zeros again, whatever an earlier run left there. For the host module's memory, given back before:
/// what is not zeros then is of a layer below, and reading what is takes no memory.
pub fn wipe(guest: &GuestMemoryMmap) {
    let next = AtomicUsize::new(0);
    let pieces: Vec<(usize, usize)> = guest
        .iter()
        .flat_map(|region| {
            let (start, size) = (region.as_ptr().addr(), region.len() as usize);
            (0..size)
                .step_by(PIECE)
                .map(move |at| (start + at, PIECE.min(size - at)))
        })
        .collect();
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    std::thread::scope(|scope| {
        for _ in 0..threads.min(THREADS) {
            scope.spawn(|| {
                while let Some(&(at, size)) = pieces.get(next.fetch_add(1, Ordering::Relaxed)) {
                    // SAFETY: the piece lies within a region mapped as long as `guest` lives, is this thread's alone, and
                    // nothing else touches the memory of a machine that is only being built.
                    let piece = unsafe {
                        std::slice::from_raw_parts_mut(
                            std::ptr::with_exposed_provenance_mut::<u8>(at),
                            size,
                        )
                    };
                    for page in piece.chunks_mut(PAGE) {
                        if *page != ZEROS[..page.len()] {
                            page.fill(0);
                        }
                    }
                }
            });
        }
    });
}

#[cfg(test)]
mod tests {
    use vm_memory::bitmap::Bitmap;
    use vm_memory::{Bytes, GuestAddress};

    use super::*;

    #[test]
    fn memory_comes_back_as_it_was_and_unmarked_and_goes_when_it_is_wiped() {
        let (low, high) = ((1 << 20) + PAGE, 3 * PAGE);
        let guest =
            GuestMemoryMmap::from_ranges(&[(GuestAddress(0), low), (GuestAddress(1 << 30), high)])
                .unwrap();
        let mut memory = vec![0u8; low + high];
        for at in [0, 5000, PIECE - 1, low - 1, low, low + high - 1] {
            memory[at] = 1 + (at % 200) as u8;
        }
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), &memory).unwrap();
        assert_eq!(fill(file.as_file(), &guest).unwrap(), 6 * PAGE as u64);
        let read = || {
            let mut read = vec![0u8; low + high];
            let (first, second) = read.split_at_mut(low);
            guest.read_slice(first, GuestAddress(0)).unwrap();
            guest.read_slice(second, GuestAddress(1 << 30)).unwrap();
            read
        };
        assert!(read() == memory);
        for region in guest.iter() {
            assert!(
                (0..region.len() as usize)
                    .step_by(PAGE)
                    .all(|at| !region.bitmap().dirty_at(at))
            );
        }
        wipe(&guest);
        assert!(read().iter().all(|byte| *byte == 0));
        std::fs::write(file.path(), &memory[1..]).unwrap();
        assert!(fill(file.as_file(), &guest).is_err(), "of another size");
    }

    #[test]
    fn packets_go_to_their_nets_in_order_and_a_cut_off_one_is_refused() {
        let mut bytes = Vec::new();
        for (net, data) in [(1u16, &b"one"[..]), (0, b""), (1, b"three")] {
            bytes.extend_from_slice(&(data.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&net.to_le_bytes());
            bytes.extend_from_slice(&[0; 2]);
            bytes.extend_from_slice(data);
        }
        assert_eq!(
            packets(&bytes, 2).unwrap(),
            vec![vec![b"".to_vec()], vec![b"one".to_vec(), b"three".to_vec()]]
        );
        assert!(packets(&bytes, 1).is_err());
        assert!(packets(&bytes[..bytes.len() - 1], 2).is_err());
    }

    /// Not a check of anything: says how long 1 GiB takes, none of it zeros.
    #[test]
    #[ignore = "a measurement"]
    fn how_long_a_gibibyte_takes() {
        let backing = crate::vm::memory::Backing::Plain;
        let made = crate::vm::memory::make(&backing, 1 << 30, 0).unwrap();
        let file = tempfile::NamedTempFile::new_in("/dev/shm").unwrap();
        std::fs::write(file.path(), vec![1u8; 1 << 30]).unwrap();
        let began = std::time::Instant::now();
        assert_eq!(fill(file.as_file(), &made.guest).unwrap(), 1 << 30);
        println!("1 GiB is taken in after {:?}", began.elapsed());
    }
}
