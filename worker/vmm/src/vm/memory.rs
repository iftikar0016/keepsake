use std::fs::File;
use std::os::fd::{AsRawFd, FromRawFd};
use std::sync::Arc;

use anyhow::Context;
use kvm_bindings::kvm_userspace_memory_region;
use kvm_ioctls::VmFd;
use vhost::VhostUserMemoryRegionInfo;
use virtax_host_module::{Memory, MemoryName};
use vm_memory::mmap::MmapRegion;
use vm_memory::{FileOffset, GuestAddress, GuestMemoryBackend, GuestMemoryRegion, GuestRegionMmap};

use super::arch::{self, Stretch};
use super::marks::Marks;
use super::virtio::mem::{BLOCK, Region};
use crate::assets::Mapping;

/// A machine's memory as its monitor maps it. Each page the monitor itself writes is marked in its region's bitmap: KVM's
/// log of written pages has only what the processors write, and a save of a protected machine needs both. Whoever writes
/// through a plain pointer marks what it wrote (`VolatileSlice::bitmap`).
pub type GuestMemoryMmap = vm_memory::GuestMemoryMmap<Marks>;

#[derive(Clone)]
pub enum Backing {
    Plain,
    Module(MemoryName),
    /// The host module's, open already: whatever its name stands for later, it is this one.
    Open(Arc<Memory>),
    File(Arc<File>),
}

impl Backing {
    pub fn keeps_contents(&self) -> bool {
        match self {
            Self::Plain => false,
            Self::Module(_) | Self::Open(_) | Self::File(_) => true,
        }
    }

    /// The same, opened now if it was only named. The host module takes no memory away that somebody has open.
    pub fn opened(self) -> anyhow::Result<Self> {
        Ok(match self {
            Self::Module(name) => Self::Open(Arc::new(module(&name)?)),
            other => other,
        })
    }
}

pub fn plain(size: u64) -> anyhow::Result<File> {
    // SAFETY: the name is a valid C string and memfd_create takes no other pointer.
    let fd = unsafe { libc::memfd_create(c"virtax-memory".as_ptr(), libc::MFD_CLOEXEC) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error()).context("cannot make the machine's memory");
    }
    // SAFETY: memfd_create returned a new descriptor that nothing else owns.
    let file = unsafe { File::from_raw_fd(fd) };
    file.set_len(size)
        .context("cannot size the machine's memory")?;
    Ok(file)
}

const PAGE: u64 = 4096;

pub enum Giver {
    Punch(Arc<File>),
    Release(Arc<Memory>),
}

impl Giver {
    /// Seals the memory taken from the host module, so that nothing more is
    /// laid into it while the machine runs: returns once no write into it is
    /// in flight. Sealing again changes nothing; a memory not of the module
    /// has nothing to seal.
    pub fn seal(&self) -> anyhow::Result<()> {
        if let Self::Release(memory) = self {
            memory
                .seal()
                .context("the machine's memory cannot be sealed before it runs")?;
        }
        Ok(())
    }

    /// Gives back the whole pages within `length` bytes at `offset`, rounded
    /// inward: a page the range covers only in part keeps its bytes. How
    /// many bytes were given back.
    pub fn give_back(&self, offset: u64, length: u64) -> u64 {
        match self {
            Self::Punch(file) => {
                let first = offset.div_ceil(PAGE) * PAGE;
                let end = offset.saturating_add(length) / PAGE * PAGE;
                if end <= first {
                    return 0;
                }
                let length = end - first;
                let (Ok(start), Ok(size)) = (i64::try_from(first), i64::try_from(length)) else {
                    return 0;
                };
                // SAFETY: fallocate takes an open descriptor and plain numbers.
                let done = unsafe {
                    libc::fallocate(
                        file.as_raw_fd(),
                        libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                        start,
                        size,
                    )
                };
                if done == 0 {
                    length
                } else {
                    tracing::warn!(error = %std::io::Error::last_os_error(), "cannot give memory back to the host");
                    0
                }
            }
            Self::Release(memory) => {
                let first = offset.div_ceil(PAGE);
                let end = offset.saturating_add(length) / PAGE;
                if end <= first {
                    return 0;
                }
                match memory.release(first, end - first) {
                    Ok(pages) => pages * PAGE,
                    Err(error) => {
                        tracing::warn!(%error, "the host module cannot take memory back");
                        0
                    }
                }
            }
        }
    }
}

/// Takes the memory from the host module: open on a module of ABI 2 or
/// later, so that the worker may go on laying the machine's memory into it
/// with write() until the machine first runs ([`Giver::seal`]); plainly,
/// sealed at once, on a module of ABI 1.
fn module(name: &MemoryName) -> anyhow::Result<Memory> {
    let open = matches!(virtax_host_module::module_abi(), Ok(Some(abi)) if abi >= 2);
    let taken = match open {
        true => Memory::take_open(name),
        false => Memory::take(name),
    };
    taken
        .with_context(|| format!("cannot reach the host module for the memory {name}"))?
        .map_err(|missing| anyhow::anyhow!("the host module has no memory {}", missing.memory))
}

pub struct Made {
    pub guest: GuestMemoryMmap,
    pub growth: Option<Region>,
    pub giver: Arc<Giver>,
}

pub fn make(backing: &Backing, size: u64, more: u64) -> anyhow::Result<Made> {
    let mut more = more;
    let whole = size + more;
    let backing = backing.clone().opened()?;
    let (file, giver) = match &backing {
        Backing::Plain => {
            let file = Arc::new(plain(whole)?);
            (file.clone(), Giver::Punch(file))
        }
        Backing::Module(name) => anyhow::bail!("the memory {name} is not open"),
        Backing::Open(memory) => {
            let held = memory.size().0;
            anyhow::ensure!(
                held >= size,
                "the memory holds {held} bytes, less than the machine's {size}"
            );
            more = more.min((held - size) / BLOCK * BLOCK);
            let file = memory.file().try_clone()?;
            (Arc::new(file), Giver::Release(memory.clone()))
        }
        Backing::File(file) => {
            let length = file.metadata()?.len();
            anyhow::ensure!(
                length >= whole,
                "the memory's file holds {length} bytes, less than the machine's {whole}"
            );
            (file.clone(), Giver::Punch(file.clone()))
        }
    };
    let giver = Arc::new(giver);
    let growth = (more > 0).then(|| Region {
        at: arch::growth(size),
        size: more,
        file: file.clone(),
        offset: size,
        giver: giver.clone(),
    });
    let stretches = arch::ram(size)
        .into_iter()
        .chain(growth.as_ref().map(|growth| Stretch {
            at: growth.at,
            size: growth.size,
            offset: growth.offset,
        }));
    let regions = stretches
        .map(|Stretch { at, size, offset }| {
            let mapping = MmapRegion::from_file(
                FileOffset::from_arc(file.clone(), offset),
                usize::try_from(size)?,
            )?;
            GuestRegionMmap::new(mapping, GuestAddress(at))
                .context("a stretch of memory does not fit its place")
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    Ok(Made {
        guest: GuestMemoryMmap::from_regions(regions)?,
        growth,
        giver,
    })
}

pub fn register(vm: &VmFd, memory: &GuestMemoryMmap) -> anyhow::Result<()> {
    for (slot, region) in memory.iter().enumerate() {
        let entry = kvm_userspace_memory_region {
            slot: u32::try_from(slot)?,
            flags: 0,
            guest_phys_addr: region.start_addr().0,
            memory_size: region.len(),
            userspace_addr: region.as_ptr().addr() as u64,
        };
        // SAFETY: the region is a live mapping of memory held by the machine for as long as the VM exists.
        unsafe { vm.set_user_memory_region(entry) }?;
    }
    Ok(())
}

pub struct Shown {
    _mapping: Arc<Mapping>,
}

pub fn show_readonly(
    vm: &VmFd,
    slot: u32,
    mapping: Arc<Mapping>,
    at: u64,
) -> anyhow::Result<Shown> {
    let entry = kvm_userspace_memory_region {
        slot,
        flags: kvm_bindings::KVM_MEM_READONLY,
        guest_phys_addr: at,
        memory_size: mapping.bytes(),
        userspace_addr: mapping.address().addr() as u64,
    };
    // SAFETY: the mapping is kept in Shown, which the machine holds for as long as the VM exists.
    unsafe { vm.set_user_memory_region(entry) }?;
    Ok(Shown { _mapping: mapping })
}

pub fn shared(memory: &GuestMemoryMmap) -> Vec<VhostUserMemoryRegionInfo> {
    memory
        .iter()
        .filter_map(|region| {
            let file = region.file_offset()?;
            Some(VhostUserMemoryRegionInfo {
                guest_phys_addr: region.start_addr().0,
                memory_size: region.len(),
                userspace_addr: region.as_ptr().addr() as u64,
                mmap_offset: file.start(),
                mmap_handle: file.file().as_raw_fd(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use virtax_host_module::{Control, MemoryLayerName};
    use virtax_machine::Bytes as Size;
    use vm_memory::Bytes;

    use super::*;

    /// Opened under a name, it is that memory whatever has the name when the machine is built, and is not taken away meanwhile.
    #[test]
    #[ignore = "needs virtax's host module"]
    fn a_memory_that_is_open_is_never_another_of_its_name() {
        const SIZE: u64 = 16 << 20;
        let Ok(control) = Control::open() else {
            return crate::lacking::lacks("virtax's host module is not loaded");
        };
        let named = |what: &str| format!("virtax-try-{what}-{}", std::process::id());
        let region = |what: &str| {
            let own = MemoryLayerName::try_from(named(what)).unwrap();
            control.create(Size(SIZE), &[], &own).unwrap().unwrap()
        };
        let (first, second) = (region("first"), region("second"));
        let name = MemoryName::try_from(named("name")).unwrap();
        control.map(&first.name, &name, Size(0)).unwrap().unwrap();
        let open = Backing::Module(name.clone()).opened().unwrap();
        assert!(control.remove(&first.name).unwrap().is_err(), "it is open");
        let _ = control.map(&second.name, &name, Size(0));
        let made = make(&open, SIZE, 0).unwrap();
        made.guest.write_slice(b"older", GuestAddress(0)).unwrap();

        let also = MemoryName::try_from(named("also")).unwrap();
        control.map(&second.name, &also, Size(0)).unwrap().unwrap();
        let other = make(&Backing::Module(also), SIZE, 0).unwrap();
        let mut read = [1; 5];
        other.guest.read_slice(&mut read, GuestAddress(0)).unwrap();
        assert_eq!(read, [0; 5], "the other one stays as it was");
        drop((made, open, other));
        for region in [first, second] {
            control.remove(&region.name).unwrap().unwrap();
        }
    }
}
