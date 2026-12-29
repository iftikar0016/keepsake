//! A processor read again and again, for the saves of a protected machine: what never changes is read once.

use kvm_bindings::{Msrs, kvm_msr_entry, kvm_xsave};
use kvm_ioctls::VcpuFd;
use zerocopy::{Immutable, IntoBytes};

use super::state::{Host, nmi_cut_short, save_processor};
use crate::proto::saved;

/// The MSRs that only say what the processor can do. Whoever made the machine set them, and its guest cannot: the
/// microcode's revision, the platform's and the architecture's capabilities, those of the performance counters, and what VMX
/// can do. Everything else is read each time: a guest may write it without an exit, and nobody would know.
const FIXED: [std::ops::RangeInclusive<u32>; 5] = [
    0x8b..=0x8b,
    0xce..=0xce,
    0x10a..=0x10a,
    0x345..=0x345,
    0x480..=0x491,
];

/// What of a processor is known since it was first read.
pub struct Known {
    first: saved::Processor,
    /// The MSRs to read again, by their places among those of `first`.
    places: Vec<usize>,
    msrs: Msrs,
}

impl Known {
    fn of(first: saved::Processor) -> anyhow::Result<Self> {
        let places: Vec<usize> = (0..first.msrs.len())
            .filter(|place| {
                let index = first.msrs[*place].index;
                !FIXED.iter().any(|fixed| fixed.contains(&index))
            })
            .collect();
        let entries: Vec<_> = places
            .iter()
            .map(|place| kvm_msr_entry {
                index: first.msrs[*place].index,
                ..Default::default()
            })
            .collect();
        Ok(Self {
            msrs: Msrs::from_entries(&entries).map_err(|error| anyhow::anyhow!("{error:?}"))?,
            places,
            first,
        })
    }
}

/// The bytes up to the last one that is not zero: `whole` puts the zeros back.
fn trimmed<T: IntoBytes + Immutable>(value: &T) -> Vec<u8> {
    let bytes = value.as_bytes();
    let end = bytes
        .iter()
        .rposition(|byte| *byte != 0)
        .map_or(0, |last| last + 1);
    bytes[..end].to_vec()
}

/// The processor's state, as `save_processor` reads it, but for the zeros at the end of its XSAVE area.
pub fn save_again(
    vcpu: &VcpuFd,
    host: &Host,
    known: &mut Option<Known>,
) -> anyhow::Result<saved::Processor> {
    let Some(known) = known else {
        let first = save_processor(vcpu, host)?;
        *known = Some(Known::of(first.clone())?);
        return Ok(first);
    };
    // First: it takes in what other processors sent this one, which changes what the others read.
    let mp_state = vcpu.get_mp_state()?;
    let read = vcpu.get_msrs(&mut known.msrs)?;
    anyhow::ensure!(
        read == known.places.len(),
        "a processor's MSR {:#x} can no longer be read",
        known.msrs.as_slice()[read].index
    );
    for (place, entry) in known.places.iter().zip(known.msrs.as_slice()) {
        known.first.msrs[*place].data = entry.data;
    }
    let mut events = vcpu.get_vcpu_events()?;
    nmi_cut_short(&mut events);
    Ok(saved::Processor {
        cpuid: known.first.cpuid.clone(),
        mp_state: mp_state.as_bytes().to_vec(),
        regs: vcpu.get_regs()?.as_bytes().to_vec(),
        sregs: vcpu.get_sregs()?.as_bytes().to_vec(),
        xsave: trimmed(&vcpu.get_xsave()?),
        xcrs: vcpu.get_xcrs()?.as_bytes().to_vec(),
        debug_regs: vcpu.get_debug_regs()?.as_bytes().to_vec(),
        lapic: vcpu.get_lapic()?.as_bytes().to_vec(),
        msrs: known.first.msrs.clone(),
        events: events.as_bytes().to_vec(),
        tsc_khz: known.first.tsc_khz,
        registers: Vec::new(),
    })
}

/// Puts back the zeros that `save_again` left out.
pub fn whole(processor: &mut saved::Processor) {
    let size = size_of::<kvm_xsave>();
    if processor.xsave.len() < size {
        processor.xsave.resize(size, 0);
    }
}
