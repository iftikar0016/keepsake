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

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use kvm_bindings::KVM_MAX_CPUID_ENTRIES;
    use kvm_ioctls::Kvm;

    use super::*;

    fn processor(kvm: &Kvm) -> (kvm_ioctls::VmFd, VcpuFd, Host) {
        let vm = super::super::machine_for_tests();
        let vcpu = vm.create_vcpu(0).expect("a processor");
        let shown = kvm
            .get_supported_cpuid(KVM_MAX_CPUID_ENTRIES)
            .expect("a CPUID");
        vcpu.set_cpuid2(&shown).expect("its CPUID");
        (vm, vcpu, Host::new(kvm).expect("the host"))
    }

    /// What is left out as fixed must be all that a second reading does not have to read: the two agree.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn a_processor_read_again_is_as_one_read_whole() {
        let kvm = Kvm::new().expect("KVM");
        let (_vm, vcpu, host) = processor(&kvm);
        let mut known = None;
        save_again(&vcpu, &host, &mut known).expect("read");
        let mut regs = vcpu.get_regs().expect("registers");
        regs.rbx = 7;
        vcpu.set_regs(&regs).expect("set");
        let star = Msrs::from_entries(&[kvm_msr_entry {
            index: 0xc000_0081,
            data: 0x1234,
            ..Default::default()
        }])
        .expect("an MSR");
        assert_eq!(vcpu.set_msrs(&star).expect("set"), 1);
        let mut again = save_again(&vcpu, &host, &mut known).expect("read again");
        whole(&mut again);
        let mut first = save_processor(&vcpu, &host).expect("read whole");
        // The TSC, and Hyper-V's counts of the time and of how long the processor ran, go on by themselves.
        for processor in [&mut again, &mut first] {
            processor
                .msrs
                .retain(|msr| ![0x10, 0x4000_0010, 0x4000_0020].contains(&msr.index));
        }
        assert_eq!(again, first);
    }

    /// Not a check: says what each part of a reading takes, for whoever wants it faster.
    #[test]
    #[ignore = "needs /dev/kvm"]
    fn what_reading_a_processor_takes() {
        let kvm = Kvm::new().expect("KVM");
        let (vm, vcpu, host) = processor(&kvm);
        let mut known = None;
        save_again(&vcpu, &host, &mut known).expect("read");
        let time = |name: &str, read: &mut dyn FnMut()| {
            let began = Instant::now();
            (0..1000).for_each(|_| read());
            println!("{name}: {:.1} us", began.elapsed().as_secs_f64() * 1e3);
        };
        time("all", &mut || {
            save_again(&vcpu, &host, &mut known).expect("read");
        });
        time("mp_state", &mut || {
            let _ = vcpu.get_mp_state();
        });
        time("regs", &mut || {
            let _ = vcpu.get_regs();
        });
        time("sregs", &mut || {
            let _ = vcpu.get_sregs();
        });
        time("xsave", &mut || {
            let _ = vcpu.get_xsave();
        });
        time("xcrs", &mut || {
            let _ = vcpu.get_xcrs();
        });
        time("debug_regs", &mut || {
            let _ = vcpu.get_debug_regs();
        });
        time("lapic", &mut || {
            let _ = vcpu.get_lapic();
        });
        time("events", &mut || {
            let _ = vcpu.get_vcpu_events();
        });
        time("clock", &mut || {
            let _ = vm.get_clock();
        });
        time("chips", &mut || {
            drop(super::super::chips_early(&vm, &super::super::Irqchip))
        });
        let first = &known.as_ref().expect("known").first;
        let mut costs: Vec<(f64, u32)> = first
            .msrs
            .iter()
            .map(|msr| {
                let mut one = Msrs::from_entries(&[kvm_msr_entry {
                    index: msr.index,
                    ..Default::default()
                }])
                .expect("an MSR");
                let began = Instant::now();
                for _ in 0..200 {
                    let _ = vcpu.get_msrs(&mut one);
                }
                (began.elapsed().as_secs_f64() * 1e6 / 200.0, msr.index)
            })
            .collect();
        costs.sort_by(|a, b| b.0.total_cmp(&a.0));
        println!("{} MSRs, the dearest:", costs.len());
        for (us, index) in costs.iter().take(12) {
            println!("  {index:#x}: {us:.2} us");
        }
        println!("  the cheapest: {:.2} us", costs[costs.len() - 1].0);
        println!(
            "{:x?}",
            first.msrs.iter().map(|msr| msr.index).collect::<Vec<_>>()
        );
    }
}
