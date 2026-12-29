//! What the machine sends: copied out of its memory, answered at once, and put in the outbox.

use std::os::fd::AsRawFd;

use virtio_queue::QueueT;
use virtio_queue::desc::split::Descriptor;
use vm_memory::{GuestMemoryBackend, VolatileSlice};
use vmm_sys_util::eventfd::EventFd;

use super::{LARGEST, Shared, ring, wait};
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::virtio::ring::{Stop, parts, reachable, wrong};

/// The bytes taken before the driver is told of them, and those that may go out do.
const AT_ONCE: usize = 128 << 10;

enum Next {
    /// More waits in the queue.
    More,
    /// The queue is empty, and the driver kicks when it puts more there.
    Empty,
    /// The outbox takes no more.
    Full,
}

pub fn serve(shared: &Shared, pair: usize, memory: &GuestMemoryMmap, stop: &Stop, kick: &EventFd) {
    let wake = &shared.wakes[pair * 2 + 1];
    while !stop.is_set() {
        let (next, held_back) = take(shared, pair, memory, stop);
        // Nothing of the machine's is held any more.
        if !held_back {
            shared.write();
        }
        if matches!(next, Next::More) {
            continue;
        }
        let stuck = shared
            .outbox
            .stuck()
            .and_then(|pair| shared.taps.0.get(pair));
        let [_, kicked, woken, writable] = wait([
            (stop.fd(), libc::POLLIN),
            match next {
                Next::Full => (-1, 0),
                _ => (kick.as_raw_fd(), libc::POLLIN),
            },
            (wake.as_raw_fd(), libc::POLLIN),
            (stuck.map_or(-1, AsRawFd::as_raw_fd), libc::POLLOUT),
        ]);
        if kicked {
            let _ = kick.read();
        }
        if woken {
            let _ = wake.read();
        }
        if writable {
            shared.outbox.unstuck();
            shared.write();
        }
    }
}

/// Takes packets for as long as nobody wants the device shut, up to [`AT_ONCE`] bytes of them; whether they are held back.
fn take(shared: &Shared, pair: usize, memory: &GuestMemoryMmap, stop: &Stop) -> (Next, bool) {
    let mut held = shared.enter(pair * 2 + 1);
    let Some(active) = held.as_mut() else {
        return (Next::Empty, true);
    };
    let queue = &mut active.queue;
    let before = queue.next_used();
    let _ = queue.disable_notification(memory);
    let (mut taken, mut holding, mut free) = (0, false, false);
    let next = loop {
        if stop.is_set() || shared.wanted() || taken >= AT_ONCE {
            break Next::More;
        }
        if shared.outbox.full() {
            break Next::Full;
        }
        if !reachable(queue, memory) {
            break Next::Empty;
        }
        let Some(chain) = queue.pop_descriptor_chain(memory) else {
            if queue.enable_notification(memory).unwrap_or(false) {
                continue;
            }
            break Next::Empty;
        };
        let head = chain.head_index();
        let Some(parts) = parts(chain, queue.size()) else {
            wrong(queue, "a packet links more parts than the queue has places");
            break Next::Empty;
        };
        let packet = copied(memory, &parts);
        if ring::answer(queue, memory, [(head, 0)]).is_err() {
            wrong(queue, "a packet cannot be answered");
            break Next::Empty;
        }
        if let Some(packet) = packet {
            taken += packet.len();
            match shared.outbox.put(pair, packet) {
                true => holding = true,
                false => free = true,
            }
        }
    };
    if ring::wanted(queue, memory, before) {
        active.interrupt.trigger();
    }
    // Before the queue is let go, so that a save that has these packets answers this ring too.
    if holding {
        shared.bell.ring();
    }
    (next, !free)
}

/// The packet in these parts of the machine's memory; `None` for one no network takes.
pub(super) fn copied(memory: &GuestMemoryMmap, parts: &[Descriptor]) -> Option<Vec<u8>> {
    let total = parts.iter().try_fold(0usize, |total, part| {
        total.checked_add(usize::try_from(part.len()).ok()?)
    })?;
    if total > LARGEST || parts.iter().any(|part| part.is_write_only()) {
        return None;
    }
    let mut packet = Vec::with_capacity(total);
    for part in parts {
        for from in GuestMemoryBackend::get_slices(memory, part.addr(), part.len() as usize) {
            let from = from.ok()?;
            let room = &mut packet.spare_capacity_mut()[..from.len()];
            // SAFETY: the room is this vector's own and as long as is said. It is only written, whole, before it counts as set.
            unsafe {
                from.copy_to_volatile_slice(VolatileSlice::new(
                    room.as_mut_ptr().cast(),
                    room.len(),
                ));
                packet.set_len(packet.len() + from.len());
            }
        }
    }
    Some(packet)
}
