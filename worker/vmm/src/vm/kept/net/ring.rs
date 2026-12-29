//! Answers on a queue's used ring, several requests at once: a packet that fills several of the driver's buffers is seen by
//! the driver whole or not at all.

use std::sync::atomic::{Ordering, fence};

use virtio_queue::{Queue, QueueT};
use vm_memory::{Bytes, GuestAddress, GuestMemoryError};

use crate::vm::memory::GuestMemoryMmap;

/// Tells the driver that the requests with these first descriptors are done, with so many bytes written into each.
pub fn answer(
    queue: &mut Queue,
    memory: &GuestMemoryMmap,
    done: impl IntoIterator<Item = (u16, u32)>,
) -> Result<(), GuestMemoryError> {
    // A queue is only started when each of its parts lies whole in the machine's memory: no sum here can wrap.
    let ring = queue.used_ring();
    let mut next = queue.next_used();
    for (head, length) in done {
        let at = ring + 4 + 8 * u64::from(next % queue.size());
        let element = u64::from(head) | u64::from(length) << 32;
        memory.write_obj(element.to_le(), GuestAddress(at))?;
        next = next.wrapping_add(1);
    }
    memory.store(next.to_le(), GuestAddress(ring + 2), Ordering::Release)?;
    queue.set_next_used(next);
    Ok(())
}

/// Whether the driver wants an interrupt for what was answered since the queue's next answer was `before`.
pub fn wanted(queue: &Queue, memory: &GuestMemoryMmap, before: u16) -> bool {
    let next = queue.next_used();
    if next == before {
        return false;
    }
    // The answers are there to see before it is read what the driver asks for.
    fence(Ordering::SeqCst);
    let ring = queue.avail_ring();
    let read = |at: u64| {
        memory
            .load::<u16>(GuestAddress(at), Ordering::Relaxed)
            .map(u16::from_le)
    };
    if queue.event_idx_enabled() {
        read(ring + 4 + 2 * u64::from(queue.size())).map_or(true, |event| {
            next.wrapping_sub(event).wrapping_sub(1) < next.wrapping_sub(before)
        })
    } else {
        read(ring).map_or(true, |flags| flags & 1 == 0)
    }
}
