//! A save of a protected machine as the state of a point: one that any machine is started from.

use anyhow::Context;

use crate::proto::saved;
use crate::vm::{Shape, arch};

/// What `Vm::save` would have said of the machine at that save.
pub struct Ordinary {
    /// As a vmm answers a `SaveRequest`.
    pub state: Vec<u8>,
    /// What else is to be in the machine's memory: where, counted through all of it as the module has it, and what.
    pub memory: Vec<(u64, [u8; 2])>,
}

/// From the state in a save. A machine that is paused has no request under way, and its state has no place for one: those that
/// a disk had taken and not answered are put back into its queue, before those it had not taken. Done again, they write what is
/// written already. The queue begins at as many as were answered then, which is where a storage server takes it up. What is in
/// the ring there now may be another request, where some were answered before older ones.
pub fn ordinary(kept: &[u8]) -> anyhow::Result<Ordinary> {
    let mut state =
        <saved::State as prost::Message>::decode(kept).context("it is not a machine's state")?;
    super::state::whole(&mut state);
    let room = Shape::of_state(&state)?.room.memory;
    let mut stretches: Vec<(u64, u64, u64)> = arch::ram(state.memory)
        .into_iter()
        .map(|stretch| (stretch.at, stretch.size, stretch.offset))
        .collect();
    stretches.push((arch::growth(state.memory), room, state.memory));
    let place = |at: u64| {
        let mut stretches = stretches.iter();
        stretches
            .find(|(from, size, _)| at >= *from && at - from + 2 <= *size)
            .map(|(from, _, offset)| at - from + offset)
            .context("a queue lies outside of the machine's memory")
    };
    let mut memory = Vec::new();
    let queues = state
        .devices
        .iter_mut()
        .filter_map(|device| device.transport.as_mut())
        .flat_map(|transport| &mut transport.queues);
    for queue in queues {
        let back = std::mem::take(&mut queue.under_way);
        if back.is_empty() {
            continue;
        }
        let position = queue.position.as_mut();
        let position = position.context("a queue without a position has requests under way")?;
        let size = u16::try_from(queue.size)?;
        anyhow::ensure!(
            size.is_power_of_two() && back.len() <= usize::from(size),
            "a queue has more requests under way than it holds"
        );
        // The entries that the device took are the driver's to write again only once their requests are answered, so there are
        // as many that nobody reads any more.
        let mut next = u16::try_from(position.next_avail)?.wrapping_sub(back.len() as u16);
        position.next_avail = next.into();
        for head in back {
            let entry = queue.avail + 4 + 2 * u64::from(next % size);
            memory.push((place(entry)?, u16::try_from(head)?.to_le_bytes()));
            next = next.wrapping_add(1);
        }
    }
    Ok(Ordinary {
        state: crate::saved::encode(&state),
        memory,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a_queue(at: u64, next_avail: u32, under_way: &[u32]) -> saved::Queue {
        saved::Queue {
            size: 8,
            avail: at,
            position: Some(saved::Position {
                next_avail,
                next_used: next_avail.wrapping_sub(under_way.len() as u32) & 0xffff,
            }),
            under_way: under_way.to_vec(),
            ..Default::default()
        }
    }

    fn a_save(queues: Vec<saved::Queue>, memory: u64) -> Vec<u8> {
        let transport = Some(saved::Transport {
            queues,
            ..Default::default()
        });
        let state = saved::State {
            cpus: 1,
            possible: 1,
            memory,
            devices: vec![saved::Device {
                transport,
                ..Default::default()
            }],
            ..Default::default()
        };
        prost::Message::encode_to_vec(&state)
    }

    /// Whatever order they were answered in, what is left is taken again, each once, and the queue begins where it was used up
    /// to.
    #[test]
    fn what_was_under_way_is_in_the_queue_again() {
        let queues = vec![
            a_queue(0x1000, 5, &[7, 2]),
            a_queue(0x2000, 9, &[]),
            // Past the end of the ring, and of its count.
            a_queue(0x3000, 1, &[4, 6, 1]),
        ];
        let ordinary = ordinary(&a_save(queues, 64 << 20)).unwrap();
        let wants = [
            (0x1000 + 4 + 2 * 3, 7u16),
            (0x1000 + 4 + 2 * 4, 2),
            (0x3000 + 4 + 2 * 6, 4),
            (0x3000 + 4 + 2 * 7, 6),
            (0x3000 + 4, 1),
        ];
        assert_eq!(
            ordinary.memory,
            wants.map(|(at, head)| (at, head.to_le_bytes()))
        );
        let state = crate::saved::decode(&ordinary.state).unwrap();
        let queues = &state.devices[0].transport.as_ref().unwrap().queues;
        let begins = |queue: &saved::Queue| (queue.position.unwrap(), queue.under_way.len());
        for (queue, at) in queues.iter().zip([3, 9, 65534]) {
            let (position, under_way) = begins(queue);
            assert_eq!(
                (position.next_avail, position.next_used, under_way),
                (at, at, 0)
            );
        }
    }

    #[test]
    fn a_queue_that_is_nowhere_is_refused() {
        for queue in [
            a_queue(1 << 40, 5, &[1]),
            a_queue((64 << 20) - 5, 1, &[1]),
            a_queue(0x1000, 5, &[1; 9]),
        ] {
            assert!(ordinary(&a_save(vec![queue], 64 << 20)).is_err());
        }
    }
}
