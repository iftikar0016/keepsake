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
/// written already.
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
