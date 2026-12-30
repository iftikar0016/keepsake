//! Points of a protected machine's past: made of what its keeper hands out, while the machine runs on.

use virtax_vmm::proto::saved;

use super::*;
use crate::state::{Kept as Of, Layer, LayerIs, Volume};

/// What a keeper hands out of machine "m": two pages of its memory, one disk, and a state with a request under way.
fn hand_out(three: &Three) -> PathBuf {
    let dir = three.keepers.dir.join("moment");
    std::fs::create_dir_all(&dir).unwrap();
    let mut memory = vec![0; 3 * 4096];
    memory[..4].copy_from_slice(b"page");
    memory[8192..8195].copy_from_slice(b"two");
    std::fs::write(dir.join("memory"), memory).unwrap();
    std::fs::write(dir.join("disk-0"), vec![7; 4096]).unwrap();
    std::fs::write(dir.join("disk-0.map"), 1u64.to_le_bytes()).unwrap();
    let queue = saved::Queue {
        size: 8,
        avail: 4096,
        position: Some(saved::Position {
            next_avail: 1,
            next_used: 0,
        }),
        under_way: vec![5, 3],
        ..Default::default()
    };
    let state = saved::State {
        cpus: 1,
        possible: 1,
        memory: 64 * MIB,
        devices: vec![saved::Device {
            transport: Some(saved::Transport {
                queues: vec![queue],
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    std::fs::write(dir.join("state"), prost::Message::encode_to_vec(&state)).unwrap();
    dir
}

/// As the cluster notes a capture of machine "m" as it was at `until`.
fn asks(three: &Three, until: Option<u64>) {
    let shape = three.m();
    three
        .local
        .change(|state| {
            let source = state.volumes[&VolumeName::from("m.root")].clone();
            let mut frozen = source.frozen;
            frozen.push(LayerName::from("p.written"));
            let layer = Layer {
                is: LayerIs::Frozen { whole: false },
                segments: Vec::new(),
            };
            state.layers.insert(LayerName::from("p.written"), layer);
            let volume = Volume {
                frozen,
                live: None,
                open: None,
                held: None,
                left: None,
                ..source
            };
            state.volumes.insert(VolumeName::from("p.root"), volume);
            let point = Point {
                of: MachineId::from("m"),
                kept: Of::Moment(until),
                shape: shape.shape,
                boot: shape.boot,
                taken: None,
                kept_in_pool: false,
                segments: Vec::new(),
                disks: vec![Disk {
                    name: "root".into(),
                    volume: "p.root".into(),
                }],
                blocks: Vec::new(),
                ready: false,
                failed: false,
            };
            state.points.insert(PointId::from("p"), point);
        })
        .unwrap();
}

fn p(three: &Three) -> Point {
    three.local.state().points[&PointId::from("p")].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_machine_wrote_is_frozen_before_its_disks_stand_still_and_never_after() {
    let three = Three::new().await;
    let before = three.local.state().volumes[&VolumeName::from("m.root")].clone();
    three.sides[0]
        .here
        .lock()
        .unwrap()
        .written
        .insert(String::from("m.root"));
    three.protect();
    three
        .until("it is protected", |three| three.term() > 0)
        .await;
    let state = three.local.state();
    let now = &state.volumes[&VolumeName::from("m.root")];
    assert_eq!(now.frozen.last(), before.live.as_ref());
    assert_ne!(now.live, before.live);
    let ends = three.m().protected.unwrap().volumes;
    assert_eq!(Some(&ends[0].1.layer), now.live.as_ref());
    assert!(
        now.frozen
            .iter()
            .all(|layer| state.layers[layer].is_whole())
    );
    assert_eq!(three.sides[0].here.lock().unwrap().freezes, 1);
    three.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_point_of_the_past_is_made_while_the_machine_runs_on_and_leaves_nothing_behind() {
    let three = Three::protected().await;
    hand_out(&three);
    let (volumes, vmm) = (
        three.local.state().volumes.clone(),
        three.sides[0].vmms("m"),
    );
    let orders = three.sides[0].disk_orders();
    let regions = three.sides[0].memory.0.lock().unwrap().regions.len();
    asks(&three, Some(5));
    three
        .until("the point is in the pool", |three| {
            assert!(!p(three).failed);
            p(three).kept_in_pool
        })
        .await;
    let taken = p(&three).taken.unwrap();
    assert_eq!(taken.tops[&"root".into()], "p.written".into());
    let [region] = &taken.memory[..] else {
        panic!("{:?}", taken.memory)
    };
    assert_eq!(
        (region.at, region.size, region.layers.len()),
        (0, 64 * MIB, 1)
    );
    // A machine can be started from it: the memory is known as the one of the point's machine.
    let started = super::super::super::one_per_place(&"m".into(), taken.memory.clone());
    assert_eq!(started, Ok((taken.memory.clone(), Vec::new())));
    let state = three.local.state();
    assert!(state.layers[&LayerName::from("p.written")].is_whole());
    let kept = three.sides[0].storage.kept.lock().unwrap().clone();
    let kept = virtax_vmm::saved::decode(&kept["p"]).unwrap();
    let queue = &kept.devices[0].transport.as_ref().unwrap().queues[0];
    assert!(
        queue.under_way.is_empty(),
        "no other machine knows of those"
    );
    assert_eq!(
        queue.position.unwrap().next_avail,
        65535,
        "two are to be taken again"
    );
    let asked = three.keepers.has.lock().unwrap().asked.clone();
    let moments = asked
        .iter()
        .filter(|(_, ask)| matches!(ask, Ask::Moment { .. }));
    assert_eq!(moments.count(), 1);

    // The machine and its disk are as they were.
    three
        .until("nothing is left of what it was made in", |three| {
            let shared = three.sides[0].shared.as_ref().unwrap();
            let is_held = lock(&shared.held).0.contains_key(&MachineId::from("p"));
            !is_held && three.sides[0].memory.0.lock().unwrap().regions.len() == regions
        })
        .await;
    assert_eq!(three.sides[0].vmms("m"), vmm);
    assert_eq!(three.sides[0].disk_orders(), orders);
    let root = VolumeName::from("m.root");
    assert_eq!(three.local.state().volumes[&root], volumes[&root]);
    three.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_moment_that_is_not_kept_fails_the_point_and_says_why() {
    let three = Three::protected().await;
    asks(&three, Some(5));
    three
        .until("the point failed", |three| p(three).failed)
        .await;
    assert!(
        three.sides[0].vmms("m")[0].is_some(),
        "it runs on, protected"
    );
    three.end().await;
}

/// The memory a keeper hands out is laid as it is, and what is zeros in it is left out.
#[test]
fn memory_is_laid_as_it_is() {
    let file = tempfile::tempfile().unwrap();
    let mut bytes = vec![0; 9 * MIB as usize + 4096];
    for at in [
        0,
        4096 * 3 + 5,
        4 * MIB as usize - 1,
        4 * MIB as usize,
        9 * MIB as usize,
    ] {
        bytes[at] = 1 + (at % 200) as u8;
    }
    std::os::unix::fs::FileExt::write_all_at(&file, &bytes, 0).unwrap();
    let memory = FakeMemory::default();
    let laid = crate::work::past::fill(&memory, "there", &file).unwrap();
    assert_eq!(laid, 5 * 4096);
    let mut there = vec![0; bytes.len()];
    for ((name, at), data) in &memory.0.lock().unwrap().pages {
        assert_eq!(name, "there");
        there[*at as usize..][..data.len()].copy_from_slice(data);
    }
    assert!(there == bytes);
}
