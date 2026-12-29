//! Saves a machine as a file says, for measuring on a server whose worker cannot protect one yet: its devices are left out.
//!
//! The file that VIRTAX_KEPT names says "off", or "LEAST_US MOST_US STILL ring|quiet KEEPER KEEPER KEEPER". With `ring` the
//! bell rings all the time, as if the machine never stopped talking. It says so beside the
//! file once all three have the machine, and as it is told "off" it writes there how it went from then on.

use std::time::{Duration, Instant};

use super::{Saver, Subject};
use crate::proto::{self, saved};
use crate::vm::kept::gate::Bell;
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::vcpu::Stopper;

pub fn listen(vm: &std::sync::Arc<kvm_ioctls::VmFd>, guest: &GuestMemoryMmap, stopper: Stopper) {
    let Some(orders) = std::env::var_os("VIRTAX_KEPT").map(std::path::PathBuf::from) else {
        return;
    };
    let (vm, guest) = (vm.clone(), guest.clone());
    std::thread::spawn(move || {
        let read = || {
            let read = std::fs::read_to_string(&orders).unwrap_or_default();
            read.trim().to_owned()
        };
        loop {
            let order = read();
            let words: Vec<&str> = order.split_whitespace().collect();
            let [least, most, still, rings, keepers @ ..] = &words[..] else {
                std::thread::sleep(Duration::from_millis(50));
                continue;
            };
            let number = |word: &str| word.parse().unwrap_or(0);
            // Higher than what the keepers promised before.
            let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
            let kept = proto::Kept {
                term: since.unwrap_or_default().as_secs(),
                on: "here".into(),
                token: "t".into(),
                keepers: keepers
                    .iter()
                    .map(|at| proto::Keeper {
                        name: (*at).into(),
                        at: (*at).into(),
                    })
                    .collect(),
                pace: Some(proto::Pace {
                    least_us: number(least),
                    most_us: number(most),
                    still: number(still),
                }),
                ..proto::Kept::default()
            };
            let bell = Bell::default();
            let subject = Subject {
                machine: "mch_by_file".into(),
                vm: vm.clone(),
                guest: guest.clone(),
                stopper: stopper.clone(),
                devices: Vec::new(),
                bell: bell.clone(),
                state: Box::new(|_| Ok(saved::State::default())),
            };
            let began = Instant::now();
            let figures = Saver::start(subject, &kept).and_then(|saver| {
                let protected = saver.protected(Duration::from_secs(60));
                let took = began.elapsed().as_secs_f64();
                while saver.now().whole.len() < 3 && read() == order {
                    std::thread::sleep(Duration::from_millis(50));
                }
                std::fs::write(orders.with_extension("ready"), "")?;
                let (first, from) = (saver.now(), Instant::now());
                while read() == order {
                    let until = Instant::now() + Duration::from_millis(50);
                    while Instant::now() < until {
                        if *rings == "ring" {
                            bell.ring();
                        }
                        std::thread::sleep(Duration::from_micros(200));
                    }
                }
                protected?;
                let (now, seconds) = (saver.now(), from.elapsed().as_secs_f64());
                Ok(format!(
                    "{{\"protected_s\":{took:.3},\"copies\":{},\"saves\":{},\"per_second\":{:.1},\"mb_per_second\":{:.1},\"still_p50_us\":{},\"still_p99_us\":{},\"safe_p50_us\":{},\"safe_p99_us\":{}}}",
                    saver.copies(),
                    now.taken - first.taken,
                    (now.taken - first.taken) as f64 / seconds,
                    (now.bytes - first.bytes) as f64 / seconds / 1e6,
                    now.still_p50_us,
                    now.still_p99_us,
                    now.safe_p50_us,
                    now.safe_p99_us,
                ))
            });
            let figures =
                figures.unwrap_or_else(|error| format!("{{\"error\":{:?}}}", format!("{error:#}")));
            let _ = std::fs::write(orders.with_extension("json"), figures);
            while read() == order {
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    });
}
