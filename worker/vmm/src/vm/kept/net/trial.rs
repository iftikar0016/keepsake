//! Tries the device alone, with no save taken: while the vmm runs with VIRTAX_NET_TRIAL naming a file, that file with the
//! address of a machine's net after it says what serves the net, read again twenty times a second:
//!
//! - `old`: vhost-net, as in any machine
//! - `free`: this device, holding nothing back
//! - `hold EVERY DELAY`: this device, shut and sealed every so many microseconds, and let go so many later
//! - `bell EVERY DELAY`: the same, but only once the bell rang
//! - `stall EVERY`: the same, and nothing is let go
//! - `flip EVERY TIMES`: from one device to the other and back, so many times
//!
//! What was measured is added to the file's name with `.log` after it.

use std::fmt::Write as _;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::{Net, lock};
use crate::vm::kept::gate::{Bell, Kept, Packet};
use crate::vm::memory::GuestMemoryMmap;
use crate::vm::pci::Root;
use crate::vm::vcpu::Stopper;
use crate::vm::virtio::Backend;
use crate::vm::virtio::net::{self, Mac};

pub struct Trial {
    pub root: Arc<Mutex<Root>>,
    pub stopper: Stopper,
    pub guest: GuestMemoryMmap,
    pub address: std::net::Ipv4Addr,
    pub largest: u16,
    pub tap: String,
}

fn now() -> u128 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default().as_nanos()
}

/// The number in a test's packet: UDP, its data `ORDER...` and eight bytes.
fn number(packet: &Packet) -> Option<u64> {
    let at = packet
        .data
        .windows(8)
        .take(80)
        .position(|w| w == b"ORDER...")?;
    Some(u64::from_be_bytes(
        packet.data.get(at + 8..at + 16)?.try_into().ok()?,
    ))
}

impl Trial {
    pub fn listen(self) {
        let Some(orders) = std::env::var_os("VIRTAX_NET_TRIAL") else {
            return;
        };
        let orders = PathBuf::from(format!("{}.{}", orders.display(), self.address));
        let _ = std::thread::Builder::new()
            .name("virtax-trial".into())
            .spawn(move || self.run(&orders));
    }

    fn exchange(&self, ours: Option<(&Bell, bool)>) -> anyhow::Result<Option<Arc<dyn Kept>>> {
        let mac: Mac = net::mac(self.address);
        self.stopper.stop();
        let began = Instant::now();
        let done = lock(&self.root).exchange_net(&mut |old| {
            let taps = old.taps().ok_or_else(|| anyhow::anyhow!("no taps"))?;
            Ok(match ours {
                Some((bell, holding)) => {
                    Box::new(Net::new(mac, self.largest, taps, bell.clone(), holding)?)
                        as Box<dyn Backend>
                }
                None => Box::new(net::Net::on(
                    mac,
                    self.largest,
                    &self.tap,
                    taps,
                    &self.guest,
                )?),
            })
        });
        let took = began.elapsed();
        self.stopper.go();
        let ending = lock(&self.root).ending();
        ending.end();
        tracing::info!(?took, "a net's device is exchanged");
        done
    }

    fn run(&self, orders: &std::path::Path) {
        let read = || {
            std::fs::read_to_string(orders)
                .unwrap_or_default()
                .trim()
                .to_owned()
        };
        let bell = Bell::default();
        let (granting, granted) = channel::<(Arc<dyn Kept>, u64, Instant, Log)>();
        let letting = std::thread::spawn(move || {
            for (kept, save, due, log) in granted {
                std::thread::sleep(due.saturating_duration_since(Instant::now()));
                log.say(&format!("G {save} {}", now()));
                kept.let_go(save);
            }
        });
        let log = Log(Arc::new(Mutex::new(orders.with_file_name(format!(
            "{}.log",
            orders.file_name().unwrap_or_default().display()
        )))));
        let mut kept: Option<Arc<dyn Kept>> = None;
        let mut save = 0;
        let mut done = String::new();
        loop {
            let order = read();
            if order == done || order.is_empty() {
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }
            done.clone_from(&order);
            let mut words = order.split_whitespace();
            let kind = words.next().unwrap_or_default().to_owned();
            let numbers: Vec<u64> = words.filter_map(|word| word.parse().ok()).collect();
            let every = Duration::from_micros(numbers.first().copied().unwrap_or(10_000));
            let outcome = (|| -> anyhow::Result<String> {
                match kind.as_str() {
                    "old" => {
                        if let Some(kept) = kept.take() {
                            kept.hold(false);
                            self.exchange(None)?;
                        }
                        Ok(String::new())
                    }
                    "free" => {
                        match &kept {
                            Some(kept) => kept.hold(false),
                            None => kept = self.exchange(Some((&bell, false)))?,
                        }
                        Ok(String::new())
                    }
                    "flip" => {
                        for _ in 0..numbers.get(1).copied().unwrap_or(50) {
                            if kept.is_none() {
                                kept = self.exchange(Some((&bell, false)))?;
                            }
                            if let Some(kept) = &kept {
                                let until = Instant::now() + every;
                                let delay = Some(Duration::from_millis(2));
                                self.saves(
                                    kept,
                                    &bell,
                                    &mut save,
                                    Duration::from_millis(10),
                                    delay,
                                    false,
                                    &granting,
                                    &log,
                                    &|| Instant::now() < until,
                                );
                                kept.hold(false);
                            }
                            kept = None;
                            self.exchange(None)?;
                            std::thread::sleep(every);
                        }
                        Ok("flipped".into())
                    }
                    "hold" | "bell" | "stall" => {
                        if kept.is_none() {
                            kept = self.exchange(Some((&bell, false)))?;
                        }
                        let delay = (kind != "stall").then(|| {
                            Duration::from_micros(numbers.get(1).copied().unwrap_or(2000))
                        });
                        let looked = std::cell::Cell::new(Instant::now());
                        let on = || {
                            if looked.get().elapsed() < Duration::from_millis(50) {
                                return true;
                            }
                            looked.set(Instant::now());
                            read() == order
                        };
                        match &kept {
                            Some(kept) => Ok(self.saves(
                                kept,
                                &bell,
                                &mut save,
                                every,
                                delay,
                                kind == "bell",
                                &granting,
                                &log,
                                &on,
                            )),
                            None => anyhow::bail!("no net to try"),
                        }
                    }
                    _ => anyhow::bail!("not an order"),
                }
            })();
            log.say(&format!("# {order}: {outcome:?}"));
            if letting.is_finished() {
                return;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn saves(
        &self,
        kept: &Arc<dyn Kept>,
        bell: &Bell,
        save: &mut u64,
        every: Duration,
        delay: Option<Duration>,
        rung: bool,
        granting: &Sender<(Arc<dyn Kept>, u64, Instant, Log)>,
        log: &Log,
        on: &dyn Fn() -> bool,
    ) -> String {
        let (mut shuts, mut seals, mut opens, mut packets) = (vec![], vec![], vec![], 0);
        let us = |from: Instant| from.elapsed().as_secs_f64() * 1e6;
        kept.hold(true);
        let mut last = Instant::now();
        while on() {
            if rung && !bell.rings(Instant::now() + Duration::from_millis(40)) {
                continue;
            }
            std::thread::sleep((last + every).saturating_duration_since(Instant::now()));
            last = Instant::now();
            self.stopper.stop();
            *save += 1;
            let began = Instant::now();
            let mut shut = kept.shut();
            shuts.push(us(began));
            let positions = shut.positions();
            let began = Instant::now();
            let sealed = shut.seal(*save);
            seals.push(us(began));
            let _ = bell.answered();
            // Nothing moves while it is shut.
            if save.is_multiple_of(16) {
                std::thread::sleep(Duration::from_micros(200));
            }
            if shut.positions() != positions {
                log.say("! a queue moved while the device was shut");
            }
            let at = now();
            let began = Instant::now();
            drop(shut);
            opens.push(us(began));
            self.stopper.go();
            packets += sealed.packets.len();
            let mut line = format!("S {save} {at}");
            for number in sealed.packets.iter().filter_map(number) {
                let _ = write!(line, " {number}");
            }
            log.say(&line);
            if let Some(delay) = delay {
                let _ = granting.send((kept.clone(), *save, Instant::now() + delay, log.clone()));
            }
        }
        let mut said = format!("saves {} packets {packets}", shuts.len());
        for (name, all) in [
            ("shut", &mut shuts),
            ("seal", &mut seals),
            ("open", &mut opens),
        ] {
            all.sort_by(f64::total_cmp);
            let at = |share: usize| {
                all.get((all.len() * share / 1000).min(all.len().saturating_sub(1)))
                    .copied()
                    .unwrap_or(0.0)
            };
            let _ = write!(
                said,
                " {name}_us p50 {:.1} p99 {:.1} p99.9 {:.1} max {:.1}",
                at(500),
                at(990),
                at(999),
                at(1000)
            );
        }
        said
    }
}

#[derive(Clone)]
struct Log(Arc<Mutex<PathBuf>>);

impl Log {
    fn say(&self, line: &str) {
        let path = lock(&self.0);
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&*path)
        {
            let _ = writeln!(file, "{line}");
        }
    }
}
