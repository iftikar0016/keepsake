//! `virtax-keeper`: the keeper of this server, and a look at what it has.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use virtax_keeper::client::{Client, SOCKET};
use virtax_keeper::keeper::{Options, serve};
use virtax_keeper::machine::{Sizes, Times};
use virtax_keeper::proof::Key;

const HELP: &str = "\
virtax-keeper serve [OPTIONS]        keeps the saves of protected machines
  --name NAME          this server's name in the cluster (its host name)
  --listen ADDRESS     where monitors and other keepers reach it (0.0.0.0:7410)
  --data DIRECTORY     (/var/lib/virtax/keeper)
  --socket PATH        for this server's worker (/run/virtax/keeper.sock)
  --node-key-in FILE   the node's configuration with the cluster's node key (node_key in [common]): whoever connects has to
                       prove that it has the same one. Without this, whoever reaches ADDRESS is believed
  --half-mb N          size of each half of a machine's journal (128)
  --past-mb N          so much of a machine's saves is kept, for points of moments that are past (1024), and up to twice as
                       much while its disk is busy or a point is made. It takes the size of the machine's memory besides. 0
                       keeps none
  --room-mb N          with less than this free on its disk it takes in no more (1024)
  --silence-ms N       a server is taken for dead after hearing nothing for so long (250)
  --line-ms N          and so much later by the second keeper in line (150)
  --closed-ms N        after its connection was closed without a last word (1000)
  --taken-ms N         after the machine was promised to a server and did not speak from there (10000), and twice as long
                       with each server that had it in vain, up to eight times
  --started-ms N       after this keeper started (3000)
virtax-keeper state [--socket PATH]  shows what it has
virtax-keeper drop MACHINE [--socket PATH]  removes everything kept of a machine, on all its keepers";

/// How long ago that is, a time in nanoseconds since 1970.
fn seconds_since(nanos: u64) -> u64 {
    let now = std::time::UNIX_EPOCH.elapsed().unwrap_or_default();
    now.saturating_sub(Duration::from_nanos(nanos)).as_secs()
}

fn main() -> Result<()> {
    let mut given = std::env::args().skip(1);
    let command = given.next().unwrap_or_default();
    let mut options = Options {
        name: String::new(),
        listen: "0.0.0.0:7410".into(),
        data: "/var/lib/virtax/keeper".into(),
        socket: SOCKET.into(),
        times: Times::default(),
        sizes: Sizes {
            half: 128 << 20,
            past: 1 << 30,
            room: 1 << 30,
        },
        key: Key::default(),
    };
    let mut plain = Vec::new();
    while let Some(option) = given.next() {
        if !option.starts_with("--") {
            plain.push(option);
            continue;
        }
        let value = given
            .next()
            .with_context(|| format!("{option} needs a value"))?;
        let number = || {
            value
                .parse::<u64>()
                .with_context(|| format!("{option} needs a number"))
        };
        let times = &mut options.times;
        match option.as_str() {
            "--name" => options.name = value,
            "--listen" => options.listen = value,
            "--data" => options.data = value.into(),
            "--socket" => options.socket = value.into(),
            "--node-key-in" => options.key = Key::read(value.as_ref())?,
            "--half-mb" => options.sizes.half = number()?.max(1) << 20,
            "--past-mb" => options.sizes.past = number()? << 20,
            "--room-mb" => options.sizes.room = number()? << 20,
            "--silence-ms" => times.silence = Duration::from_millis(number()?),
            "--line-ms" => times.line = Duration::from_millis(number()?),
            "--closed-ms" => times.closed = Duration::from_millis(number()?),
            "--taken-ms" => times.taken = Duration::from_millis(number()?),
            "--started-ms" => times.started = Duration::from_millis(number()?),
            _ => bail!("no option {option}\n{HELP}"),
        }
    }
    match (command.as_str(), plain.as_slice()) {
        ("serve", []) => {
            if options.name.is_empty() {
                let name = std::fs::read_to_string("/proc/sys/kernel/hostname")?;
                name.trim().clone_into(&mut options.name);
            }
            serve(options)
        }
        ("state", []) => {
            for it in Client::new(&options.socket).state()? {
                let newest = it.newest.map_or("no whole copy".into(), |at| {
                    format!("save {} of term {}", at.save, at.term)
                });
                println!(
                    "{}  on {}  term {}  {newest}  {}  heard {} ms ago  journal {} MB  {} saves/s of {} KB  still {} / {} us  flushes {} / {} us  past {} s, {} MB{}",
                    it.machine,
                    it.on,
                    it.promised,
                    if it.connected {
                        "connected"
                    } else {
                        "not connected"
                    },
                    it.silent_ms,
                    it.journal_bytes >> 20,
                    it.saves_a_second,
                    it.bytes_each >> 10,
                    it.still_p50_us,
                    it.still_p99_us,
                    it.flush_p50_us,
                    it.flush_p99_us,
                    it.past_since.map_or(0, seconds_since),
                    it.past_bytes >> 20,
                    if it.full {
                        "  THE DISK IS NEARLY FULL: takes in no more"
                    } else {
                        ""
                    },
                );
            }
            Ok(())
        }
        ("drop", [machine]) => Client::new(&options.socket).forget(machine),
        _ => {
            println!("{HELP}");
            Ok(())
        }
    }
}
