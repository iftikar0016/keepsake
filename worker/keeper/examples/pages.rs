//! `pages MACHINE`: claims a machine at this server's keeper, whose monitor must be gone, and writes a line for each page of its
//! memory that is not zeros: its number and a sum of what it holds. Before them a line each for the save it is of, for the
//! machine's state, and for each disk what of it is kept. What two keepers have of one save is then compared with `diff`.
//! Used by proof/compare.sh.

use std::fs::File;
use std::io::{BufWriter, Read as _, Write as _};
use std::path::Path;
use std::time::Duration;

use sha2::{Digest as _, Sha256};
use virtax_keeper::client::Client;

const PAGE: usize = 4096;

fn sum(bytes: &[u8]) -> String {
    let sum = Sha256::digest(bytes);
    sum[..8].iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The sectors of a disk that its map has, in the order of their places.
fn disk(dir: &Path, number: usize) -> anyhow::Result<Option<(u64, String)>> {
    use std::os::unix::fs::FileExt as _;
    let Ok(map) = std::fs::read(dir.join(format!("disk-{number}.map"))) else {
        return Ok(None);
    };
    let file = File::open(dir.join(format!("disk-{number}")))?;
    let (mut all, mut sectors, mut sector) = (Sha256::new(), 0, [0; 512]);
    for (place, byte) in map.iter().enumerate() {
        for bit in (0..8).filter(|bit| byte >> bit & 1 != 0) {
            let at = place as u64 * 8 + bit;
            file.read_exact_at(&mut sector, at * 512)?;
            all.update(at.to_le_bytes());
            all.update(sector);
            sectors += 1;
        }
    }
    let sum = all.finalize();
    Ok(Some((
        sectors,
        sum[..8].iter().map(|byte| format!("{byte:02x}")).collect(),
    )))
}

fn main() -> anyhow::Result<()> {
    let machine = std::env::args().nth(1);
    let machine = machine.ok_or_else(|| anyhow::anyhow!("pages MACHINE"))?;
    let keeper = Client::new("/run/virtax/keeper.sock");
    let claimed = keeper.claim(&machine, None, Duration::from_secs(20))?;
    let mut out = BufWriter::new(std::io::stdout().lock());
    writeln!(out, "save {} of term {}", claimed.at.save, claimed.at.term)?;
    writeln!(
        out,
        "state {}",
        sum(&std::fs::read(claimed.dir.join("state"))?)
    )?;
    for number in 0.. {
        let Some((sectors, sum)) = disk(&claimed.dir, number)? else {
            break;
        };
        writeln!(out, "disk {number}: {sectors} sectors {sum}")?;
    }
    let mut memory = File::open(claimed.dir.join("memory"))?;
    let mut page = [0; PAGE];
    let mut number = 0u64;
    while memory.read_exact(&mut page).is_ok() {
        if page.iter().any(|byte| *byte != 0) {
            writeln!(out, "page {number} {}", sum(&page))?;
        }
        number += 1;
    }
    Ok(out.flush()?)
}
