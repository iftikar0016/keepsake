use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use super::cluster::LayerName;
use super::engine::Engine;
use super::format::BLOCK;
use super::layer::{Layer, Phase, Write, push};
use super::{EngineError, SECTOR};

pub struct Imported {
    pub layer: LayerName,
    pub size: u64,
    pub data: u64,
}

const STEP: usize = 4 << 20;

/// Where the next data of `file` lies from `from` on: `size` when the
/// file says none is left (ENXIO). Any other failure of the look is the
/// failure it is, never taken for the file's end.
fn next_data(file: &File, from: u64, size: u64) -> std::io::Result<u64> {
    let Ok(offset) = libc::off_t::try_from(from) else {
        return Ok(from);
    };
    match looked(file, offset) {
        Ok(found) => Ok(found),
        Err(error) if error.raw_os_error() == Some(libc::ENXIO) => {
            Ok(if from < size { size } else { from })
        }
        Err(error) => Err(error),
    }
}

fn looked(file: &File, offset: libc::off_t) -> std::io::Result<u64> {
    #[cfg(feature = "testing")]
    if let Some(errno) = LOOK_FAILS.with(|fails| {
        fails
            .get()
            .filter(|(from, _)| i64::try_from(*from).is_ok_and(|from| offset >= from))
            .map(|(_, errno)| errno)
    }) {
        return Err(std::io::Error::from_raw_os_error(errno));
    }
    // SAFETY: lseek on a descriptor this function borrows; it reads no memory.
    let found = unsafe { libc::lseek(file.as_raw_fd(), offset, libc::SEEK_DATA) };
    u64::try_from(found).map_err(|_| std::io::Error::last_os_error())
}

#[cfg(feature = "testing")]
thread_local! {
    static LOOK_FAILS: std::cell::Cell<Option<(u64, i32)>> = const { std::cell::Cell::new(None) };
}

/// For a test: every look for data at `from` or past it, on this thread,
/// fails with `errno`, as a failing device answers; None ends it.
#[cfg(feature = "testing")]
pub fn look_for_data_fails(from: Option<(u64, i32)>) {
    LOOK_FAILS.with(|fails| fails.set(from));
}

impl Engine {
    /// Makes the file at `path` a frozen layer that lies on no other: where it is zeros, the layer has nothing.
    pub fn import(&self, layer: &LayerName, path: &Path) -> Result<Imported, EngineError> {
        self.import_by(layer, path, |file, size, fresh| {
            let mut data = 0;
            let mut buffer = vec![0; STEP];
            let mut at = 0u64;
            while at < size {
                let found = next_data(file, at, size).map_err(|source| EngineError::Io {
                    what: format!("looking for data in {} at {at}", path.display()),
                    source,
                })?;
                at = found.max(at) / BLOCK as u64 * BLOCK as u64;
                if at >= size {
                    break;
                }
                let len = (size - at).min(STEP as u64) as usize;
                read(file, path, at, &mut buffer[..len])?;
                data += append(fresh, at, &buffer[..len], false)?;
                at += len as u64;
            }
            Ok(data)
        })
    }

    /// Makes what was written to a disk a frozen layer that lies on the disk's others: the sectors of the file at `path` that
    /// `written` has a bit for, zeros among them too.
    pub fn import_written(
        &self,
        layer: &LayerName,
        path: &Path,
        written: &[u64],
    ) -> Result<Imported, EngineError> {
        self.import_by(layer, path, |file, size, fresh| {
            let is = |sector: u64| {
                written
                    .get((sector / 64) as usize)
                    .is_some_and(|word| word >> (sector % 64) & 1 != 0)
            };
            let mut data = 0;
            let mut buffer = vec![0; STEP];
            let (mut first, sectors) = (0, size / SECTOR);
            while first < sectors {
                if !is(first) {
                    // Most of a disk was not written: whole words of it are passed over.
                    let nothing = first.is_multiple_of(64)
                        && written
                            .get((first / 64) as usize)
                            .is_none_or(|word| *word == 0);
                    first += if nothing { 64 } else { 1 };
                    continue;
                }
                let most = sectors.min(first + STEP as u64 / SECTOR);
                let end = (first..most).find(|sector| !is(*sector)).unwrap_or(most);
                let part = &mut buffer[..((end - first) * SECTOR) as usize];
                read(file, path, first * SECTOR, part)?;
                data += append(fresh, first * SECTOR, part, true)?;
                first = end;
            }
            Ok(data)
        })
    }

    /// `write` appends what the file has to the new layer: how many bytes that are not zeros.
    fn import_by(
        &self,
        layer: &LayerName,
        path: &Path,
        write: impl FnOnce(&File, u64, &Layer) -> Result<u64, EngineError>,
    ) -> Result<Imported, EngineError> {
        let started = Instant::now();
        let file = File::open(path).map_err(|source| EngineError::Io {
            what: format!("opening {}", path.display()),
            source,
        })?;
        let size = file
            .metadata()
            .map_err(|source| EngineError::Io {
                what: format!("reading {}", path.display()),
                source,
            })?
            .len();
        if !size.is_multiple_of(SECTOR) {
            return Err(EngineError::Invalid(format!(
                "{} is {size} bytes, not whole sectors of 512",
                path.display()
            )));
        }
        // Written by this engine from here: a refused put of its places is
        // asked of the record as this engine's own until the import ends.
        let _importing = Importing::begin(&self.importing, layer);
        let fresh = self.fresh_layer(layer)?;
        let data = write(&file, size, &fresh)?;
        let end = fresh.seal();
        // Recorded as a freeze records it: a copy of this build, so that a
        // copy never recorded safe is read from the pool whole.
        let attempt = super::layer::freeze_begun(&fresh);
        if let Err(error) = super::layer::frozen_at(&fresh, end, attempt) {
            tracing::warn!(%layer, %error, "where an imported layer ends was not recorded on this worker's disk");
        }
        fresh.sealed();
        fresh.push_began();
        push(&self.shared, &fresh);
        if fresh.phase() != Phase::Whole {
            return Err(fresh
                .failure()
                .map_or(EngineError::Stopped, EngineError::Invalid));
        }
        tracing::info!(%layer, size, data, took = ?started.elapsed(), "a file was imported as a frozen layer");
        self.keep(&fresh);
        Ok(Imported {
            layer: Arc::clone(&fresh).name.clone(),
            size,
            data,
        })
    }
}

fn read(file: &File, path: &Path, at: u64, into: &mut [u8]) -> Result<(), EngineError> {
    file.read_exact_at(into, at)
        .map_err(|source| EngineError::Io {
            what: format!("reading {}", path.display()),
            source,
        })
}

/// Appends `bytes`, which lie at `at`, to `layer`. Its blocks of zeros are left out, or said to be zeros with `zeros`. How many
/// bytes that are not zeros.
fn append(layer: &Layer, at: u64, bytes: &[u8], zeros: bool) -> Result<u64, EngineError> {
    let is_zero = |block: &[u8]| block.iter().all(|byte| *byte == 0);
    let blocks: Vec<&[u8]> = bytes.chunks(BLOCK).collect();
    let (mut writes, mut data, mut from) = (Vec::new(), 0, at);
    for run in blocks.chunk_by(|one, next| is_zero(one) == is_zero(next)) {
        let length = run.iter().map(|block| block.len()).sum::<usize>();
        let start = (from - at) as usize;
        let sector = from / SECTOR;
        if !is_zero(run[0]) {
            data += length as u64;
            let data = &bytes[start..start + length];
            writes.push(Write::Data { sector, data });
        } else if zeros {
            let sectors = length as u64 / SECTOR;
            writes.push(Write::Zero { sector, sectors });
        }
        from += length as u64;
    }
    if !writes.is_empty() {
        layer
            .append(&writes)
            .map_err(|error| EngineError::Invalid(error.to_string()))?;
    }
    Ok(data)
}

/// A layer marked as imported here while it is.
struct Importing<'a> {
    importing: &'a std::sync::Mutex<std::collections::BTreeSet<LayerName>>,
    layer: LayerName,
}

impl<'a> Importing<'a> {
    fn begin(
        importing: &'a std::sync::Mutex<std::collections::BTreeSet<LayerName>>,
        layer: &LayerName,
    ) -> Self {
        importing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(layer.clone());
        Self {
            importing,
            layer: layer.clone(),
        }
    }
}

impl Drop for Importing<'_> {
    fn drop(&mut self) {
        self.importing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.layer);
    }
}
