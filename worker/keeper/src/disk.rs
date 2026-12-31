//! Files as the store needs them, behind a small trait: a test's version loses at a power cut what was not flushed.

use std::ffi::CString;
use std::fs::{self, OpenOptions};
use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub const BLOCK: usize = 4096;

/// Whether a write failed for want of room and nothing else. Then nothing that is there is lost, and it can be done later.
#[must_use]
pub fn is_full(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
    )
}

/// How many bytes may still be written to the file system that `path` is on.
pub fn room(path: &Path) -> io::Result<u64> {
    let path = CString::new(path.as_os_str().as_bytes()).map_err(io::Error::other)?;
    // SAFETY: an all-zero statvfs is a valid value for the kernel to fill in.
    let mut seen: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: the path ends with a zero, and `seen` outlives the call.
    if unsafe { libc::statvfs(path.as_ptr(), &raw mut seen) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(seen.f_bavail.saturating_mul(seen.f_frsize))
}

pub trait File: Send + Sync {
    /// Fills `into`; what lies past the end reads as zeros.
    fn read_at(&self, at: u64, into: &mut [u8]) -> io::Result<()>;
    /// On the disk some time, or after `sync`.
    fn write_at(&self, at: u64, data: &[u8]) -> io::Result<()>;
    /// On the disk for good once it returns. For whole blocks from a [`Blocks`], in a file opened for it.
    fn write_through(&self, at: u64, data: &[u8]) -> io::Result<()>;
    /// The whole file reads as zeros, at the size it had. On the disk as with `write_at`.
    fn wipe(&self) -> io::Result<()>;
    /// Brings what was written to these bytes under way to the disk, and waits until it is there. That alone promises nothing:
    /// it leaves less for the next `sync` to do at once.
    fn ahead(&self, at: u64, length: u64) -> io::Result<()>;
    fn sync(&self) -> io::Result<()>;
    fn size(&self) -> io::Result<u64>;
    /// Makes `to`, a new file of the same size, hold what this one does. After each piece it calls `step` with where that is and
    /// how long, and now and then with nothing, and gives up when that fails. What is written to this file meanwhile may be in
    /// the copy or not.
    fn copy_to(&self, to: &dyn File, step: &dyn Fn(u64, u64) -> io::Result<()>) -> io::Result<()>;
    /// Where the next bytes are, from `at` on, that may not be zeros.
    fn data_from(&self, at: u64) -> io::Result<u64> {
        Ok(at)
    }
    fn fd(&self) -> Option<RawFd> {
        None
    }
}

/// A file is copied in pieces of this size.
const PIECE: u64 = 1 << 20;
/// Before it is cloned it is flushed in pieces of this size.
const FLUSHED: u64 = 16 << 20;

/// [`File::copy_to`] by reading and writing. What is zeros is not written.
pub fn copy_by_pieces(
    from: &dyn File,
    to: &dyn File,
    step: &dyn Fn(u64, u64) -> io::Result<()>,
) -> io::Result<()> {
    let size = from.size()?;
    let mut part = vec![0; PIECE as usize];
    let mut at = from.data_from(0)?;
    while at < size {
        let part = &mut part[..PIECE.min(size - at) as usize];
        from.read_at(at, part)?;
        let is_empty = part.iter().all(|byte| *byte == 0);
        if !is_empty {
            to.write_at(at, part)?;
        }
        // Zeros may go on for long, and it can be given up there too.
        step(at, if is_empty { 0 } else { part.len() as u64 })?;
        at = from.data_from(at + part.len() as u64)?;
    }
    Ok(())
}

/// The directory of one machine.
pub trait Place: Send + Sync {
    /// `through`: the file is only written with `write_through`.
    fn open(&self, name: &str, through: bool) -> io::Result<Option<Arc<dyn File>>>;
    /// A new file of zeros in place of any of that name. Its name is on the disk for good once it returns.
    fn create(&self, name: &str, size: u64, through: bool) -> io::Result<Arc<dyn File>>;
    fn remove(&self, name: &str) -> io::Result<()>;
    fn names(&self) -> io::Result<Vec<String>>;
    /// Removes everything except the files whose names begin so.
    fn empty_but(&self, kept: &str) -> io::Result<()> {
        for name in self.names()? {
            if !name.starts_with(kept) {
                self.remove(&name)?;
            }
        }
        Ok(())
    }
    /// Makes the directory `to` with links to files of this place under other names, and with new files.
    fn hand_out(
        &self,
        to: &str,
        links: &[(String, String)],
        files: &[(String, Vec<u8>)],
    ) -> io::Result<PathBuf>;
    /// Where a file of this name is, for others to open.
    fn path(&self, name: &str) -> PathBuf {
        PathBuf::from(name)
    }
    /// The machine is dropped. Its directory may soon be another one's: nothing is made or removed in it from here on.
    fn close(&self) {}
    /// A place within this one, made if it is not there. None of its names is one of this place's.
    fn within(&self, name: &str) -> io::Result<Arc<dyn Place>>;
    /// Removes this place with everything in it, and the places within.
    fn clear(&self) -> io::Result<()>;
    /// How many bytes the disk has left.
    fn room(&self) -> io::Result<u64> {
        Ok(u64::MAX)
    }
}

/// Memory in whole blocks at addresses that a disk can read from by itself.
pub struct Blocks(Vec<Block>);

#[derive(Clone)]
#[repr(C, align(4096))]
struct Block([u8; BLOCK]);

impl Blocks {
    #[must_use]
    pub fn new(bytes: usize) -> Self {
        let mut blocks = Self::with_room(bytes);
        blocks.reaches(bytes);
        blocks
    }

    /// None yet, but the room for so many bytes.
    #[must_use]
    pub fn with_room(bytes: usize) -> Self {
        Self(Vec::with_capacity(bytes.div_ceil(BLOCK)))
    }

    /// From now on it has at least so many bytes, the new ones zeros.
    pub fn reaches(&mut self, bytes: usize) {
        let blocks = bytes.div_ceil(BLOCK).max(self.0.len());
        self.0.resize(blocks, Block([0; BLOCK]));
    }
}

impl std::ops::Deref for Blocks {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: a `Block` is nothing but its bytes, and the vector's blocks lie one after the other.
        unsafe { std::slice::from_raw_parts(self.0.as_ptr().cast(), self.0.len() * BLOCK) }
    }
}

impl std::ops::DerefMut for Blocks {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as above, and any byte is a valid one.
        unsafe { std::slice::from_raw_parts_mut(self.0.as_mut_ptr().cast(), self.0.len() * BLOCK) }
    }
}

/// A directory of a real disk.
pub struct Dir(PathBuf, AtomicBool);

impl Dir {
    /// Opens the directory, or makes it.
    pub fn new(path: PathBuf) -> io::Result<Self> {
        if !path.is_dir() {
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&path)?;
            if let Some(parent) = path.parent() {
                fs::File::open(parent)?.sync_all()?;
            }
        }
        Ok(Self(path, AtomicBool::new(false)))
    }

    /// What was handed out for a claim is no longer to be opened. Whoever has it open keeps it.
    fn take_back(&self) -> io::Result<PathBuf> {
        self.is_open()?;
        let all = self.0.join("claims");
        match fs::remove_dir_all(&all) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(all),
        }
    }

    fn is_open(&self) -> io::Result<()> {
        if self.1.load(Ordering::Acquire) {
            return Err(io::Error::other("the machine is dropped"));
        }
        Ok(())
    }

    /// Some file systems know no `O_DIRECT`: there a write is followed by a flush.
    fn open_as(&self, name: &str, through: bool, create: bool) -> io::Result<Real> {
        self.is_open()?;
        let path = self.0.join(name);
        let open = |direct: bool| {
            let mut options = OpenOptions::new();
            options.read(true).write(true).create(create).mode(0o600);
            if direct {
                // Past the page cache, and through the disk's own cache with the write itself. In blocks that were written
                // before, the file system has nothing of its own to write down: one trip to the disk, not two.
                options.custom_flags(libc::O_DIRECT | libc::O_DSYNC);
            }
            options.open(&path)
        };
        let (file, direct) = match open(through) {
            Err(error) if through && error.raw_os_error() == Some(libc::EINVAL) => {
                (open(false)?, false)
            }
            other => (other?, through),
        };
        Ok(Real {
            file,
            direct,
            changed: AtomicBool::new(true),
        })
    }
}

impl Place for Dir {
    fn open(&self, name: &str, through: bool) -> io::Result<Option<Arc<dyn File>>> {
        match self.open_as(name, through, false) {
            Ok(file) => Ok(Some(Arc::new(file))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn create(&self, name: &str, size: u64, through: bool) -> io::Result<Arc<dyn File>> {
        self.remove(name)?;
        let made = self.open_as(name, through, true)?;
        made.file.set_len(size)?;
        made.file.sync_all()?;
        fs::File::open(&self.0)?.sync_all()?;
        Ok(Arc::new(made))
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn close(&self) {
        self.1.store(true, Ordering::Release);
    }

    fn within(&self, name: &str) -> io::Result<Arc<dyn Place>> {
        self.is_open()?;
        Ok(Arc::new(Self::new(self.0.join(name))?))
    }

    fn clear(&self) -> io::Result<()> {
        match fs::remove_dir_all(&self.0) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }

    fn room(&self) -> io::Result<u64> {
        room(&self.0)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.is_open()?;
        match fs::remove_file(self.0.join(name)) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    }

    fn names(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.0)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                names.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        Ok(names)
    }

    fn empty_but(&self, kept: &str) -> io::Result<()> {
        self.take_back()?;
        for name in self.names()? {
            if !name.starts_with(kept) {
                self.remove(&name)?;
            }
        }
        Ok(())
    }

    fn hand_out(
        &self,
        to: &str,
        links: &[(String, String)],
        files: &[(String, Vec<u8>)],
    ) -> io::Result<PathBuf> {
        let all = self.take_back()?;
        let dir = all.join(to);
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)?;
        for (from, name) in links {
            fs::hard_link(self.0.join(from), dir.join(name))?;
        }
        for (name, data) in files {
            fs::write(dir.join(name), data)?;
        }
        Ok(dir)
    }
}

struct Real {
    file: fs::File,
    direct: bool,
    /// Whether anything was written since the last flush.
    changed: AtomicBool,
}

impl File for Real {
    fn read_at(&self, mut at: u64, mut into: &mut [u8]) -> io::Result<()> {
        while !into.is_empty() {
            match self.file.read_at(into, at) {
                Ok(0) => {
                    into.fill(0);
                    break;
                }
                // Past the page cache, only the end of a file is no whole block.
                Ok(read) if self.direct && !read.is_multiple_of(BLOCK) => {
                    into[read..].fill(0);
                    break;
                }
                Ok(read) => {
                    into = &mut into[read..];
                    at += read as u64;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn write_at(&self, at: u64, data: &[u8]) -> io::Result<()> {
        let written = self.file.write_all_at(data, at);
        // Not before the write: a flush at the same time, on another thread, would take the note and miss the data.
        self.changed.store(true, Ordering::Release);
        written
    }

    fn write_through(&self, at: u64, data: &[u8]) -> io::Result<()> {
        self.file.write_all_at(data, at)?;
        if self.direct {
            return Ok(());
        }
        self.file.sync_data()
    }

    fn wipe(&self) -> io::Result<()> {
        let size = self.size()?;
        if size == 0 {
            return Ok(());
        }
        // SAFETY: a plain system call on a file of ours, with no memory given to it.
        let done = unsafe {
            libc::fallocate(
                self.file.as_raw_fd(),
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                0,
                size.cast_signed(),
            )
        };
        let error = io::Error::last_os_error();
        self.changed.store(true, Ordering::Release);
        if done == 0 { Ok(()) } else { Err(error) }
    }

    fn ahead(&self, at: u64, length: u64) -> io::Result<()> {
        // SAFETY: a plain system call on a file of ours, with no memory given to it.
        let done = unsafe {
            libc::sync_file_range(
                self.file.as_raw_fd(),
                at.cast_signed(),
                length.cast_signed(),
                libc::SYNC_FILE_RANGE_WAIT_BEFORE
                    | libc::SYNC_FILE_RANGE_WRITE
                    | libc::SYNC_FILE_RANGE_WAIT_AFTER,
            )
        };
        if done == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn sync(&self) -> io::Result<()> {
        if self.changed.swap(false, Ordering::AcqRel) {
            // After a flush that failed, the kernel forgets what it could not write. The store never goes on after that.
            self.file.sync_data()?;
        }
        Ok(())
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn copy_to(&self, to: &dyn File, step: &dyn Fn(u64, u64) -> io::Result<()>) -> io::Result<()> {
        if let Some(fd) = to.fd() {
            // Whoever writes to this file waits while it is cloned, and that begins with flushing it: so most of that is done
            // before.
            let size = self.size()?;
            for at in (0..size).step_by(FLUSHED as usize) {
                self.ahead(at, FLUSHED.min(size - at))?;
                step(at, 0)?;
            }
            // SAFETY: a plain system call on two open files, with no memory given to it.
            if unsafe { libc::ioctl(fd, libc::FICLONE, self.file.as_raw_fd()) } == 0 {
                return Ok(());
            }
        }
        copy_by_pieces(self, to, step)
    }

    fn data_from(&self, at: u64) -> io::Result<u64> {
        // SAFETY: a plain system call on a file of ours, with no memory given to it. Nobody uses the file's own position.
        let found =
            unsafe { libc::lseek(self.file.as_raw_fd(), at.cast_signed(), libc::SEEK_DATA) };
        match u64::try_from(found) {
            Ok(found) => Ok(found),
            Err(_) => match io::Error::last_os_error() {
                error if error.raw_os_error() == Some(libc::ENXIO) => self.size(),
                error => Err(error),
            },
        }
    }

    fn fd(&self) -> Option<RawFd> {
        Some(self.file.as_raw_fd())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::cell::Cell;

    use super::*;

    /// Where files cannot be cloned they are copied like this, and a machine may stand still until it is given up.
    #[test]
    fn a_copy_can_be_given_up_among_zeros_too() {
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let place = Dir::new(dir.path().to_owned()).unwrap();
        for content in [0, 7] {
            let [from, to] =
                ["from", "to"].map(|name| place.create(name, 4 * PIECE, false).unwrap());
            from.write_at(0, &vec![content; 4 * PIECE as usize])
                .unwrap();
            let is_first = Cell::new(true);
            let copied = copy_by_pieces(&*from, &*to, &|at, length| {
                assert_eq!(length, if content == 0 { 0 } else { PIECE });
                match is_first.replace(false) {
                    true => Ok(()),
                    false => Err(io::Error::other(format!("no further than {at}"))),
                }
            });
            assert_eq!(
                copied.unwrap_err().to_string(),
                format!("no further than {PIECE}")
            );
        }
    }

    /// One thread lays saves while another flushes: what is written during a flush is there for the next one to flush.
    #[test]
    fn what_is_written_during_a_flush_is_flushed_by_the_next() {
        let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let place = Dir::new(dir.path().to_owned()).unwrap();
        let file = place.open_as("file", false, true).unwrap();
        let data = vec![7; 512 << 20];
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| file.write_at(0, &data).unwrap());
            while file.size().unwrap() == 0 {
                std::hint::spin_loop();
            }
            assert!(!writer.is_finished());
            file.sync().unwrap();
            writer.join().unwrap();
        });
        assert!(
            file.changed.load(Ordering::Acquire),
            "the rest is never flushed"
        );
    }
}
