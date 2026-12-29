//! Standing by for a protected machine that runs on another server, so that a takeover copies no memory and takes the same
//! time for any size.
//!
//! A thread follows the machine: this server's keeper passes on every save it writes down. The first shows what the machine is
//! built as, and it is built here with all but its disks, which are not this server's to touch. Its memory is read from the
//! keeper's file and brought up by each save (`Copy`), and put in its processors' sight as it fills. Then a takeover is what is
//! left: open the disks, set the state of the claimed save, run.
//!
//! Whenever the row of saves breaks (the keeper starts again, a full copy takes the place of its files, this vmm is too slow)
//! it begins anew, over the memory it has.

use std::fs::File;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::Context;
use tokio::sync::mpsc;
use virtax_keeper::client::Client;
use virtax_keeper::wire::{At, HEAD, Head, Kind, MOST, Save};
use virtax_machine::Machine;
use vmm_sys_util::eventfd::{EFD_NONBLOCK, EventFd};

use super::claim::Claim;
use super::copy::Copy;
use super::saver::pages;
use crate::assets::Shown;
use crate::fitting::Fittings;
use crate::proto::{self, saved};
use crate::storage::Storage;
use crate::vm::bus::lock;
use crate::vm::virtio::tap;
use crate::vm::{Backing, Built, Ending, Setup, Shape, Vm, serial};

/// How long the last saves before a takeover are waited for: they are on their way through a socket of this server.
const LAST: Duration = Duration::from_millis(150);
/// Between two tries to follow the machine.
const AGAIN: Duration = Duration::from_millis(250);
/// How many pages are read of the file, or put in sight, before the next save is looked for.
const AT_ONCE: u64 = 16 << 10;

/// How many are still put in sight when the machine is to go on: a page takes about 1 µs. The rest cost their first touch a
/// fault.
const AT_LAST: u64 = 64 << 10;

/// From the name in a state to the assets of that name.
type Assets = Box<dyn Fn(&str) -> anyhow::Result<Option<Shown>> + Send>;

/// What a machine is built from, as for one that starts here.
pub struct Plan {
    pub machine: Machine,
    pub fittings: Fittings,
    pub memory: Backing,
    pub storage: Storage,
    pub out: serial::Output,
    /// Gives the assets a state names.
    pub assets: Assets,
}

/// A machine that is ready to go on here.
struct Standing {
    built: Built,
    copy: Copy,
    shown: Option<Shown>,
    ended: mpsc::UnboundedReceiver<Ending>,
}

/// What is left of standing by.
pub struct Stood {
    standing: Option<Standing>,
    /// The memory is exactly as at the save asked for.
    exact: bool,
}

/// A machine that goes on here, with what came with it.
pub struct WentOn {
    pub vm: Vm,
    pub shown: Option<Shown>,
    pub ended: mpsc::UnboundedReceiver<Ending>,
}

#[derive(Default)]
struct Shared {
    now: Mutex<proto::StandbyNow>,
    /// The save to stop at, and until when it is waited for.
    wanted: Mutex<Option<(At, Instant)>>,
    over: AtomicBool,
}

/// What a vmm was given for the machine: these are what it writes to and sends through, whatever their names stand for by the
/// time a save comes, or the machine is to go on.
#[derive(Clone)]
pub struct Given {
    pub memory: Backing,
    pub taps: tap::Given,
}

pub struct Standby {
    shared: Arc<Shared>,
    given: Given,
    wake: EventFd,
    thread: Option<JoinHandle<Stood>>,
}

impl Standby {
    /// Stands by from now on, with its memory open. `changed` is called when it becomes ready, or no longer is.
    pub fn start(
        mut plan: Plan,
        keeper: PathBuf,
        changed: impl Fn() + Send + 'static,
    ) -> anyhow::Result<Self> {
        plan.memory = plan.memory.opened()?;
        let taps = plan.fittings.taps.values().map(|tap| tap.tap.as_str());
        let given = Given {
            memory: plan.memory.clone(),
            taps: tap::Given::now(taps).context("a tap of the machine is not there")?,
        };
        let shared = Arc::new(Shared::default());
        let wake = EventFd::new(EFD_NONBLOCK)?;
        let follower = Follower {
            plan,
            taps: given.taps.clone(),
            keeper: Client::new(keeper),
            shared: shared.clone(),
            wake: wake.try_clone()?,
            changed: Box::new(changed),
            standing: None,
            at: At::default(),
            exact: false,
            built_before: false,
            buffer: Vec::new(),
        };
        let thread = std::thread::Builder::new()
            .name("virtax-standby".into())
            .spawn(move || follower.run())?;
        Ok(Self {
            shared,
            given,
            wake,
            thread: Some(thread),
        })
    }

    pub fn now(&self) -> proto::StandbyNow {
        *lock(&self.shared.now)
    }

    pub fn given(&self) -> Given {
        self.given.clone()
    }

    /// Stands by no more, with the memory as at the save `at` if that comes soon.
    pub fn stop_at(mut self, at: At) -> Stood {
        *lock(&self.shared.wanted) = Some((at, Instant::now() + LAST));
        let _ = self.wake.write(1);
        let thread = self.thread.take();
        thread
            .and_then(|thread| thread.join().ok())
            .unwrap_or(Stood {
                standing: None,
                exact: false,
            })
    }
}

impl Drop for Standby {
    fn drop(&mut self) {
        self.shared.over.store(true, Ordering::Release);
        let _ = self.wake.write(1);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Stood {
    /// Goes on with the machine as the claim has it. It is held until `Vm::keep`. `None`: nothing was built here, or something
    /// else than the save is of, and the machine is to be built from the claim alone.
    pub fn go_on(
        self,
        kept: &proto::Kept,
        storage: &Storage,
        state: Box<saved::State>,
        claim: &Claim,
    ) -> anyhow::Result<Option<WentOn>> {
        let Some(mut standing) = self.standing else {
            return Ok(None);
        };
        if Shape::of_state(&state)? != standing.built.shape {
            return Ok(None);
        }
        let began = Instant::now();
        if !self.exact {
            // The keeper's file is as of the save until the machine here is saved.
            standing.copy.begin();
            standing.copy.read(&claim.memory()?, u64::MAX)?;
        }
        let read_us = began.elapsed().as_micros();
        standing.in_sight(AT_LAST)?;
        tracing::info!(
            exact = self.exact,
            read_us,
            in_sight_us = began.elapsed().as_micros() - read_us,
            "a machine that this vmm stood by for goes on here"
        );
        let bytes = standing.copy.bytes();
        Ok(Some(WentOn {
            vm: Vm::go_on_standing(standing.built, kept, storage, state, claim, bytes)?,
            shown: standing.shown,
            ended: standing.ended,
        }))
    }
}

#[cfg(feature = "testing")]
impl Stood {
    /// For the vmm's own tests: whether the memory was exactly at the save asked for, and how many pages differ from `file`.
    pub fn compare(&self, file: &File) -> Option<(bool, u64)> {
        use std::os::unix::fs::FileExt;

        use vm_memory::{GuestMemoryBackend, GuestMemoryRegion};
        let standing = self.standing.as_ref()?;
        let (mut offset, mut wrong) = (0, 0);
        let (mut theirs, mut ours) = (vec![0u8; 1 << 20], vec![0u8; 1 << 20]);
        for region in standing.built.guest.iter() {
            for at in (0..region.len()).step_by(1 << 20) {
                let size = (region.len() - at).min(1 << 20) as usize;
                file.read_exact_at(&mut theirs[..size], offset + at).ok()?;
                // SAFETY: within the region, which is mapped as long as `standing` is there; nothing writes to it any more.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        region.as_ptr().add(at as usize),
                        ours.as_mut_ptr(),
                        size,
                    );
                }
                let pages = theirs[..size].chunks(4096).zip(ours.chunks(4096));
                wrong += pages.filter(|(theirs, ours)| theirs != ours).count() as u64;
            }
            offset += region.len();
        }
        Some((self.exact, wrong))
    }
}

impl Standing {
    fn build(
        plan: &Plan,
        taps: &tap::Given,
        state: &saved::State,
        shape: Shape,
    ) -> anyhow::Result<Self> {
        taps.still()?;
        let named: Vec<&str> = plan
            .fittings
            .taps
            .values()
            .map(|tap| tap.tap.as_str())
            .collect();
        tap::keep_only(&named);
        let (endings, ended) = mpsc::unbounded_channel();
        let mut shown = (plan.assets)(&state.assets)?;
        let setup = Setup {
            machine: &plan.machine,
            fittings: &plan.fittings,
            memory: &plan.memory,
            storage: &plan.storage,
            assets: shown.as_mut().map(|shown| shown.mapping()),
            out: plan.out.clone(),
            endings,
        };
        let built = Built::standing(setup, shape, state)?;
        taps.still()?;
        Ok(Self {
            copy: Copy::new(&built.guest),
            built,
            shown,
            ended,
        })
    }

    /// Puts pages that were written in the processors' sight, at most `most` of them, and keeps KVM's log empty: how many
    /// there were.
    fn in_sight(&mut self, most: u64) -> anyhow::Result<u64> {
        let Some(refill) = &self.built.refill else {
            return Ok(0);
        };
        let (mut from, mut done) = (0, 0);
        while done < most
            && let Some((gpa, size)) = self.copy.next_dark(&mut from, most - done)
        {
            // One that KVM does not take costs its first touch a fault.
            let _ = refill.ahead(gpa, size);
            done += size / 4096;
        }
        if done != 0 {
            pages::empty_log(&self.built.vm, &self.built.guest)?;
        }
        Ok(done)
    }
}

/// Why following a machine ended.
enum Over {
    /// Nobody needs it any more, or the save asked for is reached, or was waited for long enough.
    Done,
    Failed(anyhow::Error),
}

struct Follower {
    plan: Plan,
    taps: tap::Given,
    keeper: Client,
    shared: Arc<Shared>,
    wake: EventFd,
    changed: Box<dyn Fn() + Send>,
    standing: Option<Standing>,
    /// The newest save that is laid.
    at: At,
    exact: bool,
    /// The memory may hold something of a machine that was built here before.
    built_before: bool,
    buffer: Vec<u8>,
}

impl Follower {
    fn run(mut self) -> Stood {
        let mut said = String::new();
        loop {
            match self.follow() {
                Over::Done => break,
                Over::Failed(error) => {
                    if error.is::<tap::Another>() {
                        // It can never be ready again. Whoever still wants it makes another.
                        tracing::error!(
                            error = format!("{error:#}"),
                            "this vmm cannot stand by for the machine any more, and ends"
                        );
                        std::process::exit(1);
                    }
                    self.say(false);
                    let why = format!("{error:#}");
                    if why != said {
                        tracing::warn!(error = why, "standing by for the machine begins anew");
                        said = why;
                    }
                }
            }
            if self.is_over() || lock(&self.shared.wanted).is_some() {
                break;
            }
            wait(&[self.wake.as_raw_fd()], AGAIN);
        }
        self.say(false);
        Stood {
            standing: match self.shared.over.load(Ordering::Acquire) {
                true => None,
                false => self.standing.take(),
            },
            exact: self.exact,
        }
    }

    fn is_over(&self) -> bool {
        self.shared.over.load(Ordering::Acquire)
    }

    fn say(&self, ready: bool) {
        let changed = {
            let mut now = lock(&self.shared.now);
            let changed = now.ready != ready;
            *now = proto::StandbyNow {
                term: self.at.term,
                save: self.at.save,
                ready,
            };
            changed
        };
        if changed {
            (self.changed)();
        }
    }

    fn follow(&mut self) -> Over {
        match self.follow_until_done() {
            Ok(()) => Over::Done,
            Err(error) => Over::Failed(error),
        }
    }

    /// Follows the machine until nobody needs it, or the row breaks.
    fn follow_until_done(&mut self) -> anyhow::Result<()> {
        let machine = self.plan.machine.id.to_string();
        let (path, at, mut saves) = self.keeper.follow(&machine)?;
        // On the keeper's list before the file is read: every save that is not whole in it comes.
        let file = File::open(&path).with_context(|| format!("cannot open {}", path.display()))?;
        saves.set_read_timeout(Some(Duration::from_secs(5)))?;
        self.at = at;
        if let Some(standing) = &mut self.standing {
            standing.copy.begin();
        }
        let (mut whole, mut lit) = (false, false);
        let began = Instant::now();
        loop {
            if self.is_over() {
                return Ok(());
            }
            let wanted = *lock(&self.shared.wanted);
            if let Some((at, until)) = wanted {
                self.exact = whole && self.at == at;
                if self.exact || self.at > at || Instant::now() >= until || self.standing.is_none()
                {
                    return Ok(());
                }
            }
            let busy = !(whole && lit) && self.standing.is_some();
            let patience = match (busy, wanted) {
                (true, _) => Duration::ZERO,
                (false, Some(_)) => Duration::from_millis(1),
                (false, None) => Duration::from_secs(1),
            };
            if wait(&[saves.as_raw_fd(), self.wake.as_raw_fd()], patience) {
                let _ = self.wake.read();
                if wait(&[saves.as_raw_fd()], Duration::ZERO) {
                    self.take(&mut saves)?;
                    lit = false;
                }
            }
            let Some(standing) = &mut self.standing else {
                continue;
            };
            if !whole {
                standing.copy.read(&file, AT_ONCE)?;
                whole = standing.copy.is_whole();
                if whole {
                    tracing::info!(
                        bytes = standing.copy.bytes(),
                        took_ms = began.elapsed().as_millis(),
                        "the machine's memory is here"
                    );
                }
            }
            let was = lit;
            if !lit && wanted.is_none() {
                lit = standing.in_sight(AT_ONCE)? < AT_ONCE;
            }
            // A few new pages are no reason to say that it is not ready.
            if whole && (lit || was || lock(&self.shared.now).ready) {
                self.say(true);
            }
        }
    }

    /// Takes the next save in.
    fn take(&mut self, from: &mut UnixStream) -> anyhow::Result<()> {
        let mut head = [0; HEAD];
        from.read_exact(&mut head)
            .context("the keeper passes no more saves on")?;
        let head = Head::read(&head)?;
        anyhow::ensure!(
            head.kind == Kind::Save && head.length <= MOST,
            "a {:?} where a save belongs",
            head.kind
        );
        self.buffer.resize(head.length as usize, 0);
        from.read_exact(&mut self.buffer)?;
        head.holds(&self.buffer)?;
        let save = Save::read(&self.buffer)?;
        anyhow::ensure!(
            save.head.after == self.at,
            "save {} follows {:?}, and {:?} was the last here",
            head.number,
            save.head.after,
            self.at
        );
        let mut state = <saved::State as prost::Message>::decode(save.state)
            .context("a save has no machine's state")?;
        let shape = Shape::of_state(&state)?;
        if self
            .standing
            .as_ref()
            .is_some_and(|standing| standing.built.shape != shape)
        {
            // Let go of first: the taps and the memory are the next one's.
            self.standing = None;
            anyhow::bail!("the machine is built otherwise than before");
        }
        let standing = match &mut self.standing {
            Some(standing) => standing,
            None => {
                super::state::whole(&mut state);
                let mut standing = Standing::build(&self.plan, &self.taps, &state, shape)
                    .context("the machine cannot be built here")?;
                if std::mem::replace(&mut self.built_before, true)
                    && self.plan.memory.keeps_contents()
                {
                    super::claim::wipe(&standing.built.guest);
                }
                standing.copy.begin();
                self.standing.insert(standing)
            }
        };
        standing.copy.lay(&save)?;
        self.at = At {
            term: save.head.term,
            save: head.number,
        };
        let mut now = lock(&self.shared.now);
        (now.term, now.save) = (self.at.term, self.at.save);
        Ok(())
    }
}

/// Waits until one of them can be read, at most for `patience`: whether one can.
fn wait(on: &[i32], patience: Duration) -> bool {
    let mut polled: Vec<_> = on
        .iter()
        .map(|fd| libc::pollfd {
            fd: *fd,
            events: libc::POLLIN,
            revents: 0,
        })
        .collect();
    let patience = i32::try_from(patience.as_millis()).unwrap_or(i32::MAX);
    // SAFETY: `polled` is a valid array of that length that outlives the call.
    unsafe { libc::poll(polled.as_mut_ptr(), polled.len() as libc::nfds_t, patience) > 0 }
}
