use std::cell::Cell;
use std::os::unix::thread::JoinHandleExt;
use std::ptr::null_mut;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, Once};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use kvm_bindings::kvm_run;
use kvm_ioctls::{VcpuExit, VcpuFd};
use tokio::sync::mpsc::UnboundedSender;

use super::Ending;
use super::bus::{Bus, lock};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wanted {
    Run,
    Pause,
    Stop,
}

struct GateState {
    wanted: Wanted,
    parked: usize,
    present: Vec<bool>,
    /// Whether the processors are held back for a while by a throttle, as a
    /// pause holds them, without the machine being wanted paused.
    throttled: bool,
    /// Whether a save of a protected machine holds the processors still for
    /// an instant (Stopper), as a pause holds them.
    held: bool,
    /// How many processors' threads have ended: they never park again.
    ended: usize,
    /// Whether every processor but the first is held back until the guest
    /// has taken its new randomness, and since when the machine is wanted
    /// running: [`ALONE`] after that, they run all the same.
    alone: Alone,
    /// How often a parked processor was woken.
    #[cfg(test)]
    woken: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Alone {
    No,
    Held { since: Option<Instant> },
}

/// The longest the processors but the first of a machine carried on wait,
/// once it runs, for its guest to say that it has taken its new randomness.
pub const ALONE: Duration = Duration::from_millis(20);

impl GateState {
    /// Whether processor `id` is held back for the first alone, now; and
    /// lets the others go once [`ALONE`] has passed since it ran.
    fn held_alone(&mut self, id: usize) -> bool {
        match self.alone {
            Alone::Held { since: Some(since) } if since.elapsed() >= ALONE => {
                self.alone = Alone::No;
                tracing::warn!(
                    "the machine's guest did not say within {ALONE:?} that it took its new randomness: its other processors run all the same"
                );
                false
            }
            Alone::Held { .. } => id != 0,
            Alone::No => false,
        }
    }

    /// How long a processor held back for the first alone waits at most
    /// before it looks again.
    fn alone_left(&self) -> Option<Duration> {
        match self.alone {
            Alone::Held { since: Some(since) } => Some(ALONE.saturating_sub(since.elapsed())),
            Alone::Held { since: None } | Alone::No => None,
        }
    }
}

pub struct Gate {
    state: Mutex<GateState>,
    changed: Condvar,
    errands: Errands,
}

/// What a parked processor's own thread is asked to do with it. KVM gives a
/// processor to another thread only once it has taken it from the core it
/// last ran on, which took 95 µs for each on a server that is itself a
/// machine: a save that reads four processors has not got that long.
pub type Errand = Arc<dyn Fn(usize, &VcpuFd) + Send + Sync>;

#[derive(Default)]
struct Errands {
    what: Mutex<Option<Errand>>,
    /// Counted up for each errand.
    turn: AtomicU64,
    /// How many parked processors still have it to do.
    left: AtomicUsize,
    /// `GateState::held` and `GateState::parked`, for those who look without
    /// the lock.
    held: AtomicBool,
    parked: AtomicUsize,
}

/// How long a processor held for a save looks out for its errand and for its
/// leave to go on before it sleeps: a save takes less, and being woken takes
/// longer than most of a save.
const LOOKS_OUT: Duration = Duration::from_millis(1);

/// How long it does so while another one is late. After that it sleeps: on a
/// server that has no more cores than the machine has processors, that one
/// may be waiting for a core, and gets one once this one is idle.
const ONE_IS_LATE: Duration = Duration::from_micros(80);

/// Looks again in a moment. Whoever waits for this very core has it first.
pub(crate) fn look_again() {
    for _ in 0..30 {
        std::hint::spin_loop();
    }
    std::thread::yield_now();
}

impl Errands {
    /// Looks out, without sleeping, for an errand after `turn` and for the
    /// leave to go on: false once it is better to sleep. `all` is how many
    /// processors there are to park.
    fn come(&self, turn: u64, all: usize) -> bool {
        let began = std::time::Instant::now();
        while self.turn.load(Ordering::Acquire) == turn && self.held.load(Ordering::Acquire) {
            look_again();
            let late =
                self.parked.load(Ordering::Acquire) < all || self.left.load(Ordering::Acquire) != 0;
            if began.elapsed() > if late { ONE_IS_LATE } else { LOOKS_OUT } {
                return false;
            }
        }
        true
    }
}

impl Gate {
    pub fn new(wanted: Wanted, present: Vec<bool>) -> Self {
        Self {
            state: Mutex::new(GateState {
                wanted,
                parked: 0,
                present,
                throttled: false,
                held: false,
                ended: 0,
                alone: Alone::No,
                #[cfg(test)]
                woken: 0,
            }),
            changed: Condvar::new(),
            errands: Errands::default(),
        }
    }

    /// Holds every processor but the first back, once the machine runs,
    /// until [`Self::all_may_run`] or [`ALONE`] after it first runs: a
    /// machine carried on takes its new randomness on its first processor
    /// before any other runs a draw of the old.
    pub fn first_alone(&self) {
        let mut state = lock(&self.state);
        let since = (state.wanted == Wanted::Run).then(Instant::now);
        state.alone = Alone::Held { since };
    }

    /// Lets every processor run again, as the guest says it has taken its
    /// new randomness; says how long the first ran alone, when it did.
    pub fn all_may_run(&self) -> Option<Duration> {
        let mut state = lock(&self.state);
        let alone = match state.alone {
            Alone::Held { since } => since.map(|since| since.elapsed()),
            Alone::No => return None,
        };
        state.alone = Alone::No;
        drop(state);
        self.changed.notify_all();
        alone
    }

    pub fn set_present(&self, id: usize, present: bool) {
        if let Some(slot) = lock(&self.state).present.get_mut(id) {
            *slot = present;
        }
        self.changed.notify_all();
    }

    pub fn present(&self) -> Vec<bool> {
        lock(&self.state).present.clone()
    }

    pub fn set(&self, wanted: Wanted) {
        let mut state = lock(&self.state);
        state.wanted = wanted;
        if wanted == Wanted::Run
            && let Alone::Held { since: None } = state.alone
        {
            state.alone = Alone::Held {
                since: Some(Instant::now()),
            };
        }
        drop(state);
        self.changed.notify_all();
    }

    /// A throttle holds back only a machine that runs: the processors of one
    /// wanted paused are parked whatever it says, and are not woken for it.
    fn set_throttled(&self, throttled: bool) {
        let mut state = lock(&self.state);
        state.throttled = throttled;
        if state.wanted == Wanted::Run {
            self.changed.notify_all();
        }
    }

    fn wanted(&self) -> Wanted {
        lock(&self.state).wanted
    }

    fn wanted_by(&self, id: usize) -> Wanted {
        let mut state = lock(&self.state);
        let wanted = state.wanted;
        match wanted {
            Wanted::Run
                if state.throttled
                    || state.held
                    || !state.present.get(id).copied().unwrap_or(false)
                    || state.held_alone(id) =>
            {
                Wanted::Pause
            }
            wanted => wanted,
        }
    }

    #[cfg(test)]
    fn park(&self, id: usize) -> Wanted {
        self.park_with(id, |_| {})
    }

    /// Holds the processor's thread until the processor may run again, and
    /// has it `run` each errand it is given meanwhile.
    fn park_with(&self, id: usize, run: impl Fn(&Errand)) -> Wanted {
        let mut state = lock(&self.state);
        state.parked += 1;
        self.errands.parked.store(state.parked, Ordering::Release);
        self.changed.notify_all();
        let mut turn = self.errands.turn.load(Ordering::Acquire);
        let mut looks_out = true;
        while state.wanted == Wanted::Pause
            || (state.wanted == Wanted::Run
                && (state.throttled
                    || state.held
                    || !state.present.get(id).copied().unwrap_or(false)
                    || state.held_alone(id)))
        {
            let now = self.errands.turn.load(Ordering::Acquire);
            if now != turn {
                turn = now;
                drop(state);
                let errand = lock(&self.errands.what).clone();
                if let Some(errand) = errand {
                    run(&errand);
                }
                self.errands.left.fetch_sub(1, Ordering::AcqRel);
                state = lock(&self.state);
                continue;
            }
            if state.held && looks_out {
                let all = state.present.len() - state.ended;
                drop(state);
                looks_out = self.errands.come(turn, all);
                state = lock(&self.state);
                continue;
            }
            state = match state.alone_left() {
                Some(left) => {
                    self.changed
                        .wait_timeout(state, left)
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .0
                }
                None => self
                    .changed
                    .wait(state)
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            };
            looks_out = true;
            #[cfg(test)]
            {
                state.woken += 1;
            }
        }
        state.parked -= 1;
        self.errands.parked.store(state.parked, Ordering::Release);
        self.changed.notify_all();
        state.wanted
    }

    fn all_parked(&self, count: usize, patience: Duration) -> bool {
        let state = lock(&self.state);
        let (state, _) = self
            .changed
            .wait_timeout_while(state, patience, |state| {
                state.wanted == Wanted::Pause && state.parked < count
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.parked >= count
    }

    /// A processor's thread ends.
    fn ends(&self) {
        lock(&self.state).ended += 1;
        self.changed.notify_all();
    }

    /// Has every parked processor's own thread run `errand`, all at once,
    /// while the caller does `meanwhile`, and returns once each has.
    pub fn with(&self, errand: &Errand, meanwhile: impl FnOnce()) {
        self.begin(errand);
        meanwhile();
        self.finish();
    }

    /// Has every parked processor's own thread run `errand`, and does not
    /// wait for them: `finish` has to be called before anything else.
    fn begin(&self, errand: &Errand) {
        {
            let state = lock(&self.state);
            *lock(&self.errands.what) = Some(errand.clone());
            self.errands.left.store(state.parked, Ordering::Release);
            self.errands.turn.fetch_add(1, Ordering::AcqRel);
        }
        self.changed.notify_all();
    }

    fn finish(&self) {
        while self.errands.left.load(Ordering::Acquire) != 0 {
            look_again();
        }
        *lock(&self.errands.what) = None;
    }

    fn hold(&self, held: bool) {
        lock(&self.state).held = held;
        self.errands.held.store(held, Ordering::Release);
        if !held {
            self.changed.notify_all();
        }
    }

    /// Waits until each of `count` processors is parked or has ended: `None`
    /// when that took longer than `patience`, or else whether none has ended.
    fn all_held(&self, count: usize, patience: Duration) -> Option<bool> {
        let (state, _) = self
            .changed
            .wait_timeout_while(lock(&self.state), patience, |state| {
                state.parked + state.ended < count
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (state.parked + state.ended >= count).then_some(state.ended == 0)
    }
}

thread_local! {
    static RUN: Cell<*mut kvm_run> = const { Cell::new(null_mut()) };
}

extern "C" fn kicked(_: libc::c_int) {
    RUN.with(|run| {
        let run = run.get();
        if !run.is_null() {
            // SAFETY: the pointer is this thread's own mapping of its vcpu's kvm_run, set while the vcpu runs on it.
            unsafe { (*run).immediate_exit = 1 };
        }
    });
}

pub(crate) fn kick_signal() -> libc::c_int {
    libc::SIGRTMIN() + 4
}

pub(crate) fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // SAFETY: a zeroed sigaction is valid, and the handler only writes through a thread-local pointer.
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = kicked as *const () as usize;
            libc::sigemptyset(&raw mut action.sa_mask);
            libc::sigaction(kick_signal(), &raw const action, null_mut());
        }
    });
}

pub struct Buses {
    pub ports: Bus,
    pub memory: Bus,
    pub psci: super::arch::Psci,
    /// What the machine is shown read-only (its assets), by guest address:
    /// cache maintenance there is stepped over on arm64 (arch's abort.rs).
    pub readonly: Vec<std::ops::Range<u64>>,
}

/// Interrupts processor thread `thread` out of KVM_RUN.
pub fn kick_thread(thread: libc::pthread_t) {
    // SAFETY: the caller names a processor's thread, which lives as long as
    // the machine's processors; the signal's handler is installed.
    unsafe { libc::pthread_kill(thread, kick_signal()) };
}

pub struct Processor {
    thread: JoinHandle<()>,
}

/// What a pause found of the machine's processors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Paused {
    /// Each is held still where it was.
    Whole,
    /// One's thread had ended (the machine powered off or reset, or KVM
    /// failed it): the machine is ending, and its state is not to be taken.
    Ended,
}

pub type Vcpu = Arc<Mutex<VcpuFd>>;

pub struct Processors {
    gate: Arc<Gate>,
    running: Vec<Processor>,
    vcpus: Vec<Vcpu>,
    share: Arc<std::sync::atomic::AtomicU64>,
    throttler: Mutex<Option<JoinHandle<()>>>,
}

/// How long one turn of a throttle is: the processors run its share of it
/// and are held back the rest.
const TURN: Duration = Duration::from_millis(10);

impl Processors {
    pub fn start(
        gate: Arc<Gate>,
        vcpus: Vec<VcpuFd>,
        buses: Arc<Buses>,
        endings: UnboundedSender<Ending>,
    ) -> std::io::Result<Self> {
        install();
        buses.psci.seed(&vcpus);
        let vcpus: Vec<Vcpu> = vcpus
            .into_iter()
            .map(|vcpu| Arc::new(Mutex::new(vcpu)))
            .collect();
        let mut running = Vec::with_capacity(vcpus.len());
        for (id, vcpu) in vcpus.iter().cloned().enumerate() {
            let its_gate = gate.clone();
            let buses = buses.clone();
            let endings = endings.clone();
            let spawned = spawn(
                std::thread::Builder::new().name(format!("virtax-cpu-{id}")),
                move || run(id, vcpu, &its_gate, &buses, &endings),
            );
            match spawned {
                Ok(thread) => running.push(Processor { thread }),
                // The threads made so far end with the start: none is left
                // parked, holding its processor, until the vmm ends.
                Err(error) => {
                    end_all(&gate, running);
                    return Err(error);
                }
            }
        }
        Ok(Self {
            gate,
            running,
            vcpus,
            share: Arc::new(std::sync::atomic::AtomicU64::new(1.0f64.to_bits())),
            throttler: Mutex::new(None),
        })
    }

    /// Lets the processors run only `share` of the time, from just above 0
    /// to 1; 1 lets them run freely again. A paused machine stays paused.
    pub fn throttle(&self, share: f64) {
        let share = share.clamp(0.01, 1.0);
        self.share
            .store(share.to_bits(), std::sync::atomic::Ordering::Relaxed);
        let mut throttler = lock(&self.throttler);
        if share >= 1.0 {
            if let Some(running) = throttler.take() {
                let _ = running.join();
            }
            self.gate.set_throttled(false);
            return;
        }
        if throttler
            .as_ref()
            .is_some_and(|running| !running.is_finished())
        {
            return;
        }
        let (gate, shared) = (self.gate.clone(), self.share.clone());
        let threads: Vec<libc::pthread_t> = self
            .running
            .iter()
            .map(|processor| processor.thread.as_pthread_t())
            .collect();
        let spawned = std::thread::Builder::new()
            .name("virtax-throttle".into())
            .spawn(move || {
                loop {
                    let share = f64::from_bits(shared.load(std::sync::atomic::Ordering::Relaxed));
                    let wanted = gate.wanted();
                    if share >= 1.0 || wanted == Wanted::Stop {
                        gate.set_throttled(false);
                        return;
                    }
                    // A paused machine's processors are parked: neither held
                    // back nor kicked for the throttle until it runs again.
                    if wanted == Wanted::Pause {
                        std::thread::sleep(TURN);
                        continue;
                    }
                    gate.set_throttled(false);
                    std::thread::sleep(TURN.mul_f64(share));
                    gate.set_throttled(true);
                    for thread in &threads {
                        // SAFETY: the processors' threads are joined only after this thread is stopped and joined (Processors::drop), so each pthread_t is valid; the signal's handler is installed.
                        unsafe { libc::pthread_kill(*thread, kick_signal()) };
                    }
                    std::thread::sleep(TURN.mul_f64(1.0 - share));
                }
            });
        match spawned {
            Ok(running) => *throttler = Some(running),
            Err(error) => tracing::warn!(%error, "cannot throttle the machine's processors"),
        }
    }

    pub fn vcpus(&self) -> &[Vcpu] {
        &self.vcpus
    }

    pub fn present(&self) -> Vec<bool> {
        self.gate.present()
    }

    pub fn kick(&self) {
        for processor in &self.running {
            // SAFETY: the thread has not been joined, so its pthread_t is valid; the signal's handler is installed.
            unsafe { libc::pthread_kill(processor.thread.as_pthread_t(), kick_signal()) };
        }
    }

    /// Holds the machine's processors still: returns once each processor
    /// whose thread still runs has parked. A processor whose thread ended (the
    /// machine powered off, reset, or KVM failed it) never parks, and is not
    /// waited on: the pause says so. A parked processor runs nothing, so none
    /// ends while the machine is held.
    pub fn pause(&self) -> Paused {
        self.gate.set(Wanted::Pause);
        self.kick();
        while !self
            .gate
            .all_parked(self.still_running(), Duration::from_millis(20))
        {
            if self.gate.wanted() != Wanted::Pause {
                break;
            }
            self.kick();
        }
        match self.still_running() < self.running.len() {
            true => Paused::Ended,
            false => Paused::Whole,
        }
    }

    pub fn resume(&self) {
        self.gate.set(Wanted::Run);
    }

    /// How many of the processors' threads have not ended.
    fn still_running(&self) -> usize {
        self.running
            .iter()
            .filter(|processor| !processor.thread.is_finished())
            .count()
    }
}

/// Holds a machine's processors still for an instant and lets them go on, from a thread of its own, for a save of a
/// protected machine. Whoever pauses the machine meanwhile is not disturbed: it stays paused when this lets go.
///
/// It must not be used once the machine's `Processors` are dropped.
#[derive(Clone)]
pub struct Stopper {
    gate: Arc<Gate>,
    threads: Vec<libc::pthread_t>,
}

// SAFETY: a pthread_t names a thread for whoever asks; the processors' threads live as long as the machine.
unsafe impl Send for Stopper {}

impl Stopper {
    /// Returns once no processor runs any more. False when one's thread had ended: the machine is ending.
    pub fn stop(&self) -> bool {
        self.gate.hold(true);
        let mut patience = Duration::ZERO;
        loop {
            if let Some(whole) = self.gate.all_held(self.threads.len(), patience) {
                return whole;
            }
            for thread in &self.threads {
                kick_thread(*thread);
            }
            patience = Duration::from_millis(5);
        }
    }

    pub fn go(&self) {
        self.gate.hold(false);
    }

    /// How many processors there are.
    pub fn processors(&self) -> usize {
        self.threads.len()
    }

    /// How long the processors have run so far, all together. One that waits for something to do does not run.
    pub fn ran(&self) -> Duration {
        let ran = |thread: &libc::pthread_t| {
            let mut clock = 0;
            let mut time = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // SAFETY: the threads live as long as the machine, and both calls write only what they are given.
            let said = unsafe {
                libc::pthread_getcpuclockid(*thread, &raw mut clock) == 0
                    && libc::clock_gettime(clock, &raw mut time) == 0
            };
            match said {
                true => Duration::new(time.tv_sec as u64, time.tv_nsec as u32),
                false => Duration::ZERO,
            }
        };
        self.threads.iter().map(ran).sum()
    }
}

impl Processors {
    pub fn gate(&self) -> Arc<Gate> {
        self.gate.clone()
    }

    pub fn stopper(&self) -> Stopper {
        Stopper {
            gate: self.gate.clone(),
            threads: self
                .running
                .iter()
                .map(|processor| processor.thread.as_pthread_t())
                .collect(),
        }
    }
}

impl Drop for Processors {
    fn drop(&mut self) {
        self.throttle(1.0);
        end_all(&self.gate, std::mem::take(&mut self.running));
    }
}

/// Ends each processor's thread and joins it: the machine is wanted stopped,
/// and each is kicked until it has ended.
fn end_all(gate: &Gate, running: Vec<Processor>) {
    gate.set(Wanted::Stop);
    for processor in running {
        while !processor.thread.is_finished() {
            // SAFETY: the thread has not been joined, so its pthread_t is valid; the signal's handler is installed.
            unsafe { libc::pthread_kill(processor.thread.as_pthread_t(), kick_signal()) };
            std::thread::sleep(Duration::from_millis(5));
        }
        let _ = processor.thread.join();
    }
}

/// Spawns a processor's thread; under test, the one `SPAWN_FAILS_AT` names
/// fails, as a host out of threads makes it.
fn spawn<F: FnOnce() + Send + 'static>(
    builder: std::thread::Builder,
    run: F,
) -> std::io::Result<JoinHandle<()>> {
    #[cfg(test)]
    if SPAWN_FAILS_AT
        .with(|at| at.get() == Some(SPAWNED.with(|spawned| spawned.replace(spawned.get() + 1))))
    {
        return Err(std::io::Error::from(std::io::ErrorKind::OutOfMemory));
    }
    builder.spawn(run)
}

#[cfg(test)]
thread_local! {
    static SPAWN_FAILS_AT: Cell<Option<usize>> = const { Cell::new(None) };
    static SPAWNED: Cell<usize> = const { Cell::new(0) };
}

/// For the vmm's own tests: what would go wrong if a processor were held with an access half done.
#[cfg(feature = "testing")]
pub mod testing {
    use super::{AtomicBool, Ordering};

    pub(super) static HALVES: AtomicBool = AtomicBool::new(false);

    pub fn leave_halves(leave: bool) {
        HALVES.store(leave, Ordering::Relaxed);
    }
}

/// What one run of a processor came to.
enum Step {
    /// It left for an access or a call, which was done.
    Went,
    /// It was interrupted (a kick, or the immediate exit asked).
    Interrupted,
    /// The machine ends.
    Ended(Ending),
}

/// Runs processor `id` once, and does what it left for.
fn step(id: usize, vcpu: &mut VcpuFd, buses: &Buses) -> Step {
    match vcpu.run() {
        Ok(VcpuExit::IoIn(port, data)) => buses.ports.read(u64::from(port), data),
        Ok(VcpuExit::IoOut(port, data)) => buses.ports.write(u64::from(port), data),
        Ok(VcpuExit::MmioRead(address, data)) => buses.memory.read(address, data),
        Ok(VcpuExit::MmioWrite(address, data)) => buses.memory.write(address, data),
        Ok(VcpuExit::Shutdown) => return Step::Ended(Ending::Reset),
        Ok(VcpuExit::SystemEvent(kind, _)) => {
            return Step::Ended(match kind {
                kvm_bindings::KVM_SYSTEM_EVENT_SHUTDOWN => Ending::PowerOff,
                kvm_bindings::KVM_SYSTEM_EVENT_RESET => Ending::Reset,
                other => {
                    Ending::Crash(super::Fault::Faulted.said(&format!("system event {other}")))
                }
            });
        }
        Ok(VcpuExit::Hlt) => std::thread::yield_now(),
        Ok(VcpuExit::FailEntry(reason, cpu)) => {
            return Step::Ended(Ending::Crash(
                super::Fault::Refused("to enter a processor of the machine")
                    .said(&format!("entry failed on cpu {cpu}: {reason:#x}")),
            ));
        }
        Ok(VcpuExit::InternalError) => {
            return Step::Ended(Ending::Crash(
                super::Fault::Refused("to go on running a processor of the machine")
                    .said("KVM internal error"),
            ));
        }
        Ok(VcpuExit::Hypercall(call)) => {
            let function = call.nr;
            buses.psci.call(id, vcpu, function, kick_thread);
        }
        #[cfg(target_arch = "aarch64")]
        Ok(VcpuExit::Unsupported(kvm_bindings::KVM_EXIT_ARM_NISV)) => {
            if let Err(words) = super::arch::without_syndrome(vcpu, &buses.readonly) {
                return Step::Ended(Ending::Crash(super::Fault::Faulted.said(&words)));
            }
        }
        Ok(other) => tracing::debug!(exit = ?other, "unhandled exit"),
        Err(error) if matches!(error.errno(), libc::EINTR | libc::EAGAIN) => {
            return Step::Interrupted;
        }
        Err(error) => {
            let fault = super::Fault::of_run(&std::io::Error::from_raw_os_error(error.errno()));
            return Step::Ended(Ending::Crash(
                fault.said(&format!("cannot run a processor: {error}")),
            ));
        }
    }
    Step::Went
}

/// Finishes every access the processor had begun, running nothing more of
/// the machine: KVM completes an access only at the next KVM_RUN, and
/// completing one may begin its next part with no instruction run (the
/// second half of an access split across pages, the next element of a rep
/// string), which is done as any access is, until KVM says it is held.
fn settle(id: usize, vcpu: &mut VcpuFd, buses: &Buses) -> Option<Ending> {
    #[cfg(feature = "testing")]
    if testing::HALVES.load(std::sync::atomic::Ordering::Relaxed) {
        return None;
    }
    vcpu.set_kvm_immediate_exit(1);
    let ending = loop {
        match step(id, vcpu, buses) {
            Step::Went => {}
            Step::Interrupted => break None,
            Step::Ended(ending) => break Some(ending),
        }
    };
    vcpu.set_kvm_immediate_exit(0);
    ending
}

fn run(id: usize, cell: Vcpu, gate: &Gate, buses: &Buses, endings: &UnboundedSender<Ending>) {
    RUN.with(|run| run.set(lock(&cell).get_kvm_run()));
    // SAFETY: pthread_self has no preconditions.
    buses.psci.here(id, unsafe { libc::pthread_self() });
    let ending = loop {
        match gate.wanted_by(id) {
            Wanted::Run => {}
            Wanted::Pause => {
                let mut vcpu = lock(&cell);
                // A start the machine was answered SUCCESS for is applied
                // before the pause, so that a state taken now has it.
                buses.psci.before_run(id, &vcpu);
                if let Some(ending) = settle(id, &mut vcpu, buses) {
                    break Some(ending);
                }
                drop(vcpu);
                match gate.park_with(id, |errand| errand(id, &lock(&cell))) {
                    Wanted::Stop => break None,
                    _ => continue,
                }
            }
            Wanted::Stop => break None,
        }
        let mut vcpu = lock(&cell);
        buses.psci.before_run(id, &vcpu);
        match step(id, &mut vcpu, buses) {
            Step::Went => {}
            Step::Interrupted => vcpu.set_kvm_immediate_exit(0),
            Step::Ended(ending) => break Some(ending),
        }
    };
    RUN.with(|run| run.set(null_mut()));
    gate.ends();
    tracing::debug!(?ending, "a processor stops");
    if let Some(ending) = ending {
        let _ = endings.send(ending);
    }
}

#[cfg(test)]
#[path = "vcpu_pause_tests.rs"]
mod pause_tests;

#[cfg(all(test, target_arch = "x86_64"))]
#[path = "vcpu_settle_tests.rs"]
mod settle_tests;

#[cfg(test)]
#[path = "vcpu_alone_tests.rs"]
mod alone_tests;
