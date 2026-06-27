//! The Watchdog supervisor.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use log::{info, warn};
use racefree_filelock::{FileLock, LockError};

use crate::backoff::Backoff;
use crate::gates::Gate;
use crate::log_rotate::rotate_log;

/// What the supervisor runs each cycle.
pub enum Target {
    /// A Rust callable that returns an exit code. Boxed so the supervisor
    /// owns it. `&mut self` (via FnMut) lets the closure keep state
    /// across cycles.
    Callable(Box<dyn FnMut() -> i32 + Send>),
    /// A subprocess command. `subprocess::Command` is invoked with these
    /// args each cycle. Non-zero exit code counts as failure.
    Command(Vec<String>),
}

impl Target {
    /// Convenience: wrap a callable.
    pub fn callable<F: FnMut() -> i32 + Send + 'static>(f: F) -> Self {
        Self::Callable(Box::new(f))
    }

    /// Convenience: wrap a subprocess command.
    pub fn command<S: Into<String>, I: IntoIterator<Item = S>>(args: I) -> Self {
        Self::Command(args.into_iter().map(Into::into).collect())
    }
}

impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Target::Callable(_) => write!(f, "Target::Callable(<fn>)"),
            Target::Command(args) => write!(f, "Target::Command({args:?})"),
        }
    }
}

/// Long-running process supervisor.
pub struct Watchdog {
    target: Target,
    lock_path: PathBuf,
    gates: Vec<Box<dyn Gate>>,
    backoff: Backoff,
    check_interval: Duration,
    log_path: Option<PathBuf>,
    log_max_bytes: u64,
    log_keep: u32,
    identity: Option<String>,
    max_cycles: Option<u32>,
    stop_flag: Arc<AtomicBool>,
    cycle_count: u32,
}

/// POSIX EX_TEMPFAIL — exit code returned when a peer holds the singleton lock.
pub const EX_TEMPFAIL: i32 = 75;

impl Watchdog {
    pub fn builder() -> WatchdogBuilder {
        WatchdogBuilder::default()
    }

    /// A clone of the internal stop flag. Set this to `true` from a
    /// signal handler or another thread to request graceful shutdown.
    pub fn stop_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stop_flag)
    }

    pub fn cycle_count(&self) -> u32 {
        self.cycle_count
    }

    /// Run the supervisor loop.
    ///
    /// Returns `0` on graceful shutdown, [`EX_TEMPFAIL`] (75) if the
    /// singleton lock is held by a live peer.
    pub fn run(mut self) -> i32 {
        // Log rotation at startup (single-writer assumption is safe here).
        if let Some(p) = &self.log_path {
            if rotate_log(p, self.log_max_bytes, self.log_keep) {
                info!("rotated log {}", p.display());
            }
        }

        // Acquire singleton lock.
        let lock_result = match &self.identity {
            Some(id) => FileLock::acquire_with_identity(&self.lock_path, id),
            None => FileLock::acquire(&self.lock_path),
        };
        let _lock = match lock_result {
            Ok(l) => l,
            Err(LockError::Held(h)) => {
                warn!(
                    "another supervisor (PID {}) holds {} — exiting",
                    h.holder_pid,
                    self.lock_path.display()
                );
                return EX_TEMPFAIL;
            }
            Err(LockError::Io(e)) => {
                warn!(
                    "could not acquire lock {}: {e} — exiting",
                    self.lock_path.display()
                );
                return EX_TEMPFAIL;
            }
        };

        info!(
            "supervisor started (lock={}, gates={:?})",
            self.lock_path.display(),
            self.gates
                .iter()
                .map(|g| g.name().to_string())
                .collect::<Vec<_>>()
        );

        let rc = self.main_loop();
        info!("supervisor stopped");
        rc
    }

    fn main_loop(&mut self) -> i32 {
        while !self.stop_flag.load(Ordering::SeqCst) {
            if let Some(max) = self.max_cycles {
                if self.cycle_count >= max {
                    info!("reached max_cycles={max}; exiting");
                    return 0;
                }
            }

            // Pre-cycle gates.
            if let Some(reason) = self.check_gates() {
                info!("gate blocked cycle: {reason}");
                if !self.sleep_interruptible(self.check_interval) {
                    break;
                }
                continue;
            }

            self.cycle_count = self.cycle_count.saturating_add(1);
            info!("cycle {} starting", self.cycle_count);
            let started = Instant::now();
            let rc = self.run_target_once();
            let elapsed = started.elapsed();

            let sleep_for = if rc == 0 {
                let s = self.backoff.success();
                info!(
                    "cycle {} done in {:.1}s (rc=0, next sleep {}s)",
                    self.cycle_count,
                    elapsed.as_secs_f64(),
                    s.as_secs()
                );
                s
            } else {
                let s = self.backoff.failure();
                warn!(
                    "cycle {} FAILED in {:.1}s (rc={}, consecutive_failures={}, next sleep {}s, paused={})",
                    self.cycle_count,
                    elapsed.as_secs_f64(),
                    rc,
                    self.backoff.consecutive_failures(),
                    s.as_secs(),
                    self.backoff.paused()
                );
                s
            };

            if !self.sleep_interruptible(sleep_for) {
                break;
            }
        }
        0
    }

    fn check_gates(&mut self) -> Option<String> {
        for g in &mut self.gates {
            let (allowed, reason) = g.check();
            if !allowed {
                return Some(format!("gate {:?}: {reason}", g.name()));
            }
        }
        None
    }

    fn run_target_once(&mut self) -> i32 {
        match &mut self.target {
            Target::Callable(f) => {
                // Catch panics so one bad cycle doesn't kill the supervisor.
                // Allow the closure here: `f` is &mut Box<dyn FnMut() -> i32>;
                // passing it directly to AssertUnwindSafe trips clippy on the
                // type inference path but works at runtime — easier to keep
                // the explicit closure for readability.
                #[allow(clippy::redundant_closure)]
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f()));
                match result {
                    Ok(code) => code,
                    Err(_) => {
                        warn!("target panicked; treating as failure");
                        1
                    }
                }
            }
            Target::Command(args) => {
                if args.is_empty() {
                    warn!("subprocess target is empty; treating as failure");
                    return 1;
                }
                let mut cmd = Command::new(&args[0]);
                cmd.args(&args[1..]);
                match cmd.status() {
                    Ok(status) => status.code().unwrap_or(1),
                    Err(e) => {
                        warn!("target subprocess failed: {e}");
                        if e.kind() == std::io::ErrorKind::NotFound {
                            127
                        } else {
                            1
                        }
                    }
                }
            }
        }
    }

    fn sleep_interruptible(&self, total: Duration) -> bool {
        let mut slept = Duration::ZERO;
        while slept < total {
            if self.stop_flag.load(Ordering::SeqCst) {
                return false;
            }
            let chunk = std::cmp::min(Duration::from_millis(100), total - slept);
            thread::sleep(chunk);
            slept += chunk;
        }
        true
    }
}

// ── Builder ──────────────────────────────────────────────

#[derive(Default)]
pub struct WatchdogBuilder {
    target: Option<Target>,
    lock_path: Option<PathBuf>,
    gates: Vec<Box<dyn Gate>>,
    backoff: Option<Backoff>,
    check_interval: Option<Duration>,
    log_path: Option<PathBuf>,
    log_max_bytes: Option<u64>,
    log_keep: Option<u32>,
    identity: Option<String>,
    max_cycles: Option<u32>,
    stop_flag: Option<Arc<AtomicBool>>,
}

impl WatchdogBuilder {
    pub fn target(mut self, t: Target) -> Self {
        self.target = Some(t);
        self
    }
    pub fn lock_path(mut self, p: impl AsRef<Path>) -> Self {
        self.lock_path = Some(p.as_ref().to_path_buf());
        self
    }
    pub fn gate<G: Gate + 'static>(mut self, g: G) -> Self {
        self.gates.push(Box::new(g));
        self
    }
    pub fn gates(mut self, gates: Vec<Box<dyn Gate>>) -> Self {
        self.gates = gates;
        self
    }
    pub fn backoff(mut self, b: Backoff) -> Self {
        self.backoff = Some(b);
        self
    }
    pub fn check_interval(mut self, d: Duration) -> Self {
        self.check_interval = Some(d);
        self
    }
    pub fn log_path(mut self, p: impl AsRef<Path>) -> Self {
        self.log_path = Some(p.as_ref().to_path_buf());
        self
    }
    pub fn log_max_bytes(mut self, n: u64) -> Self {
        self.log_max_bytes = Some(n);
        self
    }
    pub fn log_keep(mut self, n: u32) -> Self {
        self.log_keep = Some(n);
        self
    }
    pub fn identity(mut self, s: impl Into<String>) -> Self {
        self.identity = Some(s.into());
        self
    }
    pub fn max_cycles(mut self, n: u32) -> Self {
        self.max_cycles = Some(n);
        self
    }
    pub fn stop_flag(mut self, f: Arc<AtomicBool>) -> Self {
        self.stop_flag = Some(f);
        self
    }

    pub fn build(self) -> Result<Watchdog, String> {
        let target = self.target.ok_or("target is required")?;
        let lock_path = self.lock_path.ok_or("lock_path is required")?;
        let check_interval = self.check_interval.unwrap_or(Duration::from_secs(60));
        if check_interval.is_zero() {
            return Err("check_interval must be > 0".to_string());
        }
        Ok(Watchdog {
            target,
            lock_path,
            gates: self.gates,
            backoff: self.backoff.unwrap_or_default(),
            check_interval,
            log_path: self.log_path,
            log_max_bytes: self.log_max_bytes.unwrap_or(10 * 1024 * 1024),
            log_keep: self.log_keep.unwrap_or(3),
            identity: self.identity,
            max_cycles: self.max_cycles,
            stop_flag: self
                .stop_flag
                .unwrap_or_else(|| Arc::new(AtomicBool::new(false))),
            cycle_count: 0,
        })
    }
}
