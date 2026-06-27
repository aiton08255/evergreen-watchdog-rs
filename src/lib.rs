//! evergreen-watchdog — process supervisor for long-running scheduled cycles.
//!
//! Rust port of the [Python crate of the same name](https://github.com/aiton08255/evergreen-watchdog).
//!
//! # Quick example
//!
//! ```no_run
//! use evergreen_watchdog::{Backoff, FileFlagGate, InternetGate, RAMGate, Target, Watchdog};
//! use std::time::Duration;
//!
//! let watchdog = Watchdog::builder()
//!     .target(Target::callable(|| {
//!         // your job
//!         0
//!     }))
//!     .lock_path("/tmp/myjob.pid")
//!     .gate(InternetGate::default())
//!     .gate(RAMGate::new(85.0, Duration::from_secs(3600)))
//!     .gate(FileFlagGate::new("/tmp/pause-myjob"))
//!     .backoff(Backoff::new(Duration::from_secs(60), Duration::from_secs(3600), 3))
//!     .build()
//!     .expect("watchdog config invalid");
//!
//! std::process::exit(watchdog.run());
//! ```

mod backoff;
mod gates;
mod log_rotate;
mod watchdog;

pub use backoff::Backoff;
pub use gates::{EnvVarGate, FileFlagGate, Gate, InternetGate, RAMGate};
pub use log_rotate::rotate_log;
pub use watchdog::{Target, Watchdog, WatchdogBuilder};
