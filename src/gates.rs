//! Pre-cycle gates.
//!
//! A gate is anything implementing the [`Gate`] trait. If any gate's
//! `check()` returns `(false, reason)` the watchdog skips the cycle
//! and sleeps until the next check interval.

use std::env;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Pre-cycle gate.
///
/// `check()` takes `&mut self` so stateful gates (like [`RAMGate`]'s
/// bypass timer) can track their own state across calls.
pub trait Gate: Send {
    fn name(&self) -> &str;
    /// Returns `(allowed, reason)`. `allowed=true` means the cycle may
    /// run. `reason` is informational; empty when allowed.
    fn check(&mut self) -> (bool, String);
}

// ── InternetGate ──────────────────────────────────────────

/// TCP-connect probe with fallback host list.
///
/// Tries each `host:port` in order. If any succeeds within `timeout`
/// the gate passes. Port 53 (DNS) by default because the canonical
/// fallback hosts (1.1.1.1, 9.9.9.9, 8.8.8.8) all run DNS there and
/// ICMP ping is unreliable behind some captive portals.
pub struct InternetGate {
    probes: Vec<(String, u16)>,
    timeout: Duration,
    name: String,
}

impl InternetGate {
    pub fn new(probes: Vec<(String, u16)>, timeout: Duration) -> Self {
        assert!(!probes.is_empty(), "at least one probe required");
        assert!(!timeout.is_zero(), "timeout must be > 0");
        Self {
            probes,
            timeout,
            name: "internet".to_string(),
        }
    }

    /// Default: probes 1.1.1.1 and 9.9.9.9 on port 53 with 3s timeout.
    pub fn default_probes() -> Vec<(String, u16)> {
        vec![("1.1.1.1".to_string(), 53), ("9.9.9.9".to_string(), 53)]
    }

    fn reachable(&self, host: &str, port: u16) -> bool {
        let addrs: Vec<SocketAddr> = match (host, port).to_socket_addrs() {
            Ok(it) => it.collect(),
            Err(_) => return false,
        };
        addrs
            .into_iter()
            .any(|addr| TcpStream::connect_timeout(&addr, self.timeout).is_ok())
    }
}

impl Default for InternetGate {
    fn default() -> Self {
        Self::new(Self::default_probes(), Duration::from_secs(3))
    }
}

impl Gate for InternetGate {
    fn name(&self) -> &str {
        &self.name
    }
    fn check(&mut self) -> (bool, String) {
        for (host, port) in &self.probes {
            if self.reachable(host, *port) {
                return (true, String::new());
            }
        }
        let names: Vec<String> = self
            .probes
            .iter()
            .map(|(h, p)| format!("{h}:{p}"))
            .collect();
        (
            false,
            format!(
                "no internet (none of [{}] reachable within {}s)",
                names.join(", "),
                self.timeout.as_secs_f64()
            ),
        )
    }
}

// ── RAMGate ───────────────────────────────────────────────

/// Pause cycles when RAM usage exceeds `max_pct`.
///
/// Bypass mechanism: if the gate has been blocking continuously for
/// `bypass_after` it returns allowed=true once (resetting the timer).
/// Without this, a wedged background process could pause the supervisor
/// forever.
pub struct RAMGate {
    max_pct: f32,
    bypass_after: Duration,
    first_block_at: Option<Instant>,
    name: String,
}

impl RAMGate {
    /// `max_pct` must be in (0, 100).
    pub fn new(max_pct: f32, bypass_after: Duration) -> Self {
        assert!(
            max_pct > 0.0 && max_pct < 100.0,
            "max_pct must be in (0, 100)"
        );
        Self {
            max_pct,
            bypass_after,
            first_block_at: None,
            name: "ram".to_string(),
        }
    }

    fn current_pct() -> f32 {
        use sysinfo::System;
        let mut sys = System::new();
        sys.refresh_memory();
        let total = sys.total_memory();
        if total == 0 {
            return 0.0;
        }
        (sys.used_memory() as f64 / total as f64 * 100.0) as f32
    }
}

impl Gate for RAMGate {
    fn name(&self) -> &str {
        &self.name
    }
    fn check(&mut self) -> (bool, String) {
        let pct = Self::current_pct();
        if pct <= self.max_pct {
            self.first_block_at = None;
            return (true, String::new());
        }

        let now = Instant::now();
        let first = *self.first_block_at.get_or_insert(now);
        let elapsed = now.saturating_duration_since(first);

        if elapsed >= self.bypass_after {
            self.first_block_at = None;
            return (
                true,
                format!(
                    "ram at {pct:.1}% > {:.1}% but bypass after {}s >= {}s",
                    self.max_pct,
                    elapsed.as_secs(),
                    self.bypass_after.as_secs()
                ),
            );
        }

        (
            false,
            format!(
                "ram at {pct:.1}% > {:.1}% (blocked {}s of {}s before bypass)",
                self.max_pct,
                elapsed.as_secs(),
                self.bypass_after.as_secs()
            ),
        )
    }
}

// ── FileFlagGate ──────────────────────────────────────────

/// Pause cycles while a flag file exists.
///
/// Operator API: `touch /tmp/pause-watchdog` to pause, `rm` to resume.
pub struct FileFlagGate {
    path: PathBuf,
    name: String,
}

impl FileFlagGate {
    pub fn new(path: impl AsRef<Path>) -> Self {
        let p = path.as_ref().to_path_buf();
        let display = p
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("flag")
            .to_string();
        Self {
            path: p,
            name: format!("file-flag:{display}"),
        }
    }
}

impl Gate for FileFlagGate {
    fn name(&self) -> &str {
        &self.name
    }
    fn check(&mut self) -> (bool, String) {
        if self.path.exists() {
            (false, format!("flag file {} exists", self.path.display()))
        } else {
            (true, String::new())
        }
    }
}

// ── EnvVarGate ────────────────────────────────────────────

/// Pause cycles while an env var is set.
///
/// If `blocking_value` is `None`, any non-empty value blocks. If `Some`,
/// only the exact matching value blocks.
pub struct EnvVarGate {
    var_name: String,
    blocking_value: Option<String>,
    name: String,
}

impl EnvVarGate {
    pub fn new(var_name: impl Into<String>) -> Self {
        let n = var_name.into();
        assert!(!n.is_empty(), "env var name required");
        let display = format!("env:{n}");
        Self {
            var_name: n,
            blocking_value: None,
            name: display,
        }
    }

    pub fn with_value(var_name: impl Into<String>, blocking_value: impl Into<String>) -> Self {
        let mut g = Self::new(var_name);
        g.blocking_value = Some(blocking_value.into());
        g
    }
}

impl Gate for EnvVarGate {
    fn name(&self) -> &str {
        &self.name
    }
    fn check(&mut self) -> (bool, String) {
        let val = match env::var(&self.var_name) {
            Ok(v) if !v.is_empty() => v,
            _ => return (true, String::new()),
        };
        match &self.blocking_value {
            None => (false, format!("env {}={:?} set", self.var_name, val)),
            Some(expected) if &val == expected => (
                false,
                format!("env {}={val:?} (matches blocking value)", self.var_name),
            ),
            _ => (true, String::new()),
        }
    }
}
