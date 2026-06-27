# evergreen-watchdog (Rust)

[![Crates.io](https://img.shields.io/crates/v/evergreen-watchdog.svg)](https://crates.io/crates/evergreen-watchdog)
[![Documentation](https://docs.rs/evergreen-watchdog/badge.svg)](https://docs.rs/evergreen-watchdog)

A Rust process supervisor for **long-running scheduled cycles** — jobs that need to keep running across crashes, sleep/wake, intermittent internet, and host reboots. Rust port of the [Python crate of the same name](https://github.com/aiton08255/evergreen-watchdog).

Pluggable pre-cycle gates (internet probe with fallback, RAM-pressure pause, custom flags), exponential backoff with operator-pause-after-N-failures, singleton lock (via [racefree-filelock](https://github.com/aiton08255/racefree-filelock-rs)) that survives the host's scheduler firing the supervisor twice on login.

> **Status (v0.1.0):** Source-only release. Not yet on crates.io. Install from git (see [Install](#install)). Publish planned.

---

## What this is

A `Watchdog` type that wraps your job (a Rust closure OR a subprocess command) and:

1. **Guarantees only one supervisor runs** at a time, even if the OS scheduler fires it twice.
2. **Checks pre-cycle gates** before each invocation. If any gate blocks (no internet, RAM tight, operator paused), the cycle is skipped and retried later.
3. **Backs off exponentially on failure**, capped at `max`. After N consecutive failures, jumps to a long pause (default 24h) so an operator can inspect instead of the supervisor producing more empty cycles.
4. **Survives the supervisor process dying** — the OS scheduler restarts it; the lock detects the dead PID and takes over safely.
5. **Rotates its own log** at startup so disk usage stays bounded.

Ships with a CLI binary (`evergreen-watchdog`) for wrapping any subprocess command without writing Rust.

## What this is NOT — read this first

| If you need... | Use... |
|---|---|
| **A real init system / service manager** | `systemd`, `launchd`, Windows Services, `nssm`. Don't try to replace these. |
| **A general-purpose process supervisor** (multiple services, dependency graphs, web UI) | `supervisord`, `s6`, `pm2` |
| **Container orchestration** | Kubernetes, Nomad, Docker Compose with `restart: always` |
| **A cron replacement with fancy scheduling** | `cron`, `systemd-timer`, Airflow, Prefect |
| **A blocking lock around a critical section inside one Rust process** | `std::sync::Mutex` |
| **Async support** (Tokio integration) | This crate is sync. Wrap `Watchdog::run` in `spawn_blocking` if needed. |

**Use this when**: you have ONE long-running job on ONE machine, and you need it to keep running across failures with operator-friendly backoff and gating.

---

## Install

Source-only until v0.1.0 lands on crates.io. The transitive dep
[racefree-filelock](https://github.com/aiton08255/racefree-filelock-rs)
is also source-only for now; Cargo will pull it from git automatically.

```toml
# Cargo.toml
[dependencies]
evergreen-watchdog = { git = "https://github.com/aiton08255/evergreen-watchdog-rs" }
```

Or install the CLI binary directly:

```bash
cargo install --git https://github.com/aiton08255/evergreen-watchdog-rs --bin evergreen-watchdog
```

Once published:

```toml
evergreen-watchdog = "0.1"
```

---

## Use — Rust API

```rust
use evergreen_watchdog::{Backoff, FileFlagGate, InternetGate, RAMGate, Target, Watchdog};
use std::time::Duration;

fn main() -> std::process::ExitCode {
    let wd = Watchdog::builder()
        .target(Target::callable(|| {
            // your job — return 0 for success, non-zero for failure
            do_work()
        }))
        .lock_path("/var/run/myjob.pid")
        .gate(InternetGate::default())
        .gate(RAMGate::new(85.0, Duration::from_secs(3600)))
        .gate(FileFlagGate::new("/tmp/pause-myjob"))
        .backoff(Backoff::new(
            Duration::from_secs(60),
            Duration::from_secs(3600),
            3,
        ))
        .log_path("/var/log/myjob.log")
        .build()
        .expect("watchdog config invalid");

    std::process::ExitCode::from(wd.run() as u8)
}
# fn do_work() -> i32 { 0 }
```

### Subprocess target

```rust
use evergreen_watchdog::{Target, Watchdog};

let wd = Watchdog::builder()
    .target(Target::command(vec!["python", "/opt/myjob/cycle.py"]))
    .lock_path("/var/run/myjob.pid")
    .max_cycles(10) // for tests; omit to run forever
    .build()
    .unwrap();
wd.run();
```

### Graceful shutdown

Get a stop handle and set it from a signal handler or another thread:

```rust
use std::sync::atomic::Ordering;
let stop = wd.stop_handle();
// ...later, e.g. from a signal handler...
stop.store(true, Ordering::SeqCst);
```

The `Watchdog` checks the flag between cycles AND during sleep slices (100ms granularity), so shutdown is prompt.

## Use — CLI

```bash
evergreen-watchdog \
    --lock /var/run/myjob.pid \
    --log /var/log/myjob.log \
    --internet \
    --ram-max 85 \
    --flag-file /tmp/pause-myjob \
    --initial-sleep 60 \
    --max-sleep 3600 \
    --pause-after 3 \
    -- python /opt/myjob/cycle.py --batch-size 100
```

---

## Gates

A gate runs **before each cycle**. If `check()` returns `(false, reason)` the cycle is skipped and the supervisor sleeps `check_interval` seconds before checking again.

| Gate | Purpose | Knobs |
|---|---|---|
| `InternetGate` | TCP-connect probe; needs at least one host reachable. Default: 1.1.1.1 + 9.9.9.9 on port 53. | Multi-host fallback survives single-resolver outages. |
| `RAMGate(max_pct, bypass_after)` | Block when memory > `max_pct`. Bypass after N seconds blocked so wedged processes don't pause forever. Uses `sysinfo`. | Heuristic, not a guarantee. |
| `FileFlagGate(path)` | Block while a flag file exists. `touch` to pause, `rm` to resume. | Tiny, robust, easy to script. |
| `EnvVarGate(name)` / `EnvVarGate::with_value(name, val)` | Block when env var is set (any value, or a specific value). | Useful for "pause this systemd unit" via `systemctl edit`. |

### Custom gates

```rust
use evergreen_watchdog::Gate;

struct BusinessHoursGate;
impl Gate for BusinessHoursGate {
    fn name(&self) -> &str { "business-hours" }
    fn check(&mut self) -> (bool, String) {
        let h = chrono::Local::now().hour();
        if (9..17).contains(&h) {
            (false, format!("business hours ({}:00)", h))
        } else {
            (true, String::new())
        }
    }
}
```

---

## Backoff

```rust
use evergreen_watchdog::Backoff;
use std::time::Duration;

let b = Backoff::with_pause(
    Duration::from_secs(60),    // initial sleep on clean cycle
    Duration::from_secs(3600),  // cap on exponential schedule
    3,                          // pause_after_n
    Duration::from_secs(86400), // long-pause duration (24h default)
);
```

- After **success**: sleep `initial`.
- After failure **N**: sleep `min(initial * 2^(N-1), max)`.
- After **pause_after_n** consecutive failures: sleep jumps to `pause` (default 24h).
- A clean cycle resets the failure counter.

---

## Limitations — the honest list

1. **Not a replacement for systemd / init systems.** This supervises ONE job and assumes something else (systemd, Scheduled Task, launchd) restarts the supervisor itself if it dies. Without that, an `OOM kill` of the supervisor leaves your job unsupervised until next login/reboot.

2. **One job per supervisor.** No dependency graphs, no service trees. Use `supervisord` or systemd for that.

3. **No retry budget separate from time.** Backoff is time-based, not attempt-based. There's no "max 10 attempts then give up."

4. **`RAMGate` bypass is process-blind.** If memory is held by ONE wedged process, the bypass kicks in and runs your job, which may OOM. The gate is a heuristic. For real memory pressure handling, use cgroups / Job Objects.

5. **`InternetGate` proves only that *some* host is reachable.** Captive portals can intercept TCP/53 in some configs. For specific endpoints, write a custom gate.

6. **Singleton lock has the same caveats as [racefree-filelock](https://github.com/aiton08255/racefree-filelock-rs).** Not safe on NFS or shared filesystems. PID reuse on long-uptime systems can produce false-positives; use `identity()` (which needs the `identity` feature on the file-lock crate) to fix.

7. **Subprocess targets don't get a stop signal yet.** If the supervisor is killed mid-cycle, the subprocess child runs to completion on its own. v0.2 will add child termination.

8. **Log rotation is startup-only.** If your supervisor never restarts, the log can grow unbounded across the rotation threshold. Pair with `logrotate` on Linux.

9. **Gates check before the cycle, not during.** If the network drops mid-cycle, the supervisor doesn't kill the job. Your job is responsible for its own timeouts.

10. **The 29 integration tests cover supervisor, gates, backoff, log rotation, builder validation, and a real-subprocess singleton test. They do NOT cover: NFS, slow-starting subprocess targets that swallow SIGTERM, multi-hour `pause` sleeps with mid-sleep stop requests, or Windows Job Object integration.** Bug reports welcome.

---

## Alternatives — when NOT to use this

| Tool | Use it instead when |
|---|---|
| `systemd` | You're on Linux and want full init-system features (dependencies, sockets, journal, hardening). |
| `supervisord` | You're supervising multiple processes that need to start/stop together. |
| `nssm` | You want to run a Windows service without writing a Service host. |
| `pm2` | You're in Node.js land. |
| `cron` / `systemd-timer` | Your job is a quick batch (seconds to minutes) not a continuous cycle. |
| k8s / Nomad | You're already in a container orchestrator — let it do the supervision. |
| A `loop { try { ... } catch { sleep(60) } }` in Rust | Your job is small enough that pulling in a dep isn't worth it. The point of this crate is that it stays small (~700 LOC source). |

---

## Run the tests

```bash
git clone https://github.com/aiton08255/evergreen-watchdog-rs
cd evergreen-watchdog-rs
cargo test
```

Current status: **29 passed + 1 doctest in 2.01s** on Rust 1.95 / Windows 11.

The key tests:
- `test_watchdog_singleton_lock_prevents_second_supervisor` — spawns a real subprocess holding the lock; verifies a second supervisor exits with code 75 (`EX_TEMPFAIL`).
- `test_watchdog_blocking_gate_skips_cycle_then_runs_when_unblocked` — opens a flag file from a background thread; verifies the supervisor skips while blocked and runs when the gate opens.
- `test_watchdog_failing_target_triggers_backoff_then_pause` — checks the exponential schedule actually escalates wall-clock sleep.
- `test_watchdog_stop_exits_cleanly_mid_sleep` — verifies `stop_handle()` interrupts a multi-second sleep within ~100ms.

---

## Provenance

Ported from the Python crate [`evergreen-watchdog`](https://github.com/aiton08255/evergreen-watchdog), which was itself extracted from a private long-running system. Survived: Wi-Fi outages, captive portals on cellular fallback, RAM pressure, Windows Scheduled Task logon-storms, mid-cycle laptop sleeps, the supervisor process being SIGKILL'd 12+ times.

The Rust port follows the same algorithm — only the language idioms differ (builder pattern, Drop for lock release, Result for builder errors, trait objects for gates).

---

## License

Apache 2.0. See `LICENSE`.

## Contributing

Keep the LOC count low. The point of this crate is that it's small enough to read and verify in one sitting. PRs welcome for:

- Real bugs (with a reproducer)
- New built-in gates that have proven themselves in production
- Cross-platform fixes for Linux/macOS edge cases (the original system runs on Windows; Linux is well-covered by tests but less by production hours)

Open an [issue](https://github.com/aiton08255/evergreen-watchdog-rs/issues) before a large PR.
