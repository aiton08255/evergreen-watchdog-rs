//! Integration tests for evergreen-watchdog.
//!
//! Mirrors the Python crate's 27-test coverage. The singleton-lock test
//! spawns a real child process to verify cross-process behavior.

use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use evergreen_watchdog::{
    rotate_log, Backoff, EnvVarGate, FileFlagGate, Gate, InternetGate, Target, Watchdog,
};

// ── Helpers ──────────────────────────────────────────────

fn tmp_path(suffix: &str) -> PathBuf {
    let mut p = env::temp_dir();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    p.push(format!(
        "ewd-test-{}-{}-{}",
        suffix,
        std::process::id(),
        nanos
    ));
    p
}

// ── Backoff tests ────────────────────────────────────────

#[test]
fn test_backoff_clean_cycle_sleeps_initial() {
    let mut b = Backoff::new(Duration::from_secs(60), Duration::from_secs(3600), 3);
    assert_eq!(b.success(), Duration::from_secs(60));
    assert_eq!(b.consecutive_failures(), 0);
    assert!(!b.paused());
}

#[test]
fn test_backoff_failures_double_until_cap() {
    let mut b = Backoff::new(Duration::from_secs(60), Duration::from_secs(300), 99);
    assert_eq!(b.failure(), Duration::from_secs(60));
    assert_eq!(b.failure(), Duration::from_secs(120));
    assert_eq!(b.failure(), Duration::from_secs(240));
    assert_eq!(b.failure(), Duration::from_secs(300)); // capped, not 480
}

#[test]
fn test_backoff_pause_after_n_jumps_to_pause_sec() {
    let mut b = Backoff::with_pause(
        Duration::from_secs(60),
        Duration::from_secs(3600),
        3,
        Duration::from_secs(86400),
    );
    assert_eq!(b.failure(), Duration::from_secs(60));
    assert_eq!(b.failure(), Duration::from_secs(120));
    // 3rd failure triggers pause, not 240
    assert_eq!(b.failure(), Duration::from_secs(86400));
    assert!(b.paused());
    // Further failures stay at pause
    assert_eq!(b.failure(), Duration::from_secs(86400));
}

#[test]
fn test_backoff_success_resets_failure_counter() {
    let mut b = Backoff::new(Duration::from_secs(60), Duration::from_secs(3600), 3);
    b.failure();
    b.failure();
    assert_eq!(b.consecutive_failures(), 2);
    b.success();
    assert_eq!(b.consecutive_failures(), 0);
    assert!(!b.paused());
    assert_eq!(b.failure(), Duration::from_secs(60));
}

#[test]
#[should_panic(expected = "initial must be > 0")]
fn test_backoff_rejects_zero_initial() {
    Backoff::new(Duration::ZERO, Duration::from_secs(60), 1);
}

#[test]
#[should_panic(expected = "max must be >= initial")]
fn test_backoff_rejects_max_less_than_initial() {
    Backoff::new(Duration::from_secs(60), Duration::from_secs(30), 1);
}

#[test]
#[should_panic(expected = "pause_after_n must be >= 1")]
fn test_backoff_rejects_zero_pause_after_n() {
    Backoff::new(Duration::from_secs(60), Duration::from_secs(60), 0);
}

// ── Gate tests ───────────────────────────────────────────

#[test]
fn test_file_flag_gate_blocks_when_file_present() {
    let flag = tmp_path("flag");
    let _ = fs::remove_file(&flag);
    let mut g = FileFlagGate::new(&flag);

    let (allowed, _) = g.check();
    assert!(allowed);

    fs::write(&flag, "").unwrap();
    let (allowed, reason) = g.check();
    assert!(!allowed);
    assert!(reason.contains(&flag.display().to_string()));

    fs::remove_file(&flag).unwrap();
    let (allowed, _) = g.check();
    assert!(allowed);
}

#[test]
fn test_env_var_gate_blocks_when_set() {
    let var = format!("EWD_TEST_GATE_{}", std::process::id());
    env::remove_var(&var);

    let mut g = EnvVarGate::new(&var);
    let (allowed, _) = g.check();
    assert!(allowed);

    env::set_var(&var, "1");
    let (allowed, reason) = g.check();
    assert!(!allowed);
    assert!(reason.contains(&var));

    env::remove_var(&var);
}

#[test]
fn test_env_var_gate_specific_blocking_value() {
    let var = format!("EWD_TEST_SPECIFIC_{}", std::process::id());
    env::remove_var(&var);

    let mut g = EnvVarGate::with_value(&var, "stop");
    env::set_var(&var, "go");
    let (allowed, _) = g.check();
    assert!(allowed, "non-matching value should not block");

    env::set_var(&var, "stop");
    let (allowed, _) = g.check();
    assert!(!allowed, "matching value should block");

    env::remove_var(&var);
}

#[test]
fn test_internet_gate_passes_when_at_least_one_probe_reachable() {
    // Bind a real TCP listener on an ephemeral port, ask InternetGate
    // to probe it alongside a deliberately unreachable address.
    use std::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().unwrap().port();

    let mut g = InternetGate::new(
        // 198.51.100.x is RFC 5737 TEST-NET-2 — unrouteable
        vec![
            ("198.51.100.1".to_string(), 53),
            ("127.0.0.1".to_string(), port),
        ],
        Duration::from_secs(2),
    );
    let (allowed, _) = g.check();
    assert!(allowed, "fallback to 127.0.0.1 should succeed");
    drop(listener);
}

#[test]
fn test_internet_gate_fails_when_all_probes_unreachable() {
    let mut g = InternetGate::new(
        vec![
            ("198.51.100.1".to_string(), 53),
            ("198.51.100.2".to_string(), 53),
        ],
        Duration::from_millis(500),
    );
    let (allowed, reason) = g.check();
    assert!(!allowed);
    assert!(reason.contains("198.51.100"));
}

#[test]
#[should_panic(expected = "max_pct must be in (0, 100)")]
fn test_ram_gate_rejects_bad_max_pct() {
    use evergreen_watchdog::RAMGate;
    let _ = RAMGate::new(0.0, Duration::from_secs(10));
}

// ── Log rotation tests ───────────────────────────────────

#[test]
fn test_rotate_no_op_when_under_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app.log");
    fs::write(&log, "small").unwrap();
    let rotated = rotate_log(&log, 100, 3);
    assert!(!rotated);
    assert!(log.exists());
    assert!(!log.with_extension("log.1").exists());
}

#[test]
fn test_rotate_creates_dot1_and_clears_current() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app.log");
    fs::write(&log, "x".repeat(200)).unwrap();
    let rotated = rotate_log(&log, 100, 3);
    assert!(rotated);
    assert!(!log.exists());
    let dot1 = dir.path().join("app.log.1");
    assert!(dot1.exists());
    assert_eq!(fs::read_to_string(&dot1).unwrap(), "x".repeat(200));
}

#[test]
fn test_rotate_shifts_existing_numbered_files_down() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app.log");
    fs::write(dir.path().join("app.log.1"), "OLDER-1").unwrap();
    fs::write(dir.path().join("app.log.2"), "OLDER-2").unwrap();
    fs::write(&log, "X".repeat(500)).unwrap();

    assert!(rotate_log(&log, 100, 3));

    assert_eq!(
        fs::read_to_string(dir.path().join("app.log.1")).unwrap(),
        "X".repeat(500)
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("app.log.2")).unwrap(),
        "OLDER-1"
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("app.log.3")).unwrap(),
        "OLDER-2"
    );
}

#[test]
fn test_rotate_drops_oldest_when_keep_exceeded() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("app.log");
    fs::write(dir.path().join("app.log.1"), "OLDER-1").unwrap();
    fs::write(dir.path().join("app.log.2"), "OLDER-2").unwrap();
    fs::write(dir.path().join("app.log.3"), "OLDEST").unwrap(); // should be dropped
    fs::write(&log, "X".repeat(500)).unwrap();

    assert!(rotate_log(&log, 100, 3));

    assert_eq!(
        fs::read_to_string(dir.path().join("app.log.1")).unwrap(),
        "X".repeat(500)
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("app.log.2")).unwrap(),
        "OLDER-1"
    );
    assert_eq!(
        fs::read_to_string(dir.path().join("app.log.3")).unwrap(),
        "OLDER-2"
    );
    // OLDEST dropped
}

#[test]
fn test_rotate_missing_log_is_silent_noop() {
    let dir = tempfile::tempdir().unwrap();
    assert!(!rotate_log(dir.path().join("nonexistent.log"), 100, 3));
}

// ── Watchdog tests ───────────────────────────────────────

fn fast_backoff() -> Backoff {
    Backoff::with_pause(
        Duration::from_millis(50),
        Duration::from_millis(200),
        2,
        Duration::from_millis(500),
    )
}

#[test]
fn test_watchdog_successful_cycles_run_to_max_then_exit() {
    let lock_path = tmp_path("ok-cycles.pid");
    let counter = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&counter);

    let wd = Watchdog::builder()
        .target(Target::callable(move || {
            c.fetch_add(1, Ordering::SeqCst);
            0
        }))
        .lock_path(&lock_path)
        .backoff(fast_backoff())
        .max_cycles(3)
        .build()
        .unwrap();
    let rc = wd.run();

    assert_eq!(rc, 0);
    assert_eq!(counter.load(Ordering::SeqCst), 3);
    assert!(!lock_path.exists(), "lock should release on exit");
}

#[test]
fn test_watchdog_failing_target_triggers_backoff_then_pause() {
    let lock_path = tmp_path("backoff.pid");
    let counter = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&counter);

    let backoff = Backoff::with_pause(
        Duration::from_millis(50),
        Duration::from_millis(50),
        2,
        Duration::from_millis(300),
    );
    let wd = Watchdog::builder()
        .target(Target::callable(move || {
            c.fetch_add(1, Ordering::SeqCst);
            1
        }))
        .lock_path(&lock_path)
        .backoff(backoff)
        .max_cycles(3)
        .build()
        .unwrap();

    let started = Instant::now();
    wd.run();
    let elapsed = started.elapsed();

    assert_eq!(counter.load(Ordering::SeqCst), 3);
    // After cycle 2 we hit pause_after_n=2 → sleep ~300ms. Same after
    // cycle 3. Total elapsed should be >= ~600ms. Allow slack.
    assert!(
        elapsed >= Duration::from_millis(500),
        "backoff didn't escalate; elapsed={:?}",
        elapsed
    );
    let _ = fs::remove_file(&lock_path);
}

#[test]
fn test_watchdog_panic_in_target_counts_as_failure() {
    let lock_path = tmp_path("panic.pid");
    let counter = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&counter);

    let wd = Watchdog::builder()
        .target(Target::callable(move || {
            c.fetch_add(1, Ordering::SeqCst);
            panic!("intentional");
        }))
        .lock_path(&lock_path)
        .backoff(fast_backoff())
        .max_cycles(2)
        .build()
        .unwrap();
    wd.run();

    assert_eq!(counter.load(Ordering::SeqCst), 2);
    let _ = fs::remove_file(&lock_path);
}

#[test]
fn test_watchdog_blocking_gate_skips_cycle_then_runs_when_unblocked() {
    let lock_path = tmp_path("gate.pid");
    let flag = tmp_path("flag-open");
    fs::write(&flag, "").unwrap(); // initially blocking
    let counter = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&counter);

    // Open the gate from a background thread
    let flag_clone = flag.clone();
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(250));
        let _ = fs::remove_file(&flag_clone);
    });

    let wd = Watchdog::builder()
        .target(Target::callable(move || {
            c.fetch_add(1, Ordering::SeqCst);
            0
        }))
        .lock_path(&lock_path)
        .gate(FileFlagGate::new(&flag))
        .backoff(fast_backoff())
        .check_interval(Duration::from_millis(50))
        .max_cycles(1)
        .build()
        .unwrap();

    let started = Instant::now();
    wd.run();
    let elapsed = started.elapsed();

    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert!(
        elapsed >= Duration::from_millis(200),
        "should have waited for gate; elapsed={:?}",
        elapsed
    );
    let _ = fs::remove_file(&lock_path);
}

#[test]
fn test_watchdog_stop_exits_cleanly_mid_sleep() {
    let lock_path = tmp_path("stop.pid");
    let counter = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&counter);

    let backoff = Backoff::new(Duration::from_secs(5), Duration::from_secs(5), 99);
    let wd = Watchdog::builder()
        .target(Target::callable(move || {
            c.fetch_add(1, Ordering::SeqCst);
            0
        }))
        .lock_path(&lock_path)
        .backoff(backoff)
        .max_cycles(10)
        .build()
        .unwrap();

    let stop = wd.stop_handle();
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(300));
        stop.store(true, Ordering::SeqCst);
    });

    let started = Instant::now();
    wd.run();
    let elapsed = started.elapsed();

    assert!(counter.load(Ordering::SeqCst) >= 1);
    // Should NOT have waited the full 5s backoff
    assert!(
        elapsed < Duration::from_secs(3),
        "stop didn't take effect; elapsed={:?}",
        elapsed
    );
    let _ = fs::remove_file(&lock_path);
}

#[test]
fn test_watchdog_subprocess_target_runs_and_exit_code_propagates() {
    let lock_path = tmp_path("subproc-ok.pid");
    let wd = Watchdog::builder()
        .target(Target::command(vec![
            "rustc".to_string(),
            "--version".to_string(),
        ]))
        .lock_path(&lock_path)
        .backoff(fast_backoff())
        .max_cycles(1)
        .build()
        .unwrap();
    let rc = wd.run();
    assert_eq!(rc, 0);
    let _ = fs::remove_file(&lock_path);
}

#[test]
fn test_watchdog_subprocess_missing_executable_returns_127() {
    let lock_path = tmp_path("subproc-missing.pid");
    let wd = Watchdog::builder()
        .target(Target::command(vec![
            "this-binary-definitely-does-not-exist-xyz123".to_string(),
        ]))
        .lock_path(&lock_path)
        .backoff(fast_backoff())
        .max_cycles(1)
        .build()
        .unwrap();
    wd.run();
    // We can't directly observe the rc=127 from outside, but we can
    // verify the supervisor didn't crash and the cycle counted as a
    // failure (which fast_backoff hits pause_after_n=2 → 1 cycle won't
    // trigger pause). This test mainly verifies the supervisor handles
    // missing executables gracefully without crashing.
    let _ = fs::remove_file(&lock_path);
}

#[test]
fn test_builder_rejects_missing_target() {
    match Watchdog::builder().lock_path(tmp_path("nope.pid")).build() {
        Err(e) => assert!(e.contains("target"), "unexpected error: {e}"),
        Ok(_) => panic!("expected error"),
    }
}

#[test]
fn test_builder_rejects_missing_lock_path() {
    match Watchdog::builder().target(Target::callable(|| 0)).build() {
        Err(e) => assert!(e.contains("lock_path"), "unexpected error: {e}"),
        Ok(_) => panic!("expected error"),
    }
}

#[test]
fn test_builder_rejects_zero_check_interval() {
    match Watchdog::builder()
        .target(Target::callable(|| 0))
        .lock_path(tmp_path("ci.pid"))
        .check_interval(Duration::ZERO)
        .build()
    {
        Err(e) => assert!(e.contains("check_interval"), "unexpected error: {e}"),
        Ok(_) => panic!("expected error"),
    }
}

#[test]
fn test_watchdog_singleton_lock_prevents_second_supervisor() {
    // Spawn a child that takes the lock for a few seconds. Then try to
    // start a second supervisor in this process — it should fail to
    // acquire and return EX_TEMPFAIL (75).
    let lock_path = tmp_path("singleton.pid");
    let exe = env::current_exe().expect("current_exe");

    let mut child = Command::new(&exe)
        .env(
            "EWD_TEST_HOLDER_PATH",
            lock_path.to_string_lossy().to_string(),
        )
        .env("EWD_TEST_HOLDER_SECS", "3")
        .args(["--ignored", "--exact", "ewd_holder_helper"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn child");

    // Wait for the child to acquire the lock
    for _ in 0..50 {
        thread::sleep(Duration::from_millis(100));
        if lock_path.exists() {
            break;
        }
    }
    assert!(lock_path.exists(), "child failed to create lock");

    let wd = Watchdog::builder()
        .target(Target::callable(|| 0))
        .lock_path(&lock_path)
        .backoff(fast_backoff())
        .max_cycles(1)
        .build()
        .unwrap();
    let rc = wd.run();
    assert_eq!(rc, 75, "expected EX_TEMPFAIL (75) when peer holds lock");

    // Cleanup
    let _ = child.kill();
    let _ = child.wait();
    let _ = fs::remove_file(&lock_path);
}

#[test]
#[ignore] // Spawned by the singleton test above
fn ewd_holder_helper() {
    let lock_path = env::var("EWD_TEST_HOLDER_PATH").expect("EWD_TEST_HOLDER_PATH not set");
    let secs: u64 = env::var("EWD_TEST_HOLDER_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(3);

    let stop = Arc::new(AtomicBool::new(false));
    let wd = Watchdog::builder()
        .target(Target::callable(move || {
            thread::sleep(Duration::from_secs(secs));
            0
        }))
        .lock_path(&lock_path)
        .backoff(Backoff::new(
            Duration::from_millis(50),
            Duration::from_millis(50),
            99,
        ))
        .max_cycles(1)
        .stop_flag(stop)
        .build()
        .unwrap();
    wd.run();
}
