//! `evergreen-watchdog` CLI binary.
//!
//! Runs a subprocess command under the supervisor with optional gates.

use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use evergreen_watchdog::{
    Backoff, EnvVarGate, FileFlagGate, Gate, InternetGate, RAMGate, Target, Watchdog,
};

#[derive(Parser, Debug)]
#[command(
    name = "evergreen-watchdog",
    about = "Process supervisor for long-running scheduled cycles."
)]
struct Cli {
    /// Path to singleton lock file (required).
    #[arg(long)]
    lock: PathBuf,

    /// Path to supervisor log file (optional; defaults to stderr-only).
    #[arg(long)]
    log: Option<PathBuf>,

    /// Seconds between gate-blocked retries.
    #[arg(long, default_value = "60")]
    check_interval: f64,

    /// Sleep after a clean cycle (seconds).
    #[arg(long, default_value = "60")]
    initial_sleep: f64,

    /// Cap on exponential backoff (seconds).
    #[arg(long, default_value = "3600")]
    max_sleep: f64,

    /// Long-pause after this many consecutive failures.
    #[arg(long, default_value = "3")]
    pause_after: u32,

    /// Exit after N cycles (default: run forever).
    #[arg(long)]
    max_cycles: Option<u32>,

    /// Substring for racefree-filelock identity-aware liveness.
    #[arg(long)]
    identity: Option<String>,

    /// Add InternetGate (probes 1.1.1.1, 9.9.9.9 on port 53).
    #[arg(long)]
    internet: bool,

    /// Add RAMGate with this max percentage (e.g. 85).
    #[arg(long)]
    ram_max: Option<f32>,

    /// RAMGate bypass interval in seconds.
    #[arg(long, default_value = "3600")]
    ram_bypass_after: f64,

    /// Add a FileFlagGate (repeat for multiple flag files).
    #[arg(long = "flag-file")]
    flag_files: Vec<PathBuf>,

    /// Add an EnvVarGate (repeat for multiple env vars).
    #[arg(long = "env-flag")]
    env_flags: Vec<String>,

    /// Command to run (after --).
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    command: Vec<String>,
}

fn main() -> std::process::ExitCode {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let cli = Cli::parse();
    if cli.command.is_empty() {
        eprintln!("error: a command is required after --");
        return std::process::ExitCode::from(2);
    }

    let mut gates: Vec<Box<dyn Gate>> = Vec::new();
    if cli.internet {
        gates.push(Box::new(InternetGate::default()));
    }
    if let Some(max_pct) = cli.ram_max {
        gates.push(Box::new(RAMGate::new(
            max_pct,
            Duration::from_secs_f64(cli.ram_bypass_after),
        )));
    }
    for f in &cli.flag_files {
        gates.push(Box::new(FileFlagGate::new(f)));
    }
    for v in &cli.env_flags {
        gates.push(Box::new(EnvVarGate::new(v.clone())));
    }

    let backoff = Backoff::new(
        Duration::from_secs_f64(cli.initial_sleep),
        Duration::from_secs_f64(cli.max_sleep),
        cli.pause_after,
    );

    let mut builder = Watchdog::builder()
        .target(Target::command(cli.command.clone()))
        .lock_path(&cli.lock)
        .gates(gates)
        .backoff(backoff)
        .check_interval(Duration::from_secs_f64(cli.check_interval));
    if let Some(log) = cli.log {
        builder = builder.log_path(log);
    }
    if let Some(id) = cli.identity {
        builder = builder.identity(id);
    }
    if let Some(n) = cli.max_cycles {
        builder = builder.max_cycles(n);
    }

    let wd = match builder.build() {
        Ok(w) => w,
        Err(e) => {
            eprintln!("error: {e}");
            return std::process::ExitCode::from(2);
        }
    };

    let rc = wd.run();
    std::process::ExitCode::from(rc as u8)
}
