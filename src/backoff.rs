//! Exponential backoff with pause-after-N-consecutive-failures.
//!
//! Ported literally from the Python crate. Every consecutive failure
//! doubles the sleep, capped at `max`; after `pause_after_n` consecutive
//! failures, sleep jumps to `pause` so an operator can inspect.

use std::time::Duration;

/// State machine for cycle-level backoff.
#[derive(Debug, Clone)]
pub struct Backoff {
    initial: Duration,
    max: Duration,
    pause_after_n: u32,
    pause: Duration,
    consecutive_failures: u32,
}

impl Backoff {
    /// Build a new backoff with default long-pause of 24 hours.
    ///
    /// Panics if `initial` is zero, `max < initial`, or `pause_after_n == 0`.
    pub fn new(initial: Duration, max: Duration, pause_after_n: u32) -> Self {
        Self::with_pause(initial, max, pause_after_n, Duration::from_secs(24 * 3600))
    }

    /// Same as [`Backoff::new`] but lets you specify the long-pause duration.
    pub fn with_pause(
        initial: Duration,
        max: Duration,
        pause_after_n: u32,
        pause: Duration,
    ) -> Self {
        assert!(!initial.is_zero(), "initial must be > 0");
        assert!(max >= initial, "max must be >= initial");
        assert!(pause_after_n >= 1, "pause_after_n must be >= 1");
        Self {
            initial,
            max,
            pause_after_n,
            pause,
            consecutive_failures: 0,
        }
    }

    /// Record a failed cycle. Returns the next sleep duration.
    pub fn failure(&mut self) -> Duration {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        if self.consecutive_failures >= self.pause_after_n {
            return self.pause;
        }
        // initial * 2^(n-1), capped at max.
        let exp = self.consecutive_failures.saturating_sub(1);
        let multiplier: u64 = 1u64.checked_shl(exp).unwrap_or(u64::MAX);
        let candidate_ns = self
            .initial
            .as_nanos()
            .saturating_mul(multiplier as u128)
            .min(self.max.as_nanos());
        let secs = (candidate_ns / 1_000_000_000) as u64;
        let nanos = (candidate_ns % 1_000_000_000) as u32;
        Duration::new(secs, nanos)
    }

    /// Record a clean cycle. Resets the failure counter.
    pub fn success(&mut self) -> Duration {
        self.consecutive_failures = 0;
        self.initial
    }

    pub fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }

    /// True iff the next failure() would return the long-pause duration.
    pub fn paused(&self) -> bool {
        self.consecutive_failures >= self.pause_after_n
    }

    pub fn reset(&mut self) {
        self.consecutive_failures = 0;
    }
}

impl Default for Backoff {
    /// Default: 60s initial, 3600s cap, pause after 3 failures, 24h pause.
    fn default() -> Self {
        Self::new(Duration::from_secs(60), Duration::from_secs(3600), 3)
    }
}
