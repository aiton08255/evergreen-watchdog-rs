//! Size-based log rotation.
//!
//! Single-writer assumption: only call this when nothing else is writing
//! to `log_path`. Safe to call at supervisor startup; unsafe to call
//! mid-cycle.

use std::fs;
use std::path::Path;

/// Rotate `log_path` if it exceeds `max_bytes`.
///
/// Returns `true` if rotation happened, `false` if it was a no-op.
/// Never panics — rotation failures are non-fatal by design (the
/// supervisor's job is to keep going, not to die on log housekeeping).
///
/// Panics if `keep == 0`.
pub fn rotate_log(log_path: impl AsRef<Path>, max_bytes: u64, keep: u32) -> bool {
    assert!(keep >= 1, "keep must be >= 1");
    let p = log_path.as_ref();

    let size = match fs::metadata(p) {
        Ok(m) if m.is_file() => m.len(),
        _ => return false,
    };
    if size <= max_bytes {
        return false;
    }

    // Shift .N down: delete .keep, rename .K-1 -> .K, ..., .1 -> .2
    for i in (1..=keep).rev() {
        let src = numbered_path(p, i);
        if !src.exists() {
            continue;
        }
        if i == keep {
            let _ = fs::remove_file(&src);
        } else {
            let dst = numbered_path(p, i + 1);
            if dst.exists() {
                let _ = fs::remove_file(&dst);
            }
            let _ = fs::rename(&src, &dst);
        }
    }

    // Rotate current to .1
    let rotated = numbered_path(p, 1);
    if rotated.exists() {
        let _ = fs::remove_file(&rotated);
    }
    fs::rename(p, &rotated).is_ok()
}

fn numbered_path(base: &Path, n: u32) -> std::path::PathBuf {
    let mut s = base.as_os_str().to_owned();
    s.push(format!(".{n}"));
    s.into()
}
