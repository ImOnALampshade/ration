//! Pause / resume via `cgroup.freeze`.
//!
//! Freezing a slice freezes every scope below it, which is how "pause all"
//! works. Writes are asynchronous in the kernel: `cgroup.events frozen 1`
//! appears once every task has stopped; [`is_frozen`] reports that.

use std::path::Path;

use anyhow::{Context, Result};

/// Write `1` (freeze) or `0` (thaw) to `<dir>/cgroup.freeze`.
pub fn set_frozen(dir: &Path, frozen: bool) -> Result<()> {
    let f = dir.join("cgroup.freeze");
    std::fs::write(&f, if frozen { "1" } else { "0" })
        .with_context(|| format!("writing {}", f.display()))
}

/// Whether the cgroup is effectively frozen (`cgroup.events frozen 1`).
/// Falls back to the requested state in `cgroup.freeze` if `cgroup.events`
/// has no `frozen` key.
pub fn is_frozen(dir: &Path) -> Result<bool> {
    let ev = dir.join("cgroup.events");
    let s = std::fs::read_to_string(&ev).with_context(|| format!("reading {}", ev.display()))?;
    if let (_, Some(frozen)) = crate::stats::parse_cgroup_events(&s) {
        return Ok(frozen);
    }
    let f = dir.join("cgroup.freeze");
    let s = std::fs::read_to_string(&f).with_context(|| format!("reading {}", f.display()))?;
    Ok(s.trim() == "1")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn freeze_fake_dir() {
        let dir = std::env::temp_dir().join(format!("ration-freeze-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("cgroup.events"), "populated 1\n").unwrap();
        set_frozen(&dir, true).unwrap();
        assert!(is_frozen(&dir).unwrap());
        set_frozen(&dir, false).unwrap();
        assert!(!is_frozen(&dir).unwrap());
        std::fs::write(dir.join("cgroup.events"), "populated 1\nfrozen 1\n").unwrap();
        assert!(is_frozen(&dir).unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
