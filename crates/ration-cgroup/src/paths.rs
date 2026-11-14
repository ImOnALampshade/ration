//! Cgroup path discovery and unit naming.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};

/// Mount point of the unified cgroup v2 hierarchy.
pub const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// The user manager's cgroup directory for the calling user.
///
/// Discovery order:
/// 1. `/proc/self/cgroup`: if the current cgroup lies under some
///    `.../user@<uid>.service`, return that prefix (this is right for the
///    daemon and for shells started by the user manager).
/// 2. Otherwise `/sys/fs/cgroup/user.slice/user-<uid>.slice/user@<uid>.service`
///    for the real uid.
///
/// Fails if the resulting directory does not exist.
pub fn user_service_cgroup() -> Result<PathBuf> {
    let uid = rustix::process::getuid().as_raw();
    let marker = format!("user@{uid}.service");
    if let Ok(cg) = current_cgroup() {
        if let Some(idx) = cg.find(&marker) {
            let prefix = &cg[..idx + marker.len()];
            let p = Path::new(CGROUP_ROOT).join(prefix.trim_start_matches('/'));
            if p.is_dir() {
                return Ok(p);
            }
        }
    }
    let p = Path::new(CGROUP_ROOT)
        .join("user.slice")
        .join(format!("user-{uid}.slice"))
        .join(&marker);
    if p.is_dir() {
        Ok(p)
    } else {
        bail!("user manager cgroup {} not found", p.display())
    }
}

/// Relative cgroup path of a slice unit, applying systemd's nesting rule:
/// every dash in the name opens a parent slice.
///
/// `ration.slice` → `ration.slice`;
/// `ration-dev.slice` → `ration.slice/ration-dev.slice`;
/// `a-b-c.slice` → `a.slice/a-b.slice/a-b-c.slice`.
///
/// Rejects names that are not `*.slice`, the root `-.slice`, empty
/// components (`a--b.slice`, `-a.slice`, `a-.slice`) and `/`.
pub fn slice_relative_path(slice: &str) -> Result<PathBuf> {
    let Some(stem) = slice.strip_suffix(".slice") else {
        bail!("{slice:?} is not a .slice unit name");
    };
    if stem.is_empty() || stem == "-" || stem.contains('/') {
        bail!("invalid slice name {slice:?}");
    }
    let parts: Vec<&str> = stem.split('-').collect();
    if parts.iter().any(|p| p.is_empty()) {
        bail!("invalid slice name {slice:?} (empty component)");
    }
    let mut out = PathBuf::new();
    for i in 1..=parts.len() {
        out.push(format!("{}.slice", parts[..i].join("-")));
    }
    Ok(out)
}

/// Absolute cgroup directory of `slice` under the user manager `base`
/// (from [`user_service_cgroup`]).
pub fn slice_path(base: &Path, slice: &str) -> Result<PathBuf> {
    Ok(base.join(slice_relative_path(slice)?))
}

/// Unit name of a job's scope: `job-<id>.scope`.
pub fn scope_unit_name(job_id: u64) -> String {
    format!("job-{job_id}.scope")
}

/// Inverse of [`scope_unit_name`]: `job-41.scope` → `Some(41)`.
pub fn job_id_from_scope_name(name: &str) -> Option<u64> {
    let id = name.strip_prefix("job-")?.strip_suffix(".scope")?;
    if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    id.parse().ok()
}

/// All `job-<id>.scope` children of a slice directory, sorted by id.
/// A missing slice directory yields an empty list.
pub fn list_job_scopes(slice_dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let rd = match std::fs::read_dir(slice_dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e).with_context(|| format!("reading {}", slice_dir.display())),
    };
    let mut out = Vec::new();
    for ent in rd {
        let ent = ent?;
        let name = ent.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(id) = job_id_from_scope_name(name) {
            if ent.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                out.push((id, ent.path()));
            }
        }
    }
    out.sort_by_key(|(id, _)| *id);
    Ok(out)
}

/// Extract the v2 cgroup path (the `0::<path>` line) from the contents of
/// `/proc/<pid>/cgroup`.
pub fn parse_proc_self_cgroup(contents: &str) -> Option<String> {
    contents
        .lines()
        .find_map(|l| l.strip_prefix("0::"))
        .map(|p| p.trim().to_string())
}

/// The calling process's v2 cgroup path (relative to [`CGROUP_ROOT`], with a
/// leading `/`).
pub fn current_cgroup() -> Result<String> {
    let s = std::fs::read_to_string("/proc/self/cgroup").context("reading /proc/self/cgroup")?;
    parse_proc_self_cgroup(&s).context("no cgroup v2 entry in /proc/self/cgroup")
}

/// Whether a cgroup path (as from [`current_cgroup`]) is inside a
/// `job-*.scope` directly under the given slice. Used by `ration enter` to
/// detect re-entry.
pub fn is_in_job_scope(cgroup: &str, slice: &str) -> bool {
    let Ok(rel) = slice_relative_path(slice) else {
        return false;
    };
    let rel = rel.to_string_lossy().into_owned();
    // Find the slice's relative path as a contiguous run of components,
    // directly followed by a job scope.
    let want: Vec<&str> = rel.split('/').collect();
    let all: Vec<&str> = cgroup.split('/').filter(|c| !c.is_empty()).collect();
    for start in 0..all.len() {
        if all[start..].starts_with(&want) {
            if let Some(next) = all.get(start + want.len()) {
                return job_id_from_scope_name(next).is_some();
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slice_nesting() {
        assert_eq!(slice_relative_path("ration.slice").unwrap(), PathBuf::from("ration.slice"));
        assert_eq!(
            slice_relative_path("ration-dev.slice").unwrap(),
            PathBuf::from("ration.slice/ration-dev.slice")
        );
        assert_eq!(
            slice_relative_path("a-b-c.slice").unwrap(),
            PathBuf::from("a.slice/a-b.slice/a-b-c.slice")
        );
        assert_eq!(slice_relative_path("rationdev.slice").unwrap(), PathBuf::from("rationdev.slice"));
        for bad in ["ration", "ration.scope", ".slice", "-.slice", "a--b.slice", "-a.slice", "a-.slice", "a/b.slice"] {
            assert!(slice_relative_path(bad).is_err(), "{bad}");
        }
        let base = Path::new("/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service");
        assert_eq!(slice_path(base, "ration.slice").unwrap(), base.join("ration.slice"));
    }

    #[test]
    fn scope_names() {
        assert_eq!(scope_unit_name(41), "job-41.scope");
        assert_eq!(job_id_from_scope_name("job-41.scope"), Some(41));
        assert_eq!(job_id_from_scope_name("job-.scope"), None);
        assert_eq!(job_id_from_scope_name("job-4a.scope"), None);
        assert_eq!(job_id_from_scope_name("job-+4.scope"), None);
        assert_eq!(job_id_from_scope_name("job-4.slice"), None);
        assert_eq!(job_id_from_scope_name("run-4.scope"), None);
    }

    #[test]
    fn proc_cgroup() {
        let s = "0::/user.slice/user-1000.slice/user@1000.service/ration.slice/job-7.scope\n";
        let cg = parse_proc_self_cgroup(s).unwrap();
        assert!(cg.ends_with("job-7.scope"));
        assert!(is_in_job_scope(&cg, "ration.slice"));
        assert!(!is_in_job_scope(&cg, "rationdev.slice"));
        assert!(!is_in_job_scope("/user.slice/user-1000.slice/user@1000.service/app.slice/x.scope", "ration.slice"));
        assert!(!is_in_job_scope("/user.slice/user-1000.slice/user@1000.service/ration.slice", "ration.slice"));
        let nested = "/user.slice/user-1000.slice/user@1000.service/ration.slice/ration-dev.slice/job-1.scope";
        assert!(is_in_job_scope(nested, "ration-dev.slice"));
        assert!(!is_in_job_scope(nested, "ration.slice"));
        assert_eq!(parse_proc_self_cgroup("1:name=systemd:/\n"), None);
    }

    #[test]
    fn list_scopes_in_tempdir() {
        let dir = std::env::temp_dir().join(format!("ration-cgroup-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("job-10.scope")).unwrap();
        std::fs::create_dir_all(dir.join("job-2.scope")).unwrap();
        std::fs::create_dir_all(dir.join("other.scope")).unwrap();
        std::fs::write(dir.join("job-3.scope"), "").unwrap(); // file, not dir
        let ids: Vec<u64> = list_job_scopes(&dir).unwrap().into_iter().map(|(i, _)| i).collect();
        assert_eq!(ids, vec![2, 10]);
        assert!(list_job_scopes(&dir.join("missing")).unwrap().is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
