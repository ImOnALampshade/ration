//! cgroup v2 and systemd helpers for `ration`.
//!
//! Everything here works on the **user** systemd manager's subtree
//! (`/sys/fs/cgroup/user.slice/user-$UID.slice/user@$UID.service/...`), needs
//! no root, and never spawns processes.
//!
//! Modules:
//! - [`paths`]: where slices and scopes live, unit naming, `/proc/self/cgroup`.
//! - [`stats`]: readers and parsers for cgroup interface files.
//! - [`freeze`]: `cgroup.freeze` pause/resume.
//! - [`affinity`]: CPU list parsing and `sched_setaffinity`.
//! - [`systemd`]: D-Bus calls on the user manager (transient scopes, stop,
//!   live properties) via zbus on tokio.
//! - [`watch`]: inotify watcher for `memory.events` / `cgroup.events`.
//!
//! All fallible functions return [`anyhow::Result`] and never panic, so
//! callers can fail open on any error.
//!
//! Live tests (systemd user session, test slice `rationdev.slice`):
//! `cargo test -p ration-cgroup -- --ignored`.

pub mod affinity;
pub mod freeze;
pub mod paths;
pub mod stats;
pub mod systemd;
pub mod watch;

pub use affinity::{default_cpu_list, format_cpu_list, online_cpus, parse_cpu_list, set_affinity,
    set_affinity_from_list,
};
pub use freeze::{is_frozen, set_frozen};
pub use paths::{
    current_cgroup, is_in_job_scope, job_id_from_scope_name, list_job_scopes, parse_proc_self_cgroup,
    scope_unit_name, slice_path, slice_relative_path, user_service_cgroup, CGROUP_ROOT,
};
pub use stats::{read_stats, CgroupStats, CpuStat, MemoryEvents};
pub use systemd::{ScopeSpec, Systemd, UnitProperty, JOB_TIMEOUT};
pub use watch::{EventWatcher, WatchEvent};
