//! Executing [`Action`]s: daemon requests when connected, direct cgroup /
//! systemd calls when not. Also the cgroup sampler and drop-in writer.

use std::path::{Path, PathBuf};

use ration_cgroup::{UnitProperty, Systemd};
use ration_proto::{Request, Response};

use super::app::{Action, Sample};
use crate::client;

/// Everything `execute` needs from the environment.
pub struct Ctx {
    pub socket: PathBuf,
    pub slice: String,
    pub slice_dir: Option<PathBuf>,
    pub online: bool,
    /// `~/.config/systemd/user/<slice>.d/limits.conf`.
    pub dropin: PathBuf,
}

/// Read the slice and every job scope. Never fails: missing pieces are
/// simply absent from the sample.
pub fn take_sample(slice_dir: Option<&Path>, at_us: u64) -> Sample {
    let Some(dir) = slice_dir else {
        return Sample { at_us, ..Default::default() };
    };
    let slice = ration_cgroup::read_stats(dir).ok();
    let quota_cores = read_cpu_max(dir)
        .or_else(|| ration_cgroup::online_cpus().ok().map(|c| c.len() as f64));
    let scopes = ration_cgroup::list_job_scopes(dir)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(id, p)| ration_cgroup::read_stats(&p).ok().map(|s| (id, s)))
        .collect();
    Sample { at_us, slice, quota_cores, scopes }
}

/// `cpu.max` as a number of cores (`"1600000 100000"` -> 16.0); `None` for `max`.
pub fn read_cpu_max(dir: &Path) -> Option<f64> {
    parse_cpu_max(&std::fs::read_to_string(dir.join("cpu.max")).ok()?)
}

pub fn parse_cpu_max(s: &str) -> Option<f64> {
    let mut it = s.split_whitespace();
    let quota: f64 = it.next()?.parse().ok()?;
    let period: f64 = it.next().and_then(|p| p.parse().ok()).unwrap_or(100_000.0);
    (period > 0.0).then(|| quota / period)
}

fn daemon(ctx: &Ctx, req: Request, ok: String) -> Result<String, String> {
    match client::request(&ctx.socket, &req) {
        Ok(Response::Ok) => Ok(ok),
        Ok(Response::Error { message }) => Err(message),
        Ok(other) => Err(format!("unexpected reply: {other:?}")),
        Err(e) => Err(format!("daemon: {e}")),
    }
}

fn runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())
}

fn scope_dir(ctx: &Ctx, id: u64) -> Result<PathBuf, String> {
    ctx.slice_dir
        .as_ref()
        .map(|d| d.join(ration_cgroup::scope_unit_name(id)))
        .ok_or_else(|| "slice cgroup not found".to_string())
}

/// Run an action; `Ok` is a status message, `Err` an error message.
pub fn execute(action: &Action, ctx: &Ctx) -> Result<String, String> {
    match action {
        Action::Kill(id) => {
            if ctx.online {
                daemon(ctx, Request::Kill { id: *id }, format!("killed job {id}"))
            } else {
                let unit = ration_cgroup::scope_unit_name(*id);
                runtime()?
                    .block_on(async { Systemd::connect_user().await?.stop_unit(&unit).await })
                    .map_err(|e| format!("{e:#}"))?;
                Ok(format!("killed job {id}"))
            }
        }
        Action::Pause(id) => {
            if ctx.online {
                daemon(ctx, Request::Pause { id: *id }, format!("paused job {id}"))
            } else {
                ration_cgroup::set_frozen(&scope_dir(ctx, *id)?, true).map_err(|e| format!("{e:#}"))?;
                Ok(format!("paused job {id}"))
            }
        }
        Action::Resume(id) => {
            if ctx.online {
                daemon(ctx, Request::Resume { id: *id }, format!("resumed job {id}"))
            } else {
                ration_cgroup::set_frozen(&scope_dir(ctx, *id)?, false).map_err(|e| format!("{e:#}"))?;
                Ok(format!("resumed job {id}"))
            }
        }
        Action::PauseAll | Action::ResumeAll => {
            let freeze = *action == Action::PauseAll;
            let word = if freeze { "paused" } else { "resumed" };
            if ctx.online {
                let req = if freeze { Request::PauseAll } else { Request::ResumeAll };
                daemon(ctx, req, format!("{word} all jobs"))
            } else {
                let dir = ctx.slice_dir.as_ref().ok_or("slice cgroup not found")?;
                ration_cgroup::set_frozen(dir, freeze).map_err(|e| format!("{e:#}"))?;
                Ok(format!("{word} all jobs"))
            }
        }
        Action::ApplyLimits(props) => {
            let slice = ctx.slice.clone();
            let props = props.clone();
            runtime()?
                .block_on(async move { Systemd::connect_user().await?.set_unit_properties(&slice, true, &props).await })
                .map_err(|e| format!("{e:#}"))?;
            Ok("limits applied".into())
        }
        Action::PersistLimits(props) => {
            let assignments: Vec<String> = props.iter().map(UnitProperty::to_assignment).collect();
            let existing = std::fs::read_to_string(&ctx.dropin).unwrap_or_default();
            let merged = merge_dropin(&existing, &assignments);
            if let Some(parent) = ctx.dropin.parent() {
                std::fs::create_dir_all(parent).map_err(|e| format!("{}: {e}", parent.display()))?;
            }
            std::fs::write(&ctx.dropin, merged).map_err(|e| format!("{}: {e}", ctx.dropin.display()))?;
            Ok(format!("saved to {}", ctx.dropin.display()))
        }
    }
}

/// Merge `Key=value` assignments into the `[Slice]` section of a drop-in,
/// replacing existing keys in place and keeping everything else.
pub fn merge_dropin(existing: &str, assignments: &[String]) -> String {
    let key_of = |a: &str| a.split('=').next().unwrap_or("").trim().to_string();
    let mut lines: Vec<String> = existing.lines().map(str::to_string).collect();
    let header = lines.iter().position(|l| l.trim() == "[Slice]");
    let start = match header {
        Some(h) => h + 1,
        None => {
            if lines.last().map(|l| !l.trim().is_empty()).unwrap_or(false) {
                lines.push(String::new());
            }
            lines.push("[Slice]".into());
            lines.len()
        }
    };
    let mut end = lines[start..]
        .iter()
        .position(|l| l.trim_start().starts_with('['))
        .map(|p| start + p)
        .unwrap_or(lines.len());
    for a in assignments {
        let k = key_of(a);
        let mut replaced = false;
        let mut i = start;
        while i < end {
            if key_of(&lines[i]) == k && !lines[i].trim_start().starts_with('#') {
                if replaced {
                    lines.remove(i);
                    end -= 1;
                    continue;
                }
                lines[i] = a.clone();
                replaced = true;
            }
            i += 1;
        }
        if !replaced {
            // Insert after the last non-blank line of the section.
            let mut at = end;
            while at > start && lines[at - 1].trim().is_empty() {
                at -= 1;
            }
            lines.insert(at, a.clone());
            end += 1;
        }
    }
    let mut out = lines.join("\n");
    out.push('\n');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_max_parsing() {
        assert_eq!(parse_cpu_max("1600000 100000\n"), Some(16.0));
        assert_eq!(parse_cpu_max("max 100000\n"), None);
        assert_eq!(parse_cpu_max(""), None);
    }

    #[test]
    fn merge_into_empty() {
        let out = merge_dropin("", &["MemoryHigh=100".into()]);
        assert_eq!(out, "[Slice]\nMemoryHigh=100\n");
    }

    #[test]
    fn merge_replaces_and_appends() {
        let existing = "[Slice]\nMemoryHigh=1\nMemoryMax=2\nMemoryHigh=3\nTasksMax=9\n\n[Install]\nX=1\n";
        let out = merge_dropin(existing, &["MemoryHigh=5".into(), "CPUQuota=800%".into()]);
        assert_eq!(out, "[Slice]\nMemoryHigh=5\nMemoryMax=2\nTasksMax=9\nCPUQuota=800%\n\n[Install]\nX=1\n");
    }

    #[test]
    fn merge_adds_section() {
        let out = merge_dropin("# comment\n", &["TasksMax=10".into()]);
        assert_eq!(out, "# comment\n\n[Slice]\nTasksMax=10\n");
    }

    #[test]
    fn persist_writes_file() {
        let dir = std::env::temp_dir().join(format!("ration-tui-test-{}", std::process::id()));
        let dropin = dir.join("rationdev.slice.d").join("limits.conf");
        let ctx = Ctx {
            socket: dir.join("sock"),
            slice: "rationdev.slice".into(),
            slice_dir: None,
            online: false,
            dropin: dropin.clone(),
        };
        let r = execute(&Action::PersistLimits(vec![UnitProperty::MemoryHigh(Some(1 << 30))]), &ctx);
        assert!(r.is_ok(), "{r:?}");
        let text = std::fs::read_to_string(&dropin).unwrap();
        assert_eq!(text, "[Slice]\nMemoryHigh=1073741824\n");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sample_without_slice_is_empty() {
        let s = take_sample(None, 5);
        assert!(s.slice.is_none() && s.scopes.is_empty());
    }
}
