//! Live tests against the user's systemd manager. They create transient
//! units only under the test slice `rationdev.slice` (no dash, so it does not
//! nest under `ration.slice`) and stop everything they start.
//!
//! Run with: `cargo test -p ration-cgroup -- --ignored`

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use ration_cgroup::*;

const SLICE: &str = "rationdev.slice";

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
}

/// Kills children and stops units even if an assertion fails.
struct Cleanup {
    children: Vec<Child>,
    units: Vec<String>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        for c in &mut self.children {
            let _ = c.kill();
            let _ = c.wait();
        }
        if !self.units.is_empty() {
            let _ = Command::new("systemctl").arg("--user").arg("stop").args(&self.units)
                .stderr(Stdio::null())
                .status();
        }
    }
}

fn wait_until(what: &str, timeout: Duration, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn proc_cgroup(pid: u32) -> String {
    let s = std::fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap();
    parse_proc_self_cgroup(&s).unwrap()
}

fn read_trim(p: &Path) -> String {
    std::fs::read_to_string(p).unwrap_or_else(|e| panic!("{}: {e}", p.display())).trim().to_string()
}

/// A job id unlikely to collide with anything real.
fn test_job_id(n: u64) -> u64 {
    9_000_000_000 + u64::from(std::process::id()) * 10 + n
}

#[test]
#[ignore = "needs a systemd user session"]
fn scope_lifecycle() {
    rt().block_on(async {
        let sd = Systemd::connect_user().await.expect("connect");
        let mut cleanup = Cleanup { children: Vec::new(), units: vec![SLICE.to_string()] };

        sd.ensure_slice(SLICE).await.expect("ensure_slice");
        sd.ensure_slice(SLICE).await.expect("ensure_slice twice");
        assert!(sd.ensure_slice("not-a-slice").await.is_err());

        let base = user_service_cgroup().expect("user service cgroup");
        let slice_dir = slice_path(&base, SLICE).unwrap();
        assert!(slice_dir.is_dir(), "{} missing", slice_dir.display());

        // A sleeping child, plus a shell that runs nproc once poked.
        let sleeper = Command::new("sleep").arg("300").spawn().unwrap();
        let sleeper_pid = sleeper.id();
        cleanup.children.push(sleeper);
        let shell = Command::new("sh")
            .arg("-c")
            .arg("read x; nproc; read y")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let shell_pid = shell.id();
        cleanup.children.push(shell);

        let id = test_job_id(1);
        let unit = scope_unit_name(id);
        cleanup.units.insert(0, unit.clone());
        let spec = ScopeSpec {
            unit: unit.clone(),
            slice: SLICE.to_string(),
            pids: vec![sleeper_pid, shell_pid],
            description: Some("ration-cgroup integration test".into()),
            properties: vec![],
        };
        sd.start_transient_scope(&spec).await.expect("start_transient_scope");

        // PIDs are moved by the time the call returns.
        for pid in [sleeper_pid, shell_pid] {
            let cg = proc_cgroup(pid);
            assert!(is_in_job_scope(&cg, SLICE), "pid {pid} in {cg}");
            assert!(cg.ends_with(&format!("{SLICE}/{unit}")), "{cg}");
        }
        // Same name again fails (unit exists).
        assert!(sd.start_transient_scope(&spec).await.is_err());

        let scopes = list_job_scopes(&slice_dir).unwrap();
        let scope_dir: PathBuf =
            scopes.iter().find(|(i, _)| *i == id).map(|(_, p)| p.clone()).expect("scope listed");

        let mut watcher = EventWatcher::new().unwrap();
        watcher.watch(&scope_dir).unwrap();

        // Stats.
        let st = read_stats(&scope_dir).unwrap();
        assert_eq!(st.populated, Some(true));
        assert!(st.pids_current >= 2, "{st:?}");
        // memory.current may be 0: charges are not migrated with the task.
        assert!(scope_dir.join("memory.current").exists());
        let slice_st = read_stats(&slice_dir).unwrap();
        assert!(slice_st.pids_current >= st.pids_current);

        // Freeze / thaw.
        set_frozen(&scope_dir, true).unwrap();
        wait_until("frozen", Duration::from_secs(5), || is_frozen(&scope_dir).unwrap());
        assert_eq!(read_stats(&scope_dir).unwrap().frozen, Some(true));
        set_frozen(&scope_dir, false).unwrap();
        wait_until("thawed", Duration::from_secs(5), || !is_frozen(&scope_dir).unwrap());
        // The cgroup.events change was seen by inotify.
        let ev = tokio::time::timeout(Duration::from_secs(2), watcher.next()).await.unwrap().unwrap();
        assert_eq!(ev, WatchEvent::Changed { cgroup: scope_dir.clone() });

        // Affinity: restrict the shell, then its nproc child sees the restriction.
        let cur = rustix::thread::sched_getaffinity(None).unwrap();
        let mine: Vec<usize> = (0..rustix::thread::CpuSet::MAX_CPU).filter(|&i| cur.is_set(i)).collect();
        let want: Vec<usize> = mine.iter().copied().take(2).collect();
        set_affinity_from_list(shell_pid, &format_cpu_list(&want)).unwrap();
        let shell = cleanup.children.iter_mut().find(|c| c.id() == shell_pid).unwrap();
        shell.stdin.as_mut().unwrap().write_all(b"go\n").unwrap();
        let mut line = String::new();
        BufReader::new(shell.stdout.as_mut().unwrap()).read_line(&mut line).unwrap();
        assert_eq!(line.trim(), want.len().to_string(), "nproc under affinity {want:?}");

        // Live properties on the slice, then reset.
        sd.set_unit_properties(
            SLICE,
            true,
            &[
                UnitProperty::MemoryHigh(Some(1 << 30)),
                UnitProperty::MemoryMax(Some(2 << 30)),
                UnitProperty::MemorySwapMax(Some(0)),
                UnitProperty::CpuQuotaPerSecUsec(Some(2_000_000)),
                UnitProperty::CpuWeight(20),
                UnitProperty::TasksMax(Some(512)),
            ],
        )
        .await
        .expect("set_unit_properties");
        assert_eq!(read_trim(&slice_dir.join("memory.high")), (1u64 << 30).to_string());
        assert_eq!(read_trim(&slice_dir.join("memory.max")), (2u64 << 30).to_string());
        assert_eq!(read_trim(&slice_dir.join("memory.swap.max")), "0");
        assert_eq!(read_trim(&slice_dir.join("pids.max")), "512");
        assert_eq!(read_trim(&slice_dir.join("cpu.weight")), "20");
        let cpu_max = read_trim(&slice_dir.join("cpu.max"));
        let (quota, period) = cpu_max.split_once(' ').unwrap();
        let (quota, period): (u64, u64) = (quota.parse().unwrap(), period.parse().unwrap());
        assert_eq!(quota * 1_000_000 / period, 2_000_000, "cpu.max = {cpu_max}");
        let st = read_stats(&slice_dir).unwrap();
        assert_eq!(st.memory_high, Some(1 << 30));
        assert_eq!(st.pids_max, Some(512));

        sd.set_unit_properties(
            SLICE,
            true,
            &[
                UnitProperty::MemoryHigh(None),
                UnitProperty::MemoryMax(None),
                UnitProperty::MemorySwapMax(None),
                UnitProperty::CpuQuotaPerSecUsec(None),
                UnitProperty::CpuWeight(100),
                UnitProperty::TasksMax(None),
            ],
        )
        .await
        .expect("reset properties");
        assert_eq!(read_trim(&slice_dir.join("memory.high")), "max");
        assert_eq!(read_trim(&slice_dir.join("pids.max")), "max");
        assert!(read_trim(&slice_dir.join("cpu.max")).starts_with("max"));

        // Stop the scope: children die, the directory goes away.
        sd.stop_unit(&unit).await.expect("stop_unit");
        for c in &mut cleanup.children {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(status) = c.try_wait().unwrap() {
                    assert!(!status.success(), "child should have been killed");
                    break;
                }
                assert!(Instant::now() < deadline, "child {} survived StopUnit", c.id());
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        wait_until("scope dir removed", Duration::from_secs(5), || !scope_dir.exists());
        let removed = async {
            loop {
                if let WatchEvent::Removed { cgroup } = watcher.next().await.unwrap() {
                    return cgroup;
                }
            }
        };
        let gone = tokio::time::timeout(Duration::from_secs(2), removed).await.expect("Removed event");
        assert_eq!(gone, scope_dir);
        assert!(!list_job_scopes(&slice_dir).unwrap().iter().any(|(i, _)| *i == id));

        // Stopping a unit that no longer exists is fine.
        sd.stop_unit(&unit).await.expect("stop gone unit");
        sd.stop_unit(SLICE).await.expect("stop slice");
        wait_until("slice dir removed", Duration::from_secs(5), || !slice_dir.exists());
    });
}

#[test]
#[ignore = "needs a systemd user session"]
fn scope_with_dead_pid_fails() {
    rt().block_on(async {
        let sd = Systemd::connect_user().await.expect("connect");
        let mut child = Command::new("true").spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        let unit = scope_unit_name(test_job_id(2));
        // Don't stop the shared slice here: scope_lifecycle may be running.
        let _cleanup = Cleanup { children: Vec::new(), units: vec![unit.clone()] };
        let spec = ScopeSpec {
            unit,
            slice: SLICE.to_string(),
            pids: vec![pid],
            description: None,
            properties: vec![],
        };
        assert!(sd.start_transient_scope(&spec).await.is_err());
        let empty = ScopeSpec { pids: vec![], ..spec.clone() };
        assert!(sd.start_transient_scope(&empty).await.is_err());
    });
}
