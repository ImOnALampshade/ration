//! Live integration test for the daemon. Needs a systemd user session with
//! cgroup v2; creates real `job-*.scope` units under the non-nesting test
//! slice `rationdev.slice` (never the live `ration.slice`), with the socket
//! and state in a temp dir. Run with:
//!
//! ```text
//! cargo test -p ration -- --ignored daemon::itest
//! ```

use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use ration_proto::{EnterRequest, JobState, Lane, Request, Response};

use super::{bind_socket, serve_with};
use crate::client::Client;
use crate::config::{Config, Paths};

const SLICE: &str = "rationdev.slice";

fn enter_req(pid: u32, tuid: &str) -> Request {
    Request::Enter(EnterRequest {
        session: Some("itest-session".into()),
        agent: None,
        agent_type: None,
        tool_use_id: Some(tuid.into()),
        lane: Lane::Job,
        cwd: Some("/tmp".into()),
        shell_pid: pid,
        command: Some("sleep".into()),
    })
}

fn connect(sock: &Path) -> Client {
    Client::connect_with(sock, Duration::from_secs(1), Some(Duration::from_secs(10))).expect("connect")
}

fn status(sock: &Path) -> ration_proto::StatusInfo {
    match connect(sock).request(&Request::Status).unwrap() {
        Response::Status(s) => s,
        r => panic!("{r:?}"),
    }
}

fn wait_for(what: &str, timeout: Duration, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn cgroup_of(pid: u32) -> String {
    std::fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default()
}

struct Reap(Vec<Child>);
impl Drop for Reap {
    fn drop(&mut self) {
        for c in &mut self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

#[test]
#[ignore = "needs a systemd user session; creates scopes in rationdev.slice"]
fn enter_admit_scope_exit_slot_freed() {
    let base = std::env::temp_dir().join(format!("ration-itest-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let sock = base.join("ration.sock");
    let env: Vec<(&str, String)> = vec![
        ("RATION_SOCKET", sock.display().to_string()),
        ("RATION_SLICE", SLICE.into()),
        ("RATION_STATE_DIR", base.join("state").display().to_string()),
        ("RATION_CONFIG", base.join("none.toml").display().to_string()),
        ("RATION_CLAUDE_SETTINGS", base.join("settings.json").display().to_string()),
        ("HOME", base.display().to_string()),
    ];
    let paths = Paths::resolve(|k| env.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone()));
    assert_eq!(paths.slice, SLICE);
    let config = Config { max_jobs: 1, ..Config::default() };

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server_sock = sock.clone();
    let server = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let l = bind_socket(&server_sock).unwrap();
            // Stand-in shells are children of this process, not its
            // parent: skip the peer check.
            serve_with(
                l,
                paths,
                config,
                async {
                    let _ = stop_rx.await;
                },
                false,
            )
            .await
            .unwrap();
        });
    });
    wait_for("socket", Duration::from_secs(5), || sock.exists());

    // Stand-ins for the Bash shells that `enter` would adopt.
    let mut kids = Reap(Vec::new());
    for secs in ["1.5", "60", "60"] {
        kids.0.push(Command::new("sleep").arg(secs).spawn().unwrap());
    }
    let (pa, pb, pc) = (kids.0[0].id(), kids.0[1].id(), kids.0[2].id());

    // 1. A is admitted and its shell is moved into job-<id>.scope.
    let mut ca = connect(&sock);
    let (id_a, scope_a) = match ca.request(&enter_req(pa, "tu-a")).unwrap() {
        Response::Admitted { id, scope, scope_created, cpus, .. } => {
            assert!(scope_created, "daemon should create the scope");
            assert!(cpus.is_some());
            (id, scope)
        }
        r => panic!("A not admitted: {r:?}"),
    };
    let cg = cgroup_of(pa);
    assert!(cg.contains(&format!("{SLICE}/{scope_a}")), "A not in scope: {cg}");

    // 2. max_jobs = 1: B queues at position 1, C at 2.
    let mut cb = connect(&sock);
    assert_eq!(cb.request(&enter_req(pb, "tu-b")).unwrap(), Response::Queued { position: 1 });
    let mut cc = connect(&sock);
    assert_eq!(cc.request(&enter_req(pc, "tu-c")).unwrap(), Response::Queued { position: 2 });
    let st = status(&sock);
    assert_eq!((st.running_jobs, st.queued_jobs), (1, 2));

    // 3. C disconnects while queued: cancelled.
    drop(cc);
    wait_for("C cancelled", Duration::from_secs(3), || status(&sock).queued_jobs == 1);

    // 4. A's command exits: scope empties, slot is freed, B is admitted.
    let _ = kids.0[0].wait();
    let id_b = match cb.recv().unwrap() {
        Response::Admitted { id, scope_created: true, waited_ms, .. } => {
            assert!(waited_ms > 0);
            id
        }
        r => panic!("B not admitted: {r:?}"),
    };
    assert!(id_b > id_a);
    assert!(cgroup_of(pb).contains(&format!("job-{id_b}.scope")));

    // 5. The post-tool-use query sees A finalized.
    let q = connect(&sock)
        .request(&Request::QueryJob { tool_use_id: "tu-a".into(), wait_ms: 300 })
        .unwrap();
    match q {
        Response::Job { job: Some(j) } => {
            assert_eq!(j.id, id_a);
            assert_eq!(j.state, JobState::Finished);
            assert!(!j.limits.oom_killed());
        }
        r => panic!("{r:?}"),
    }

    // 6. Kill B: its scope is stopped, the process dies, the slot frees.
    assert_eq!(connect(&sock).request(&Request::Kill { id: id_b }).unwrap(), Response::Ok);
    wait_for("B dead", Duration::from_secs(5), || matches!(kids.0[1].try_wait(), Ok(Some(_))));
    wait_for("slot freed", Duration::from_secs(5), || status(&sock).running_jobs == 0);
    let q = connect(&sock)
        .request(&Request::QueryJob { tool_use_id: "tu-b".into(), wait_ms: 300 })
        .unwrap();
    assert!(matches!(q, Response::Job { job: Some(ref j) } if j.state == JobState::Killed), "{q:?}");

    // 7. Restart: the next daemon continues ids above the last one.
    let _ = stop_tx.send(());
    server.join().unwrap();
    let last = super::persist::StateDir::new(base.join("state")).read_last_id();
    assert!(last >= Some(id_b), "{last:?}");

    // Clean up the test slice (never the live one).
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        if let Ok(sd) = ration_cgroup::Systemd::connect_user().await {
            let _ = sd.stop_unit(SLICE).await;
        }
    });
    drop(kids);
    let _ = std::fs::remove_dir_all(&base);
}
