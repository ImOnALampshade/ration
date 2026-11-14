//! systemd user-manager D-Bus calls (org.freedesktop.systemd1) via zbus.
//!
//! All calls go to the **user** manager on the session bus. Requires a tokio
//! runtime (zbus is built with its `tokio` feature).

use std::time::Duration;

use anyhow::{bail, Context, Result};
use zbus::export::futures_core::Stream;
use zbus::proxy::CacheProperties;
use zbus::zvariant::{OwnedObjectPath, Value};
use zbus::Proxy;

/// A live-settable unit property (`SetUnitProperties` / transient unit
/// properties). `None` means "infinity" / `max`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnitProperty {
    /// `MemoryHigh=` bytes.
    MemoryHigh(Option<u64>),
    /// `MemoryMax=` bytes.
    MemoryMax(Option<u64>),
    /// `MemorySwapMax=` bytes.
    MemorySwapMax(Option<u64>),
    /// `CPUQuota=` expressed as microseconds of CPU per second
    /// (`CPUQuotaPerSecUSec`); `CPUQuota=1600%` = `16_000_000`.
    CpuQuotaPerSecUsec(Option<u64>),
    /// `CPUWeight=` (1..=10000).
    CpuWeight(u64),
    /// `TasksMax=`.
    TasksMax(Option<u64>),
}

impl UnitProperty {
    /// The D-Bus property name, e.g. `"MemoryHigh"`, `"CPUQuotaPerSecUSec"`.
    pub fn dbus_name(&self) -> &'static str {
        match self {
            UnitProperty::MemoryHigh(_) => "MemoryHigh",
            UnitProperty::MemoryMax(_) => "MemoryMax",
            UnitProperty::MemorySwapMax(_) => "MemorySwapMax",
            UnitProperty::CpuQuotaPerSecUsec(_) => "CPUQuotaPerSecUSec",
            UnitProperty::CpuWeight(_) => "CPUWeight",
            UnitProperty::TasksMax(_) => "TasksMax",
        }
    }

    /// The D-Bus value (`t`): `u64::MAX` encodes infinity.
    pub fn dbus_value(&self) -> u64 {
        match *self {
            UnitProperty::MemoryHigh(v)
            | UnitProperty::MemoryMax(v)
            | UnitProperty::MemorySwapMax(v)
            | UnitProperty::CpuQuotaPerSecUsec(v)
            | UnitProperty::TasksMax(v) => v.unwrap_or(u64::MAX),
            UnitProperty::CpuWeight(v) => v,
        }
    }

    /// The equivalent unit-file / `systemctl set-property` assignment, e.g.
    /// `MemoryHigh=17179869184`, `CPUQuota=1600%`, `TasksMax=infinity`.
    /// Used when writing drop-ins and when printing what will change.
    pub fn to_assignment(&self) -> String {
        let inf = |v: Option<u64>| v.map(|n| n.to_string()).unwrap_or_else(|| "infinity".into());
        match *self {
            UnitProperty::MemoryHigh(v) => format!("MemoryHigh={}", inf(v)),
            UnitProperty::MemoryMax(v) => format!("MemoryMax={}", inf(v)),
            UnitProperty::MemorySwapMax(v) => format!("MemorySwapMax={}", inf(v)),
            UnitProperty::CpuQuotaPerSecUsec(None) => "CPUQuota=".to_string(),
            UnitProperty::CpuQuotaPerSecUsec(Some(us)) => format!("CPUQuota={}%", us / 10_000),
            UnitProperty::CpuWeight(w) => format!("CPUWeight={w}"),
            UnitProperty::TasksMax(v) => format!("TasksMax={}", inf(v)),
        }
    }
}

/// Parameters for a transient scope that adopts existing processes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeSpec {
    /// Unit name, e.g. `job-41.scope` (see [`crate::scope_unit_name`]).
    pub unit: String,
    /// Parent slice, e.g. `ration.slice`.
    pub slice: String,
    /// PIDs to move into the scope (normally just the parent shell).
    pub pids: Vec<u32>,
    /// `Description=`.
    pub description: Option<String>,
    /// Extra properties (normally none: the slice holds the limits).
    pub properties: Vec<UnitProperty>,
}

/// D-Bus well-known name, object path and interface of the systemd manager.
const DEST: &str = "org.freedesktop.systemd1";
const PATH: &str = "/org/freedesktop/systemd1";
const IFACE: &str = "org.freedesktop.systemd1.Manager";

/// How long to wait for a systemd job (start/stop) to finish.
pub const JOB_TIMEOUT: Duration = Duration::from_secs(2);

/// A connection to the user's systemd manager.
#[derive(Clone)]
pub struct Systemd {
    conn: zbus::Connection,
    manager: Proxy<'static>,
}

impl Systemd {
    /// Connect to the session bus (the user manager lives there) and
    /// `Subscribe()` so the manager emits `JobRemoved`.
    pub async fn connect_user() -> Result<Self> {
        let conn = zbus::Connection::session()
            .await
            .context("connecting to the D-Bus session bus")?;
        Self::from_connection(conn).await
    }

    /// Wrap an existing bus connection (must reach a systemd manager).
    pub async fn from_connection(conn: zbus::Connection) -> Result<Self> {
        let manager = zbus::proxy::Builder::<Proxy<'static>>::new(&conn)
            .destination(DEST)?
            .path(PATH)?
            .interface(IFACE)?
            .cache_properties(CacheProperties::No)
            .build()
            .await
            .context("creating systemd manager proxy")?;
        // Signals are only emitted to subscribed clients. Subscribing twice on
        // one connection is harmless; ignore errors (we still have the
        // bounded wait plus a state check as fallback).
        let _ = manager.call::<_, _, ()>("Subscribe", &()).await;
        Ok(Systemd { conn, manager })
    }

    /// The underlying zbus connection.
    pub fn connection(&self) -> &zbus::Connection {
        &self.conn
    }

    /// `StartTransientUnit(unit, "fail", [Slice, PIDs, Description,
    /// CollectMode=inactive-or-failed, ...], [])` and wait (bounded,
    /// [`JOB_TIMEOUT`]) for the resulting systemd job to complete
    /// (`JobRemoved` signal). On success every PID in `spec.pids` is in the
    /// scope's cgroup and its future children inherit it.
    pub async fn start_transient_scope(&self, spec: &ScopeSpec) -> Result<()> {
        if !spec.unit.ends_with(".scope") {
            bail!("{:?} is not a .scope unit name", spec.unit);
        }
        if spec.pids.is_empty() {
            bail!("a scope needs at least one PID");
        }
        let mut props: Vec<(&str, Value<'_>)> = vec![
            ("Slice", Value::from(spec.slice.as_str())),
            ("PIDs", Value::from(spec.pids.clone())),
            ("CollectMode", Value::from("inactive-or-failed")),
        ];
        if let Some(d) = &spec.description {
            props.push(("Description", Value::from(d.as_str())));
        }
        for p in &spec.properties {
            props.push((p.dbus_name(), Value::from(p.dbus_value())));
        }
        let aux: Vec<(&str, Vec<(&str, Value<'_>)>)> = Vec::new();
        let body = (spec.unit.as_str(), "fail", props, aux);
        let result = self
            .run_job(&spec.unit, "StartTransientUnit", &body)
            .await
            .with_context(|| format!("starting {}", spec.unit))?;
        match result.as_deref() {
            Some("done") => Ok(()),
            Some(other) => bail!("starting {}: job result {other:?}", spec.unit),
            None => bail!("starting {}: timed out waiting for systemd", spec.unit),
        }
    }

    /// Make sure a slice unit is started (`StartUnit(slice, "replace")`,
    /// waiting for the job). Slices need no unit file; systemd synthesizes
    /// one. Starting an already-active slice is a no-op.
    pub async fn ensure_slice(&self, slice: &str) -> Result<()> {
        crate::paths::slice_relative_path(slice)?;
        let result = self
            .run_job(slice, "StartUnit", &(slice, "replace"))
            .await
            .with_context(|| format!("starting {slice}"))?;
        match result.as_deref() {
            Some("done") => Ok(()),
            Some(other) => bail!("starting {slice}: job result {other:?}"),
            None => bail!("starting {slice}: timed out waiting for systemd"),
        }
    }

    /// `StopUnit(unit, "replace")`: kills every process in the unit, and
    /// waits (bounded) for the stop job. Stopping a unit that no longer
    /// exists or is not loaded is not an error.
    pub async fn stop_unit(&self, unit: &str) -> Result<()> {
        match self.run_job(unit, "StopUnit", &(unit, "replace")).await {
            // "done", or a timeout: the kill was requested either way.
            Ok(Some(r)) if r == "done" || r == "skipped" => Ok(()),
            Ok(None) => Ok(()),
            Ok(Some(other)) => bail!("stopping {unit}: job result {other:?}"),
            Err(e) if is_no_such_unit(&e) => Ok(()),
            Err(e) => Err(e).with_context(|| format!("stopping {unit}")),
        }
    }

    /// `SetUnitProperties(unit, runtime, props)`. `runtime = true` is
    /// `systemctl --user set-property --runtime` (lost on reboot); `false`
    /// persists a drop-in under `~/.config/systemd/user.control/`.
    pub async fn set_unit_properties(&self, unit: &str, runtime: bool, props: &[UnitProperty]) -> Result<()> {
        let props: Vec<(&str, Value<'_>)> =
            props.iter().map(|p| (p.dbus_name(), Value::from(p.dbus_value()))).collect();
        self.manager
            .call::<_, _, ()>("SetUnitProperties", &(unit, runtime, props))
            .await
            .with_context(|| format!("SetUnitProperties({unit})"))
    }

    /// Call `method` (which returns a job object path) and wait up to
    /// [`JOB_TIMEOUT`] for that job's `JobRemoved`. Returns the job result
    /// (`"done"`, `"failed"`, ...) or `None` on timeout.
    async fn run_job<B>(&self, unit: &str, method: &str, body: &B) -> Result<Option<String>>
    where
        B: zbus::export::serde::Serialize + zbus::zvariant::DynamicType,
    {
        // Subscribe to the signal *before* calling, so the job cannot finish
        // unseen. Filter server-side on the unit name (arg 2).
        let stream = self
            .manager
            .receive_signal_with_args("JobRemoved", &[(2, unit)])
            .await
            .context("subscribing to JobRemoved")?;
        let mut stream = std::pin::pin!(stream);
        let job: OwnedObjectPath = self.manager.call(method, body).await.map_err(anyhow::Error::from)?;

        let wait = async {
            loop {
                let next = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
                let msg = next?;
                let Ok((_id, path, _unit, result)) =
                    msg.body().deserialize::<(u32, OwnedObjectPath, String, String)>()
                else {
                    continue;
                };
                if path == job {
                    return Some(result);
                }
            }
        };
        Ok(tokio::time::timeout(JOB_TIMEOUT, wait).await.ok().flatten())
    }
}

fn is_no_such_unit(e: &anyhow::Error) -> bool {
    match e.downcast_ref::<zbus::Error>() {
        Some(zbus::Error::MethodError(name, _, _)) => {
            let n = name.as_str();
            n == "org.freedesktop.systemd1.NoSuchUnit" || n == "org.freedesktop.systemd1.LoadFailed"
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assignments() {
        assert_eq!(UnitProperty::MemoryHigh(Some(16 << 30)).to_assignment(), "MemoryHigh=17179869184");
        assert_eq!(UnitProperty::MemorySwapMax(Some(0)).to_assignment(), "MemorySwapMax=0");
        assert_eq!(UnitProperty::TasksMax(None).to_assignment(), "TasksMax=infinity");
        assert_eq!(UnitProperty::CpuQuotaPerSecUsec(Some(16_000_000)).to_assignment(), "CPUQuota=1600%");
        assert_eq!(UnitProperty::CpuWeight(20).to_assignment(), "CPUWeight=20");
        assert_eq!(UnitProperty::MemoryMax(None).dbus_value(), u64::MAX);
        assert_eq!(UnitProperty::CpuQuotaPerSecUsec(None).dbus_name(), "CPUQuotaPerSecUSec");
    }
}
