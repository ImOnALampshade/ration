//! inotify watcher for `memory.events` and `cgroup.events` of job scopes.
//!
//! The kernel raises `IN_MODIFY` on these files whenever a counter or the
//! `populated`/`frozen` state changes. The daemon uses this to record limit
//! events before a scope disappears and to free the slot on `populated 0`.
//! It must also keep a poll fallback (inotify can overflow or be
//! unavailable): treat [`WatchEvent::Overflow`] or any error as "re-read
//! everything".

use std::collections::{HashMap, VecDeque};
use std::mem::MaybeUninit;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::time::Duration;

use anyhow::{Context, Result};
use rustix::fs::inotify;
use tokio::io::unix::AsyncFd;
use tokio::io::Interest;

/// Something changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEvent {
    /// `memory.events` or `cgroup.events` of this cgroup directory changed
    /// (re-read it with [`crate::read_stats`]).
    Changed { cgroup: PathBuf },
    /// A watched cgroup directory was removed (scope gone).
    Removed { cgroup: PathBuf },
    /// The inotify queue overflowed; re-scan all watched cgroups.
    Overflow,
}

/// The files watched in each cgroup directory.
const WATCHED_FILES: [&str; 2] = ["memory.events", "cgroup.events"];

/// An async inotify watcher (tokio `AsyncFd` over a non-blocking inotify fd).
pub struct EventWatcher {
    fd: AsyncFd<OwnedFd>,
    /// watch descriptor → cgroup directory.
    by_wd: HashMap<i32, PathBuf>,
    /// cgroup directory → its watch descriptors.
    by_cgroup: HashMap<PathBuf, Vec<i32>>,
    /// Events decoded but not yet returned (keeps `next` cancel-safe).
    pending: VecDeque<WatchEvent>,
    buf: Box<[MaybeUninit<u8>]>,
}

impl EventWatcher {
    /// Create the inotify instance. Must be called within a tokio runtime.
    pub fn new() -> Result<Self> {
        let fd = inotify::init(inotify::CreateFlags::CLOEXEC | inotify::CreateFlags::NONBLOCK)
            .context("inotify_init1")?;
        let fd = AsyncFd::with_interest(fd, Interest::READABLE).context("registering inotify fd with tokio")?;
        Ok(EventWatcher {
            fd,
            by_wd: HashMap::new(),
            by_cgroup: HashMap::new(),
            pending: VecDeque::new(),
            buf: vec![MaybeUninit::uninit(); 16 * 1024].into_boxed_slice(),
        })
    }

    /// Start watching `<cgroup>/memory.events` and `<cgroup>/cgroup.events`.
    /// Watching an already-watched cgroup is a no-op. Missing files are
    /// skipped (e.g. no memory controller); it is an error only if neither
    /// file could be watched.
    pub fn watch(&mut self, cgroup: &Path) -> Result<()> {
        if self.by_cgroup.contains_key(cgroup) {
            return Ok(());
        }
        let mut wds = Vec::new();
        let mut last_err = None;
        for f in WATCHED_FILES {
            let p = cgroup.join(f);
            match inotify::add_watch(
                self.fd.get_ref(),
                &p,
                inotify::WatchFlags::MODIFY | inotify::WatchFlags::DELETE_SELF,
            ) {
                Ok(wd) => {
                    // Two paths can map to the same wd only if they are the
                    // same inode; not the case for distinct files.
                    self.by_wd.insert(wd, cgroup.to_path_buf());
                    wds.push(wd);
                }
                Err(e) => last_err = Some((p, e)),
            }
        }
        if wds.is_empty() {
            let (p, e) = last_err.expect("at least one file attempted");
            return Err(std::io::Error::from(e)).with_context(|| format!("inotify_add_watch({})", p.display()));
        }
        self.by_cgroup.insert(cgroup.to_path_buf(), wds);
        Ok(())
    }

    /// Stop watching a cgroup. Unknown cgroups are ignored.
    pub fn unwatch(&mut self, cgroup: &Path) -> Result<()> {
        if let Some(wds) = self.by_cgroup.remove(cgroup) {
            for wd in wds {
                self.by_wd.remove(&wd);
                // Fails with EINVAL if the kernel already dropped the watch
                // (directory removed); that's fine.
                let _ = inotify::remove_watch(self.fd.get_ref(), wd);
            }
        }
        Ok(())
    }

    /// The cgroup directories currently watched.
    pub fn watched(&self) -> impl Iterator<Item = &Path> {
        self.by_cgroup.keys().map(PathBuf::as_path)
    }

    /// Wait for the next event. Cancel-safe: events already read from the
    /// kernel are buffered until returned.
    pub async fn next(&mut self) -> Result<WatchEvent> {
        loop {
            if let Some(ev) = self.pending.pop_front() {
                return Ok(ev);
            }
            let mut guard = self.fd.readable().await.context("waiting for inotify")?;
            // Read everything currently available into `pending`.
            let mut raw: Vec<(i32, inotify::ReadFlags)> = Vec::new();
            {
                let mut reader = inotify::Reader::new(guard.get_inner(), &mut self.buf);
                loop {
                    match reader.next() {
                        Ok(ev) => {
                            raw.push((ev.wd(), ev.events()));
                            if reader.is_buffer_empty() {
                                break;
                            }
                        }
                        Err(rustix::io::Errno::AGAIN) => {
                            guard.clear_ready();
                            break;
                        }
                        Err(rustix::io::Errno::INTR) => continue,
                        Err(e) => return Err(std::io::Error::from(e)).context("reading inotify"),
                    }
                }
            }
            for (wd, flags) in raw {
                self.decode(wd, flags);
            }
        }
    }

    fn decode(&mut self, wd: i32, flags: inotify::ReadFlags) {
        use inotify::ReadFlags as F;
        if flags.contains(F::QUEUE_OVERFLOW) {
            if self.pending.back() != Some(&WatchEvent::Overflow) {
                self.pending.push_back(WatchEvent::Overflow);
            }
            return;
        }
        let Some(cgroup) = self.by_wd.get(&wd).cloned() else {
            return; // already unwatched
        };
        if flags.intersects(F::IGNORED | F::DELETE_SELF) {
            // The file (and with it the cgroup) is gone: drop all watches of
            // that cgroup and report it once.
            let _ = self.unwatch(&cgroup);
            self.pending.push_back(WatchEvent::Removed { cgroup });
            return;
        }
        if flags.contains(F::MODIFY) {
            let ev = WatchEvent::Changed { cgroup };
            // Coalesce consecutive duplicates.
            if self.pending.back() != Some(&ev) {
                self.pending.push_back(ev);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
    }

    /// inotify works on a regular directory too, so the decoding logic can
    /// be tested without cgroups.
    #[test]
    fn watch_tempdir() {
        rt().block_on(async {
            let dir = std::env::temp_dir().join(format!("ration-watch-test-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("memory.events"), "oom_kill 0\n").unwrap();
            std::fs::write(dir.join("cgroup.events"), "populated 1\n").unwrap();

            let mut w = EventWatcher::new().unwrap();
            w.watch(&dir).unwrap();
            w.watch(&dir).unwrap(); // no-op
            assert_eq!(w.watched().count(), 1);

            std::fs::write(dir.join("memory.events"), "oom_kill 1\n").unwrap();
            let ev = tokio::time::timeout(Duration::from_secs(2), w.next()).await.unwrap().unwrap();
            assert_eq!(ev, WatchEvent::Changed { cgroup: dir.clone() });
            // Drain coalesced duplicates.
            while let Ok(Ok(_)) = tokio::time::timeout(Duration::from_millis(50), w.next()).await {}

            std::fs::remove_dir_all(&dir).unwrap();
            let ev = tokio::time::timeout(Duration::from_secs(2), w.next()).await.unwrap().unwrap();
            assert_eq!(ev, WatchEvent::Removed { cgroup: dir.clone() });
            assert_eq!(w.watched().count(), 0);
            // No further events for the removed cgroup.
            assert!(tokio::time::timeout(Duration::from_millis(100), w.next()).await.is_err());
        });
    }

    #[test]
    fn watch_missing_and_unwatch() {
        rt().block_on(async {
            let mut w = EventWatcher::new().unwrap();
            assert!(w.watch(Path::new("/nonexistent/ration-cgroup")).is_err());
            w.unwatch(Path::new("/nonexistent/ration-cgroup")).unwrap();

            let dir = std::env::temp_dir().join(format!("ration-watch-test2-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("cgroup.events"), "populated 1\n").unwrap(); // only one file
            w.watch(&dir).unwrap();
            w.unwatch(&dir).unwrap();
            std::fs::write(dir.join("cgroup.events"), "populated 0\n").unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(100), w.next()).await.is_err());
            std::fs::remove_dir_all(&dir).unwrap();
        });
    }
}
