# ration: design

A cgroup-based job manager for Claude Code. It puts every Bash command that Claude Code runs into one shared, resource-limited systemd slice, queues those commands when the slice is busy, and gives the user a TUI to watch and manage them.

Linux only (cgroup v2 + systemd). Written in Rust. Published on the AUR as `ration` and `ration-git`. GitHub: `ImOnALampshade/ration`.

`ration` **replaces agent-gate** (`~/.local/bin/agent-gate`, `agents.slice`, `~/.claude/hooks/guard_heavy_queue.py`). See §A6.

---

## AMENDMENTS (2026-11-13) — these override the original spec below wherever they conflict

These come from spikes run on the target machine (Arch, systemd 262, kernel 7.2, Claude Code 2.1.322, 32 cores, 32 GB RAM) and from decisions the user made.

### A1. Command rewrite: plain prefix, no `eval`, no trap, no `ration leave`

Verified: Claude Code evaluates permissions against the **rewritten** command. The original `eval "$(ration enter …)" || exit 1; …` prefix is refused outright ("Quoted text in this command can't be checked before it runs"). A plain prefix works: Claude Code splits the compound command and checks each part, so the user's existing rules (e.g. `Bash(npm test:*)`) still match the original part, and nothing is auto-approved. Unallowed commands still prompt.

The rewrite is therefore:

```sh
ration enter --session <SID> --agent <AGENT> --tool-use <TUID> --lane <LANE>; <ORIGINAL COMMAND, BYTE-FOR-BYTE>
```

- The argument values must need no quoting at all. The hook sanitizes them to `[A-Za-z0-9._:-]` (replace anything else with `_`, cap length at 64). Omit an argument if empty.
- It requires one allow rule: `Bash(ration enter:*)`. `ration setup` adds it to `~/.claude/settings.json` `permissions.allow` (after showing the user).
- The hook must never return `permissionDecision`. It returns only `hookSpecificOutput.updatedInput` (the full original `tool_input` object with `command` replaced, so `description`, `timeout`, `run_in_background` etc. are preserved).
- If the command already starts with `ration enter` (re-entry), don't rewrite it again.
- `ration enter`:
  1. Connects to the daemon and asks to be admitted (session, agent, tool-use id, lane, cwd, the parent shell's PID, and a short command preview read from the hook-registered job record or `/proc/<ppid>/cmdline`).
  2. Blocks until admitted, but never on a hung daemon: it fails open if the first reply takes over 15 s, or if, once queued, no message arrives for 20 s (the daemon repeats `Queued` every 5 s as a keepalive). **stderr is shown to Claude**, so `enter` is silent in the normal case. It prints only when it actually waited: `ration: queued (position N)` when queued, and `ration: admitted after 3m12s` when admitted.
  3. Creates `job-<id>.scope` under `ration.slice`, adopting **its parent shell's PID** (`getppid()`) via systemd D-Bus `StartTransientUnit` (zbus). The rest of the command line and every child inherits the cgroup. (Spike-verified: `StartTransientUnit` with `PIDs=[bash $$]` and `Slice=…` moves the shell, and children follow.) The daemon, not `enter`, should do the D-Bus call where practical, so `enter` stays tiny; either is acceptable.
  4. Sets the CPU affinity of the parent shell (see A2).
  5. Exits 0, always. On any failure: one-line warning to stderr, exit 0, command runs unconfined. That is fail-open.
- If `enter` is already running inside a `ration.slice` job scope (check `/proc/self/cgroup`), it does nothing and exits 0.
- **Limit reporting (replaces `ration leave`):** the daemon watches each job scope (inotify on `memory.events` and `cgroup.events`, plus a poll fallback) and records `oom_kill`, `max`, `high` counts and `cpu.stat nr_throttled` before the scope disappears, and frees the slot when `populated 0`. A **`PostToolUse`** hook (`ration hook post-tool-use`; also register for `PostToolUseFailure` if Claude Code supports that event — check the hooks docs) asks the daemon for the job with that `tool_use_id` (waiting up to ~300 ms for the job to be finalized), and if a limit was hit, returns `hookSpecificOutput.additionalContext` such as: `ration: this command was OOM-killed: the shared agent memory limit (20G) was reached. Reduce parallelism (e.g. -j4) or ask the user to raise the limit.` Otherwise it prints nothing.

### A2. CPU limits: affinity, not `AllowedCPUs`

Verified: the `cpuset` controller is **not** delegated to the user manager (`user@1000.service/cgroup.controllers` = `cpu memory pids`), so `AllowedCPUs=` on a user slice is silently ignored and `nproc` still reports all cores.

- Config `cpus = "0-15"` (a CPU list; default: the first half of the online CPUs).
- `ration enter` calls `sched_setaffinity` on the parent shell to that set. Children inherit it, so `nproc`, `make -j$(nproc)` and cargo size themselves correctly.
- The slice gets `CPUQuota=<n_cpus × 100>%` for enforcement and `CPUWeight=20`.
- `ration setup` may *print* (never write) the root drop-in `/etc/systemd/system/user@.service.d/delegate.conf` with `[Service]\nDelegate=cpu cpuset io memory pids` as an optional improvement.

### A3. Lanes and caps (user decisions)

- Lanes are exactly as in §5 of the spec: `fast` / `job` / `service`, `max_jobs = 4`.
- **No per-job memory caps.** The slice limit is the only memory limit.
- Slice defaults match agent-gate's `agents.slice` on this machine: `MemoryHigh=16G`, `MemoryMax=20G`, `TasksMax=4096`. `setup` proposes ~50%/~62% of RAM generally, which is these numbers here.
- **Swap allowance (user decision, 2026-11-14):** `MemorySwapMax=2G` by default (`ration setup --swap-max`, `0` for none), so a job that pushes the slice past `MemoryMax` is slowed down by swapping before it is OOM-killed. The slice also sets `MemoryZSwapMax=0`: with zswap enabled, writeback reads pages back into the swap cache with charges forced past `MemoryMax` (stress tests saw a 1G slice hold 2.5G of RAM), so the slice's swapped pages go straight to the swap device instead.

### A4. Claude Code runs one shell per command

Observed: each Bash tool call gets a fresh `bash` (the cwd is reset afterwards), so adopting the parent shell confines exactly one command. The integration phase must re-verify this with a live `claude -p` run. If a persistent shell is ever detected (parent PID is the same across two calls), `enter` must fail open instead of adopting it.

### A5. Configurable paths (for testing without touching the live setup)

Every path and unit name must be overridable by env var so tests never touch the user's live configuration:
`RATION_SOCKET` (default `$XDG_RUNTIME_DIR/ration.sock`), `RATION_SLICE` (default `ration.slice`), `RATION_CONFIG` (default `~/.config/ration/config.toml`), `RATION_CLAUDE_SETTINGS` (default `~/.claude/settings.json`), `RATION_STATE_DIR`, `RATION_SYSTEMD_USER_DIR` (default `~/.config/systemd/user`). When any of these is set, `ration setup` runs no external commands (`systemctl`, `claude`), and without `RATION_SYSTEMD_USER_DIR` it leaves the live systemd user directory alone.

### A6. Replacing agent-gate

agent-gate today: `agent-gate [-m CAP] -- cmd` runs one heavy job at a time (flock), each in a transient scope under `agents.slice` (16G high / 20G max / no swap). A PreToolUse hook `~/.claude/hooks/guard_heavy_queue.py` blocks ungated heavy commands, and the "Heavy jobs" section of `~/.claude/CLAUDE.md` tells agents to use it. `build-oom-guard` is a separate last-resort killer and **stays**.

`ration setup` detects these pieces and shows a migration plan: remove the `guard_heavy_queue.py` entry from `hooks.PreToolUse`, retire `agents.slice`, and replace the CLAUDE.md "Heavy jobs" section with a short ration note. It applies none of these without an explicit `--migrate-agent-gate` flag **and** an interactive confirmation per item, backing each file up first. It never touches `build-oom-guard`.

### A7. Development rules (for whoever builds this)

- Run cargo directly (this repo is exempt from the agent-gate queue). Keep builds modest: `CARGO_BUILD_JOBS=8`.
- Dependencies are pinned exactly (`=x.y.z`) in `[workspace.dependencies]`; `Cargo.lock` is committed. Approved set: `tokio 1.53.1`, `zbus 5.19.0`, `serde 1.0.228`, `serde_json 1.0.149`, `toml 1.1.6`, `clap 4.6.6`, `rustix 1.1.5`, `regex 1.13.1`, `anyhow 1.0.104`, `thiserror 2.0.21`, `ratatui 0.30.2`, `crossterm 0.29.0`. **No other direct dependencies** without asking the user. No `tracing`.
- Never write to the live `~/.claude/settings.json`, never install the plugin into the live Claude Code, never `systemctl --user enable` the real units, and never touch agent-gate's files during development. Use the A5 overrides and a test slice such as `rationdev.slice` (no dash: `ration-dev.slice` would nest under `ration.slice`, see §3).

---

## Goals (V1)

- One user-set memory and CPU budget for **all** subprocesses Claude Code runs through the Bash tool, shared by every Claude Code instance the user runs.
- Claude Code's own process does **not** count toward the budget.
- A queue: when the budget is used up, new jobs wait instead of all starting at once.
- A TUI (`ration` with no arguments) showing what agents are running: which session and agent started each job, plus its CPU, memory, state and runtime, with controls to kill and pause jobs.
- Packaged for the AUR.

## Non-goals (V1)

- Prioritization. The queue's data structure must support it (see §5), but V1 ships no UI or policy for it.
- Limiting anything other than Bash tool commands. Hooks, stdio MCP servers, plugin LSP servers and the statusline command are Claude Code infrastructure and are deliberately left alone. Making a hook wait in the queue would freeze Claude.
- Sharing one budget across multiple Linux users. That needs a root daemon and a system slice. V1 is per-user (systemd user manager) and needs no root.
- macOS. There are no cgroups there.

## Hard requirements

- **Fail open.** If the daemon is down, the protocol versions don't match, or anything else goes wrong, the command runs unconfined and `ration` prints one warning to stderr. A bug in `ration` must never stop Claude Code from running commands.
- **Commands run exactly as Claude Code sent them.** Never re-quote or re-parse the original command.
- **Hooks must be fast.** They run on every Bash call, so they're implemented in the Rust binary, not shell scripts, and have no `jq` dependency.

---

## 1. Architecture overview

```
Claude Code ──PreToolUse hook──▶ rewrites Bash command to `ration enter …; <original>`
                                      │
Bash shell ──▶ ration enter ──IPC──▶ ration daemon (queue + admission control)
                  │  (waits until admitted)
                  ▼
            parent shell moved into user@UID.service/ration.slice/job-N.scope, CPU affinity set
                  ▼
            original command runs in the same shell; every child process inherits the job's cgroup
                  ▼
            scope empties → daemon records limit events, frees slot
Claude Code ──PostToolUse hook──▶ asks daemon about the job → additionalContext on limit hits

ration (TUI) ──IPC──▶ daemon (queue/job metadata)
             └─reads─▶ cgroup files directly (live stats)
```

One binary, `ration`:

| Subcommand | Purpose |
|---|---|
| *(none)* | Launch the TUI |
| `enter` | Prefix of every Bash command: queue, wait for admission, adopt the parent shell into a scope, set affinity |
| `hook <event>` | Claude Code hook handler (`session-start`, `pre-tool-use`, `post-tool-use`, `session-end`) |
| `daemon` | The queue and admission service (systemd socket activation) |
| `setup` | Writes the limits drop-in, enables the socket, installs the plugin, adds the allow rule, adjusts timeouts, detects agent-gate |
| `status` | Non-interactive summary (for scripts and debugging) |

## 2. Intercepting Bash commands

- Don't use `CLAUDE_CODE_SHELL_PREFIX`: it wraps hooks and stdio MCP server startup too.
- PreToolUse hook (matcher `Bash`) → `ration hook pre-tool-use`. Its stdin JSON includes `session_id`, `cwd`, `tool_use_id`, `tool_input.command`, `tool_input.run_in_background`, and for subagent calls `agent_id` and `agent_type`. See A1 for the output.
- Known risk: if several PreToolUse hooks return `updatedInput` for the same call, the last to finish wins. Document this in the README.
- The hook should also register the job's metadata (full command text, cwd, tool-use id, agent) with the daemon so the TUI can show the full command; if the daemon is down, skip silently.

## 3. Cgroup layout and limits

```
/sys/fs/cgroup/user.slice/user-$UID.slice/user@$UID.service/
  ration.slice              ← shared budget (limits live here)
    job-41.scope            ← one per admitted command
```

The package ships `ration.slice` in `/usr/lib/systemd/user/`. User limits go in `~/.config/systemd/user/ration.slice.d/limits.conf`, written by `ration setup`.

| Setting | Purpose | Default |
|---|---|---|
| `MemoryHigh=` | The real budget; kernel throttles and reclaims past it | 16G here (~50% RAM) |
| `MemoryMax=` | Hard kill line | 20G here |
| `MemorySwapMax=` | Room to swap before an OOM kill (A3) | `2G` |
| `MemoryZSwapMax=` | Keep zswap writeback from forcing charges past `MemoryMax` (A3) | `0` |
| `CPUQuota=` | CPU enforcement (see A2) | n_cpus×100% for the configured `cpus` |
| `CPUWeight=` | Low, so the desktop wins | `20` |
| `TasksMax=` | Fork bombs, runaway test runners | `4096` |
| `ManagedOOMMemoryPressure=kill` | Optional, only if systemd-oomd active (it is not on this machine) | off |

Limits can be changed live with `systemctl --user set-property --runtime ration.slice …` (or the equivalent D-Bus `SetUnitProperties`). The TUI uses this.

Note: a dash in a slice name means nesting (`ration-dev.slice` is created under `ration.slice`). Test slices should therefore use a name like `rationdev.slice` if they must not nest.

## 4. Daemon

- systemd **user** service, socket-activated: `ration.socket` → `ListenStream=%t/ration.sock`; `ration.service` → `ExecStart=/usr/bin/ration daemon`. Must also work when started directly (bind the socket itself if not passed by systemd, via `LISTEN_FDS`). On exit a daemon removes the socket file only if it is still the one it bound (same device and inode): if the file was deleted under it and a second daemon has bound a fresh socket there, unlinking it would leave the live daemon unreachable and every command unconfined.
- Protocol: newline-delimited JSON over the Unix socket. Every message carries `proto: <u32>`; a mismatch makes the client fail open. Types live in `ration-proto`.
- The daemon only decides who may start. It never spawns or runs commands.
- State in memory. Finished jobs in a ring buffer (`history_size`, default 500). Optional: append records to `$XDG_STATE_HOME/ration/history.jsonl`.
- On restart, running jobs keep running; on startup the daemon rebuilds its running-job list by scanning `ration.slice` for `job-*.scope`. Job ids must not collide with surviving scopes after restart. Queued clients lose their connection and fail open.

### Session tracking

- `ration hook session-start` registers `{session_id, cwd, claude_pid, started_at}`. `claude_pid` = the hook's parent process. Project = basename of `cwd`.
- `ration hook session-end` → the daemon stops any remaining `job-*.scope` of that session (cleans up orphaned test runners and servers). A job's session is the raw id from the pre-tool-use registration; `enter`'s sanitized, 64-character copy (A1) is used only when no registration matched, and session end matches either form.
- Stopping a scope (session end, a TUI kill, dead-Claude cleanup) is `StopUnit` (SIGTERM). `StopUnit` returns once the stop job is queued and systemd would wait its default 90 s stop timeout before SIGKILL, so if the scope is still populated 5 s after the request the daemon writes `cgroup.kill` itself.
- If a `claude_pid` dies without SessionEnd, same cleanup. (pidfd or periodic `/proc` check.)

## 5. Queue and admission

### Lanes

| Lane | What | Queued? | Counts toward `max_jobs`? |
|---|---|---|---|
| `fast` | Matches the `fast_lane` regex allowlist | No | No |
| `job` | Default | Yes | Yes |
| `service` | `run_in_background=true` | No | No |

All three lanes run inside `ration.slice`. Lanes only decide whether a job waits and whether it takes a slot. For a compound command, the fast lane applies only if the whole command is a single simple command matching the allowlist (no `;`, `&&`, `||`, `|` to non-fast commands, no redirection to files is fine to ignore) — when unsure, `job`.

### Admission

A `job`-lane request is admitted when all hold:

- running `job`-lane count < `max_jobs`
- slice memory in use < `admit_mem_fraction` × `MemoryHigh` (default 0.8), where "in use" is `memory.current` minus reclaimable page cache (`memory.stat` `file − shmem`). Cache left by finished jobs stays charged to the slice until reclaim near `MemoryHigh`, so raw `memory.current` would hold the queue long after the memory was freed.
- slice `memory.pressure` `some avg10` < `admit_mem_psi` (default 10.0)
- slice `cpu.pressure` `some avg10` < `admit_cpu_psi` (default 50.0)

Re-check on job finish and on a 500 ms timer while the queue isn't empty. Starvation guard: if nothing of the agent's is running (zero job-lane jobs running) the head of the queue is admitted regardless of PSI/memory, so the queue can never wedge.

### Data structure

Priority heap keyed by `(priority DESC, seq ASC)`. V1: all priority 0 → FIFO.

### Cancellation

- If an `enter` client disconnects while queued, remove it from the queue.
- Free the slot when the scope empties, even without any client message.
- Also free the slot when the adopted shell exits while the scope is still populated (a daemon such as Gradle or sccache, `cmd &`, `nohup`). The job becomes *lingering*: it holds no slot but stays watched, is shown in the TUI, and is stopped at session end.
- While "pause all" is in effect, `fast` and `service` requests are rejected (they run unconfined with a warning) rather than adopted into the frozen slice; `job` requests queue until resume.

### Timeouts

Queue time counts against Claude Code's Bash timeout (default 2 min; `BASH_DEFAULT_TIMEOUT_MS` / `BASH_MAX_TIMEOUT_MS`). `ration setup` offers to raise `BASH_DEFAULT_TIMEOUT_MS` in `~/.claude/settings.json` `env` (e.g. 10 min) and says what it changed.

### Config

`~/.config/ration/config.toml`:

```toml
max_jobs = 4
admit_mem_fraction = 0.8
admit_mem_psi = 10.0
admit_cpu_psi = 50.0
cpus = "0-15"
fast_lane = ['^git (status|diff|log|show)\b', '^ls\b', '^rg\b', '^cat\b', '^head\b', '^tail\b', '^pwd$', '^which\b']
history_size = 500
```

Missing file → defaults. Bad file → defaults plus one warning.

## 6. TUI

`ration` with no arguments. ratatui + crossterm.

- **Header:** gauges for slice memory (current vs High and Max), CPU usage vs quota, tasks vs `TasksMax`, memory and CPU pressure, counts of queued/running/service jobs.
- **Main table** (tabs Running / Queued / Services / Recent / All, where All lists every job): `id · lane · state · project · session · agent · command · waited · runtime · cpu% · mem · pids`. `agent` = `main` or the subagent's `agent_type`. Command truncated.
- **Detail view** (`Enter`): full command, cwd, session, agent, tool-use id, scope path, live memory and CPU sparklines, limit events.

| Key | Action |
|---|---|
| `k` | Kill the job (stop its scope) — confirm first |
| `p` / `r` | Pause / resume the job (`cgroup.freeze`) |
| `P` | Pause/resume all agent jobs (freeze the slice) |
| `L` | Edit slice limits live (`set-property --runtime`; offers to make it permanent) |
| `/` | Filter |
| `Tab` | Switch tab |
| `q` | Quit |

Data: queue/job info pushed by the daemon over the socket (subscribe message). Live stats read directly from cgroup files (`memory.current`, `cpu.stat usage_usec` deltas, `pids.current`). If the daemon is down, still show running scopes from the cgroup tree, labeled "daemon offline". Rendering must be testable with ratatui's `TestBackend`.

## 7. Claude Code plugin

```
plugin/
  .claude-plugin/plugin.json
  hooks/hooks.json
```

`hooks.json` registers `SessionStart`, `PreToolUse` (matcher `Bash`), `PostToolUse` (matcher `Bash`; plus `PostToolUseFailure` if supported), and `SessionEnd`, each running `ration hook <event>`. Repo root has `.claude-plugin/marketplace.json` so the repo can be a marketplace. Install from the packaged copy at `/usr/share/ration/claude-plugin` so plugin and binary versions match. `ration setup` registers that path as a marketplace and installs the plugin, or prints the exact `/plugin` commands if it can't.

All hook handlers fail open: on any error they print nothing and exit 0. Hooks must finish fast (no blocking daemon waits except the bounded ~300 ms in post-tool-use; socket connect/read timeouts ≤ 200 ms).

## 8. Repository layout

```
ration/
  Cargo.toml                       # workspace
  Cargo.lock
  crates/
    ration-proto/                  # IPC message types + PROTO_VERSION
    ration-cgroup/                 # scope creation (zbus), stats readers, freeze, events, affinity
    ration/                        # the binary: tui, enter, hook, daemon, setup, status
  plugin/
    .claude-plugin/plugin.json
    hooks/hooks.json
  .claude-plugin/marketplace.json
  dist/systemd/
    ration.slice
    ration.socket
    ration.service
  packaging/aur/
    ration/PKGBUILD
    ration/ration.install
    ration-git/PKGBUILD
    ration-git/ration.install
  docs/DESIGN.md
  LICENSE
  README.md
```

## 9. AUR packaging

The user publishes; we only prepare files. Never run `makepkg` publish steps or push to the AUR.

### `ration` (stable)

- `source=("$pkgname-$pkgver.tar.gz::https://github.com/ImOnALampshade/ration/archive/refs/tags/v$pkgver.tar.gz")`
- Arch Rust package guidelines:
  - `prepare()`: `cargo fetch --locked --target "$(rustc -vV | sed -n 's/host: //p')"`
  - `build()`: `cargo build --frozen --release`
  - `check()`: `cargo test --frozen`
  - `package()`: binary → `/usr/bin/ration`; systemd user units → `/usr/lib/systemd/user/`; plugin → `/usr/share/ration/claude-plugin/`; `LICENSE` → `/usr/share/licenses/ration/`
- `makedepends=(cargo)`, `depends=(systemd gcc-libs glibc)`
- `install=ration.install`, printing after install/upgrade: `systemctl --user enable --now ration.socket && ration setup`

### `ration-git`

- `source=("git+https://github.com/ImOnALampshade/ration.git")`, `sha256sums=('SKIP')`
- `pkgver()` from `git describe --long --tags` → `X.Y.Z.r<N>.g<hash>` (with a fallback `r<count>.g<hash>` when there are no tags yet)
- `provides=(ration)`, `conflicts=(ration)`; same build and package steps.

### Mechanics

Each AUR package is its own git repo. Keep PKGBUILDs here and copy them on release. Before every push: `makepkg --printsrcinfo > .SRCINFO`, `namcap`, clean chroot build. Release loop: tag `vX.Y.Z` → bump `pkgver`, `pkgrel=1` → `updpkgsums` → `.SRCINFO` → push. Document this in `packaging/aur/README.md`.

## 10. Build order

1. Risky parts tested (done; see Amendments).
2. Slice + `enter` (no daemon): every command gets limits.
3. Daemon: sessions, queue, admission, lanes, cancellation, cleanup, restart rebuild, limit-event recording.
4. TUI.
5. `setup`, plugin, systemd units, AUR packages.
6. V2: priorities, output capture/log pane, per-job limits, history view.

## 11. Testing

- Unit tests: admission logic against fake cgroup stats, the priority heap, lane classification, hook JSON in/out (including sanitization and `updatedInput` preserving other fields), protocol round-trips, config parsing.
- Integration tests need a systemd user session; gate them behind an env var (`RATION_INTEGRATION=1`) or `#[ignore]`.
- Manual acceptance:
  - Three Claude Code sessions each run a heavy build; total memory stays under `MemoryMax` and extra jobs queue.
  - `ls` and `git status` don't wait while builds are queued.
  - A deliberately leaky command gets OOM-killed and Claude sees the post-tool-use explanation.
  - Killing the daemon mid-run: running jobs keep going, new commands run unconfined with a warning, and the restarted daemon picks running jobs back up.
  - Ending a session cleans up its leftover background processes.

## References

- Claude Code hooks: https://docs.claude.com/en/docs/claude-code/hooks
- `man systemd.resource-control`, `man systemd.unit` (slices), org.freedesktop.systemd1 D-Bus API (`StartTransientUnit`, `StopUnit`, `SetUnitProperties`)
- Kernel cgroup v2: https://www.kernel.org/doc/html/latest/admin-guide/cgroup-v2.html
- Arch Rust package guidelines: https://wiki.archlinux.org/title/Rust_package_guidelines
- AUR submission guidelines: https://wiki.archlinux.org/title/AUR_submission_guidelines
