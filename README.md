# ration

A cgroup-based job manager for Claude Code. It runs every Bash command Claude
Code issues inside one shared, resource-limited systemd user slice, queues
commands when the slice is busy, and offers a TUI to watch and manage them.
Linux only (cgroup v2 + systemd).

- **One budget for all agents.** Every Claude Code session, and every
  subagent, shares one memory and CPU limit (`ration.slice`). Claude Code's
  own process doesn't count.
- **A queue.** At most `max_jobs` (default 4) heavy commands run at once, and
  new ones wait while memory or CPU pressure is high. Quick commands (`ls`,
  `git status`, `rg`, …) and background services never wait.
- **Feedback for Claude.** When a command is OOM-killed or hits the memory
  limit, Claude is told why and what to do (reduce parallelism), instead of
  seeing a bare `Killed`.
- **A TUI** (`ration`) showing which session and agent started each job, with
  its memory, CPU and runtime, plus kill / pause / resume.

![The ration TUI: four agent jobs running in the shared slice, three queued](docs/screenshots/running.png)

See [`docs/DESIGN.md`](docs/DESIGN.md) for the full design.

## Before and after

The same ten simulated Claude Code agents (main agents and subagents across
four projects: a release build, two video encodes, `xz`, `zstd`, and a few
Python jobs that each hold 1.5–2 GiB) on a simulated 8 GB / 32-thread box: a
memory cgroup with no swap.

**Before**, with no job manager, every command starts at once. All 32 threads
are pegged, memory sits at the 8 GB limit, and the kernel OOM-kills ten
commands in the first ten seconds while the agents keep retrying them.

![Before: all 32 CPU threads pegged, memory full, and a log of agent commands being OOM-killed](docs/screenshots/before.png)

**After**, through ration with the limits `ration setup` picks for that box
(MemoryMax 5G, CPUs 0–15, `max_jobs = 4`), nothing is OOM-killed. Jobs wait
in the queue while memory is high, half the CPUs stay free, and the All tab
shows every job's state: running, paused, queued, service, done, and one
killed from the TUI, with the note Claude gets telling it not to retry.

![After: CPUs 16–31 mostly idle, memory under half, the ration TUI's All tab with running, paused, queued, service, done and killed jobs](docs/screenshots/after.png)

The `python3` jobs are stand-ins that just hold memory; everything else is a
real command. Each shot is about 70 seconds into its run.

## Install

Linux with cgroup v2 and a systemd user session.

Install from source; there are no distribution packages yet. You need
`git`, a C toolchain (`cc`) and Rust ≥ 1.85 (via [rustup](https://rustup.rs)
or your distribution's `rust` / `cargo` package).

```sh
git clone https://github.com/ImOnALampshade/ration.git
cd ration
cargo build --release --locked
install -Dm755 target/release/ration ~/.local/bin/ration
install -Dm644 -t ~/.config/systemd/user/ dist/systemd/ration.{slice,socket,service}
sed -i "s|^ExecStart=.*|ExecStart=$HOME/.local/bin/ration daemon|" ~/.config/systemd/user/ration.service
mkdir -p ~/.local/share/ration/claude-plugin
cp -r .claude-plugin plugin ~/.local/share/ration/claude-plugin/
systemctl --user daemon-reload
```

Make sure `~/.local/bin` is on your `PATH`.

## Setup

Run as your normal user, not root:

```sh
systemctl --user enable --now ration.socket
RATION_PLUGIN_DIR=~/.local/share/ration/claude-plugin ration setup
```

(`RATION_PLUGIN_DIR` tells setup where you copied the Claude Code plugin.)

`ration setup` is interactive. It shows every change and asks before it
makes it:

1. writes the slice limits to `~/.config/systemd/user/ration.slice.d/limits.conf`
   (MemoryHigh ≈ 50% of RAM, MemoryMax ≈ 62%, MemorySwapMax=2G, no zswap,
   CPUQuota for the configured CPUs, CPUWeight=20, TasksMax=4096) and
   reloads systemd;
2. enables `ration.socket`;
3. adds `Bash(ration enter:*)` to `permissions.allow` in
   `~/.claude/settings.json`, and offers to raise `BASH_DEFAULT_TIMEOUT_MS`
   to 10 minutes (time spent queued counts against Claude Code's Bash timeout);
4. installs the Claude Code plugin from `RATION_PLUGIN_DIR`
   (or prints the `/plugin` commands if it can't);
5. prints an optional root drop-in that delegates `cpuset` (never written);
6. detects agent-gate and shows a migration plan (see below).

Every edited file is backed up first (`<file>.ration-bak-<time>`) and
replaced atomically; JSON edits keep all your other settings, in order.

Flags: `--dry-run` (show the plan, change nothing), `--yes` (answer yes to
everything except agent-gate migration items), `--no-exec` (write files only;
print the `systemctl` / `claude` commands instead of running them),
`--swap-max <size>` (swap the slice may use, e.g. `512M`, or `0` for none;
default `2G`), `--migrate-agent-gate`.

To install the plugin by hand:

```sh
claude plugin marketplace add ~/.local/share/ration/claude-plugin
claude plugin install ration@ration
```

or, inside Claude Code, `/plugin marketplace add ~/.local/share/ration/claude-plugin`
then `/plugin install ration@ration`. Restart running sessions afterwards.

### Configuration

`~/.config/ration/config.toml` (all keys optional; a missing file means
defaults, a broken one means defaults plus one warning):

```toml
max_jobs = 4                # job-lane commands running at once
admit_mem_fraction = 0.8    # admit while slice memory < 0.8 × MemoryHigh
admit_mem_psi = 10.0        # ... and memory pressure (some avg10) < 10
admit_cpu_psi = 50.0        # ... and CPU pressure (some avg10) < 50
cpus = "0-15"               # CPU affinity for agent commands (default: first half)
fast_lane = ['^git (status|diff|log|show)\b', '^ls\b', '^rg\b', '^cat\b', '^head\b', '^tail\b', '^pwd$', '^which\b']
history_size = 500
```

If you change `cpus`, run `ration setup` again so `CPUQuota` matches.

## How it works

The plugin's `PreToolUse` hook (`ration hook pre-tool-use`) rewrites every
Bash command from

```sh
make -j16
```

to

```sh
ration enter --session <id> --tool-use <id> --lane job; make -j16
```

The original command is kept byte-for-byte; only a plain prefix is added.
The hook returns just `updatedInput` (the full original tool input with
`command` replaced) and never a permission decision, so Claude Code still
checks permissions the usual way. It splits the compound command and checks
each part: the `Bash(ration enter:*)` allow rule covers the prefix, and your
own rules (or a prompt) decide the original command, exactly as before.

`ration enter` asks the daemon for a slot and waits. While it waits it prints
`ration: queued (position N)` (Claude sees stderr); in the normal case it
prints nothing. Once admitted, its parent shell is moved into
`ration.slice/job-<id>.scope` and pinned to the configured CPUs, and the
original command runs in that shell, so every process it starts inherits
the limits. Lanes:

| Lane | Which commands | Waits? | Takes a slot? |
|---|---|---|---|
| `fast` | a simple command (or pipeline) matching `fast_lane` | no | no |
| `job` | everything else | yes | yes |
| `service` | `run_in_background: true` | no | no |

After the command, the `PostToolUse` / `PostToolUseFailure` hook asks the
daemon whether the job hit a limit. If it did, Claude gets a note such as
*"ration: this command was OOM-killed: the shared agent memory limit (20G)
was reached. Reduce parallelism (e.g. -j4) or ask the user to raise the
limit."* `SessionEnd` stops anything a session left running.

**Fail open.** If the daemon is down, the protocol versions differ, or
anything in ration goes wrong, the command runs unconfined and `ration enter`
prints one warning line. The hooks print nothing on error. If the socket
doesn't exist at all (ration.socket not enabled), the hook doesn't rewrite
commands. Set `RATION_DISABLE=1` in Claude Code's environment to turn ration
off without uninstalling it.

### Known limitation: the last `updatedInput` wins

If another `PreToolUse` hook also returns `updatedInput` for Bash, Claude
Code uses whichever hook finishes last, and the other rewrite is lost. If
another hook wins, that command simply runs outside ration. If you rely on
another command-rewriting hook, chain them (have one call the other) instead
of registering both.

## The TUI

`ration` with no arguments opens the TUI. The header shows the slice's
memory, CPU and task use against its limits, plus pressure (PSI) and the
queue. Below it are five tabs: Running, Queued, Services,
Recent, and All (every job in one table):

| Queued | Services |
|---|---|
| ![Queued tab: three jobs waiting for a slot](docs/screenshots/queued.png) | ![Services tab: background commands, which never queue](docs/screenshots/services.png) |
| **Recent** | **Job detail** (`Enter`) |
| ![Recent tab: finished jobs, including one marked OOM](docs/screenshots/recent.png) | ![Job detail: command, session, cgroup scope, and live memory and CPU graphs](docs/screenshots/detail.png) |

The Recent tab marks the job that was OOM-killed; the detail view shows a
job's session, agent and cgroup scope, live memory and CPU graphs, and how
often it hit a limit.

## Commands

| Command | |
|---|---|
| `ration` | TUI: Running / Queued / Services / Recent / All tabs; `k` kill, `p`/`r` pause/resume, `P` pause all, `L` edit limits, `/` filter, `q` quit |
| `ration status [--json]` | Summary of the daemon, the slice and running/queued jobs (lists job scopes from the cgroup tree if the daemon is down) |
| `ration setup` | See above |
| `ration daemon` | The queue service (normally started by `ration.socket`) |
| `ration enter`, `ration hook <event>` | Used by the plugin; not meant to be run by hand |

## Migrating from agent-gate

`ration setup` detects agent-gate and lists what it would change:

- remove the `guard_heavy_queue.py` entry from `hooks.PreToolUse` in
  `~/.claude/settings.json`;
- retire `agents.slice` (renames `~/.config/systemd/user/agents.slice[.d]`
  to a `.ration-bak-<time>` name and reloads systemd);
- replace the "Heavy jobs" section of `~/.claude/CLAUDE.md` with a short
  note saying commands are queued automatically.

Nothing is applied unless you pass `--migrate-agent-gate`, and then each item
still needs its own `y` at the prompt (`--yes` doesn't answer these). Each
file is backed up first. `~/.local/bin/agent-gate` and the guard script are
left in place for you to delete; `build-oom-guard` is never touched.

```sh
ration setup --migrate-agent-gate
```

## Troubleshooting

- **Every Bash command asks for permission.** The allow rule is missing: run
  `ration setup`, or add `"Bash(ration enter:*)"` to `permissions.allow`.
- **`ration: daemon not running; running unconfined`.** Check
  `systemctl --user status ration.socket ration.service` and
  `journalctl --user -u ration.service`. Commands still run, just without limits.
- **`ration: version mismatch with the daemon`.** The binary was upgraded
  but the old daemon is still running: `systemctl --user restart ration.service`.
- **Commands time out while queued.** Raise `BASH_DEFAULT_TIMEOUT_MS`
  (`ration setup` offers 10 minutes), or raise `max_jobs`.
- **A command was OOM-killed.** The whole agent budget (`MemoryMax`) was
  reached. Lower parallelism, or raise the limits:
  `systemctl --user set-property --runtime ration.slice MemoryHigh=… MemoryMax=…`
  (or `L` in the TUI), and `ration setup` to make it permanent.
- **`nproc` still shows every CPU.** The command wasn't confined (look for a
  warning on stderr), or it started a new process that resets its affinity.
- **Commands aren't rewritten.** Check the plugin is enabled (`/plugin` in
  Claude Code), the socket exists (`ls $XDG_RUNTIME_DIR/ration.sock`), and
  `RATION_DISABLE` isn't set. Restart the session after installing.
- **Is a command running under ration?** `cat /proc/self/cgroup` from the
  Bash tool should end in `ration.slice/job-<id>.scope`.

## Contributing

```sh
cargo build --workspace --locked
cargo test --workspace --locked
```

Dependencies are exactly pinned in the root `Cargo.toml`
`[workspace.dependencies]`; do not add crates or run `cargo update` without
asking. Never touch the live `~/.claude/settings.json` or real systemd units
during development: use the `RATION_*` overrides (`RATION_SOCKET`,
`RATION_SLICE`, `RATION_CONFIG`, `RATION_CLAUDE_SETTINGS`,
`RATION_STATE_DIR`, plus `RATION_PLUGIN_DIR` for `setup`) and a non-nesting
test slice such as `rationdev.slice`. `ration setup` never runs
`claude plugin …` while `RATION_CLAUDE_SETTINGS` is set, and `--no-exec`
skips `systemctl` too.

### Functional tests

`crates/ration/tests/functional.rs` runs simulated Claude Code agents against
a real daemon and a real 1 GiB slice. Each simulated Bash call goes through
`ration hook pre-tool-use`, a fresh `bash -c` (killed on timeout like Claude
Code does), and `ration hook post-tool-use`. The tests cover queueing and
`max_jobs`, the memory cap, the fast lane, OOM kills and what Claude is told,
daemon crash and restart, and session cleanup. They need a systemd user
session and `python3`, use at most about 1 GiB of RAM, take about 30 s, and
are ignored by default:

```sh
cargo test -p ration --test functional -- --ignored --test-threads=1
```

`scripts/claude-load-test.sh` does the same with four real headless Claude
Code sessions (Haiku). It costs a few cents of API usage per run.
