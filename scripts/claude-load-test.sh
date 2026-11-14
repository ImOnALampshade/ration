#!/usr/bin/env bash
# Real-Claude load test: four headless Claude Code sessions (Haiku, with the
# ration plugin from this repo) share a 1 GiB test slice. Three run 350 MiB
# jobs, one tries to allocate 1.4 GiB. Costs a few cents of API usage per run;
# the free, deterministic equivalent is `cargo test -p ration --test
# functional -- --ignored --test-threads=1`.
#
# Usage: scripts/claude-load-test.sh   (after `cargo build`)
# Results land in ${RATION_LOADTEST_DIR:-/tmp/ration-load-test}/run.
set -u
REPO=$(cd "$(dirname "$0")/.." && pwd)
T=${RATION_LOADTEST_DIR:-/tmp/ration-load-test}
mkdir -p "$T"
rm -rf "$T/run" && mkdir -p "$T/run/state" "$T/run/work"
export PATH="$REPO/target/debug:$PATH"
export RATION_SOCKET="$XDG_RUNTIME_DIR/rationtest.sock"
export RATION_SLICE=rationtest.slice
export RATION_CONFIG="$T/run/config.toml"
export RATION_STATE_DIR="$T/run/state"
export RATION_CLAUDE_SETTINGS="$T/run/claude-settings.json"
G=/sys/fs/cgroup/user.slice/user-$UID.slice/user@$UID.service/rationtest.slice

cat > "$RATION_CONFIG" <<'EOF'
max_jobs = 2
admit_mem_fraction = 0.8
cpus = "0-3"
EOF

# 1 GB hard limit, throttle at 800M, no swap.
systemctl --user set-property --runtime rationtest.slice \
  MemoryHigh=1G MemoryMax=1G MemorySwapMax=0 TasksMax=512 CPUQuota=400% CPUWeight=20

ration daemon > "$T/run/daemon.log" 2>&1 &
DPID=$!
for i in $(seq 50); do [ -S "$RATION_SOCKET" ] && break; sleep 0.1; done
[ -S "$RATION_SOCKET" ] || { echo "daemon failed to start"; cat "$T/run/daemon.log"; exit 1; }

# Sampler: slice memory + queue, every 0.5 s.
(
  while kill -0 $DPID 2>/dev/null; do
    cur=$(cat $G/memory.current 2>/dev/null || echo 0)
    st=$(ration status --json 2>/dev/null | python3 -I -c 'import json,sys
try:
  s=json.load(sys.stdin)["daemon"]["snapshot"]["status"]
  print(s["running_jobs"], s["queued_jobs"])
except Exception: print("? ?")')
    echo "$(date +%T.%N | cut -c1-12) mem=$((cur/1048576))M running/queued=$st"
    sleep 0.5
  done
) > "$T/run/samples.log" &
SPID=$!

cat > "$T/run/settings.json" <<'EOF'
{"permissions":{"allow":["Bash(ration enter:*)","Bash(python3:*)","Bash(pwd)","Bash(ls:*)","Bash(sleep:*)"]}}
EOF

ALLOC='python3 -c "import time; b=bytearray(b\"x\")*(MB*2**20); print(\"held MB MiB\"); time.sleep(6)"'
run_agent() {
  local name=$1 mb=$2
  local job=${ALLOC//MB/$mb}
  local prompt="You are a load test. Use the Bash tool for each of these, one call per command, in order, and do not combine them:
1. $job
2. ls
3. $job
Then reply with one line per command: the command number, its exit code, and any line starting with 'ration:' you saw in output or in system context. Nothing else."
  mkdir -p "$T/run/work/$name"
  ( cd "$T/run/work/$name" && timeout 600 claude -p --model haiku --setting-sources project \
      --plugin-dir "$REPO/plugin" --settings "$T/run/settings.json" \
      --permission-mode default --output-format json "$prompt" ) > "$T/run/$name.json" 2>"$T/run/$name.err"
}

echo "start $(date +%T)"
P=()
for spec in a1:350 a2:350 a3:350 leak:1400; do run_agent "${spec%:*}" "${spec#*:}" & P+=($!); done
wait "${P[@]}"
echo "end $(date +%T)"

sleep 3
ration status > "$T/run/final-status.txt" 2>&1
cp "$RATION_STATE_DIR"/history.jsonl "$T/run/" 2>/dev/null
rm -f "$RATION_SOCKET"
kill $DPID; sleep 1; kill $SPID 2>/dev/null
systemctl --user stop rationtest.slice
echo "results in $T/run (samples.log, history.jsonl, <agent>.json)"
