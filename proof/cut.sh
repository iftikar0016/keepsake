#!/usr/bin/env bash
# Cuts servers off in the middle of everything, and has two judges outside say what the callers noticed.
#
#   cut.sh one|all|monitor|both|split|freeze [ROUNDS]
#
# Two protected machines are talked to all the while: "memory" (teller.py, judged by customer.py: its state is in the machine's
# memory alone) and "bank" (a Postgres, judged by bank.py: commits, and one transaction that stays open through it all).
#
# one      the server "memory" runs on goes down at once: no shutdown, and nothing is written that was not written yet
# all      all three do, in the same instant
# monitor  only the monitor of "memory" is killed
# both     the server "memory" runs on, and the one it runs on then, a moment after it went on there
# split    the server "memory" runs on is cut off from the other two for 12 seconds, and lives on: callers still reach it
# freeze   the monitor of "memory" is stopped for 4 seconds, and then goes on as if nothing had been
#
# Runs on a computer outside the cluster (README.md). setup.sh writes ~/proof.env: NODES names the three servers as ssh reaches
# them, CONTROLS the addresses of the control nodes, MACHINE_memory and MACHINE_bank the machines, PORT_memory and PORT_bank their public ports at EDGE. Each round is a
# line in results.jsonl.
set -Eeuo pipefail; trap 'echo "cut.sh stopped at line $LINENO" >&2' ERR
trap 'jobs -p | xargs -r kill 2> /dev/null || true' EXIT # Judges of a round that broke off would disturb the next one's.
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env; how=$1 rounds=${2:-1}
# Where a machine runs, as the keeper with the highest term says: a control node that was just started may still tell of before.
state() { local server; for server in "${!NODES[@]}"; do timeout 3 ssh -o ConnectTimeout=1 "${NODES[$server]}" "sudo virtax-keeper state" 2> /dev/null & done; wait; }
on() { local said; while :; do said=$(state | sed -n "s/^$1  on \([^ ]*\)  term \([0-9]*\) .*/\2 \1/p" | sort -n | tail -1); [ -z "$said" ] || { echo "${said#* }"; return; }; sleep 0.1; done; }
# At one moment on all of them: their clocks agree to well under a millisecond (Google's servers take the time from their host).
down() { local at server; at=$(date -d '+2 seconds' +%s%N); for server in "$@"; do ssh "${NODES[$server]}" "sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; while [ \$(date +%s%N) -lt $at ]; do :; done; echo b > /proc/sysrq-trigger'" > /dev/null 2>&1 & done; sleep 2; }
# Every keeper has both machines whole and hears their monitors.
whole() { local server had; for _ in $(seq 360); do had=0
    for server in "${!NODES[@]}"; do had=$((had + $(ssh -o ConnectTimeout=2 "${NODES[$server]}" "sudo virtax-keeper state" 2> /dev/null | grep -c "save .*  connected" || true))); done
    [ $had = $((2 * ${#NODES[@]})) ] && return; sleep 0.5; done; echo "not every keeper has both machines whole after three minutes"; return 1; }
# The monitor that writes what the machine's disk is told: one that only stands by for it does not.
kill_monitor() { ssh "${NODES[$1]}" "sudo sh -c 'for p in \$(pgrep -x virtax-vmm); do ls -l /proc/\$p/fd 2> /dev/null | grep -q /kept/$MACHINE_memory/ && kill -9 \$p; done; true'"; }
freeze_monitor() { ssh "${NODES[$1]}" "sudo sh -c 'for p in \$(pgrep -x virtax-vmm); do ls -l /proc/\$p/fd 2> /dev/null | grep -q /kept/$MACHINE_memory/ && { kill -STOP \$p; sleep 4; kill -CONT \$p; }; done; true'"; }
# Nothing gets from this server to the other two and their control nodes any more, or back.
split() { local server others=(); for server in "${!NODES[@]}"; do [ "$server" = "$1" ] || others+=("${NODES[$server]#*@}"); done; others+=($CONTROLS); others=$(IFS=,; echo "${others[*]}")
  ssh "${NODES[$1]}" "sudo sh -c 'nft -f - && sleep 12; nft delete table ip cut_off'" <<RULES
table ip cut_off {
  chain in { type filter hook input priority -300; iifname != "lo" ip saddr { $others } drop
  }
  chain out { type filter hook output priority -300; oifname != "lo" ip daddr { $others } drop
  }
}
RULES
}
for round in $(seq "$rounds"); do
  whole; from=$(on "$MACHINE_memory") bank_from=$(on "$MACHINE_bank"); seconds=20; [ "$how" = all ] && seconds=${ALL_SECONDS:-100}; [ "$how" = both ] && seconds=60; [ "$how" = split ] && seconds=30
  python3 customer.py "$EDGE" "$PORT_memory" "$seconds" 20 < /dev/null > said.memory 2>&1 & memory=$!
  python3 bank.py "$EDGE" "$PORT_bank" "$seconds" 8 < /dev/null > said.bank 2>&1 & bank=$!
  sleep "$((5 + RANDOM % 3)).$((RANDOM % 1000))"; cut=$(date +%s.%N)
  case $how in
    monitor) kill_monitor "$from" ;;
    freeze) freeze_monitor "$from" ;;
    split) split "$from" ;;
    one) down "$from" ;;
    all) down "${!NODES[@]}" ;;
    both) down "$from"; for _ in $(seq 100); do [ "$(on "$MACHINE_memory")" != "$from" ] && break; sleep 0.1; done; down "$(on "$MACHINE_memory")" ;;
  esac
  failed=0; wait $memory || failed=1; wait $bank || failed=1
  # Nobody noticed anything: then the machine was not hit, and the round says nothing.
  if [ $failed = 0 ] && ! tail -1 said.memory | jq -e '([.longest_silence_s, .longest_deaf_s] | max) > 0.09' > /dev/null; then echo "$how $round: the machine was not hit; not counted"; continue; fi
  jq -nc --arg how "$how" --argjson round "$round" --argjson failed "$failed" --arg cut "$cut" --arg from "$from" --arg to "$(on "$MACHINE_memory")" --arg bank_from "$bank_from" --arg bank_to "$(on "$MACHINE_bank")" \
    --argjson memory "$(tail -1 said.memory | jq -c 'del(.marks)')" --argjson bank "$(tail -1 said.bank)" \
    '{how:$how,round:$round,failed:$failed,cut:$cut,from:$from,to:$to,bank_from:$bank_from,bank_to:$bank_to,memory:$memory,bank:$bank}' | tee -a results.jsonl |
    jq -r '"\(.how) \(.round): \(if .failed == 0 then "all well" else "FAILED" end); memory \(.from) to \(.to), silent \(.memory.longest_silence_s) s, listeners \(.memory.longest_deaf_s) s, \(.memory.answers) answers; bank \(.bank_from) to \(.bank_to), silent \(.bank.longest_silence_s) s, \(.bank.commits) commits"'
  [ "$failed" = 0 ] || { mkdir -p failed; cp said.memory "failed/$how.$cut.memory"; cp said.bank "failed/$how.$cut.bank"; grep -hE "WRONG|BROKEN|FORGOTTEN|REBORN" said.memory said.bank | head -5; }
done
