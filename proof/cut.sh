#!/usr/bin/env bash
# Cuts servers off in the middle of everything, and has a judge outside say what the callers noticed.
#
#   cut.sh memory|bank one|all|monitor|both [ROUNDS]
#
# memory   teller.py in a machine, customer.py outside: the state is in the machine's memory alone
# bank     a Postgres in a machine, bank.py outside: commits, and one transaction that stays open through it all
# one      the server the machine runs on goes down at once: no shutdown, nothing written that was not written yet
# all      all three do, in the same instant
# monitor  only the machine's monitor is killed
# both     the server the machine runs on, and once the machine is back, the one it runs on then
#
# Run on the edge server (see README.md). NODES names the three servers as ssh reaches them, MACHINE_memory and MACHINE_bank
# the machines, PORT_memory and PORT_bank their public ports. Each round is one line in results.jsonl.
set -Eeuo pipefail; trap 'echo "cut.sh stopped at line $LINENO" >&2' ERR
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env
judge=$1 how=$2 rounds=${3:-1}; machine=MACHINE_$judge port=PORT_$judge; machine=${!machine} port=${!port}
on() { vx --json machine get "$machine" | jq -r '[.. | objects | .on? // empty | strings][0]'; }
# At one moment on all of them: their clocks agree to well under a millisecond (Google's servers take the time from their host).
down() { local at server; at=$(date -d '+2 seconds' +%s%N); for server in "$@"; do ssh "${NODES[$server]}" "sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; while [ \$(date +%s%N) -lt $at ]; do :; done; echo b > /proc/sysrq-trigger'" > /dev/null 2>&1 & done; sleep 2; }
# Every keeper has the machine whole and hears its monitor.
whole() { local server left; for _ in $(seq 240); do left=0
    for server in "${!NODES[@]}"; do ssh -o ConnectTimeout=2 "${NODES[$server]}" "sudo virtax-keeper state" 2> /dev/null | grep "$machine" | grep -q "save .*  connected" || left=$((left + 1)); done
    [ $left = 0 ] && return; sleep 0.5; done; echo "not every keeper has the machine whole after minutes"; return 1; }
# The monitor of this machine alone: the one that has its processors, found by the tap the machine's address is on.
kill_monitor() { ssh "${NODES[$1]}" "sudo sh -c 'for p in \$(pgrep -x virtax-vmm); do grep -qs \"$machine\" /proc/\$p/task/*/comm /proc/\$p/environ; ls -l /proc/\$p/fd 2> /dev/null | grep -q kvm-vcpu && echo \$p; done | xargs -r kill -9'"; }
for round in $(seq "$rounds"); do
  whole; before=$(on); seconds=25; [ "$how" = all ] && seconds=150; [ "$how" = both ] && seconds=120
  mkfifo -m 600 marks 2> /dev/null || true
  case $judge in memory) python3 customer.py "$EDGE" "$port" "$seconds" 20 ;; bank) python3 bank.py "$EDGE" "$port" "$seconds" 8 ;; esac < /dev/null > said 2>&1 & running=$!
  sleep 6; cut=$(date +%s.%N)
  case $how in
    monitor) kill_monitor "$before" ;;
    one) down "$before" ;;
    all) down "${!NODES[@]}" ;;
    both) down "$before"; whole; down "$(on)" ;;
  esac
  failed=0; wait $running || failed=1
  jq -c --arg judge "$judge" --arg how "$how" --argjson round "$round" --arg before "$before" --arg after "$(on)" --argjson failed "$failed" --arg cut "$cut" \
    '{judge:$judge,how:$how,round:$round,from:$before,to:$after,failed:$failed,cut:$cut} + .' < <(tail -1 said) | tee -a results.jsonl
  [ "$failed" = 0 ] || { cp said "said.$how.$round"; grep -E "WRONG|BROKEN|FORGOTTEN|REBORN" said | head -5; }
done
