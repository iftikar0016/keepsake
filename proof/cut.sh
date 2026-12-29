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
address() { local -n of=NODES; echo "${of[$1]}"; }
# At one moment on all of them: their clocks agree to well under a millisecond (chrony on Google's servers).
down() { local at; at=$(date -d '+2 seconds' +%s.%N); for server in "$@"; do ssh "$(address "$server")" "sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; exec 2> /dev/null; while [ \$(date +%s%N) -lt ${at%.*}${at#*.} ]; do :; done; echo b > /proc/sysrq-trigger'" & done; sleep 2; }
whole() { for _ in $(seq 240); do [ "$(vx --json machine get "$machine" | jq -r '[.. | objects | .protected? // empty | .whole? // empty] | length' 2> /dev/null)" = 3 ] && return; sleep 0.5; done; echo "the machine has no three whole keepers after two minutes"; return 1; }
for round in $(seq "$rounds"); do
  whole; before=$(on); seconds=25; [ "$how" = all ] && seconds=150; [ "$how" = both ] && seconds=120
  mkfifo -m 600 marks 2> /dev/null || true
  case $judge in memory) python3 customer.py "$EDGE" "$port" "$seconds" 20 ;; bank) python3 bank.py "$EDGE" "$port" "$seconds" 8 ;; esac < /dev/null > said 2>&1 & running=$!
  sleep 6; cut=$(date +%s.%N)
  case $how in
    monitor) ssh "$(address "$before")" "sudo pkill -9 -f 'virtax-vmm.*$machine' || sudo kill -9 \$(sudo grep -lsF $machine /proc/[0-9]*/environ /proc/[0-9]*/cmdline | grep -v self | cut -d/ -f3 | sort -u | head -1)" ;;
    one) down "$before" ;;
    all) down "${!NODES[@]}" ;;
    both) down "$before"; whole; down "$(on)" ;;
  esac
  failed=0; wait $running || failed=1
  jq -c --arg judge "$judge" --arg how "$how" --argjson round "$round" --arg before "$before" --arg after "$(on)" --argjson failed "$failed" --arg cut "$cut" \
    '{judge:$judge,how:$how,round:$round,from:$before,to:$after,failed:$failed,cut:$cut} + .' < <(tail -1 said) | tee -a results.jsonl
  [ "$failed" = 0 ] || { cp said "said.$how.$round"; grep -E "WRONG|BROKEN|FORGOTTEN|REBORN" said | head -5; }
done
