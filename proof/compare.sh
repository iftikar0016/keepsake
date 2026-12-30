#!/usr/bin/env bash
# Cuts the power of all three servers while both machines are busy, has nobody go on with them, and compares what the three
# keepers have: memory page by page, the machine's state, and what is kept of its disks. Then the machines go on.
#
#   compare.sh PAGES [ROUNDS]        PAGES: worker/keeper/examples/pages.rs, built (cargo build --example pages -p virtax-keeper)
#
# Runs where cut.sh does.
set -Eeuo pipefail; trap 'echo "compare.sh stopped at line $LINENO" >&2' ERR
pages=$(realpath "$1") rounds=${2:-1}; cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env; servers=("${!NODES[@]}")
each() { local pids=() server; for server in "${servers[@]}"; do ssh -o ConnectTimeout=3 "${NODES[$server]}" "$1" & pids+=($!); done; wait "${pids[@]}"; }
# However it ends, the workers take their machines up again.
trap 'jobs -p | xargs -r kill 2> /dev/null || true; each "sudo systemctl enable -q --now virtax-worker" 2> /dev/null || true' EXIT
until_all() { local server; for server in "${servers[@]}"; do until [ "$(ssh -o ConnectTimeout=2 "${NODES[$server]}" "sudo virtax-keeper state" 2> /dev/null | grep -c "$1")" = 2 ]; do sleep 0.5; done; done; }
for server in "${servers[@]}"; do scp -q "$pages" "${NODES[$server]}:pages"; done
for round in $(seq "$rounds"); do
  until_all "save .*  connected"; each "sudo systemctl disable -q virtax-worker; sync" 2> /dev/null
  python3 customer.py "$EDGE" "$PORT_memory" 60 20 < /dev/null > /dev/null 2>&1 & load=$!
  python3 bank.py "$EDGE" "$PORT_bank" 60 8 < /dev/null > /dev/null 2>&1 & bank=$!
  sleep "$((6 + RANDOM % 5)).$((RANDOM % 1000))"; at=$(date -d '+2 seconds' +%s%N)
  each "sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; while [ \$(date +%s%N) -lt $at ]; do :; done; echo b > /proc/sysrq-trigger'" > /dev/null 2>&1 & sleep 10
  kill $load $bank 2> /dev/null || true; until_all "save "
  for machine in memory bank; do
    # Twice: the last save may have reached one keeper only. The first claim that asks it brings the others up to that one.
    id=MACHINE_$machine; for _ in 1 2; do for server in "${servers[@]}"; do ssh "${NODES[$server]}" "sudo ./pages ${!id}" > "pages.$machine.$server"; done; done
    first=pages.$machine.${servers[0]}; differ=0
    for server in "${servers[@]:1}"; do differ=$((differ + $(diff "$first" "pages.$machine.$server" | grep -c "^[<>]" || true))); done
    echo "$round $machine: $(head -1 "$first"), $(grep -c "^page" "$first") pages, $(sed -n 's/^disk 0: \([0-9]* sectors\).*/\1/p' "$first") of its disk: $differ differ"
    [ $differ = 0 ] || { mkdir -p differ; cp pages."$machine".* differ/; exit 1; }
  done
  each "sudo systemctl enable -q --now virtax-worker" 2> /dev/null
done
