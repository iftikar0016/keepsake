#!/usr/bin/env bash
# Starts machines from twenty moments of the last seconds of the protected machine "memory", while it is talked to, and compares
# what each of them says with what callers heard at that moment: see past.py.
#
#   past.sh [POINTS] [SECONDS]        how many, and of how many seconds back (20, 15)
#
# Runs on the computer outside the cluster, after setup.sh, whose ~/proof.env it reads. The result is a line in past.jsonl.
set -Eeuo pipefail; trap 'echo "past.sh stopped at line $LINENO" >&2' ERR
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env
vx machine get "$MACHINE_memory" | grep -E "Protected|since" || true
said=$(mktemp); trap 'rm -f "$said"' EXIT; failed=0
python3 past.py "$EDGE" "$PORT_memory" "$MACHINE_memory" "${1:-20}" "${2:-15}" | tee "$said" || failed=1
tail -1 "$said" | jq -c --argjson failed "$failed" '{failed: $failed} + .' >> past.jsonl
# What it cost where the machine runs: the flushes callers wait for, and how much of the past there is.
for server in "${!NODES[@]}"; do echo "$server: $(ssh "${NODES[$server]}" "sudo virtax-keeper state" | grep "^$MACHINE_memory" | grep -o "flushes.*")"; done
[ "$failed" = 0 ] && echo "every one of them was the machine as it was"
