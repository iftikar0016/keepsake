#!/usr/bin/env bash
# A server with many protected machines goes down, and then all three do. For how long was each machine silent?
#
#   many.sh [MACHINES] [ROUNDS]     12 machines, 3 rounds of each kind, unless said
#   many.sh remove                  removes the machines, their disks and their ports
#
# Runs where cut.sh does, after setup.sh. Each machine is a small one with teller.py, and has a judge of its own outside: two
# callers who ask up to fifty times a second each, and two who listen. All of them begin on one server, and in each round the
# one with the most of them goes down. Each round is a line in many.jsonl.
set -Eeuo pipefail; trap 'echo "many.sh stopped at line $LINENO" >&2' ERR
trap 'jobs -p | xargs -r kill 2> /dev/null || true' EXIT
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env; many=${1:-12} rounds=${2:-3}
mine() { vx --json "$1" list | jq -r '[.. | objects | select(.name? | strings | startswith("many-")) | .id | strings] | unique | .[]'; }
if [ "$many" = remove ]; then
  for port in $(mine port); do vx port release "$port" > /dev/null; done
  for machine in $(mine machine); do { vx machine stop "$machine" --force --wait > /dev/null || true; vx machine remove "$machine" > /dev/null; } & done; wait
  for _ in $(seq 60); do [ -n "$(mine machine)" ] || break; sleep 1; done
  for disk in $(mine disk); do vx disk remove "$disk" > /dev/null; done; exit
fi
net=$(vx --json network list | jq -r '[.. | objects | select(.name? == "proof") | .id | strings][0]')
range=$(vx --json range list | jq -r '[.ranges[] | select(.use == "ports") | .name][0]')
one() { local name=many-$1 disk machine
  machine=$(vx --json machine list | jq -r --arg name "$name" '[.. | objects | select(.name? == $name) | .id | strings][0] // empty'); [ -z "$machine" ] || return 0
  disk=$(vx --json disk from-image docker.io/library/python:3.13-slim --name "$name" | jq -r .id); vx disk wait "$disk" > /dev/null
  machine=$(vx --json machine create "$disk" --name "$name" --on "$first" --memory 256M --net eth0="$net" -- python3 -u -c "$(cat teller.py)" 7000 | jq -r .id)
  vx machine wait "$machine" running > /dev/null; vx --json port allocate "$range" tcp --to "$machine:eth0:7000" --name "$name" > /dev/null
  vx machine protect "$machine" --wait > /dev/null; }
first=$(printf '%s\n' "${!NODES[@]}" | sort | head -1)
for n in $(seq "$many"); do one "$n" & [ $((n % 4)) != 0 ] || wait; done; wait
machines() { vx --json machine list | jq -c '[.. | objects | select(.name? | strings | startswith("many-")) | select(.id | strings | startswith("mch_"))] | unique_by(.id)'; }
ports() { vx --json port list | jq -r '[.. | objects | select(.name? | strings | startswith("many-")) | "\(.name) \(.port)"] | unique | .[]'; }
# Each has its copies on all three, and nobody is behind.
whole() { local left; for _ in $(seq 240); do left=$(for id in $(machines | jq -r '.[].id'); do vx --json machine get "$id"; done | jq -s '[.[] | select(.protected.term > 0 and .protected.behind == [] and (.protected.keepers | length) == 3 | not)] | length')
    [ "$left" != 0 ] || return 0; sleep 0.5; done; echo "$left machines never have all their copies"; return 1; }
down() { local at server; at=$(date -d '+2 seconds' +%s%N); for server in "$@"; do ssh "${NODES[$server]}" "sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; while [ \$(date +%s%N) -lt $at ]; do :; done; echo b > /proc/sysrq-trigger'" > /dev/null 2>&1 & done; sleep 2; }
boot() { ssh -o ConnectTimeout=2 "${NODES[$1]}" cat /proc/sys/kernel/random/boot_id 2> /dev/null || true; }
for how in one all; do for round in $(seq "$rounds"); do
  whole; most=$(machines | jq -r 'group_by(.on) | max_by(length)[0].on') had=$(machines | jq 'group_by(.on) | max_by(length) | length')
  fall=("$most") seconds=30; [ $how = one ] || { fall=("${!NODES[@]}") seconds=110; }
  before=$(for server in "${fall[@]}"; do boot "$server"; done); judges=(); rm -f said.many-*
  while read -r name port; do PAUSE=0.02 python3 customer.py "$EDGE" "$port" "$seconds" 2 < /dev/null > "said.$name" 2>&1 & judges+=($!); done < <(ports)
  sleep "$((6 + RANDOM % 3)).$((RANDOM % 1000))"; down "${fall[@]}"; wait "${judges[@]}" || true
  for server in "${fall[@]}"; do for _ in $(seq 240); do [ -z "$(boot "$server")" ] || break; sleep 0.5; done; done
  after=$(for server in "${fall[@]}"; do boot "$server"; done); [ "$(grep -cxF -f <(echo "$before") <<< "$after")" = 0 ] || { echo "$how $round: not every server went down; not counted"; continue; }
  for file in said.many-*; do tail -1 "$file" | jq -c 'objects' 2> /dev/null || echo null; done | jq -sc --arg how $how --argjson round "$round" --argjson hit "$([ $how = one ] && echo "$had" || echo "$many")" \
    'def silent: [.longest_silence_s, .longest_deaf_s] | max; [.[] | objects | select(.broken + .forgotten + .wrong + .reborn == 0)] as $well | {how: $how, round: $round, machines: length, hit: $hit, well: ($well | length), answers: (map(.answers? // 0) | add), silent_s: ([$well[] | silent] | sort)}' | tee -a many.jsonl |
    jq -r '(.silent_s[-.hit:]) as $hit | "\(.how) \(.round): \(.well) of \(.machines) well, \(.hit) were hit; the first of them silent for \($hit[0]) s, half of them for \($hit[($hit | length) / 2 | floor]) s, the last for \($hit[-1]) s; \(.answers) answers checked"'
done; done
