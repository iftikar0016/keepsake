#!/usr/bin/env bash
# What protection costs in normal use: the same two machines are measured without it, with it, and without it again.
#
#   cost.sh [SECONDS] [ROUNDS]
#
# asks    teller.py answers callers outside, one at a time on each connection: how many answers a second, and how long each takes
# bank    clients outside move money in Postgres, five questions and answers for each transaction
# inside  pgbench runs inside the machine with nothing between: what saves cost a machine that is busy and says nothing
#
# Runs where cut.sh does. Each measurement is a line in cost.jsonl; the end is a table.
set -Eeuo pipefail; trap 'echo "cost.sh stopped at line $LINENO" >&2' ERR
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env; seconds=${1:-6} rounds=${2:-2}; rm -f cost.jsonl
inside() { vx machine exec "$MACHINE_bank" -- env PGUSER=postgres bash -c "$1" 2> /dev/null; }
inside 'psql -Atc "select 1 from pgbench_branches limit 1" 2> /dev/null | grep -q 1 || pgbench -q -i -s 10 > /dev/null 2>&1'
inside 'pgbench -n -c 8 -T 30' > /dev/null # Until its tables are in memory each run is faster than the one before.
measure() { # measure with|without
  local c line
  for c in 1 20; do line=$(python3 customer.py "$EDGE" "$PORT_memory" "$seconds" $c 100 0 < /dev/null | tail -1)
    jq -c --arg with "$1" --arg what "asks, $c at a time" '{what:$what,with:$with,a_second:.a_second,p50_ms:.wait_ms.p50,p99_ms:.wait_ms.p99}' <<< "$line"; done
  for c in 1 8; do line=$(python3 bank.py "$EDGE" "$PORT_bank" "$seconds" $c < /dev/null | tail -1)
    jq -c --arg with "$1" --arg what "bank, $c clients" '{what:$what,with:$with,a_second:.a_second,p50_ms:.commit_ms.p50,p99_ms:.commit_ms.p99}' <<< "$line"; done
  line=$(inside "pgbench -n -c 8 -T $seconds"); jq -nc --arg with "$1" --argjson tps "$(sed -n 's/^tps = \([0-9.]*\).*/\1/p' <<< "$line")" --argjson ms "$(sed -n 's/^latency average = \([0-9.]*\) ms.*/\1/p' <<< "$line")" '{what:"inside, 8 clients",with:$with,a_second:($tps|round),p50_ms:$ms,p99_ms:null}'
}
all() { for m in "$MACHINE_memory" "$MACHINE_bank"; do vx machine "$1" "$m" --wait > /dev/null; done; sleep 2; }
for _ in $(seq "$rounds"); do all unprotect; measure without; all protect; measure with; done | tee -a cost.jsonl > /dev/null
all unprotect; measure without >> cost.jsonl; all protect
jq -rs 'def mid: sort | .[length / 2 | floor]; group_by(.what)[] | . as $all | ($all[0].what) as $what
  | ($all | map(select(.with == "without"))) as $a | ($all | map(select(.with == "with"))) as $b
  | "\($what): \($a | map(.a_second) | mid) a second without, \($b | map(.a_second) | mid) with (\((($b | map(.a_second) | mid) * 100 / ($a | map(.a_second) | mid)) | round) %); half within \($a | map(.p50_ms) | mid) and \($b | map(.p50_ms) | mid) ms; 99 in 100 within \($a | map(.p99_ms) | mid) and \($b | map(.p99_ms) | mid) ms"' cost.jsonl
