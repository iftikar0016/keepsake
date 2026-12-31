#!/usr/bin/env bash
# What callers notice while a program inside the machine writes the same piece of memory over and over, as fast as it can. Nothing
# asks more of protection: by the next save all of it has changed again. The program is slowed down to what the keepers take in,
# and callers wait for one save, not for all that piled up.
#
#   heavy.sh [SECONDS] [ROUNDS]
#
# "same" is easy to pack, "random" cannot be packed at all. Runs where cut.sh does, on the machine "memory", without protection
# and with it. Each measurement is a line in heavy.jsonl; the end is a table.
set -Eeuo pipefail; trap 'echo "heavy.sh stopped at line $LINENO" >&2' ERR
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env; seconds=${1:-10} rounds=${2:-2} m=$MACHINE_memory; rm -f heavy.jsonl
program='
import os, sys, time
megabytes, kind, seconds, part = int(sys.argv[1]), sys.argv[2], float(sys.argv[3]), 1 << 20
memory, begun, parts = bytearray(megabytes * part), time.time(), 0
what = [bytes([number + 1]) * part if kind == "same" else os.urandom(part) for number in range(5)]
while time.time() - begun < seconds:
    at = parts % megabytes * part
    memory[at:at + part] = what[(parts // megabytes + parts % megabytes) % 5]
    parts += 1
print(round(parts / seconds))'
measure() { # measure without|with
  local case line wrote
  for case in '0 none' '20 random' '100 random' '100 same' '400 random' '400 same'; do set -- "$1" $case; wrote=$(mktemp)
    if [ "$2" = 0 ]; then echo 0 > "$wrote"; else vx machine exec "$m" -- python3 -c "$program" "$2" "$3" "$seconds" > "$wrote" 2> /dev/null < /dev/null & fi
    line=$(python3 customer.py "$EDGE" "$PORT_memory" $((seconds + 2)) 1 100 0 < /dev/null | tail -1); wait
    jq -c --arg with "$1" --argjson megabytes "$2" --arg kind "$3" --argjson wrote "$(tail -1 "$wrote")" '{megabytes:$megabytes,kind:$kind,with:$with,wrote_mb_a_second:$wrote} + .' <<< "$line"; rm "$wrote"
  done; }
for _ in $(seq "$rounds"); do vx machine unprotect "$m" --wait > /dev/null; sleep 1; measure without; vx machine protect "$m" --wait > /dev/null; sleep 2; measure with; done | tee -a heavy.jsonl > /dev/null
jq -rs 'def most: map(.longest_silence_s * 1000 | round) | max; def mid($key): map(.[$key]) | sort | .[length / 2 | floor]; group_by([.megabytes, .kind])[]
  | (map(select(.with == "without"))) as $a | (map(select(.with == "with"))) as $b
  | "\(if .[0].megabytes == 0 then "nothing written" else "\(.[0].megabytes) MB, \(.[0].kind)" end): \($a | mid("wrote_mb_a_second")) MB a second without, \($b | mid("wrote_mb_a_second")) with; \($a | mid("a_second")) and \($b | mid("a_second")) answers a second; the longest silence \($a | most) and \($b | most) ms"' heavy.jsonl
