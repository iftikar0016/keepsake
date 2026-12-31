#!/usr/bin/env bash
# Servers go down while a program in "memory" writes the same memory over and over as fast as it can, and looks at every byte
# before it writes it again (rewriter.py). A save that lacks a page, or has one of another moment, gives itself away.
#
#   rewriter.sh MEGABYTES|MEGABYTESsame HOW [ROUNDS]      HOW and ROUNDS as for cut.sh, which does the rest
#
# Each round is a line in results.jsonl, as cut.sh writes it. Ends with 1 if the program found something wrong, or is another one.
set -Eeuo pipefail; trap 'echo "rewriter.sh stopped at line $LINENO" >&2' ERR
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env; megabytes=$1 how=$2 rounds=${3:-1}; same=(); [[ "$megabytes" != *same ]] || same=(same)
inside() { for _ in 1 2 3 4 5; do vx machine exec "$MACHINE_memory" -- "$@" < /dev/null 2> /dev/null && return; sleep 1; done; return 1; }
said() { inside cat /tmp/rewriter; }
over() { inside sh -c 'for at in /proc/[0-9]*; do tr "\0" "\n" < $at/cmdline 2> /dev/null | grep -qx rewriter && kill ${at#/proc/}; done; true'; }
over; inside sh -c 'rm -f /tmp/rewriter; nohup python3 -c "$0" "$@" rewriter > /tmp/rewriter.out 2>&1 &' "$(cat rewriter.py)" "${megabytes%same}" "${same[@]}"
for _ in $(seq 20); do sleep 1; read -r turn born <<< "$(said || true)"; [ -z "${born:-}" ] || break; done
for round in $(seq "$rounds"); do
  ./cut.sh "$how"; read -r was one <<< "$(said)"
  for _ in $(seq 60); do sleep 1; read -r now other <<< "$(said)"; [ "$now" = "$was" ] || break; done # Until it wrote all of it once more.
  if [ "$one$other" = "$born$born" ] && [ "$now" -gt "$was" ]; then echo "round $round: all $megabytes MB were right, $((10#$now)) times over"; else echo "WRONG: $was $one, then $now $other; it began as $born"; exit 1; fi
done; over
