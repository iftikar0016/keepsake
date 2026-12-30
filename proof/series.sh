#!/usr/bin/env bash
# The long proof: every kind of failure in turn, again and again, and in the end a table of all of it.
#
#   series.sh [TIMES]        one time is 21 rounds, about 26 minutes; 10 times unless said
#
# Runs where cut.sh does. A round that fails is kept in failed/, and the next one begins all the same.
set -uo pipefail; cd "$(dirname "$0")"
for _ in $(seq "${1:-10}"); do
  for what in "move 1" "one 3" "all 1" "monitor 1" "freeze 1" "everything 1" "moving 2" "move 1" "one 3" "split 1" "all 1" "monitor 1" "both 1" "stuck 1" "restart 1" "attempt 1"; do
    # shellcheck disable=SC2086
    ALL_SECONDS=${ALL_SECONDS:-80} bash cut.sh $what || echo "$what broke off"
  done
done
echo; bash table.sh results.jsonl
