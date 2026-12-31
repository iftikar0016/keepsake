#!/usr/bin/env bash
# What protection costs a real application: Gitea with its Postgres, both in one machine, asked for whole pages as a browser asks.
# Its programs ask each other as often as they like and nobody waits for that. Only what leaves the machine waits for a save.
#
#   app.sh [SECONDS] [ROUNDS]
#
# Each page is asked for by one caller and by eight at once, from next door and from 10 ms away, without protection and with it.
# Runs where cut.sh does, on the machine "app" that APP=1 setup.sh makes. Each measurement is a line in app.jsonl; the end is a table.
set -Eeuo pipefail; trap 'echo "app.sh stopped at line $LINENO" >&2' ERR
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env; seconds=${1:-6} rounds=${2:-2}; rm -f app.jsonl
app=$MACHINE_app port=$PORT_app at=/api/v1/repos/demo/virtax; export TOKEN
gitea() { vx machine exec "$app" -- su-exec git gitea admin user "$@" -c /data/gitea/conf/app.ini 2> /dev/null; }
post() { curl -fsS -H "Authorization: token $TOKEN" -H 'Content-Type: application/json' -d "$2" "http://$EDGE:$port$1"; }
api() { post "$@" > /dev/null; }
until curl -fsS -o /dev/null "http://$EDGE:$port/"; do sleep 1; done 2> /dev/null
# One person, a copy of virtax's own repository, and sixty issues with eight comments each: only the first time.
[ "$(curl -s -o /dev/null -w '%{http_code}' "http://$EDGE:$port/demo/virtax/issues/60")" = 200 ] || made=no
[ -z "${made:-}" ] || gitea create --username demo --email demo@example.com --random-password --must-change-password=false > /dev/null || true
TOKEN=$(gitea generate-access-token --username demo --token-name "proof-$(date +%s)" --scopes all --raw | tr -d '\r\n')
if [ -n "${made:-}" ]; then
  api /api/v1/repos/migrate '{"clone_addr":"https://github.com/boxd-sh/virtax","repo_name":"virtax","service":"git"}'
  for n in $(seq 60); do api $at/issues "{\"title\":\"Question $n\",\"body\":\"What happens to a machine when its server loses its power? $n\"}"
    for c in $(seq 8); do api "$at/issues/$n/comments" "{\"body\":\"Answer $c: it goes on, with **everything** it told anybody.\"}"; done; done
fi
way=$(ip -o route get "$EDGE" | sed 's/.* dev \([^ ]*\) .*/\1/')
near() { sudo tc qdisc del dev "$way" root 2> /dev/null || true; }
far() { near; sudo tc qdisc add dev "$way" root handle 1: prio; sudo tc qdisc add dev "$way" parent 1:3 handle 30: netem delay 10ms
  sudo tc filter add dev "$way" protocol ip parent 1:0 prio 3 u32 match ip dst "$EDGE/32" flowid 1:3; }
trap near EXIT
measure() { # measure without|with
  local from callers what
  for from in near far; do $from; for callers in 1 8; do for what in 'the repository' 'a list of issues' 'one issue' 'a new comment'; do
    case $what in 'the repository') ask=(/demo/virtax) ;; 'a list of issues') ask=(/demo/virtax/issues) ;; 'one issue') ask=(/demo/virtax/issues/7) ;; *) ask=("$at/issues/$(post $at/issues '{"title":"One more question"}' | jq .number)/comments" '{"body":"One more."}') ;; esac # An issue of its own: with each comment there is more to do for the next.
    python3 pages.py "$EDGE" "$port" 1 "$callers" "${ask[@]}" > /dev/null
    python3 pages.py "$EDGE" "$port" "$seconds" "$callers" "${ask[@]}" | jq -c --arg what "$what" --arg from $from --argjson callers "$callers" --arg with "$1" '{what:$what,from:$from,callers:$callers,with:$with} + .'
  done; done; done; near; }
for _ in $(seq "$rounds"); do vx machine unprotect "$app" --wait > /dev/null; sleep 1; measure without; vx machine protect "$app" --wait > /dev/null; sleep 1; measure with; done | tee -a app.jsonl > /dev/null
jq -rs 'def mid: sort | .[length / 2 | floor]; def of($w): map(select(.with == $w)); group_by([.from, .callers, .what])[]
  | (of("without")) as $a | (of("with")) as $b | "\(.[0].what), \(.[0].callers) at a time, \(if .[0].from == "near" then "next door" else "from 10 ms away" end): \($a | map(.a_second) | mid) a second without, \($b | map(.a_second) | mid) with (\((($b | map(.a_second) | mid) * 100 / ($a | map(.a_second) | mid)) | round) %); half within \($a | map(.p50_ms) | mid) and \($b | map(.p50_ms) | mid) ms"' app.jsonl | sort -r
