#!/usr/bin/env bash
# Does to a protected machine what can be done to any other, while it is talked to. For each it says how long callers heard
# nothing, and for how long the machine was not protected, where protection has to step aside.
#
#   meanwhile.sh [WHAT...]        capture past move pause hibernate resize plug copy grow works undone apart: all of them, unless some are named
#
# Runs where cut.sh does, with a machine of its own, made before and removed after. Each of them is a line in meanwhile.jsonl.
set -Eeuo pipefail; trap 'echo "meanwhile.sh stopped at line $LINENO" >&2' ERR
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env
id() { jq -r .id; }
named() { vx --json "$1" list | jq -r --arg name "$2" '[.. | objects | select(.name? == $name) | .id | strings] | unique | .[]'; }
gone() { jobs -p | xargs -r kill 2> /dev/null || true
  for it in $(named machine meanwhile); do vx machine stop "$it" --force --wait > /dev/null 2>&1 || true; vx machine remove "$it" > /dev/null 2>&1 || true; done
  for kind in port point disk; do for it in $(named $kind meanwhile); do vx $kind remove "$it" > /dev/null 2>&1 || true; done; done; }
trap gone EXIT; gone
disk=$(vx --json disk from-image docker.io/library/python:3.13-slim --name meanwhile | id); data=$(vx --json disk create 1G --name meanwhile | id)
vx disk wait "$disk" > /dev/null; vx disk wait "$data" > /dev/null
machine=$(vx --json machine create "$disk" --name meanwhile --cpus 1 --most-cpus 2 --memory 512M --most-memory 1G \
  --net eth0="$(named network proof)" -- python3 -u -c "$(cat teller.py)" 7000 | id); vx machine wait "$machine" running > /dev/null
port=$(vx --json port allocate "$(vx --json range list | jq -r '[.ranges[] | select(.use == "ports") | .name][0]')" tcp --to "$machine:eth0:7000" --name meanwhile | jq -r .port)
vx machine protect "$machine" --wait > /dev/null
# Its term is 0 while it is to be protected and is not yet.
protected() { vx --json machine get "$machine" 2> /dev/null | jq -c '.phase == "running" and .protected.term > 0 and .protected.ending == false and .protected.behind == []'; }
inside() { vx machine exec "$machine" -- "$@" < /dev/null; }
# The servers that keep it.
keeps() { local server; for server in "${!NODES[@]}"; do ! ssh "${NODES[$server]}" "sudo virtax-keeper state" < /dev/null 2> /dev/null | grep -q "^$machine .*save .*  connected" || echo "$server"; done; }
# Says when the machine is protected no more, and when it is again.
follow() { local now before=true; while :; do now=$(protected || true); [ "$now" = "$before" ] || [ -z "$now" ] || { echo "$(date +%s.%N) $now"; before=$now; }; sleep 0.05; done; }
[ $# -gt 0 ] || set -- capture past move pause hibernate resize plug copy grow works undone apart
for what in "$@"; do
  until [ "$(protected)" = true ]; do sleep 0.2; done
  follow > said.follow & follower=$!
  # virtax gives a machine that slept its connections back where it slept. One that wakes elsewhere hears of a caller again once
  # that one says something, so nobody only listens then.
  listeners=2; [ "$what" != hibernate ] || listeners=0
  PATIENCE=${PATIENCE:-30} python3 customer.py "$EDGE" "$port" "${SECONDS_EACH:-24}" 20 100 $listeners < /dev/null > said.meanwhile 2>&1 & judge=$!
  sleep 3; failed=0; began=$(date +%s.%N)
  case $what in
    capture) vx machine capture "$machine" --name meanwhile ;;
    past) vx machine capture "$machine" --at 2s --name meanwhile ;;
    move) vx machine move "$machine" --wait ;;
    pause) vx machine pause "$machine" --wait && sleep 1 && vx machine resume "$machine" --wait ;;
    hibernate) vx machine hibernate "$machine" --wait && vx machine wake "$machine" --wait ;;
    resize) vx machine resize "$machine" --cpus 2 --memory 1G ;;
    plug) vx machine plug "$machine" block data "$data" && sleep 1 && vx machine unplug "$machine" data ;;
    copy) vx disk copy "$disk" --name meanwhile ;;
    grow) vx disk grow "$disk" 40G ;;
    # Something attempted counts, or it never was: here all programs are killed and most files are gone.
    works) vx machine attempt "$machine" -- sh -c 'echo worked > /attempted; echo worked > /dev/shm/attempted' && inside sh -c 'cat /attempted /dev/shm/attempted' | uniq -c | grep -q "2 worked" ;;
    undone) code=0; vx machine attempt "$machine" -- sh -c 'echo undone > /attempted; echo undone > /dev/shm/attempted; rm -rf /usr/lib /usr/local /var /etc; kill -9 -1; exit 3' || code=$?
      [ $code = 1 ] && inside sh -c 'ls /usr/local/bin/python3 /etc/passwd && ! grep -l undone /attempted /dev/shm/attempted' ;;
    # Its protection ends while the server it runs on cannot reach one of its keepers, which claims it for that. It runs on, and
    # is protected again.
    apart) from=$(vx --json machine get "$machine" | jq -r .on); third=$(keeps | grep -vx "$from" | shuf -n 1)
      ssh "${NODES[$from]}" "sudo sh -c 'nft -f - && sleep 3; nft delete table ip apart'" <<< "table ip apart { chain out { type filter hook output priority -300; ip daddr ${NODES[$third]#*@} tcp dport 7410 drop; }; }" & cut=$!
      sleep 0.5; vx machine unprotect "$machine" --wait; wait $cut; sleep 4
      [ "$(vx --json machine get "$machine" | jq -r .phase)" = running ] && vx machine protect "$machine" --wait ;;
    *) echo "there is no $what"; exit 2 ;;
  esac > said.vx 2>&1 || { failed=1; tail -3 said.vx; }
  took=$(bc <<< "$(date +%s.%N) - $began"); wait $judge || failed=1
  for _ in $(seq 150); do [ "$(protected)" != true ] || break; sleep 0.2; done; [ "$(protected)" = true ] || failed=1
  sleep 0.3; kill $follower; wait $follower 2> /dev/null || true
  without=$(awk '$2 == "false" { since = $1 } $2 == "true" && since { sum += $1 - since; since = 0 } END { printf "%.1f", sum }' said.follow)
  said=$(tail -1 said.meanwhile | jq -c objects 2> /dev/null || true); [ -n "$said" ] || { said="{}"; failed=1; }
  jq -c --arg what "$what" --argjson failed $failed --argjson took "0$took" --argjson without "$without" \
    '{what: $what, failed: $failed, took_s: ($took * 10 | round / 10), not_protected_s: $without} + del(.marks)' <<< "$said" | tee -a meanwhile.jsonl |
    jq -r '"\(.what): \(if .failed == 0 then "all well" else "FAILED" end); done after \(.took_s) s, callers heard nothing for \([.longest_silence_s, .longest_deaf_s] | max) s, not protected for \(.not_protected_s) s, \(.answers) answers"'
  [ $failed = 0 ] || { grep -hE "WRONG|BROKEN|FORGOTTEN|REBORN|Error" said.meanwhile | head -5 || true; }
done
