#!/usr/bin/env bash
# Cuts servers off in the middle of everything, and has two judges outside say what the callers noticed.
#
#   cut.sh one|all|everything|pool|monitor|both|behind|stuck|split|freeze|restart|move|moving|drain|heal|attempt [ROUNDS]
#
# Two protected machines are talked to all the while: "memory" (teller.py, judged by customer.py: its state is in the machine's
# memory alone) and "bank" (a Postgres, judged by bank.py: commits, and one transaction that stays open through it all).
#
# one      the server "memory" runs on goes down at once: no shutdown, and nothing is written that was not written yet
# all      all three do, in the same instant
# everything  all three do, and the server that has the pool and the public addresses with them
# pool     only that last one does: both machines run on, and nobody reaches them until it is back
# monitor  only the monitor of "memory" is killed
# both     the server "memory" runs on, and the one it runs on then, a moment after it went on there
# behind   the server that is next in line for "memory" goes down and comes back, and while its new copy is on the way there, within
#          WITHIN seconds (3) of its beginning, the one "memory" runs on goes down. The third one has everything
# stuck    the server that is next in line for "memory" cannot start a machine any more: its KVM is away. Then the one "memory"
#          runs on goes down. The third one gets its turn after ten seconds
# split    the server "memory" runs on is cut off from the other two for 12 seconds, and lives on: callers still reach it
# freeze   the monitor of "memory" is stopped for 4 seconds, and then goes on as if nothing had been
# restart  nothing is cut off: on one server after the other the keeper, the storage server, the worker and the control node are
#          started again, as an upgrade of virtax does
# move     nothing is cut off: "memory" is moved to another of its servers, and then "bank"
# moving   "memory" is moved, and within the same half second the server it goes to goes down, or every other time the one it leaves
# drain    the server "memory" runs on is drained: both machines leave it, and a fourth one gets its copies. As soon as the
#          cluster calls it drained it goes down, and nobody may notice that. It needs four workers
# heal     a server that keeps "memory" is gone for good, all but the control node on it. Once a fourth one has its copies, the
#          one "memory" runs on goes down too. It needs four workers, with replace_keeper_after = 20 in [common] of each one's /etc/virtax/worker.toml
# attempt  in both machines something is attempted that writes eight files in four seconds, and while it does or just after it the
#          server "memory" runs on goes down. All eight are there afterwards or none, as the attempt itself said
#
# Runs on a computer outside the cluster (README.md). setup.sh writes ~/proof.env: NODES names the workers as ssh reaches
# them, EDGE_NODE the one with the pool and the public addresses, CONTROLS the addresses of the control nodes, MACHINE_memory and MACHINE_bank the machines, PORT_memory and PORT_bank their public ports at EDGE. Each round is a
# line in results.jsonl.
set -Eeuo pipefail; trap 'echo "cut.sh stopped at line $LINENO" >&2' ERR
trap 'jobs -p | xargs -r kill 2> /dev/null || true' EXIT # Judges of a round that broke off would disturb the next one's.
cd "$(dirname "$0")"; . ~/virtax/env; . ~/proof.env; how=$1 rounds=${2:-1}
# Where a machine runs, as the keeper with the highest term says: a control node that was just started may still tell of before.
state() { local server; for server in "${!NODES[@]}"; do timeout 3 ssh -o ConnectTimeout=1 "${NODES[$server]}" "sudo virtax-keeper state" 2> /dev/null & done; wait; }
on() { local said; while :; do said=$(state | sed -n "s/^$1  on \([^ ]*\)  term \([0-9]*\) .*/\2 \1/p" | sort -n | tail -1); [ -z "$said" ] || { echo "${said#* }"; return; }; sleep 0.1; done; }
# The first of the servers that would go on with "memory" if the one it runs on went down.
next() { vx --json machine get "$MACHINE_memory" | jq -r --arg on "$from" '[.protected.keepers[] | select(. != $on)][0]'; }
reach() { [ "$1" = edge ] && echo "$EDGE_NODE" || echo "${NODES[$1]}"; }
# At one moment on all of them: their clocks agree to well under a millisecond (Google's servers take the time from their host).
down() { local at server; at=$(date -d '+2 seconds' +%s%N); for server in "$@"; do ssh "$(reach "$server")" "sudo sh -c 'echo 1 > /proc/sys/kernel/sysrq; while [ \$(date +%s%N) -lt $at ]; do :; done; echo b > /proc/sysrq-trigger'" > /dev/null 2>&1 & done; sleep 2; }
# Which start of each server this is: another one after a crash. Whether every server named went down since $boots was noted.
boot() { ssh -o ConnectTimeout=2 "$(reach "$1")" cat /proc/sys/kernel/random/boot_id 2> /dev/null || true; }
went_down() { local server now; for server in "$@"; do now=
    for _ in $(seq 360); do now=$(boot "$server"); [ -z "$now" ] || break; sleep 0.5; done
    [ -n "$now" ] && [ "$now" != "${boots[$server]}" ] || return 1; done; }
# What a judge said last, if it came to an end.
last() { tail -1 "$1" | jq -ce 'objects' 2> /dev/null || echo null; }
# The servers whose keeper has all of a machine and hears its monitor.
keep() { local server; for server in "${!NODES[@]}"; do ! ssh -o ConnectTimeout=2 "${NODES[$server]}" "sudo virtax-keeper state" 2> /dev/null | grep -q "^$1 .*save .*  connected" || echo "$server"; done; }
# Three keepers have each machine whole and hear its monitor, and no server has a monitor too many.
whole() { local server had one have; for _ in $(seq 360); do had=0 have=""
    for server in "${!NODES[@]}"; do
      one=$(ssh -o ConnectTimeout=2 "${NODES[$server]}" "sudo virtax-keeper state" 2> /dev/null | grep -c "save .*  connected" || true); had=$((had + one))
      # One monitor has memory for each machine: the one that runs it, or the one that stands by. One more is known to nobody.
      have+=" $one/$(ssh -o ConnectTimeout=2 "${NODES[$server]}" "sudo sh -c 'pgrep -x virtax-vmm | while read p; do ls -l /proc/\$p/fd 2> /dev/null | grep -q virtax-memory && echo x; done | wc -l'" 2> /dev/null || true)"
    done
    [ $had = 6 ] && ! grep -qvE '^([0-9]+)/\1$' <<< "$(tr ' ' '\n' <<< "${have# }")" && return; sleep 0.5; done
  echo "after three minutes keepers have $had of 6 copies whole. Copies and monitors with memory on each server, which should be as many:$have"; return 1; }
# Somebody can talk to the first machine at all: a system that boots by its own firmware takes a while until its program listens.
answers() { for _ in $(seq 120); do python3 customer.py "$EDGE" "$PORT_memory" 1 1 < /dev/null 2> /dev/null | tail -1 | grep -q '"answers": [1-9]' && return; sleep 1; done; echo "$MACHINE_memory answers nobody"; return 1; }
# The monitor that writes what the machine's disk is told: one that only stands by for it does not.
kill_monitor() { ssh "${NODES[$1]}" "sudo sh -c 'for p in \$(pgrep -x virtax-vmm); do ls -l /proc/\$p/fd 2> /dev/null | grep -q /kept/$MACHINE_memory/ && kill -9 \$p && echo hit; done; true'"; }
freeze_monitor() { ssh "${NODES[$1]}" "sudo sh -c 'for p in \$(pgrep -x virtax-vmm); do ls -l /proc/\$p/fd 2> /dev/null | grep -q /kept/$MACHINE_memory/ && { kill -STOP \$p && sleep 4 && kill -CONT \$p && echo hit; }; done; true'"; }
# Nothing can start a machine there any more, and nothing stands by for one. What runs there runs on.
cripple() { ssh "${NODES[$1]}" "sudo sh -c 'mv /dev/kvm /dev/kvm.away && for p in \$(pgrep -x virtax-vmm); do ls -l /proc/\$p/fd 2> /dev/null | grep -q virtax-memory && ! ls -l /proc/\$p/fd | grep -q /kept/ && kill -9 \$p && echo hit; done; true'"; }
mend() { ssh "${NODES[$1]}" "sudo sh -c '[ -e /dev/kvm ] || mv /dev/kvm.away /dev/kvm'"; }
# Nothing gets from this server to the other two and their control nodes any more, or back.
split() { local server others=(); for server in "${!NODES[@]}"; do [ "$server" = "$1" ] || others+=("${NODES[$server]#*@}"); done; others+=($CONTROLS); others=$(IFS=,; echo "${others[*]}")
  ssh "${NODES[$1]}" "sudo sh -c 'nft -f - && sleep 12; nft delete table ip cut_off'" <<RULES
table ip cut_off {
  chain in { type filter hook input priority -300; iifname != "lo" ip saddr { $others } drop
  }
  chain out { type filter hook output priority -300; oifname != "lo" ip daddr { $others } drop
  }
}
RULES
}
for round in $(seq "$rounds"); do
  whole; answers; from=$(on "$MACHINE_memory") bank_from=$(on "$MACHINE_bank"); seconds=20; [[ "$how" = all || "$how" = everything || "$how" = pool ]] && seconds=${ALL_SECONDS:-100}; [[ "$how" = both || "$how" = behind ]] && seconds=60; [ "$how" = split ] && seconds=30; [[ "$how" = stuck || "$how" = restart ]] && seconds=40; [ "$how" = heal ] && seconds=90; [ "$how" = drain ] && seconds=60; healed=null tries=() attempts=null
  declare -A boots=(); for server in "${!NODES[@]}" ${EDGE_NODE:+edge}; do boots[$server]=$(boot "$server"); [ -n "${boots[$server]}" ]; done; hit=1
  python3 customer.py "$EDGE" "$PORT_memory" "$seconds" 20 < /dev/null > said.memory 2>&1 & memory=$!
  python3 bank.py "$EDGE" "$PORT_bank" "$seconds" 8 < /dev/null > said.bank 2>&1 & bank=$!
  sleep "$((5 + RANDOM % 3)).$((RANDOM % 1000))"; cut=$(date +%s.%N)
  case $how in
    monitor) [ -n "$(kill_monitor "$from")" ] || hit=0 ;;
    freeze) [ -n "$(freeze_monitor "$from")" ] || hit=0 ;;
    split) split "$from" ;;
    restart) for server in $(printf '%s\n' "${!NODES[@]}" | sort); do for unit in keeper storage worker control; do ssh "${NODES[$server]}" "! systemctl is-active -q virtax-$unit || sudo systemctl restart virtax-$unit" || hit=0; sleep 1.5; done; done ;;
    move) for machine in "$MACHINE_memory" "$MACHINE_bank"; do vx machine move "$machine" --wait > /dev/null || hit=0; done ;;
    moving) to=$(keep "$MACHINE_memory" | grep -vx "$from" | shuf -n 1); second=$to; [ $((round % 2)) = 1 ] || second=$from
      # The crash comes two seconds after down is called. The move may find that its other end is gone.
      down "$second" & falls=$!; sleep "1.$((500 + RANDOM % 500))"; timeout 10 vx machine move "$MACHINE_memory" --to "$to" --wait > said.move 2>&1 || true; wait $falls ;;
    one) down "$from" ;;
    attempt) for machine in "$MACHINE_memory" "$MACHINE_bank"; do
        { code=0; vx machine attempt "$machine" -- sh -c "for n in 1 2 3 4 5 6 7 8; do echo $cut > /part\$n; sleep 0.5; done" < /dev/null > "said.$machine" 2>&1 || code=$?; echo $code > "code.$machine"; } & tries+=($!)
      done; sleep "$((RANDOM % 3)).$((RANDOM % 1000))"; down "$from"; wait "${tries[@]}" ;;
    all) down "${!NODES[@]}" ;;
    everything) down "${!NODES[@]}" edge ;;
    pool) down edge ;;
    both) down "$from"; second=$from; for _ in $(seq 100); do second=$(on "$MACHINE_memory"); [ "$second" != "$from" ] && break; sleep 0.1; done
      if [ "$second" != "$from" ]; then down "$second"; else hit=0; fi ;;
    behind) next=$(next) # The monitor there knows first: its connection to that keeper breaks, and comes back.
      ssh "${NODES[$from]}" "sudo bash -s" > /dev/null 2>&1 <<WATCH &
echo 1 > /proc/sys/kernel/sysrq; monitor=; for p in \$(pgrep -x virtax-vmm); do ! ls -l /proc/\$p/fd 2> /dev/null | grep -q /kept/$MACHINE_memory/ || monitor=\$p; done
hears() { ss -Htnp state established dst ${NODES[$next]#*@}:7410 | grep -q "pid=\$monitor,"; }
while hears; do sleep 0.02; done; until hears; do sleep 0.02; done; sleep $(bc <<< "scale=1; $((RANDOM % (${WITHIN:-3} * 10))) / 10"); echo b > /proc/sysrq-trigger
WATCH
      down "$next" ;;
    stuck) next=$(next)
      [ -n "$(cripple "$next")" ] || hit=0; down "$from" ;;
    drain) begins=$(date +%s.%N); vx node drain "$from" > /dev/null || hit=0
      for _ in $(seq 150); do vx node list | grep -q "^$from .* drained " && healed=$(bc <<< "$(date +%s.%N) - $begins") && break; sleep 0.2; done
      # Nothing names it any more, and no copy is wanting.
      for machine in "$MACHINE_memory" "$MACHINE_bank"; do vx --json machine get "$machine" | jq -e --arg from "$from" '.protected | (.keepers | index($from)) == null and .behind == []' > /dev/null || hit=0; done
      if [ "$healed" = null ]; then hit=0; else down "$from"; fi ;;
    heal) # One that runs neither, if there is one. It starts again, but nothing of a keeper or a worker does there.
      gone=$(keep "$MACHINE_memory" | grep -vx -e "$from" -e "$bank_from" | head -1 || true); [ -n "$gone" ] || gone=$(keep "$MACHINE_memory" | grep -vx "$from" | head -1)
      ssh "${NODES[$gone]}" "sudo systemctl disable -q virtax-keeper virtax-worker 2> /dev/null; sync"; down "$gone"; lost=$(date +%s.%N)
      for _ in $(seq 120); do [ "$(keep "$MACHINE_memory" | grep -vxc "$gone")" = 3 ] && [ "$(keep "$MACHINE_bank" | grep -vxc "$gone")" = 3 ] && healed=$(bc <<< "$(date +%s.%N) - $lost") && break; sleep 0.3; done
      # virtax's control nodes need two of three as well, and no other takes the place of one by itself. So the one that was on
      # the lost server is back before the next server goes down.
      for _ in $(seq 120); do said=$(ssh -o ConnectTimeout=2 "${NODES[$gone]}" "systemctl is-enabled virtax-control; systemctl is-active virtax-control" 2> /dev/null | paste -sd' ' || true)
        [ -z "$said" ] || [[ "$said" == enabled* && "$said" != "enabled active" ]] || break; sleep 0.5; done
      if [ "$healed" = null ]; then hit=0; else down "$from"; fi ;;
  esac
  failed=0; wait $memory || failed=1; wait $bank || failed=1
  # What was to go down did go down: a round in which less happened than its name says is not counted as a good one.
  case $how in
    one) went_down "$from" || hit=0 ;;
    attempt) went_down "$from" || hit=0; attempts='{}'
      for machine in "$MACHINE_memory" "$MACHINE_bank"; do code=$(cat "code.$machine"); parts=$(vx machine exec "$machine" -- sh -c "cat /part* 2> /dev/null | grep -cxF $cut; true" < /dev/null)
        case $code/$parts in 0/8 | 1/0 | 125/0 | 125/8) ;; *) failed=1; echo "the attempt in $machine ended with $code, and $parts of 8 files are there" ;; esac
        attempts=$(jq -c --arg it "$([ "$machine" = "$MACHINE_memory" ] && echo memory || echo bank)" --argjson code "$code" --argjson parts "0$parts" '. + {($it): {code: $code, parts: $parts}}' <<< "$attempts"); done ;;
    moving) went_down "$second" || hit=0 ;;
    all) went_down "${!NODES[@]}" || hit=0 ;;
    everything) went_down "${!NODES[@]}" edge || hit=0 ;;
    pool) went_down edge && [ "$(on "$MACHINE_memory") $(on "$MACHINE_bank")" = "$from $bank_from" ] || hit=0 ;;
    both) [ $hit = 0 ] || went_down "$from" "$second" || hit=0 ;;
    behind) went_down "$next" "$from" || hit=0 # In time: that copy was never whole.
      ! ssh "${NODES[$next]}" "sudo journalctl -q -b -o cat -u virtax-keeper 2> /dev/null" | grep "^$MACHINE_memory: " | grep -A 1 "a full copy begins" | sed -n 2p | grep -q "is whole" || hit=0 ;;
    stuck) [ "$(on "$MACHINE_memory")" != "$next" ] || hit=0; mend "$next"; went_down "$from" || hit=0
      # Now and then the third one is faster, and nobody ever asked the one that cannot.
      ssh "${NODES[$next]}" "sudo journalctl -q -o cat --since @${cut%.*} -u virtax-keeper | grep -q '^$MACHINE_memory: .* claimed for this server'" || hit=0 ;;
    drain) went_down "$from" || hit=0; vx node undrain "$from" > /dev/null || hit=0 ;;
    heal) went_down "$gone" || hit=0; [ $hit = 0 ] || went_down "$from" || hit=0
      # It comes back: every other time with its old copies, which nobody asks for any more, else as after a new disk.
      ssh "${NODES[$gone]}" "sudo sh -c '[ $((round % 2)) = 1 ] || rm -rf /var/lib/virtax/keeper/*; systemctl enable -q --now virtax-keeper virtax-worker 2> /dev/null'" ;;
  esac
  said_memory=$(last said.memory) said_bank=$(last said.bank)
  [ "$said_memory" != null ] && [ "$said_bank" != null ] || failed=1 # A judge that broke off found something it was not made for.
  # Nobody noticed anything: then the machine was not hit either.
  if [ $failed = 0 ] && { [ $hit = 0 ] || { [[ "$how" != move && "$how" != drain && "$how" != restart ]] && ! jq -e '([.longest_silence_s, .longest_deaf_s] | max) > 0.09' <<< "$said_memory" > /dev/null; }; }; then echo "$how $round: the machine was not hit; not counted"; continue; fi
  jq -nc --arg how "$how" --argjson round "$round" --argjson failed "$failed" --arg cut "$cut" --arg from "$from" --arg to "$(on "$MACHINE_memory")" --arg bank_from "$bank_from" --arg bank_to "$(on "$MACHINE_bank")" \
    --argjson memory "$(jq -c 'if . then del(.marks) else . end' <<< "$said_memory")" --argjson bank "$said_bank" --argjson healed "$healed" --argjson attempts "$attempts" \
    '{how:$how,round:$round,failed:$failed,cut:$cut,from:$from,to:$to,bank_from:$bank_from,bank_to:$bank_to,memory:$memory,bank:$bank} + (if $healed then {healed_s:$healed} else {} end) + (if $attempts then {attempts:$attempts} else {} end)' | tee -a results.jsonl |
    jq -r '"\(.how) \(.round): \(if .failed == 0 then "all well" else "FAILED" end); memory \(.from) to \(.to), silent \(.memory.longest_silence_s) s, listeners \(.memory.longest_deaf_s) s, \(.memory.answers) answers; bank \(.bank_from) to \(.bank_to), silent \(.bank.longest_silence_s) s, \(.bank.commits) commits\(if .attempts then "; attempts: \(.attempts | map_values("\(.code)/\(.parts)") | to_entries | map("\(.key) \(.value)") | join(", "))" else "" end)"'
  [ "$failed" = 0 ] || { mkdir -p failed; cp said.memory "failed/$how.$cut.memory"; cp said.bank "failed/$how.$cut.bank"; grep -hE "WRONG|BROKEN|FORGOTTEN|REBORN|Error" said.memory said.bank | head -5 || true; }
done
