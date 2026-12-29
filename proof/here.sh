#!/usr/bin/env bash
# The short way to see it, on one Linux computer with KVM (x86-64, root through sudo, a C compiler, Rust): no cluster, only the
# monitor and three keepers, as programs beside each other. Some minutes to build the first time, about one minute after that.
#
#   proof/here.sh [NAME]     only the tests whose name has NAME in it
#
# The guest checks itself all the time: sums in its memory, a file on its disk, its clocks and timers, and one TCP connection
# that is held open from the first moment to the last.
set -Eeuo pipefail; trap 'echo "here.sh stopped at line $LINENO" >&2' ERR; cd "$(dirname "$0")/.."
[ -e /dev/kvm ] || { echo "this computer has no /dev/kvm"; exit 1; }
echo "building the monitor, the keeper and the tests"
guest=$(worker/vmm/try/guest target/virtax-try/guest | tail -n 1)
program() { sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -n 1; }
keeper=$(cargo build --quiet --profile quick -p virtax-keeper --message-format=json | program)
kept=$(cargo test --quiet --profile quick -p virtax-vmm --test kept --no-run --message-format=json | grep '"kind":\["test"\]' | program)
run() { # run NAME WHAT: one test, with what it measured
  [[ "$1" == *"$only"* ]] || return 0; echo; echo "$2"; local said; said=$(mktemp)
  sudo env VIRTAX_TRY_KERNEL="${guest% *}" VIRTAX_TRY_KEEPER="$keeper" "$kept" --ignored --nocapture --exact "$1" > "$said" 2>&1 || { tail -n 40 "$said"; echo "FAILED: $1"; exit 1; }
  sed -n 's/^virtax-try: /  /p' "$said"; echo "  and the guest found nothing wrong"; rm -f "$said"; }
only=${1:-}
run a_protected_machine_goes_on_wherever_its_monitor_dies "its monitor is killed 30 times, and a new one goes on from what the keepers have"
run a_monitor_that_stands_by_goes_on_at_once "the same 60 times, with a monitor that stands by"
run after_thousands_of_saves_what_stands_by_is_the_machine "a copy that follows 3000 saves is compared with the machine, byte for byte"
[ -n "$only" ] || { echo; echo "the keepers: power cuts at every step of their writing, and their rules in every order of events"
  cargo test --quiet --profile quick -p virtax-keeper 2>&1 | grep -E "^test result|FAILED|panicked" | sed 's/^/  /'; }
