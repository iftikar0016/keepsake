#!/usr/bin/env bash
# The short way to see it, on one Linux computer with KVM (x86-64, root through sudo, a C compiler, Rust): no cluster, only the
# monitor and three keepers, as programs beside each other. With four processors it takes nine minutes the first time, with all
# that has to be fetched and built, and five after that.
#
#   proof/here.sh [NAME]     only the tests whose name has NAME in it
#
# The guest checks itself all the time: sums in its memory, a file on its disk, its clocks and timers, and one TCP connection
# that is held open from the first moment to the last.
set -Eeuo pipefail; trap 'echo "here.sh stopped at line $LINENO" >&2' ERR; cd "$(dirname "$0")/.."
[ -e /dev/kvm ] || { echo "this computer has no /dev/kvm"; exit 1; }
# The guest's kernel is the one virtax 0.1.27 comes with.
kernel=$PWD/target/keepsake/bzImage; is_kernel() { echo "3761f715fc7f8e49eb4c821bfccde49d72b8faa4abf1356f13c01c6aab4b539c  $kernel" | sha256sum --check "$@"; }
is_kernel --status > /dev/null 2>&1 || { mkdir -p "${kernel%/*}"
  curl -fsSL https://storage.googleapis.com/virtax-releases/releases/0.1.27/virtax-guest-x86_64.tar.gz | tar xz -C "${kernel%/*}" ./bzImage; is_kernel --quiet; }
echo "building the monitor, the keeper and the tests"
program() { sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -n 1; }
keeper=$(cargo build --quiet --profile quick -p virtax-keeper --message-format=json | program)
kept=$(cargo test --quiet --profile quick -p virtax-vmm --test kept --no-run --message-format=json | grep '"kind":\["test"\]' | program)
run() { # run NAME WHAT: one test, with what it measured
  [[ "$1" == *"$only"* ]] || return 0; echo; echo "$2"; local said; said=$(mktemp)
  sudo env VIRTAX_TRY_KERNEL="$kernel" VIRTAX_TRY_KEEPER="$keeper" "$kept" --ignored --nocapture --exact "$1" > "$said" 2>&1 || { tail -n 40 "$said"; echo "FAILED: $1"; exit 1; }
  # A name that no test has runs none, and that is no failure to the program.
  grep -q "^test result: ok. 1 passed" "$said" || { echo "FAILED: there is no test $1"; exit 1; }
  sed -n 's/^virtax-try: /  /p' "$said"; echo "  and the guest found nothing wrong"; rm -f "$said"; }
only=${1:-}
run a_protected_machine_goes_on_wherever_its_monitor_dies "its monitor is killed 30 times, and a new one goes on from what the keepers have"
run a_monitor_that_stands_by_goes_on_at_once "the same 60 times, with a monitor that stands by"
run what_its_saves_say_is_what_a_full_copy_finds "two keepers that followed it for long are compared with one that lost everything and got a new copy"
run a_keeper_that_is_gone_is_exchanged_while_the_machine_runs "one keeper is lost for good, a fourth takes its place while the machine runs, and then the first server is lost too"
run killed_as_it_begins_to_be_protected_it_starts_anew_or_goes_on "killed 24 times just as its protection begins"
[ -n "$only" ] || { echo; echo "the keepers: power cuts at every step of their writing, and their rules in every order of events"
  cargo test --quiet --profile quick -p virtax-keeper 2>&1 | grep -E "^test result|FAILED|panicked" | grep -v " 0 passed; 0 failed" | sed 's/^/  /'; }
