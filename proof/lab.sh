#!/usr/bin/env bash
# Four servers on one Linux computer (x86-64 with KVM, root through sudo, a C compiler, Rust, the kernel's module nbd). Three of
# them keep the machine, and the fourth takes the place of one now and then. Again and again every program of one or more is
# killed at one instant, on disks that forget what was not flushed: at any moment of an ordinary run, while the machine is going
# on after the cut before, and at each step to other keepers.
#
#   proof/lab.sh [CUTS] [SEED]       200 cuts, and any seed; it stops at the first fault, and keeps all there is to see of it
#   proof/lab.sh mistake [NAME]      the same with a mistake put back in, in a copy of the tree: proof/mistakes/NAME.patch, or each
#                                    of them. It ends with 0 only if every one was noticed
#
# If the computer itself goes down (a kernel's nbd may crash), the same command goes on from the record of the rounds that ended,
# target/lab/SEED.record, with other dice. Once a run came to its end, or with other programs, the same command begins anew.
#
# SECONDS_LONG=21600: so long instead. FIRST=N: from the N-th round of that seed on. SAYS=1: writes down each step. What came out is in proof/results/lab.jsonl.
set -Eeuo pipefail; trap 'echo "lab.sh stopped at line $LINENO" >&2' ERR; cd "$(dirname "$0")/.."; tree=$PWD
test=lab::everything_of_a_server_is_killed_at_any_moment_on_disks_that_forget
[ -e /dev/kvm ] || { echo "this computer has no /dev/kvm"; exit 1; }
[ -d /sys/module/nbd ] || sudo modprobe nbd nbds_max=64 || { echo "this computer's kernel has no module nbd"; exit 1; }
mistake=
if [ "${1:-}" = mistake ]; then
  shift; [ $# -gt 0 ] || { missed=0; for it in proof/mistakes/*.patch; do it=${it##*/}; "$0" mistake "${it%.patch}" || missed=1; done; exit $missed; }
  mistake=$1; shift; copy=$tree/target/mistakes/$mistake; mkdir -p "$copy"
  # What is built already is taken along, so that only what the mistake touches is built again.
  # Whatever differs is newer then than what was built from it.
  rsync -rlpc --delete --exclude /target --exclude .git ./ "$copy/"
  [ -d "$copy/target" ] || { mkdir "$copy/target"; [ ! -d target/quick ] || cp -a --reflink=auto target/quick "$copy/target/"; }
  patch --quiet -d "$copy" -p1 < "proof/mistakes/$mistake.patch"; echo; head -n 1 "proof/mistakes/$mistake.patch"; cd "$copy"
fi
cuts=${1:-200}; [ -z "${SECONDS_LONG:-}" ] || cuts=999999999; seed=${2:-$((RANDOM * 32768 + RANDOM))}
# The guest's kernel is the one virtax 0.1.27 comes with: proof/here.sh fetches it, and says whether it is the right one.
kernel=$tree/target/keepsake/bzImage
[ -s "$kernel" ] || { mkdir -p "${kernel%/*}"
  curl -fsSL https://storage.googleapis.com/virtax-releases/releases/0.1.27/virtax-guest-x86_64.tar.gz | tar xz -C "${kernel%/*}" ./bzImage; }
echo "3761f715fc7f8e49eb4c821bfccde49d72b8faa4abf1356f13c01c6aab4b539c  $kernel" | sha256sum --check --quiet
program() { sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -n 1; }
keeper=$(cargo build --quiet --profile quick -p virtax-keeper --message-format=json | program)
kept=$(cargo test --quiet --profile quick -p virtax-vmm --test kept --no-run --message-format=json | grep '"kind":\["test"\]' | program)
echo "${mistake:+with the mistake $mistake: }$([ -n "${SECONDS_LONG:-}" ] && echo "for $SECONDS_LONG s" || echo "$cuts cuts"), seed $seed"
keep=$tree/target/lab/$mistake$seed; said=$keep.said; mkdir -p "${keep%/*}"
# Only cuts of the same programs are counted together.
programs=$(cat "$keeper" "${keeper%/*}/virtax-vmm" "$kept" | sha256sum)
[ "$programs" = "$(cat "$keep.programs" 2> /dev/null)" ] || { [ ! -e "$keep.record" ] || sudo mv "$keep.record" "$keep.record.other"; echo "$programs" > "$keep.programs"; }
came=0; sudo env VIRTAX_TRY_KERNEL="$kernel" VIRTAX_TRY_KEEPER="$keeper" VIRTAX_TRY_KEEP="$keep" VIRTAX_TRY_RECORD="$keep.record" VIRTAX_TRY_SEED="$seed" \
  ${SAYS:+VIRTAX_TRY_SAYS=1} VIRTAX_TRY_CUTS="$cuts" ${SECONDS_LONG:+VIRTAX_TRY_SECONDS="$SECONDS_LONG"} ${FIRST:+VIRTAX_TRY_FIRST="$FIRST"} \
  "$kept" --ignored --nocapture --exact "$test" > "$said" 2>&1 || came=$?
sed -n 's/^virtax-try: /  /p' "$said"
commit=${COMMIT:-$(git -C "$tree" rev-parse --short HEAD 2> /dev/null || echo unknown)}
line=$(sed -n "s/^virtax-lab: {/{\"date\":\"$(date -u +%FT%TZ)\",\"commit\":\"$commit\",\"mistake\":\"$mistake\",/p" "$said")
[ -z "$line" ] || echo "$line" >> "$tree/proof/results/lab.jsonl"
grep -q "^seed.*the lab is wrong" "$said" && { echo "  THE LAB ITSELF FAILED, which says nothing of the product: $(grep -m 1 "^seed" "$said")"; exit 1; }
if [ -n "$mistake" ]; then
  [ "$came" != 0 ] && [ -n "$line" ] && { echo "  NOTICED: $(grep -m 1 "^seed" "$said")"; exit; }
  echo "  NOT NOTICED (or it did not run: see $said)"; exit 1
fi
[ "$came" = 0 ] || { grep -v "^virtax-" "$said" | tail -n 60; echo "FAILED, seed $seed: $said"; exit 1; }
echo "  and nothing was wrong"
