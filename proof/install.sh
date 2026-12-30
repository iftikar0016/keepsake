#!/usr/bin/env bash
# Puts the programs of this repository in the place of virtax 0.1.27's on every server of a cluster that virtax-install set up,
# and starts a keeper on each worker. The machines have to be stopped first, and while one runs nothing is touched. They keep
# everything: only programs change.
#
#   proof/install.sh cluster.toml       the file the cluster was set up from: names, addresses, and how ssh reaches each server
#
# Builds here (x86-64 Linux with Rust and clang, as virtax itself). What was there before stays in ~/virtax-before.tgz on each
# server. Port 7410 has to be open between the workers: keepers ask whoever comes there for proof of the cluster's node key.
set -Eeuo pipefail; trap 'echo "install.sh stopped at line $LINENO" >&2' ERR
cluster=$(realpath "${1:?which cluster? proof/install.sh cluster.toml}"); cd "$(dirname "$0")/.."
programs=(virtax-control virtax-worker virtax-vmm virtax-keeper virtax-ingress vx)
cargo build --profile quick -p virtax-control -p virtax-worker -p virtax-vmm -p virtax-keeper -p virtax-ingress -p virtax-cli
new=$(mktemp -d); trap 'rm -rf "$new"' EXIT
for program in "${programs[@]}"; do strip -o "$new/$program" "target/quick/$program"; done; cp worker/keeper/virtax-keeper.service "$new/"
# One line for each server: how ssh reaches it, and as a worker its name and address.
servers=$(python3 - "$cluster" <<'P'
import sys, tomllib
cluster = tomllib.load(open(sys.argv[1], "rb"))
servers = {}
for kind in ("control", "worker", "ingress"):
    for node in cluster.get(kind, []):
        servers.setdefault(node["ssh"], ["-", "-"])
        if kind == "worker":
            servers[node["ssh"]] = [node["name"], node["at"]]
for ssh, (name, at) in servers.items():
    print(ssh, name, at)
P
)
# A monitor that has memory runs a machine. The worker always keeps a few more ready, which have none.
runs=$(while read -r ssh name _; do [ "$name" = - ] || ssh -n -o BatchMode=yes "$ssh" "sudo sh -c 'for p in \$(pgrep -x virtax-vmm); do ls -l /proc/\$p/fd 2> /dev/null | grep -q virtax-memory && echo $name && break; done; true'"; done <<< "$servers")
[ -z "$runs" ] || { echo "machines run on $(paste -sd' ' <<< "$runs"): stop them first (vx machine stop), and start them again afterwards" >&2; exit 1; }
there() { # there NAME AT: on a server, in the directory with the programs. Only what is installed already is replaced.
  set -Eeuo pipefail; local program units=()
  for program in control worker storage ingress; do systemctl cat "virtax-$program" > /dev/null 2>&1 && units+=("virtax-$program"); done
  [ -f ~/virtax-before.tgz ] || (cd /usr/local/bin && tar czf ~/virtax-before.tgz virtax*)
  sudo systemctl stop "${units[@]}"; sudo pkill -x virtax-vmm || true
  for program in virtax-*; do [ ! -e "/usr/local/bin/$program" ] || sudo install -m 755 "$program" /usr/local/bin/; done
  # Control nodes choose another leader sooner than after the usual second, so that a takeover does not wait for one.
  for program in control worker ingress; do sudo sh -c "f=/etc/virtax/$program.toml; [ ! -f \$f ] || sed -i -e '/^elect_after/d' -e '/^\[common\]/a elect_after = 0.1' \$f"; done
  # The web console stays the released one, which does not know that setting: it reads a copy without it.
  if systemctl cat virtax-console > /dev/null 2>&1; then
    sudo cp -p /etc/virtax/control.toml /etc/virtax/console.toml; sudo sed -i '/^elect_after/d' /etc/virtax/console.toml
    sudo mkdir -p /etc/systemd/system/virtax-console.service.d
    printf '[Service]\nExecStart=\n%s\n' "$(systemctl cat virtax-console | grep '^ExecStart=.' | tail -n 1 | sed 's#/control\.toml#/console.toml#')" \
      | sudo tee /etc/systemd/system/virtax-console.service.d/config.conf > /dev/null
    sudo systemctl daemon-reload; sudo systemctl restart virtax-console
  fi
  if [ "$1" != - ]; then
    # After a power cut of everything the pool may come back later than this server. virtax's storage server ends then, to be
    # started again, but its unit went on waiting for its sockets for 30 s. installer/node/systemd has the same line now.
    sudo mkdir -p /etc/systemd/system/virtax-storage.service.d
    printf '[Service]\nExecStartPost=\n%s\n' "$(systemctl cat virtax-storage | grep '^ExecStartPost=.' | tail -n 1 | sed '/MAINPID/!s#; sleep 0.1; done#; kill -0 $MAINPID 2>/dev/null || break&#')" \
      | sudo tee /etc/systemd/system/virtax-storage.service.d/ended.conf > /dev/null
    sudo install -m 755 virtax-keeper /usr/local/bin/; sudo install -m 644 virtax-keeper.service /etc/systemd/system/
    echo "KEEPER_ARGS=--name $1 --listen $2:7410 --node-key-in /etc/virtax/worker.toml" | sudo tee /etc/virtax/keeper.env > /dev/null
    sudo systemctl daemon-reload; sudo systemctl enable -q virtax-keeper; sudo systemctl restart virtax-keeper; units+=(virtax-keeper)
  fi
  sudo systemctl start "${units[@]}"; sync; echo "$(hostname): $(for program in "${units[@]}"; do echo "$program $(systemctl is-active "$program")"; done | paste -sd, | sed 's/,/, /g')"
}
pids=()
while read -r ssh name at; do
  { tar cz -C "$new" . | ssh -o BatchMode=yes "$ssh" "at=\$(mktemp -d) && tar xz -C \$at && cd \$at && $(declare -f there); there $name $at; rm -rf \$at"; } < /dev/null & pids+=($!)
done <<< "$servers"
for pid in "${pids[@]}"; do wait "$pid"; done
echo "vx with protect and unprotect: $PWD/target/quick/vx"
