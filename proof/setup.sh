#!/usr/bin/env bash
# Makes the two machines that are judged, on server NAME: "memory" with teller.py, "bank" with a Postgres. Each gets a public
# port at the edge, and both are protected unless PLAIN is set. Writes ~/proof.env for cut.sh. Machines of these names that are there already are kept.
#
#   setup.sh [NAME] [CPUS] [MEMORY]        run on the edge server, beside teller.py. APP=1: also "app", a Gitea with its Postgres, for app.sh
set -Eeuo pipefail; trap 'echo "setup.sh stopped at line $LINENO" >&2' ERR
cd "$(dirname "$0")"; . ~/virtax/env; server=${1:-server-a} cpus=${2:-1} memory=${3:-1G}
id() { jq -r .id; }
named() { vx --json "$1" list | jq -r --arg name "$2" '[.. | objects | select(.name? == $name) | .id | strings][0] // empty'; }
net=$(named network proof); [ -n "$net" ] || net=$(vx --json network create --name proof | id)
range=$(vx --json range list | jq -r '[.ranges[] | select(.use == "ports") | .name][0]')
machine() { # machine NAME IMAGE PORT COMMAND...
  local name=$1 image=$2 port=$3 machine disk; shift 3
  machine=$(named machine "$name")
  if [ -z "$machine" ]; then
    disk=$(named disk "$name"); [ -n "$disk" ] || disk=$(vx --json disk from-image "$image" --name "$name" | id); vx disk wait "$disk" > /dev/null
    machine=$(vx --json machine create "$disk" --name "$name" --on "$server" --cpus "$cpus" --memory "$memory" --net eth0="$net" -- "$@" | id)
    vx machine wait "$machine" running > /dev/null
  fi
  local open; open=$(named port "$name")
  if [ -n "$open" ]; then vx port route "$open" --to "$machine:eth0:$port" > /dev/null; else open=$(vx --json port allocate "$range" tcp --to "$machine:eth0:$port" --name "$name" | id); fi
  [ -n "${PLAIN:-}" ] || vx machine protect "$machine" --wait > /dev/null
  echo "MACHINE_$name=$machine"; echo "PORT_$name=$(vx --json port get "$open" | jq -r .port)"
}
{ echo "EDGE=$(sed -n 's/^addresses = \["\([^"]*\)".*/\1/p' ~/virtax/cluster.toml | head -1)"
  echo "EDGE_NODE=$(awk -F'"' '/^\[\[ingress\]\]/ { ingress = 1 } ingress && /^ssh/ { print $2; exit }' ~/virtax/cluster.toml)"
  echo "declare -A NODES=($(awk -F'"' '/^\[\[worker\]\]/ { worker = 1 } /^\[\[(control|ingress)\]\]/ { worker = 0 } worker && /^name/ { name = $2 } worker && /^ssh/ { printf "[%s]=%s ", name, $2 }' ~/virtax/cluster.toml))"
  echo "CONTROLS='$(awk -F'"' '/^\[\[control\]\]/ { control = 1 } /^\[\[(worker|ingress)\]\]/ { control = 0 } control && /^at/ { printf "%s ", $2 }' ~/virtax/cluster.toml)'"
  machine memory docker.io/library/python:3.13-slim 7000 python3 -u -c "$(cat teller.py)" 7000 &
  machine bank docker.io/library/postgres:17 5432 bash -c 'export POSTGRES_HOST_AUTH_METHOD=trust; exec docker-entrypoint.sh postgres -c shared_buffers=256MB' &
  [ -z "${APP:-}" ] || machine app docker.io/gitea/gitea:1.24 3000 bash -c "$(cat app.inside.sh)" &
  wait; } > ~/proof.env.new; mv ~/proof.env.new ~/proof.env; cat ~/proof.env
