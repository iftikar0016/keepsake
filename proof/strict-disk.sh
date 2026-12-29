#!/usr/bin/env bash
# Puts what virtax keeps on this server on a disk that forgets, when the power goes, whatever it was not told to flush. A real
# disk's cache may do that; the disks of a cloud's servers never do, so a flush that is missing somewhere stays hidden there.
#
#   strict-disk.sh strict     all of /var/lib/virtax: nothing that was not flushed is there after a crash
#   strict-disk.sh lying      the keeper's part on a disk that says it flushed and did not: the judges have to notice
#   strict-disk.sh off        everything back on the server's own disk
#
# Run on each server; virtax is stopped for it and started again. A disk is nbdkit with its cache filter: writes stay in a file
# without a name until a flush brings them into the image, and are gone with the server.
set -Eeuo pipefail; trap 'echo "strict-disk.sh stopped at line $LINENO" >&2' ERR
how=$1 disks=/etc/strict-disks units=(virtax-worker virtax-storage virtax-control virtax-keeper)
for need in nbdkit nbd-client; do command -v $need > /dev/null || { sudo apt-get update -qq; sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq nbdkit nbd-client; } > /dev/null 2>&1; done
sudo systemctl stop "${units[@]}"; sudo pkill -x virtax-vmm || true; sleep 1
sudo tee /usr/local/sbin/strict-disk > /dev/null <<'S'
#!/bin/sh
# strict-disk up|down [N]: the disks of /etc/strict-disks, or only disk N. A line is a number, where it is mounted, and its cache.
modprobe nbd
up() { mountpoint -q $2 && return; rm -f /run/strict.$1; nbdkit -U /run/strict.$1 -P /run/strict.$1.pid --filter=cache file /strict/$1.img cache=$3 || exit 1
  # Something may look at a new device for a moment, and it is in use then.
  tries=0; until nbd-client -unix /run/strict.$1 /dev/nbd$1 -b 4096 > /dev/null 2>&1; do tries=$((tries + 1)); [ $tries -lt 20 ] || exit 1; sleep 0.2; done
  blkid -p /dev/nbd$1 > /dev/null || mkfs.ext4 -q -E lazy_itable_init=0,lazy_journal_init=0 /dev/nbd$1 || exit 1
  mount -o noatime /dev/nbd$1 $2 || exit 1; }
down() { umount $2 && nbd-client -d /dev/nbd$1 > /dev/null; pkill -F /run/strict.$1.pid; while pgrep -F /run/strict.$1.pid > /dev/null 2>&1; do sleep 0.1; done; rm -f /run/strict.$1.pid; }
while read -r n at cache; do [ -n "$2" ] && [ "$2" != "$n" ] || $1 "$n" "$at" "$cache"; done < /etc/strict-disks
S
sudo chmod 755 /usr/local/sbin/strict-disk
printf '[Unit]\nDescription=Disks that forget what was not flushed\nBefore=%s\nConditionPathExists=/etc/strict-disks\n[Service]\nType=oneshot\nRemainAfterExit=yes\nExecStart=/usr/local/sbin/strict-disk up\n[Install]\nWantedBy=multi-user.target\nRequiredBy=%s\n' "${units[*]/%/.service}" "${units[*]/%/.service}" | sudo tee /etc/systemd/system/strict-disk.service > /dev/null
back() { # back N AT: what is on the disk goes where the disk was
  sudo cp -a "$2" "$2.back"; sudo rm -rf "$2.back/lost+found"; sudo strict-disk down "$1"; sudo rmdir "$2"; sudo mv "$2.back" "$2"; sudo rm "/strict/$1.img"; sudo sed -i "/^$1 /d" $disks; }
put() { # put N AT CACHE: what is there goes on a disk of its own, flushed, and only then the disk begins to lie, if it is to
  sudo mkdir -p /strict; sudo truncate -s 30G "/strict/$1.img"; sudo mv "$2" "$2.own"; sudo mkdir "$2"
  echo "$1 $2 writeback" | sudo tee -a $disks > /dev/null; sudo strict-disk up "$1"; sudo cp -a "$2.own/." "$2/"; sudo sync -f "$2"; sudo rm -r "$2.own"
  [ "$3" = writeback ] || { sudo strict-disk down "$1"; sudo sed -i "s|^$1 .*|$1 $2 $3|" $disks; sudo strict-disk up "$1"; }; }
at() { grep -q "^$1 " $disks 2> /dev/null; }
! at 1 || back 1 /var/lib/virtax/keeper
case $how in
  strict) at 0 || put 0 /var/lib/virtax writeback ;;
  lying) put 1 /var/lib/virtax/keeper unsafe ;;
  off) ! at 0 || back 0 /var/lib/virtax ;;
esac
sudo systemctl daemon-reload
if [ -s $disks ]; then sudo systemctl enable -q strict-disk; else sudo systemctl disable -q strict-disk; sudo rm -f $disks; fi
sync; sudo systemctl start "${units[@]}"
findmnt -rno TARGET,SOURCE,FSTYPE | grep /dev/nbd || echo "/var/lib/virtax is on the server's own disk"; cat $disks 2> /dev/null || true; systemctl is-active "${units[@]}" | tr '\n' ' '; echo
