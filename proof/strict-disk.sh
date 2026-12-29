#!/usr/bin/env bash
# Puts everything virtax keeps on this server (/var/lib/virtax) on a disk that forgets, when the power goes, whatever it was
# not told to flush. A real disk's cache may do that; the disks of a cloud's servers never do, so a flush that is missing
# somewhere would stay hidden there.
#
#   strict-disk.sh strict     nothing that was not flushed is there after a crash
#   strict-disk.sh lying      the disk says that it flushed, and did not: whoever is judged on it has to fail
#   strict-disk.sh off        back on the server's own disk
#
# Run on each server, with virtax stopped by this. It is nbdkit with its cache filter: writes stay in a file without a name
# until a flush brings them into the image, and are gone with the server.
set -Eeuo pipefail; trap 'echo "strict-disk.sh stopped at line $LINENO" >&2' ERR
at=/var/lib/virtax own=/var/lib/virtax.own image=/strict/disk.img how=$1
command -v nbdkit > /dev/null && command -v nbd-client > /dev/null || { sudo apt-get update -qq; sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq nbdkit nbd-client; } > /dev/null 2>&1
units=(virtax-worker virtax-storage virtax-control virtax-keeper)
sudo systemctl stop "${units[@]}"; sudo pkill -x virtax-vmm || true; sleep 1
if mountpoint -q $at; then # What is on the strict disk comes back first.
  sudo rsync -aS --delete $at/ $own/; sudo umount $at; sudo systemctl disable -q --now strict-disk; sudo rmdir $at; sudo mv $own $at; sudo rm -f $image; fi
if [ "$how" != off ]; then
  cache=writeback; [ "$how" = lying ] && cache=unsafe
  sudo tee /usr/local/sbin/strict-disk > /dev/null <<S
#!/bin/sh
modprobe nbd; rm -f /run/strict.sock; nbdkit -U /run/strict.sock --filter=cache file $image cache=$cache || exit 1
nbd-client -unix /run/strict.sock /dev/nbd0 -b 4096 > /dev/null || exit 1
blkid /dev/nbd0 > /dev/null || mkfs.ext4 -q -E lazy_itable_init=0,lazy_journal_init=0 /dev/nbd0
exec mount -o noatime /dev/nbd0 $at
S
  sudo chmod 755 /usr/local/sbin/strict-disk
  printf '[Unit]\nDescription=A disk that forgets what was not flushed\nBefore=virtax-worker.service virtax-storage.service virtax-control.service virtax-keeper.service\n[Service]\nType=forking\nRemainAfterExit=yes\nGuessMainPID=no\nExecStart=/usr/local/sbin/strict-disk\n[Install]\nWantedBy=multi-user.target\nRequiredBy=virtax-worker.service virtax-storage.service virtax-control.service virtax-keeper.service\n' | sudo tee /etc/systemd/system/strict-disk.service > /dev/null
  sudo mkdir -p /strict; sudo truncate -s 40G $image; sudo mv $at $own; sudo mkdir $at; sudo systemctl daemon-reload; sudo systemctl enable -q strict-disk; sudo systemctl start strict-disk
  sudo rsync -aS $own/ $at/; sync
fi
sudo systemctl start "${units[@]}"; findmnt -no SOURCE,FSTYPE $at || echo "$at is on the server's own disk"; systemctl is-active "${units[@]}" | tr '\n' ' '; echo
