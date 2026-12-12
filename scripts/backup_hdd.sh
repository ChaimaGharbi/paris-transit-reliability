#!/usr/bin/env bash
# copy what can't be rebuilt from the VM to the HDD, weekly
# no --delete ever: raw is removed on the VM every night, the HDD keeps everything
# usage: scripts/backup_hdd.sh -n   (dry run: only shows what is missing)
#        scripts/backup_hdd.sh      (copies)
set -u
VM="oracle-vm"
HDD="/run/media/chaima/ADATA HD330"
DRY="${1:-}"

mountpoint -q "$HDD" || { echo "HDD not mounted: $HDD"; exit 1; }
# one ssh login for all the transfers (the archive one is long: LoginGraceTime, Dec 2)
eval "$(ssh-agent)" >/dev/null && ssh-add

sync_dir() {   # $1 = folder on the VM, $2 = folder on the HDD
    echo "== $1"
    rsync -a $DRY --stats "$VM:$1" "$HDD/$2" | grep -E "Number of regular files transferred|Total transferred file size"
}

sync_dir "~/data/bronze_archive/" "transit-bronze-archive/"
sync_dir "~/data/silver/calls/" "transit-silver/calls/"
sync_dir "~/data/silver/ref/" "transit-silver/ref/"
sync_dir "~/data/gold/" "transit-gold/"
# logs + every meta.json (the measurements in the ADRs come from them), not the raw snapshots
echo "== logs and meta.json"
rsync -a $DRY --stats --include="*/" --include="*.log" --include="*.meta.json" --exclude="*" \
    "$VM:~/data/" "$HDD/transit-meta/" | grep -E "Number of regular files transferred|Total transferred file size"
# raw bronze not backed up anymore: it's in the archive after 7 days (ADR-0006)

ssh-agent -k >/dev/null
