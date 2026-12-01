#!/usr/bin/env bash
# Usage: bash scripts/demo.sh /absolute/path/coldspool NEW_WORK_DIRECTORY
set -euo pipefail
bin=${1:?coldspool executable required}
work=${2:?new work directory required}
mkdir "$work"
mkdir "$work/in" "$work/out"
root="$work/spool"
run() {
    printf '+ coldspool %s\n' "$*"
    "$bin" --root "$root" "$@"
}

printf 'meridian archive v1\n' > "$work/in/atlas-v1"
printf 'adjacent block\n' > "$work/in/delta"
printf 'meridian archive v2\n' > "$work/in/atlas-v2"
printf 'independent cold bytes\n' > "$work/in/polar"

run init --capacity 65536
run volume create CART-A
run volume use CART-A
run archive CART-A open-one --at 1700000000 "atlas=$work/in/atlas-v1" "delta=$work/in/delta"
run volume seal CART-A
run retrieve enqueue old-atlas atlas atlas-v1 --tier bulk
run volume roll CART-A CART-B
run archive CART-B open-two --at 1700000100 --tier rush "atlas=$work/in/atlas-v2" "polar=$work/in/polar"
run volume seal CART-B
run retrieve enqueue new-atlas atlas atlas-v2
run retrieve enqueue polar-job polar polar
run retrieve enqueue delta-job delta delta --tier bulk
run retrieve plan
run retrieve run --trace | tee "$work/out/retrieve.log"
grep -q 'mounts=2.*switches=1.*seeks=2' "$work/out/retrieve.log"
run retrieve deliver old-atlas
run retrieve deliver new-atlas
run retrieve deliver polar-job
run retrieve deliver delta-job
for item in atlas-v1 atlas-v2 polar delta; do
    cmp "$work/in/$item" "$root/delivered/$item.bin"
done
# Two more requests for an object already staged share its verified file: no
# further media reads are needed and each still gets its own destination.
run retrieve enqueue share-a delta share-a
run retrieve enqueue share-b delta share-b
run retrieve run --trace | tee "$work/out/share.log"
grep -q 'mounts=0.*payload_bytes=0' "$work/out/share.log"
run retrieve deliver share-a
run retrieve deliver share-b
cmp "$work/in/delta" "$root/delivered/share-a.bin"
cmp "$work/in/delta" "$root/delivered/share-b.bin"
run retrieve reclaim old-atlas
run retrieve audit old-atlas
run repair verify CART-A --trace
run volume create CART-C
run repair rearchive move-atlas atlas 2 CART-C
run repair receipt move-atlas
run catalog history atlas
run retrieve enqueue relocated atlas atlas-c
run retrieve run --trace
run retrieve deliver relocated
cmp "$work/in/atlas-v2" "$root/delivered/atlas-c.bin"
run repair inventory
run repair audit
cp "$root"/delivered/*.bin "$work/out/"
(cd "$work/out" && sha256sum ./*.bin) | tee "$work/out/DELIVERY.SHA256"
