#!/usr/bin/env bash
# Small representative workloads. Values are single measurements from this container.
set -euo pipefail
bin=${1:?coldspool executable required}
work=${2:?new work directory required}
mkdir "$work"
mkdir "$work/out"
root="$work/spool"
payload="$work/payload"
dd if=/dev/zero of="$payload" bs=1024 count=4 status=none
run() { "$bin" --root "$root" "$@"; }

run init --capacity 16777216 >/dev/null
for volume in V1 V2 V3; do
    if [[ "$volume" == V1 ]]; then
        run volume create V1 >/dev/null
        run volume use V1 >/dev/null
    else
        run volume roll "V$((${volume:1} - 1))" "$volume" >/dev/null
    fi
    files=()
    for n in $(seq -w 0 255); do
        files+=("$volume-key$n=$payload")
    done
    run archive "$volume" seed --at 1700000000 "${files[@]}" > "$work/out/$volume-write.tsv"
done
run volume seal V3 >/dev/null

start=$(date +%s%N)
run catalog get V3-key255 | tee "$work/out/tail-catalog.tsv"
catalog_us=$(( ($(date +%s%N) - start) / 1000 ))
start=$(date +%s%N)
run volume inspect V3 | tee "$work/out/tail-inspect.tsv"
inspect_us=$(( ($(date +%s%N) - start) / 1000 ))
printf 'case\tobjects\telapsed_us\nlookup-tail\t768\t%s\ninspect-sealed-tail\t256\t%s\n' \
    "$catalog_us" "$inspect_us" | tee "$work/out/timing.tsv"

for n in 253 251 249 247 245 243 241 239 237; do
    run retrieve enqueue "one$n" "V1-key$n" "dest$n" >/dev/null
done
measure() {
    local label="$1" objects="$2" start elapsed metrics
    shift 2
    start=$(date +%s%N)
    run retrieve run --trace "$@" > "$work/out/$label.tsv"
    elapsed=$(( ($(date +%s%N) - start) / 1000 ))
    printf '%s\t%s\t%s\n' "$label" "$objects" "$elapsed" | tee -a "$work/out/timing.tsv"
    metrics=$(sed -n '/^metrics/p' "$work/out/$label.tsv")
    printf '%s\t%s\n' "$label" "$metrics" | tee -a "$work/out/metrics.tsv"
}
measure same-volume-seeks 9
grep -q 'mounts=1.*switches=0.*seeks=9.*payload_bytes=36864' "$work/out/same-volume-seeks.tsv"

for n in 255 254 253 252; do
    for volume in V3 V1 V2; do
        run retrieve enqueue "$volume-opt$n" "$volume-key$n" "$volume-output$n" >/dev/null
    done
done
measure grouped-volume-switches 12
grep -q 'mounts=3.*switches=2.*seeks=3.*payload_bytes=49152' "$work/out/grouped-volume-switches.tsv"
run retrieve deliver V3-opt255 > "$work/out/delivery.tsv"
cmp "$payload" "$root/delivered/V3-output255.bin"

for n in 254 252 250 248 246 244 242 240 238; do
    run retrieve enqueue "gap$n" "V1-key$n" "gapout$n" >/dev/null
done
measure merged-gap-reads 9 --gap 4173
grep -q 'mounts=1.*switches=0.*seeks=1.*gap_bytes=33384.*payload_bytes=36864' "$work/out/merged-gap-reads.tsv"
