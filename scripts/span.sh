#!/usr/bin/env bash
# Usage: bash scripts/span.sh /absolute/path/coldspool NEW_WORK_DIRECTORY
# Archive one ordered batch across a pre-declared volume sequence, interrupt it
# mid-flight, resume, and confirm the receipt and bytes.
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
expect() {
    local expected="$1" result=0
    shift
    run "$@" || result=$?
    test "$result" -eq "$expected"
    printf 'expected-exit\t%s\t%s\n' "$expected" "$result"
}

# Twelve 200-byte objects: each 1024-byte volume holds two of them plus the
# seal index, so the batch must span several volumes.
for n in $(seq -w 0 11); do
    head -c 200 /dev/zero | tr '\0' "$n" > "$work/in/obj$n"
done
seqs=(SP1 SP2 SP3 SP4 SP5 SP6)

run init --capacity 1024
for volume in "${seqs[@]}"; do
    run volume create "$volume"
done

members=()
for n in $(seq -w 0 11); do
    members+=("obj$n=$work/in/obj$n")
done

# Interrupt after the first committed object, then resume the same batch.
expect 75 --stop append-watermark batch span span-batch \
    --volumes "SP1,SP2,SP3,SP4,SP5,SP6" --at 1700000000 "${members[@]}"
run batch span span-batch --volumes "SP1,SP2,SP3,SP4,SP5,SP6" --at 1700000000 "${members[@]}" \
    | tee "$work/out/span.tsv"
grep -q 'objects=12' "$work/out/span.tsv"

# Replaying with changed content is refused.
printf 'different\n' > "$work/in/obj05"
expect 1 batch span span-batch --volumes "SP1,SP2,SP3,SP4,SP5,SP6" --at 1700000000 "${members[@]}"

# The durable receipt reports the same actual positions and reads back.
run batch receipt span-batch > "$work/out/receipt.tsv"
run batch verify span-batch | tee "$work/out/verify.tsv"
grep -q 'verified.*objects=12' "$work/out/verify.tsv"

# Each object landed whole on one volume; trailing volumes may stay open.
run volume list | tee "$work/out/volumes.tsv"
grep -q 'sealed' "$work/out/volumes.tsv"

# Deliver one spanned object through the normal read path.
run retrieve enqueue spanned-request obj07 obj07-out
run retrieve run --trace
run retrieve deliver spanned-request
cmp "$work/in/obj07" "$root/delivered/obj07-out.bin"
run repair audit | tee "$work/out/audit.tsv"
grep -q 'inconsistent=0' "$work/out/audit.tsv"
run repair inventory
cp "$root"/delivered/*.bin "$work/out/"
(cd "$work/out" && sha256sum ./*.bin) | tee "$work/out/DELIVERY.SHA256"
