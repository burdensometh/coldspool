#!/usr/bin/env bash
# Migrate per-request v1 delivery receipts into the position-addressable v2 delivery log,
# then prove incremental replay and offline reconciliation on a reopened copy.
set -euo pipefail
bin=${1:?coldspool executable required}
work=${2:?new work directory required}
mkdir "$work"
mkdir "$work/in" "$work/out"
root="$work/archive"
run() {
    printf '+ coldspool %s\n' "$*"
    "$bin" --root "$root" "$@"
}

printf 'first object generation\n' > "$work/in/alpha"
printf 'second object\n' > "$work/in/bravo"

# Build a historical archive whose only delivery evidence is the v1 per-request receipts.
run init --capacity 131072
run volume create VC1
run volume use VC1
run archive VC1 seed --at 1700000000 "alpha=$work/in/alpha" "bravo=$work/in/bravo"
run volume seal VC1
run retrieve enqueue req-alpha alpha out-alpha --tier rush
run retrieve enqueue req-bravo bravo out-bravo
run retrieve run --trace
run retrieve deliver req-alpha
run retrieve deliver req-bravo
cmp "$work/in/alpha" "$root/delivered/out-alpha.bin"
cmp "$work/in/bravo" "$root/delivered/out-bravo.bin"

# Reset the v2 log to model an archive handed off before the upgrade existed.
rm -rf "$root/deliveries"
test ! -e "$root/deliveries/journal.v2"

# Controlled interruption: the first row is durable, the boundary write stops the process.
set +e
"$bin" --root "$root" --stop import-state delivery import > "$work/out/interrupt.out" 2>&1
rc=$?
set -e
test "$rc" -eq 75
grep -q 'controlled stop at import-state' "$work/out/interrupt.out"
printf 'expected-exit\t75\t%s\n' "$rc"

# A fresh process resumes from the confirmed boundary without renumbering anything.
run delivery status
run delivery import
run delivery import
run delivery status
run delivery log | tee "$work/out/journal.tsv"
test "$(grep -c '^delivery-record' "$work/out/journal.tsv")" -eq 2
grep -Eq 'position=1.*origin=legacy.*req-alpha' "$work/out/journal.tsv"
grep -Eq 'position=2.*origin=legacy.*req-bravo' "$work/out/journal.tsv"

# Incremental replay from a saved position is read-only and returns only newer records.
test "$(run delivery log --after 1 | grep -c '^delivery-record')" -eq 1

# Offline reconciliation against the catalog generation and the final delivered bytes.
run delivery reconcile

# A new delivery after the upgrade joins the same log at the next position, natively.
run volume create VC2
run volume roll VC1 VC2
printf 'first object generation two\n' > "$work/in/alpha-v2"
run archive VC2 next --at 1700000200 "alpha=$work/in/alpha-v2"
run volume seal VC2
run retrieve enqueue req-alpha-v2 alpha out-alpha-v2
run retrieve run --trace
run retrieve deliver req-alpha-v2
run delivery log --after 2 | tee "$work/out/native.tsv"
grep -Eq 'position=3.*origin=native.*req-alpha-v2' "$work/out/native.tsv"
cmp "$work/in/alpha-v2" "$root/delivered/out-alpha-v2.bin"

# Re-delivering an old request rewrites neither the output file nor the journal.
before=$(sha256sum "$root/delivered/out-alpha.bin" | cut -d' ' -f1)
run retrieve deliver req-alpha >/dev/null
after=$(sha256sum "$root/delivered/out-alpha.bin" | cut -d' ' -f1)
test "$before" = "$after"
test "$(run delivery log | grep -c '^delivery-record')" -eq 3

# Tampering with a delivered file is reported without touching any other state.
printf 'corrupted bytes' > "$root/delivered/out-bravo.bin"
set +e
run delivery reconcile > "$work/out/reconcile-bad.out" 2>&1
rc=$?
set -e
test "$rc" -eq 1
grep -q 'artifact-mismatch.*req-bravo' "$work/out/reconcile-bad.out"
printf 'reconcile-detected-tamper\texit=1\n'
