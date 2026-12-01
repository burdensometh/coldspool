#!/usr/bin/env bash
# Generate v1 states using the native writer, then reopen a fresh copy.
set -euo pipefail
bin=${1:?coldspool executable required}
work=${2:?new work directory required}
mkdir "$work"
mkdir "$work/in" "$work/out"
root="$work/writer"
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

printf 'sealed data\n' > "$work/in/complete"
printf 'committed on second cartridge\n' > "$work/in/confirmed"
printf 'written, never committed\n' > "$work/in/tail"
run init --capacity 131072
run volume create VC1
run volume use VC1
run archive VC1 seed --at 1700000000 "complete=$work/in/complete"
run volume roll VC1 VC2
run archive VC2 prefix --at 1700000001 --tier bulk "confirmed=$work/in/confirmed"
expect 75 --stop append-body archive VC2 lost --at 1700000002 "tail=$work/in/tail"
run retrieve enqueue pending-request complete output-a --tier rush
run retrieve enqueue resume-stage complete output-b
expect 75 --stop stage-receipt retrieve run --limit 1
run repair inventory | tee "$work/out/before-reopen.tsv"
grep -q 'tail_frames=1' "$work/out/before-reopen.tsv"
grep -q 'outstanding.*pending-request' "$work/out/before-reopen.tsv"
grep -q 'outstanding.*resume-stage' "$work/out/before-reopen.tsv"
expect 1 catalog get tail

cp -a "$root" "$work/out/native-v1"
# The native v1 fixture predates the derived auxiliary index; drop it so the reader proves it can
# re-establish the state it needs from confirmed media bytes alone.
rm -rf "$work/out/native-v1/.aux"
cp -a "$work/out/native-v1" "$work/reader"
root="$work/reader"
run config
run catalog get complete
run archive-receipt VC2 prefix
expect 1 archive-receipt VC2 lost
run volume inspect VC2
run retrieve run --trace
run retrieve deliver pending-request
run retrieve deliver resume-stage
cmp "$work/in/complete" "$root/delivered/output-a.bin"
cmp "$work/in/complete" "$root/delivered/output-b.bin"
run repair trim VC2
run volume seal VC2
run retrieve enqueue confirmed-request confirmed output-c
run retrieve run --trace
run retrieve deliver confirmed-request
cmp "$work/in/confirmed" "$root/delivered/output-c.bin"
run repair verify VC1
run repair verify VC2
cp -a "$root" "$work/out/reopened-v1"
cp -a "$work/in" "$work/out/input"
(cd "$work/out" && find native-v1 reopened-v1 input -type f -print0 | sort -z | xargs -0 sha256sum) \
    | tee "$work/out/FIXTURES.SHA256"
