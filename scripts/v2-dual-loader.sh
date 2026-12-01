#!/usr/bin/env bash
# Grow a v1 single-loader archive into a two-loader fleet, then reopen a copy.
# The failed migration must leave the old layout openable and the queue intact.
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

printf 'first cartridge bytes\n' > "$work/in/alpha"
printf 'second cartridge bytes\n' > "$work/in/beta"

run init --capacity 131072
run volume create VC1
run volume use VC1
run archive VC1 seed --at 1700000000 "alpha=$work/in/alpha"
run volume roll VC1 VC2
run archive VC2 seed --at 1700000001 --tier rush "beta=$work/in/beta"
run volume seal VC2
run retrieve enqueue alpha-job alpha output-a --tier bulk
run retrieve enqueue beta-job beta output-b --tier rush
# A second read of the first volume keeps a pending group for each loader later.
run retrieve enqueue alpha-again alpha output-a2 --tier bulk

# Legacy v1 archive: no v2 snapshot, one default loader from config.v1.
test ! -e "$root/retrieve/loaders.v2"
run drive list | tee "$work/out/legacy-loaders.tsv"
grep -q $'loader\tdefault\tdrive-0' "$work/out/legacy-loaders.tsv"

# A controlled stop before publication keeps the old layout fully openable.
expect 75 --stop loader-publish drive add drive-1
test ! -e "$root/retrieve/loaders.v2"
run config | tee "$work/out/config-after-failure.tsv"
grep -q 'drive=drive-0' "$work/out/config-after-failure.tsv"
# The legacy layout still serves pending requests through the default loader.
run retrieve run --trace --limit 1 | tee "$work/out/legacy-run.tsv"
grep -q 'drive=drive-0' "$work/out/legacy-run.tsv"
run retrieve deliver beta-job
cmp "$work/in/beta" "$root/delivered/output-b.bin"

# Retry in a fresh process, then prove both loaders serve distinct volumes.
run drive add drive-1
test -e "$root/retrieve/loaders.v2"
# A fresh rush request on VC2 joins the pending bulk VC1 group, one per loader.
run retrieve enqueue beta-again beta output-b2 --tier rush
run drive list | tee "$work/out/fleet.tsv"
grep -q $'loader\tdefault\tdrive-0' "$work/out/fleet.tsv"
grep -q $'loader\tadded\tdrive-1' "$work/out/fleet.tsv"
run retrieve plan | tee "$work/out/fleet-plan.tsv"
grep -q $'loader\tdrive-0' "$work/out/fleet-plan.tsv"
grep -q $'loader\tdrive-1' "$work/out/fleet-plan.tsv"
run retrieve run --trace | tee "$work/out/fleet-run.tsv"
grep -q 'mount	drive=drive-0	VC2' "$work/out/fleet-run.tsv"
grep -q 'mount	drive=drive-1	VC1' "$work/out/fleet-run.tsv"
run retrieve deliver beta-again
run retrieve deliver alpha-again
cmp "$work/in/beta" "$root/delivered/output-b2.bin"
cmp "$work/in/alpha" "$root/delivered/output-a2.bin"

# Reopen the copied fleet in fresh native processes; tickets and fleet persist.
cp -a "$root" "$work/reader"
root="$work/reader"
run drive list
run retrieve list
run repair audit
run repair verify VC1
run repair verify VC2
