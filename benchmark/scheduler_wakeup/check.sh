#!/usr/bin/env bash
# Some experimental policies intentionally fail liveness tests. Preserve every exit code.
set -eu
root=${STUDY_ROOT:-build/wake-n-next}
if [ "$#" = 0 ]; then set -- hybrid pull poll event scout notify; fi
for mode in "$@"; do
    dir=$root/$mode
    code=0
    timeout -k 2 25 "$dir/tests" --gtest_color=no > "$dir/gtest.log" 2>&1 || code=$?
    echo "$mode suite exit=$code"
    grep -E '^\[  (PASSED|FAILED)  ?\]|: Failure' "$dir/gtest.log" || :
    code=0
    timeout -k 2 15 "$dir/tests" --gtest_color=no --gtest_repeat=300 \
        --gtest_filter=SchedulerExceptionsTest.AffinityJobCaughtExceptionWorkerRemainsHealthy > "$dir/affinity.log" 2>&1 || code=$?
    echo "$mode affinity exit=$code runs=$(grep -c '^\[ RUN' "$dir/affinity.log") migrations=$(grep -c 'Affinity worker changed' "$dir/affinity.log")"
done
