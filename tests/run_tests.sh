#!/usr/bin/env bash
set -u
BIN="${1:-./build/dag_scheduler}"
echo '=== SUCCESS CASE ==='
"$BIN" examples/success.yaml
success=$?
echo
echo '=== NAMED POSIX SEMAPHORE (capacity 1) ==='
"$BIN" examples/semaphore_limit.yaml
semaphore=$?
echo
echo '=== CYCLE VALIDATION (expected exit code 2) ==='
"$BIN" tests/invalid_cycle.yaml
cycle=$?
echo "Cycle test exit code: $cycle"
echo
echo '=== FAILURE / CANCELLATION (expected exit code 1) ==='
"$BIN" examples/failure.yaml
failure=$?
echo "Failure test exit code: $failure"
[[ $success -eq 0 && $semaphore -eq 0 && $cycle -eq 2 && $failure -eq 1 ]]
