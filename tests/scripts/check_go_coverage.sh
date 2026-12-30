#!/usr/bin/env bash
# Enforce per-package Go statement coverage gates.
# Storage needs FLOWFORGE_TEST_POSTGRES_DSN pointing at a reachable
# PostgreSQL to pass its gate (the WAL half runs everywhere); CI provisions
# a postgres service for this.
set -euo pipefail

cd "$(dirname "$0")/../../engine"

profile="$(mktemp)"
output="$(mktemp)"
trap 'rm -f "$profile" "$output"' EXIT

go test -covermode=atomic -coverprofile="$profile" ./... >"$output" 2>&1 || {
  cat "$output"
  exit 1
}
cat "$output"

fail=0
check() {
  local pkg="$1"
  local min="$2"
  local pct
  pct="$(grep -E "internal/${pkg}[[:space:]]" "$output" | grep -oE 'coverage: [0-9.]+%' | tail -1 | sed -E 's/coverage: ([0-9.]+)%/\1/')"
  if [ -z "$pct" ]; then
    echo "ERROR: no coverage reported for internal/${pkg}" >&2
    fail=1
    return
  fi
  # Integer-safe comparison on tenths of a percent (e.g. 85.3 -> 853).
  local pct_tenths min_tenths
  pct_tenths="$(echo "$pct" | awk -F. '{printf "%d", ($1*10) + (substr($2"0",1,1))}')"
  min_tenths=$((min * 10))
  if [ "$pct_tenths" -lt "$min_tenths" ]; then
    echo "ERROR: internal/${pkg} coverage ${pct}% is below gate ${min}%" >&2
    fail=1
  else
    echo "OK: internal/${pkg} coverage ${pct}% >= ${min}%"
  fi
}

check api 85
check storage 85
check scheduler 85
check cache 85

exit "$fail"
