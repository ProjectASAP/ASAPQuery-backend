#!/bin/bash
# Build the paced feeder (ASAPQuery 5f0f00ab with campaign/paced-feeder-realistic.diff applied: label
# values, and the values of FEEDER_VALUES=zipf|realistic), this repository's data_plane and control_plane, and
# optionally ASAPQuery's query engine, and install the binaries into $BIN_DIR.
#   ASAPQ_BENCH, BIN_DIR   required (see eval/README.md)
#   ASAP_PLANNER_DIR       optional: also build the Planner's random-workload example
#   ASAPQUERY_ENGINE=1     also build ASAPQuery's query_engine_rust (the harness's asapquery arm)
set -euo pipefail
: "${ASAPQ_BENCH:?set ASAPQ_BENCH}" "${BIN_DIR:?set BIN_DIR}"
[ -n "${BENCH_ENV:-}" ] && [ -f "$BENCH_ENV" ] && source "$BENCH_ENV"
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$ASAPQ_BENCH/target}
mkdir -p "$BIN_DIR"
# campaign/paced-feeder-realistic.diff applies to this ASAPQuery commit only.
ASAPQUERY_COMMIT=5f0f00abf31e40a21ebc87a40ba0449796c63b06
have=$(git -C "$ASAPQ_BENCH/ASAPQuery" rev-parse HEAD)
[ "$have" = "$ASAPQUERY_COMMIT" ] || { echo "ASAPQuery is at $have, not $ASAPQUERY_COMMIT (see eval/README.md)" >&2; exit 1; }
set -x
FEEDER=$ASAPQ_BENCH/ASAPQuery/asap-tools/data-sources
DIFF=$ASAPQ_BENCH/campaign/paced-feeder-realistic.diff
# Applied once: a second run finds it applied (the reverse applies) and skips it; any other failure stops.
patch -p0 -R -s -f --dry-run -d "$FEEDER" < "$DIFF" >/dev/null 2>&1 || patch -p0 -N -s -d "$FEEDER" < "$DIFF"
(cd "$FEEDER/paced-feeder" && cargo build --release)
install -m 0755 "$CARGO_TARGET_DIR/release/paced_feeder" "$BIN_DIR/"
(cd "$ASAPQ_BENCH/backend" && cargo build --release -p control_plane -p data_plane)
install -m 0755 "$CARGO_TARGET_DIR/release/data_plane" "$CARGO_TARGET_DIR/release/control_plane" "$BIN_DIR/"
if [ "${ASAPQUERY_ENGINE:-0}" = 1 ]; then
  (cd "$ASAPQ_BENCH/ASAPQuery" && cargo build --release -p query_engine_rust --bin query_engine_rust)
  install -m 0755 "$CARGO_TARGET_DIR/release/query_engine_rust" "$BIN_DIR/"
fi
if [ -n "${ASAP_PLANNER_DIR:-}" ]; then
  (cd "$ASAP_PLANNER_DIR" && cargo build --release -p asap-planner --example asapquery_random_workload)
fi
echo BUILD_OK
