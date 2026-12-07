#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="${PYTHON:-$ROOT_DIR/.venv/bin/python}"
SAMPLE="${1:-$ROOT_DIR/data/sample_listen-2021-12-01_2Mlines.log}"
RUN_DIR="${RUN_DIR:-$ROOT_DIR/work/bench}"
SYNTHETIC_LINES="${SYNTHETIC_LINES:-30000000}"

if [[ ! -f "$SAMPLE" ]]; then
    echo "Sample not found: $SAMPLE" >&2
    exit 1
fi

rm -rf "$RUN_DIR"
mkdir -p "$RUN_DIR/input"
cp "$SAMPLE" "$RUN_DIR/input/listen-20211201.log"

run_timed() {
    local label="$1"
    shift
    if [[ "$(uname -s)" == "Darwin" ]]; then
        /usr/bin/time -l "$@"
    else
        /usr/bin/time -v "$@"
    fi
    echo "Completed benchmark: $label" >&2
}

run_timed "real sample" "$PYTHON" -m deezer_top50 \
    --date 20211201 \
    --input-dir "$RUN_DIR/input" \
    --work-dir "$RUN_DIR/work-sample" \
    --output-dir "$RUN_DIR/output-sample" \
    --skip-users

SYNTHETIC_LOG="$RUN_DIR/synthetic/listen-20211201.log"
mkdir -p "$(dirname "$SYNTHETIC_LOG")"
"$PYTHON" "$ROOT_DIR/scripts/gen_synthetic.py" "$SYNTHETIC_LOG" \
    --lines "$SYNTHETIC_LINES" \
    --seed 42 \
    --corrupt-every 1000000

run_timed "${SYNTHETIC_LINES}-line synthetic" "$PYTHON" -m deezer_top50 \
    --date 20211201 \
    --input-dir "$(dirname "$SYNTHETIC_LOG")" \
    --work-dir "$RUN_DIR/work-synthetic" \
    --output-dir "$RUN_DIR/output-synthetic" \
    --skip-users
