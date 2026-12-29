#!/usr/bin/env bash
# Signed, pooled plaintext HTTP/1.1 GET benchmark. Each scored GET must deliver its expected
# bytes; prefill and warm-up are outside the scored window. See docs/benchmarks.md.
#
# BIN=...-fastio BASELINE_BIN=...-base OBJ_SIZE=32MiB OBJECTS=16 DURATION=20s CONCURRENT=8 \
#   conformance/sendfile_bench.sh
#
# The optional baseline must be a build without fast-io. Python 3 only; no Warp download.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
exec "${PY:-python3}" -B "$ROOT/conformance/sendfile_probe.py" bench "$ROOT"
