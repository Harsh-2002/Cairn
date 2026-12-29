#!/usr/bin/env bash
# Gate plaintext fast-io and smoke-test native HTTPS with the repository test certificate.
# A Linux fast-io build is required. Set REQUIRE_KTLS=1 to gate TLS 1.2 kTLS engagement.
# Usage: BIN=target/debug/cairn bash conformance/sendfile_keepalive.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
exec "${PY:-python3}" -B "$ROOT/conformance/sendfile_probe.py" keepalive "$ROOT"
