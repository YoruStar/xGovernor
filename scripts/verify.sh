#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
cd "$REPO_ROOT"

echo "==> xGovernor: checking rustfmt"
cargo fmt --all --check

echo "==> xGovernor: running workspace tests"
cargo test --workspace -j "${CARGO_BUILD_JOBS:-2}"
