#!/usr/bin/env bash
# The fork test (docs/VERIFICATION.md 6): builds the service and the test, then runs them against an anvil fork of a
# mainnet. Never part of scripts/check.sh: it reaches a mainnet provider (CONTRIBUTING.md R28).
#
#   OLOBOOK_FORK_RPC_URL=<provider URL> tools/fork/run.sh <deployment>   # a fork deployment of tools/deployments.toml
#                                                                         # (or of OLOBOOK_DEPLOYMENTS's file)
#   tools/fork/run.sh acceptance     # the tool's own check: the acceptance chain on a local anvil, no provider
#
# The provider must serve the state of the fork block (archive, or the block recent enough). Its URL stays in the
# environment: the test forwards anvil's requests to it through a loopback proxy, and nothing writes or logs it. Optional: OLOBOOK_FORK_BLOCK (the
# fork block, default the provider's finalized block), OLOBOOK_TEST_PG_URL (the PostgreSQL server of the temporary
# databases, default postgres://localhost/postgres), OLOBOOK_FORK_OUT (the run's directory, default
# target/fork-runs/<chain>-<block>: the services' logs, run.txt, verify.txt, report.json). Needs anvil and cast
# (Foundry 1.8.5).
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
case "${1:-}" in
  "") echo "usage: $0 <a fork deployment of tools/deployments.toml|acceptance>" >&2; exit 2 ;;
  acceptance)
    # the tool's own check, with no provider: the acceptance chain on a local anvil is the upstream
    port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
    anvil --port "$port" --slots-in-an-epoch 2 --silent > /dev/null 2>&1 &
    upstream=$!
    trap 'kill "$upstream" 2> /dev/null || true' EXIT
    export OLOBOOK_FORK_RPC_URL=http://127.0.0.1:$port
    OLOBOOK_FORK_NEW_TOKEN=$(python3 -I tools/fork/acceptance.py "$OLOBOOK_FORK_RPC_URL" tests/acceptance/fixtures)
    export OLOBOOK_FORK_NEW_TOKEN
    OLOBOOK_FORK_BLOCK=$(cast block-number --rpc-url "$OLOBOOK_FORK_RPC_URL")
    export OLOBOOK_FORK_BLOCK
    ;;
  *)
    if [ -z "${OLOBOOK_FORK_RPC_URL:-}" ]; then
      echo "fork: set OLOBOOK_FORK_RPC_URL to the provider's URL" >&2
      exit 2
    fi
    ;;
esac
cargo build --locked --bin olobook-indexer --example fork
# the binary where cargo built it, CARGO_TARGET_DIR or not
target=$(cargo metadata --locked --format-version 1 --no-deps \
  | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
"$target/debug/examples/fork" "$1"
