#!/usr/bin/env bash
# The provider probe of docs/VERIFICATION.md 7: asks each provider of a chain, read-only and with the key its deployment
# uses, what the live mode's reads rest on, whenever a provider changes. Never part of scripts/check.sh: it reaches the
# providers (CONTRIBUTING.md R28).
#
#   tools/probe/run.sh <deployment>    # a probe deployment of tools/deployments.toml (or of OLOBOOK_DEPLOYMENTS's file)
#
# It asks for each provider's rpc_http and rpc_ws URLs, in rpc_http's order, with a hidden prompt: the URLs, which hold
# the providers' keys, reach neither the screen, the shell's history nor a command line, only the probe's environment.
# An empty rpc_http URL ends the list; an empty rpc_ws URL is a provider without a WebSocket. The report goes to
# stdout, the prompts and the progress to stderr; it exits 0 when no check failed, 1 when one did (behind `| tee`,
# with pipefail set; the report's last line says it too). tools/probe/README.md says how to read it.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
if [ -z "${1:-}" ]; then
  echo "usage: $0 <a probe deployment of tools/deployments.toml>" >&2
  exit 2
fi
cargo build --locked --example probe
# the binary where cargo built it, CARGO_TARGET_DIR or not, found before any URL is asked for
probe=$(cargo metadata --locked --format-version 1 --no-deps \
  | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')/debug/examples/probe
if [ ! -x "$probe" ]; then
  echo "probe: no binary at $probe" >&2
  exit 2
fi
export OLOBOOK_PROBE_CHAIN=$1
# the deployment, before any URL is asked for
"$probe" --deployment
# no trace may print an export below, whatever the caller's shell options
{ set +x; } 2> /dev/null
# CONFIG.md 3.4: rpc_http holds 1 to 16 providers; none of the caller's environment is taken for one
for i in $(seq 0 15); do
  unset "OLOBOOK_PROBE_HTTP_$i" "OLOBOOK_PROBE_WS_$i"
done
for i in $(seq 0 15); do
  read -rs -p "provider $i: its rpc_http URL (empty to end): " http < /dev/tty
  echo >&2
  if [ -z "$http" ]; then
    break
  fi
  read -rs -p "provider $i: its rpc_ws URL (empty for none): " ws < /dev/tty
  echo >&2
  export "OLOBOOK_PROBE_HTTP_$i=$http" "OLOBOOK_PROBE_WS_$i=$ws"
done
unset http ws
if [ -z "${OLOBOOK_PROBE_HTTP_0:-}" ]; then
  echo "probe: no provider given" >&2
  exit 2
fi
"$probe"
