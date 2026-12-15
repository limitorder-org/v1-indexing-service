#!/usr/bin/env bash
# Regenerates .sqlx/, the offline data of the compile-time checked queries (CONTRIBUTING.md R32), against a temporary
# database migrated with migrations/, then drops it. With --check it only verifies that .sqlx/ is current (the gate,
# scripts/check.sh). The admin connection is OLOBOOK_TEST_PG_URL (default postgres://localhost/postgres); the
# temporary database is named olobook_test_sqlx_<pid>, and nothing else is touched.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

admin=${OLOBOOK_TEST_PG_URL:-postgres://localhost/postgres}
name=olobook_test_sqlx_$$
base=${admin%/*}
url=$base/$name

psql "$admin" -q -v ON_ERROR_STOP=1 -c "CREATE DATABASE $name" > /dev/null
trap 'psql "$admin" -q -c "DROP DATABASE IF EXISTS $name WITH (FORCE)" > /dev/null 2>&1 || true' EXIT
DATABASE_URL=$url cargo sqlx migrate run --source migrations > /dev/null
DATABASE_URL=$url SQLX_OFFLINE=false cargo sqlx prepare ${1:+"$1"} -- --all-targets --all-features --locked
