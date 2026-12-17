# v1-indexing-service

OloBook's indexing service. It follows each configured chain's OloBook and its periphery contracts through commercial
RPC providers, applies every log with `olobook-core` (from [v1-sdk](https://github.com/limitorder-org/v1-sdk), the one
implementation of the book's state machine that every SDK and the backend also run), commits the result to
PostgreSQL, and serves what a client cannot compute itself: a snapshot to start from, the event stream to follow it,
and what depends on history (trades, fills, a wallet's orders and history, rebates, Hosting, book balances).

Each release is a commit on `main` with a tag named for its version, such as `v0.11.0`; a release published again
with only its `v1-sdk` pin or its public text changed adds a build number, such as `v0.11.0+1`. Tags are never moved
or deleted, so every release, and the `v1-sdk` commit it pins, stays fetchable: build a release by its tag. What each
release changes is in [CHANGELOG.md](CHANGELOG.md). The repository takes no pull requests and has no issue tracker.

## The design

The design is in [`docs/`](docs/README.md), and the code follows it; start with
[ARCHITECTURE.md](docs/ARCHITECTURE.md).

Comments, tests and documents cite their sources by short names. A document named with its section (`SYNC.md 6.2`,
`EVENTS 7.4`) is that file of `docs/`. OLO_INDEXING, or OI, is `docs/OLO_INDEXING.md` of
[v1-periphery](https://github.com/limitorder-org/v1-periphery); OLO_ROUTER, BROKER_HOSTING and a contract named alone
(Broker, BrokerFactory, FlipStrategy, OloRouter) are its other documents and sources. TRANSACTIONS and BACKEND_API are
v1-sdk's `docs/spec/TRANSACTIONS.md` and `docs/spec/BACKEND_API.md`. The book's core is
[v1-core](https://github.com/limitorder-org/v1-core).

## Status

Every part of the design is implemented: the pipeline from the providers to PostgreSQL, the writer and its followers,
the API and the stream, snapshots, the operators' commands, the verification and the metrics. The acceptance
scenarios of [ACCEPTANCE.md](docs/ACCEPTANCE.md) pass. Every derived number of ALGORITHMS.md 6 to 11 is olobook-core's
derived layer's, computed from the served state and the history rows it reads.

## Building

```bash
cargo build --release --locked
```

The binary is `olobook-indexer`. `olobook-core` is a git dependency on `v1-sdk`, pinned to a commit in `Cargo.toml`.
The `Dockerfile` builds the service's image, without the test-only `fault-injection` feature (CONTRIBUTING.md R33).

## Running

```bash
olobook-indexer --config config.toml run
```

The configuration is one TOML document, from `--config` or the environment variable `OLOBOOK_CONFIG`
([CONFIG.md](docs/CONFIG.md)). Secrets are only ever `${NAME}` references to environment variables. The database
password comes from `PGPASSWORD`. Migrations run at start. The addresses of OloBook's contracts on each network are in
the developer documentation, and a contract's `start_block` is the block of its creation transaction (CONFIG.md 5). The
operators' commands (`unpause`, `resync-chain`, `drop-history-month`, `export-snapshot`, `retire-chain`) are subcommands
of the same binary (SYNC.md 7.4).

## The gate

```bash
scripts/check.sh
```

`scripts/check.sh` is the gate: run alone, it runs all of it. CI (`.github/workflows/check.yml`) runs its three parts
in jobs of their own (`--part static`, `--part release`, and `--part tests` in eight partitions of the acceptance
binary and two of the other binaries) and requires all of them through the job named `check`. It needs:

- the Rust toolchain of `rust-toolchain.toml` (1.100.0), which rustup installs on the first cargo call;
- cargo-nextest, cargo-deny, sqlx-cli 0.9.1 (with its `rustls` and `postgres` features) and python3;
- anvil (Foundry 1.8.5) on the `PATH`;
- a PostgreSQL server (16 or later) reachable at `OLOBOOK_TEST_PG_URL` (default `postgres://localhost/postgres`), with
  `max_connections` of at least 200: the suite holds up to 172 connections at once (`.config/nextest.toml`). Tests
  create and drop their own `olobook_test_*` databases and touch nothing else.

The script sets `OLOBOOK_REQUIRE_POSTGRES=1` and `OLOBOOK_REQUIRE_ANVIL=1`, so a missing tool fails the tests that
need it. No test reaches the internet. A full local run spends more time on scenario A's invariances than one test of
each would: their eight range tests run one at a time, each replaying the chain and making its own reference run.

The acceptance scenarios (`tests/acceptance/`, built with the test-only `fault-injection` feature) start the binary as
processes against a local anvil chain loaded with a frozen fixture, kill them at named points (`OLOBOOK_FAULT`,
`src/fault.rs`) and compare their databases with a reference run and with the expected files that
`tests/acceptance/expected/compute.py` computed from the specification. The attribution harness (`tests/attribution/`,
VERIFICATION.md 2) runs the real contracts on a frozen anvil chain and compares the service's rows with the truth of
generated transactions. `scripts/mutate.sh` runs the mutation table (`scripts/mutations.tsv`): each row changes one
line and names the tests that must catch it.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) holds the code rules (R1 to R33), each with what enforces it.

## Licence

MIT, copyright Limitorder Technology Pte. Ltd. ([LICENSE](LICENSE)).
