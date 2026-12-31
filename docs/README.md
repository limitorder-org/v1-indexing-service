# v1-indexing-service design

The design of the OloBook data layer and the services around it. These documents are the source of truth for
`v1-indexing-service` and for the Rust core and SDK in `v1-sdk`, whose `docs/spec/` holds the backend's own
specification (TRANSACTIONS.md, BACKEND_API.md). How a deployment is hosted is the deployer's choice, and no part of
this design.

| Document | What it settles |
| --- | --- |
| [ARCHITECTURE.md](ARCHITECTURE.md) | The repos and what each owns, the data flow, the two SDK modes, the code layout, the tech stack, and every decision with its reason |
| [EVENTS.md](EVENTS.md) | Every log the service reads: the fetch filters, decoding, validation, state changes, rows written, touched accounts, the transaction epilogue and block prologue |
| [SCHEMA.md](SCHEMA.md) | The PostgreSQL schema: every table, column, type, constraint and index, partitions, the batch write and the rollback |
| [SYNC.md](SYNC.md) | Processes and roles, fetching, RPC agreement, finality and reorgs, balance reads, commits, the follower, start, shutdown, operations, metrics; the live mode at the head: the writer's instructions, the head trigger, the per-block fetch, the rollback handler |
| [STATE.md](STATE.md) | The in-memory types, windows, queue order and crossing classes, undo records, loading at a start, the snapshot format, state hashes, verification |
| [ALGORITHMS.md](ALGORITHMS.md) | Every derived number, defined exactly: who computes it, its arithmetic and rounding |
| [API.md](API.md) | The indexing service's API: conventions, every endpoint's parameters and fields, the event stream protocol |
| [CONFIG.md](CONFIG.md) | Every configuration key with its type, default and range; the client settings; how a deployment of the contracts is configured |
| [VERIFICATION.md](VERIFICATION.md) | How the fund attribution is checked before and after release: the contract assumptions, the fuzzing harness and its scenarios, the full-history replay of a rebuild, metrics; the fork test, the providers' probe and the random test of the two paths to a block |
| [ACCEPTANCE.md](ACCEPTANCE.md) | Seven acceptance scenarios with results that follow from the other documents (lifecycle replay, reorg of a reused position, import and restart, takeover between commit and publish, the live mode, a planned handover, several routers and factories), and the rule for freezing the schema and wire formats |

Reading order for an implementer: ARCHITECTURE, EVENTS, SCHEMA, STATE, SYNC, ALGORITHMS, API, CONFIG, VERIFICATION,
ACCEPTANCE. The key words MUST, MUST NOT and MAY are normative in all of them.

## Upstream references

| Reference | Where | Role here |
| --- | --- | --- |
| OLO_INDEXING.md (OI) | v1-periphery `docs/OLO_INDEXING.md` | The normative event and state-machine spec of the book. Where this design and it differ on book semantics, OLO_INDEXING wins. Cited as `OI` with its section |
| The periphery's other specifications and sources | v1-periphery: `docs/OLO_ROUTER.md`, `docs/BROKER_HOSTING.md`, `docs/OLO_UNCROSS.md`, and the contracts under `src/` | The router, the Broker and its clones, FlipStrategy. BROKER_HOSTING and OLO_ROUTER are cited by their section titles |
| The product's definition of each derived number | the app, as it computes and shows each number | ALGORITHMS.md's rules marked [product] |
| Core contracts | `v1-core` (`src/`), which the periphery pins as `lib/v1-core` (at `8ae05c4`) | The book itself. Every configured book runs v1-core `8ae05c4`'s code |

**Precedence for derived numbers**: the product's definition first; OLO_INDEXING for everything about book state.

## Status

The code follows every section of these documents. The comment of `migrations/0002_tail_blocks_input_digest.sql`
describes the column, which migration `0004` drops, as it was when the migration was written, and stays so: sqlx checks
every applied migration against its checksum, so a changed file would fail on every database that ran it.
