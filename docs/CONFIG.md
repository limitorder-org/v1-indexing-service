# Configuration

What a deployer sets. The indexing service reads one TOML document: a file, or the environment variable
`OLOBOOK_CONFIG` (section 1, "Source"). The client settings (section 4) are read by whatever computes the market
numbers: a backend's configuration uses the same names, an SDK takes them as options. TOML rather than YAML: it is the
Rust ecosystem's format, it has no implicit typing (YAML 1.1 reads an unquoted `0x…` address as an integer), and a
wrong field or type fails at start.

## 1. Rules

- **Source.** The document comes from exactly one place: the file `--config <path>` names, or the environment variable
  `OLOBOOK_CONFIG`, which holds the whole TOML text (so a container needs no file: its environment carries the
  document). Both given refuses the start; neither reads `config.toml` in the working directory. Every rule below
  holds for either source.
- **Version.** Not configuration: the environment variable `OLOBOOK_VERSION`, which the image sets, is the release the
  process reports (API.md 2.1). Unset, the process is `0.0.0-dev`; a value that is not a version (one that is not
  UTF-8 included) refuses the start, before the document is read.
- **Strict.** An unknown key, a wrong type or a value outside its range refuses the start with the key's path.
- **Environment.** Any string may contain `${NAME}`, replaced by the environment variable `NAME` at load; an unset
  variable refuses the start; `$${` writes a literal `${`. Values are never logged; RPC URLs appear in logs and metrics
  only as their index in `rpc_http` (a WebSocket URL of `rpc_ws` as its provider's, the same index).
- **Secrets** (RPC URLs with keys, the API key, a database URL that carries a password) are only ever referenced as
  `${NAME}` and injected by whatever runs the process (a container's environment from its secret store, for one).
  They are never written as literals, neither in a file nor in `OLOBOOK_CONFIG`, whose text is often
  less protected than a secret is.
- **A non-string value from the environment.** A key whose type is not a string (a boolean, an integer) MAY be given
  as a string that is exactly one `${NAME}` and nothing else: `publish = "${SNAPSHOT_PUBLISH}"`. The variable's value
  is then read as the key's type, strictly: a boolean is exactly `true` or `false`; an integer is ASCII decimal digits
  with no sign, no separator, no space and no leading zero (but `0` itself); then the key's range applies. A key of
  two types (`finality`) reads a value of decimal digits as its integer and any other as its string. Any other value
  refuses the start with the key's path and the variable's name, never its value. A string with more than the one
  `${NAME}` in such a key is a wrong type, as are arrays and tables given this way.
- **The database password** is best kept out of the config: leave it out of `database.url` and set the environment
  variable `PGPASSWORD`, which the PostgreSQL driver (sqlx) reads when the URL has none. A password that a managed
  rotation generates can hold characters reserved in a URL (`@`, `/`, `:`, `%`), which would have to be percent-encoded
  inside one. A URL that carries its own password (percent-encoded) is accepted too,
  for a deployment that prefers it. Only a URL with a password while `PGPASSWORD` is also set refuses the start: which
  of the two is meant is unknown.
- **No live reload.** A change takes effect at the next start. SYNC.md 7.9 says what a change of a deployment's
  optional sources (3.4) does.
- **Addresses** are checksummed or lowercase `0x` strings of 40 hex digits.

## 2. Example

```toml
[service]
instance = "main"                      # the advisory lock's name (SYNC.md 7.2)
listen = "0.0.0.0:8080"
advertise = "ecs"                      # how a follower reaches this process when it is the writer
api_key = "${API_KEY}"                 # optional
log = "info"
metrics = "0.0.0.0:9090"
events_window_secs = 3600
stop_delay_ms = 20000                  # SIGTERM: go on as before this long, then stop (SYNC.md 7.6)
handover_wait_ms = 5000                # the stop: hand over to a prepared follower (SYNC.md 7.8)
max_stream_connections = 1000
rate_per_sec = 0                       # 0: unlimited

[database]
url = "${DATABASE_URL}"                # without the password, which PGPASSWORD gives (section 1)
pool = 32
partitions_ahead = 2
statement_timeout_ms = 10000

[snapshots.export]                     # omit to export nothing
bucket = "my-olobook-snapshots"
kms_key = "${SNAPSHOT_KMS_KEY}"
at = "00:00Z"
stack = "r7-e1-a"
publish = true

[[chains]]
chain_id = 56
name = "bsc"
rpc_http = ["${BSC_RPC_1}", "${BSC_RPC_2}", "${BSC_RPC_3}"]
rpc_threshold = 2
max_head_age_secs = 30
max_head_lag_blocks = 20
quarantine_secs = 600
max_disagreement_secs = 60
rpc_ws = ["${BSC_WS_1}", "${BSC_WS_2}", ""]   # one per rpc_http entry; "" for a provider without one
finality = "finalized"
health_max_lag_blocks = 40
verify_every_blocks = 10000
snapshot_import = "none"
# the contracts beside the book (5): the last of a list is the current one
routers = ["0x2222222222222222222222222222222222222222", "0x5555555555555555555555555555555555555555"]
broker_factories = ["0x3333333333333333333333333333333333333333"]
flip_strategy_factories = [
  { address = "0x4444444444444444444444444444444444444444", broker_factory = "0x3333333333333333333333333333333333333333" },
]

  [chains.book]                        # the book and its deployment block (5)
  address = "0x1111111111111111111111111111111111111111"
  start_block = 1000000

  [chains.fetch]
  range_initial = 5000
  range_max = 100000
  concurrency = 4
  poll_ms = 300                        # the default on BSC (3.5)
```

## 3. Keys

### 3.1 `[service]`

| Key | Type | Default | Range | Meaning |
| --- | --- | --- | --- | --- |
| `instance` | string | `"default"` | 1 to 64 of `[a-z0-9-]` | names the advisory lock; two instances sharing a database must differ. Partitions belong to the whole database, so on a shared one `drop-history-month` is refused while the database holds a deployment this instance's config does not name, until `retire-chain` removes one that no instance names (SYNC.md 7.4) |
| `listen` | socket address | `"127.0.0.1:8080"` | | the API; private by default (API.md 1.9) |
| `advertise` | URL or `"ecs"` | `http://` + `listen` | http or https URL, or `"ecs"` | the base URL followers use to reach this process as the writer (SCHEMA.md 2.4). `"ecs"`: `http://<the task's private IPv4>:<listen port>`, the IPv4 read at start from the ECS task metadata endpoint (`$ECS_CONTAINER_METADATA_URI_V4/task`); a `listen` of `0.0.0.0` is not an address others can reach, so on ECS set `"ecs"` |
| `api_key` | string | none | 16 to 256 chars | requires `x-api-key` (API.md 1.9) |
| `log` | string | `"info"` | `error`, `warn`, `info`, `debug`, `trace`, or a `tracing` `EnvFilter` directive | |
| `metrics` | socket address | none | | Prometheus exporter (SYNC.md 9); none: off |
| `events_window_secs` | integer | 3,600 | 60 to 86,400 | the events window (STATE.md 4.2) |
| `takeover_grace_secs` | integer | 1,800 | 60 to 86,400 | how long a process taking over may load while `/v1/live` still answers `200` (SYNC.md 7.3, API.md 2.2) |
| `stop_delay_ms` | integer | 20,000 | 0 to 60,000 | how long a process goes on as before after its first `SIGTERM` or `SIGINT`, writing or following and serving the API, before it stops (SYNC.md 7.6); it claims no planned handover meanwhile (SYNC.md 7.8). Above the time the load balancer or service proxy in front of it goes on sending it requests after the signal, and above the time between the signals of processes stopped together. 0: it stops at the signal. `stop_delay_ms` + `handover_wait_ms` + a few seconds must be below the time a stopping process is given before it is killed (an orchestrator's stop timeout, commonly at most 120 s): with both at 60,000 they are not. The service does not know that time, so it does not check the sum |
| `handover_wait_ms` | integer | 5,000 | 0 to 60,000 | how long a writer that stops (`stop_delay_ms` after its `SIGTERM`) goes on writing while a follower prepares to take over, from its announcement to the successor's readiness (SYNC.md 7.8); 0: no planned handover, it stops as soon as `stop_delay_ms` has passed (SYNC.md 7.6). Above about 3,000 for a deployment that cannot be prepared to leave the others prepared (SYNC.md 7.8 step 3); a successor abandons `handover_wait_ms` + 60 s after its claim. For its sum with `stop_delay_ms`, see there |
| `max_stream_connections` | integer | 1,000 | 1 to 100,000 | per process |
| `rate_per_sec` | integer | 0 | 0 to 100,000 | requests per second per key or IP; 0: unlimited |

### 3.2 `[database]`

| Key | Type | Default | Range | Meaning |
| --- | --- | --- | --- | --- |
| `url` | string | required | a `postgres://` URL | PostgreSQL 16 or later only. The password: `PGPASSWORD`, recommended, or in the URL, not both (section 1) |
| `pool` | integer | 32 | 4 to 512 | connections (the writer's batches use one per deployment, held by its task as long as it runs, SYNC.md 6.2; the rest serve the API); the advisory lock (SYNC.md 7.2) holds one more of its own, outside the pool |
| `partitions_ahead` | integer | 2 | 0 to 24 | months of partitions created ahead (SCHEMA.md 5) |
| `statement_timeout_ms` | integer | 10,000 | 100 to 600,000 | for API queries; batch commits have none |

### 3.3 `[snapshots.export]`

Omit the table to export nothing.

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `bucket` | string | required | the S3 bucket (credentials from the environment: the task role) |
| `kms_key` | string | required | the asymmetric KMS key (`ECC_NIST_P256`, `SIGN_VERIFY`) that signs manifests (STATE.md 8.5) |
| `at` | `"HH:MMZ"` | `"00:00Z"` | the daily export time, UTC (SYNC.md 8) |
| `max_attempts` | integer | 5 | how many times a day's export is tried before it raises an alert and waits for the next day (STATE.md 8.2) |
| `stack` | string | required | this stack's name, `[a-z0-9-]{1,32}`, new for every rebuild (SYNC.md 7.7); its snapshots live under it (STATE.md 8.2) |
| `publish` | boolean | false | whether this stack creates the published pointer `latest.json` of a deployment that has none (STATE.md 8.2, "Publishing"): true on the stack that serves, false on a rebuild's new one; a rebuild's switch writes it for each stack's next start, with no redeploy (SYNC.md 7.7 step 4). A stack moves a pointer that names its own manifest whatever this says, and never another stack's: `publish-stack` hands it over |

### 3.4 `[[chains]]`

One table per deployment. `(chain_id, book.address)` MUST be unique in the configuration.

| Key | Type | Default | Range | Meaning |
| --- | --- | --- | --- | --- |
| `chain_id` | integer | required | ≥ 1 | checked against every provider's `eth_chainId` |
| `name` | string | required | `[a-z0-9-]` | logs and metrics only |
| `rpc_http` | array of URLs | required | 1 to 16 | providers in priority order; for production each from a different company (two resellers of one backend count as one), each probed before it is configured (VERIFICATION.md 7); each MUST keep full block and receipt history from `book.start_block` (not an archive node) |
| `rpc_threshold` | integer | 1 | 1 to `len(rpc_http)` | SYNC.md 3.1; production: 2 with at least 3 providers, so one can fail |
| `max_head_age_secs` | integer | 30 | 1 to 3,600 | SYNC.md 3.2 |
| `max_head_lag_blocks` | integer | by chain (3.5) | 1 to 10,000 | SYNC.md 3.2 |
| `quarantine_secs` | integer | 600 | 10 to 86,400 | SYNC.md 3.2 |
| `max_disagreement_secs` | integer | 60 | 1 to 3,600 | SYNC.md 3.6 |
| `rpc_ws` | array of strings | `[]` | empty, or as many entries as `rpc_http`, each a `ws` or `wss` URL or `""` | entry `i` is provider `i`'s WebSocket, `""` for a provider without one (SYNC.md 3.1). Its `newHeads` trigger the live mode (SYNC.md 10.3) and give a block's header (SYNC.md 10.4, "Pushed headers"); no other data comes from a WebSocket |
| `finality` | string or integer | `"finalized"` | `"finalized"`, `"safe"`, or a depth 1 to 10,000 | SYNC.md 3.4 |
| `health_max_lag_blocks` | integer | 40 | 1 to 1,000,000 | API.md 2.2 |
| `verify_every_blocks` | integer | 10,000 | 0 (off) to 10,000,000 | STATE.md 9.2 |
| `reconcile_in_backfill` | boolean | false | | read balances in backfill too and reconcile every batch (SYNC.md 5.4). Every provider of `rpc_http` MUST then serve `eth_call` at any block since `book.start_block` (archive state). For a diagnostic replay run by hand (VERIFICATION.md 3), not for production |
| `snapshot_import` | string | `"none"` | `"none"` or an https URL of a manifest: a stack's own `latest.json`, or the published pointer (STATE.md 8.2) | how a first start begins (SYNC.md 7.1); ignored once the deployment exists |
| `snapshot_pubkey` | string | required with a URL | a PEM `SubjectPublicKeyInfo` of a P-256 key | verifies the manifest (STATE.md 8.5) |
| `book.address`, `book.start_block` | address, integer | required | | the book and its deployment block; a later start block is allowed only with `snapshot_import` (the state is exact only from the deployment, OI 5.7). The start block counts when the deployment's row is written, at its first start and by `resync-chain`, and in the check of a snapshot's manifest before (SYNC.md 7.1, 7.4; STATE.md 8.3); from then on the stored one holds (SCHEMA.md 2.1), in `/v1/info` and in the manifests of its exports too |
| `routers`, `broker_factories` | arrays of addresses | `[]` | | optional sources (EVENTS.md 2): the routers and the BrokerFactories the deployment serves, the current one last (5) |
| `flip_strategy_factories` | array of tables of `address`, `broker_factory` | `[]` | | optional source: the FlipStrategyFactories, the current one last, each with the BrokerFactory whose clones it serves |
| `fetch.range_initial` | integer | 5,000 | 1 to `range_max` | SYNC.md 2.2 |
| `fetch.range_max` | integer | 100,000 | 1 to 1,000,000 | SYNC.md 2.2 |
| `fetch.concurrency` | integer | 4 | 1 to 64 | ranges fetched ahead in backfill (SYNC.md 2.1) |
| `fetch.poll_ms` | integer | by chain (3.5) | 100 to 60,000 | the head poll without a WebSocket; the live mode's head poll while no WebSocket is connected, or none has named a head since it was (SYNC.md 10.3) |
| `live.max_lag_blocks` | integer | by chain (3.5) | 1 to 100,000 | the live mode hands over to catch-up mode when the known head is more than this many blocks above the cursor (SYNC.md 10.1) |
| `live.queue_blocks` | integer | by chain (3.5) | 4 to 10,000 | the most block inputs that may wait to be applied; past it the live mode hands over to catch-up mode (SYNC.md 10.1, 10.2) |
| `live.ws_silence_ms` | integer | by chain (3.5) | 500 to 600,000 | a WebSocket that sends nothing for this long is reconnected (SYNC.md 10.3) |
| `live.finalized_poll_ms` | integer | by chain (3.5) | 500 to 600,000 | how often the live mode takes the finalized block (SYNC.md 3.4): with a `finality` tag by a read of `rpc_threshold` providers, with a depth without a request |
| `live.fetch_hedge_ms` | integer | 1,000 | 0 (off) to 60,000 | how long a read of the live mode's per-block fetch, or of the balances before one of its commits (SYNC.md 5.1), waits on its asks in flight before it also asks a provider that has named the block (SYNC.md 10.4, "Hedged asks"). 0 turns this trigger off, not the one an answer that lacks the block sets off. Set above the providers' usual answer time (`olobook_phase_seconds{phase="fetch"}`, and `phase="reads"` for the balances), so that a hedged ask is the exception (`olobook_fetch_hedges_total`) |
| `live.logs_bloom` | boolean | false | | a block's logs are asked for in the live mode only when its header's `logsBloom` may hold one of the contracts read and an event of its kind (SYNC.md 10.4, "The logs bloom"). Set for a chain only once its blooms are known to hold every log's emitter and topics; not worth it where blocks are full enough to fill the bloom (Ethereum). Its check of one block in 1,000 takes only blocks whose header was pushed: with `live.push_headers` off, no block whose logs are ruled out is checked |
| `live.push_headers` | boolean | true | | in the live mode, a block's header is taken from the providers' `newHeads` notifications, `rpc_threshold` of them alike and each proven by its hash, and read over HTTP only without them (SYNC.md 10.4, "Pushed headers"). `false` for a chain whose providers notify blocks that the chain may not keep, such as preconfirmations (VERIFICATION.md 7, "Canonical heads"). `live.push_empty_blocks`, its name up to v0.16, is read as it |

Two mistakes in these lists refuse the start: an address named twice, `book.address` included, and a `broker_factory`
that is not in `broker_factories`.

### 3.5 Defaults by chain

Keys whose default is "by chain" take it from the chain's `chain_id`: the block time sets how long a silence means a
dead connection, how often the finalized block can move, and how many blocks make a lag. A chain not listed takes the
Ethereum column. A key set in the config overrides its default.

| Key | BSC (56), BSC testnet (97) | Robinhood Chain (4663) | Base (8453) | Ethereum (1), Sepolia (11155111), any other chain |
| --- | --- | --- | --- | --- |
| `fetch.poll_ms` | 300 | 250 | 300 | 1,500 |
| `max_head_lag_blocks` | 20 | 100 | 50 | 20 |
| `live.max_lag_blocks` | 200 | 300 | 200 | 20 |
| `live.queue_blocks` | 64 | 512 | 256 | 64 |
| `live.ws_silence_ms` | 3,000 | 2,000 | 2,000 | 30,000 |
| `live.finalized_poll_ms` | 3,000 | 1,000 | 1,000 | 60,000 (Ethereum's finality moves once an epoch, 6.4 minutes) |

Robinhood Chain makes about 9.7 blocks a second (9.5 to 9.8 measured), about 830,000 a day, with no
second without one: a lag of 20 blocks is 2 s there, so its column counts about 10 s for a provider's lag behind the
others (`max_head_lag_blocks`), about 30 s for the live mode's (`live.max_lag_blocks`), and room for the inputs the live
mode takes at its entry (`live.queue_blocks`). The keys counted in seconds (`max_head_age_secs`, `quarantine_secs`,
`max_disagreement_secs`) keep their defaults.

**Finality on an Arbitrum Nitro chain** (Robinhood Chain). Its `safe` block is the latest whose batch is posted to
Ethereum in a block Ethereum's `safe` covers, its `finalized` block the latest whose batch's Ethereum block is
finalized (SYNC.md 3.4): when measured, they lagged the head by about 13.5 minutes (7,500 blocks) and 20 minutes
(11,300 blocks), and `finalized` moved by thousands of blocks at a time. With either tag the tail would be thousands of
blocks, each read by its hash and kept with its undo record (SYNC.md 2.3, 4.1); the verification would read the state
of a block older than many nodes keep (STATE.md 9.2: Robinhood Chain's public RPC keeps 5,000 to 8,000 blocks of
it); and two providers whose `finalized` moves a moment apart would differ by more than `max_head_lag_blocks`,
quarantining one (SYNC.md 3.2). The sequencer orders one chain, which reorganizes only if it loses messages not yet
posted to Ethereum, so a depth is configured instead:

- `finality = 64`, the integer (SYNC.md 3.4: `Fz` is the cursor less 64, about 7 s behind it): a reorg deeper than 64
  blocks pauses the deployment with `deep_reorg` until it is resynced (SYNC.md 4.4), never applied silently;
- `health_max_lag_blocks = 600`, about a minute (API.md 2.2);
- `verify_every_blocks = 40000`, about 70 minutes (STATE.md 9.2).

Base makes about 5 blocks a second (4.95 measured), about 430,000 a day: its column counts about 10 s
for a provider's lag (`max_head_lag_blocks`), about 40 s for the live mode's, well above what a catch-up round leaves
behind, its tail of 64 blocks read in four round trips (`live.max_lag_blocks`; SYNC.md 2.3), and up to 200 inputs
arriving out of order at the live mode's entry (`live.queue_blocks`).

**Finality on an OP Stack chain** (Base). Its `safe` block is the latest whose batch is posted to Ethereum, its
`finalized` block the latest whose batch's Ethereum block is finalized (SYNC.md 3.4): when measured, `safe` lagged the
head by 70 to 490 blocks (14 to 97 s), moving with each Ethereum block that carried a batch, and `finalized` by 5,500
to 7,600 blocks (18 to 25 minutes), moving about 1,900 blocks at a time, and one provider's `finalized` trailed the
others' by about 400 s. With `finalized` the tail would be thousands of blocks, each read by its hash and kept with its
undo record (SYNC.md 2.3, 4.1), the verification's block 5,500 blocks or more back, and that provider's `Fz` more than
`max_head_lag_blocks` below the others', quarantining it (SYNC.md 3.2); with `safe`, two providers reading it a moment
apart differ by tens of blocks, and a lag of 490 blocks leaves more behind than `live.max_lag_blocks`. The sequencer
orders one chain, which reorganizes only if it fails or its batches miss Ethereum's sequencing window, so a depth is
configured instead:

- `finality = 64`, the integer, about 13 s: a deeper reorg pauses the deployment with `deep_reorg` until it is
  resynced (SYNC.md 4.4), never applied silently;
- `health_max_lag_blocks = 300`, about a minute (API.md 2.2);
- `verify_every_blocks = 20000`, about 67 minutes (STATE.md 9.2).

## 4. Client settings

Read by whatever computes market numbers (a backend's `[market]` table, a thick SDK's options), not by the indexing
service:

```toml
[market]
usd_band_bps = 200
usd_depth_floor_usd = 1000
include_proprietary = false

[[market.chains]]
chain_id = 56
stablecoins = [
  "0x55d398326f99059ff775485246999027b3197955",   # USDT (BSC-USD), 18 decimals
  "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d",   # USDC, 18 decimals
]
token_list = "https://…/tokenlists/56.json"
```

| Key | Type | Default | Range | Meaning |
| --- | --- | --- | --- | --- |
| `usd_band_bps` | integer | 200 | 1 to 10,000 | the band around a candidate's mid within which its depth counts (ALGORITHMS.md 4) |
| `usd_depth_floor_usd` | integer | 1,000 | 0 to 10^12 | the least depth (the smaller side, in USD) a market needs to give a USD price |
| `include_proprietary` | boolean | false | | whether market reads include proprietary markets when a request does not say |
| `chains[].stablecoins` | array of addresses | 4.1 | | tokens worth exactly 1 USD, by address (never by symbol: anyone can deploy a token named USDT) |
| `chains[].token_list` | URL | none | | logos, labels and verified flags (Uniswap token list format) |

### 4.1 Default stablecoins

| Chain | Tokens |
| --- | --- |
| BSC (56) | USDT `0x55d398326f99059ff775485246999027b3197955`, USDC `0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d` (both 18 decimals) |
| Ethereum (1) | USDC `0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48`, USDT `0xdac17f958d2ee523a2206206994597c13d831ec7` (both 6 decimals) |
| Robinhood Chain (4663) | USDG `0x5fc5360D0400a0Fd4f2af552ADD042D716F1d168` (6 decimals), Paxos's Global Dollar |
| Base (8453) | USDC `0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913` (6 decimals) |

Base's list is USDC alone and Robinhood Chain's USDG alone, the quotes of their markets. These are the defaults of the
mainnets; a testnet has no built-in list here, so a deployment on one names its test stablecoins in
`chains[].stablecoins`.

## 5. Known deployments

The addresses of the books, routers and factories on each network are listed in the developer documentation:
[Smart contracts](https://docs.limitorder.org/developers/overview/smart-contracts) and
[Supported networks](https://docs.limitorder.org/resources/supported-networks). A deployment's `[[chains]]` table (3.4)
takes them as follows.

- **The book**: its address and its deployment block, that of its creation transaction, as an explorer shows it. The
  book's settings at its birth are logged in that block, so the book never starts later, but from a snapshot
  (`snapshot_import`, 3.4). Its extension, OloBookExt, runs by the book's fallback and logs nothing of its own: it is
  not configured.
- **The optional sources** (`routers`, `broker_factories`, `flip_strategy_factories`): every router, BrokerFactory and
  FlipStrategyFactory the deployment serves, old and new.
- **The current ones**, which new builds use, are the last router, the last BrokerFactory, and the last
  FlipStrategyFactory that serves that BrokerFactory. A clone of an older BrokerFactory gets a new strategy from the
  last FlipStrategyFactory that serves its own.
- **A factory that is not listed.** Its clones and strategies stay on chain, unregistered: none of their own logs or the
  factory's is read, and their book activity is applied like any account's, attributed to the clone itself (EVENTS.md
  1.4).
- **What a listed contract keeps.** The rules of EVENTS.md hold for a contract that keeps VERIFICATION.md 1, "What a
  listed contract keeps"; one that does not MUST NOT be listed. Earlier builds of FlipStrategy do not: they log other
  things under the same `Flipped` topic 0, and other `PolicySet` fields, than those of EVENTS.md 3.5.
- **No Uncross source.** In the core of v1-core `8ae05c4` an uncross is the caller's own multicall (EVENTS.md 3.3), so
  no deployment has an Uncross source.
- **One address, different contracts.** The address of a contract made with CREATE follows the deployer's nonce on each
  chain, so one address can name different contracts on different chains. A chain's table takes its addresses from that
  chain's own list, by chain id.

### 5.1 Adding a contract

A router or factory is added to a running deployment by configuration alone, with no replay, when it is listed before it
is deployed (SYNC.md 7.9):

1. **Compute its address.** The address of a contract made with CREATE2 follows from the deployer, the salt and the init
   code. Take it from the tool that deploys the contract, never typed: a wallet's address has no code either, and would
   be listed.
2. **List it before the current one,** and start the service's processes on that configuration.
3. **Wait** until `/v1/info` lists the address (API.md 2.1), the block that listed it is final, and no process of the
   earlier configuration runs: one that rolled that block back would not list the address again. Then, where snapshots
   are exported, export one (`export-snapshot`, SYNC.md 7.4), which lists the address: a chain started from an older one
   asks for it when it has code already, and refuses it.
4. **Deploy** the contract, and check its code.
5. **Tell the clients** that check a transaction's target against addresses of their own to add it.
6. **Move it to the last place** of its list: from the next start on it is the current one.

An address that has code when the deployment first asks for it is refused. When a snapshot lists it, import that one:
`resync-chain --snapshot` (SYNC.md 7.4). Otherwise deploy the same code under another salt, and list that address first;
or, to serve the refused one after all, replay the chain with it configured: a new stack beside the running one, its
image the same (SYNC.md 7.7, "The rebuild path"), or `resync-chain --from-start`. During a `resync-chain` the
deployment's endpoints answer `503`.
