# Acceptance

Seven scenarios exercise the paths where an implementation is most likely to read the design two ways:

- a full replay of factory and order lifecycles;
- a reused position caught in a reorg and a restart;
- a snapshot import followed by an immediate restart;
- a writer that stops between commit and publish;
- the live mode, block by block (SYNC.md 10);
- a planned handover from a writer stopped by `SIGTERM` to a follower that prepared (SYNC.md 7.6, 7.8);
- several routers, BrokerFactories and FlipStrategyFactories, listed while the service runs, and several strategies of
  one clone (SYNC.md 7.9).

Each scenario's expected results follow from the other documents alone. Section 9 makes them the gate before the
schema and the wire formats are frozen.

## 1. Method

**Chain.**

- A local anvil chain with the book of v1-core `8ae05c4` and an earlier build of the periphery's contracts
  (tests/acceptance/fixtures/README.md), deployed as on mainnet (CONFIG.md 5): the book, the router with WETH, the
  BrokerFactory and the FlipStrategyFactory (the setup of VERIFICATION.md 2).
- Three tokens: `BASE`, 18 decimals, `QUOTE`, 6 decimals, and the router's `WETH`, 18 decimals. All three log every
  Transfer and Approval, `WETH` as mainnet's WETH9 does (the periphery's `MockWETH` logs neither, so the chain does not
  use it). One market `M` of `BASE/QUOTE` has a non-zero fee and maker share.
- Actors: wallets `W1` (a maker) and `W2` (a taker), an owner `O`, and the deployer `D`, the book's owner.
- The deployment, before the scripts' steps, also lists two markets, WETH/QUOTE and BASE/WETH: the router reads WETH's
  registry id when it is built, and only a registered token can be deposited. `W1` and `W2` then fund their book
  accounts, so their own book calls move no token and log nothing but the book's log.
- The chain is frozen in `tests/acceptance/fixtures/` (its README): the deployment as anvil's dumped state, every
  scenario transaction, and what each logged. `tools/chain/generate.sh` made it once from the pinned commits, and
  `params.json` there is the only source of every actor, token, market, tick, amount and position. Its ticks and
  amounts make every rounding of the formulas act on a value with a fraction: a take's quote and fee, `feeDown` and the
  maker part, a fill's rebate, a bid's escrow and refund, a Hosting valuation of the base token, and a stored amount
  that drops digits (OI 1.2).
- The chain runs with a short finality lag (anvil's `--slots-in-an-epoch`), so blocks become final a few blocks behind
  the head and a tail exists.
- Multicall3's `aggregate3` is at Multicall3's address, as on the production chains, so the balance reads of SYNC.md
  5.1 work: anvil has no Multicall3, so the tests place there, after loading the fixture, the runtime code of
  `tools/chain/Aggregate3.sol` (the same ABI and semantics), frozen in the fixture's `multicall3.json`.
- A reorg is made with `anvil_reorg`, which replaces the newest blocks with blocks the script names.

**Service.** Every source is configured, with `rpc_http` set to the anvil node and `rpc_threshold = 1`, and
`service.stop_delay_ms = 0`, so that a process stops at its signal (SYNC.md 7.6), unless a run says otherwise. Faults
are injected through a test-only build feature, `fault-injection`, that no release image has. It adds hooks that kill
the process at a named point: `after_commit_before_publish` (SYNC.md 6.2, 6.3), `after_import` (STATE.md 8.3 step 5) and
`export_after_upload` (STATE.md 8.2, between steps 3 and 4).

In a `fault-injection` build, and only there, the snapshot export and import can use a local object store (a directory)
and a local P-256 signing key in place of S3 and KMS, and `snapshot_import` accepts an `http` URL on the loopback
address. The config names them as `snapshots.export.bucket = "file://<directory>"` and `kms_key = "file://<path>"`, a
P-256 key in PKCS#8 PEM; the directory keeps S3's conditional writes, tags and listings, and appends the key of every
object it writes (not its tags) and the writing process's id to `writes.log` at its root, so that a scenario counts the
writes and tells whose each is (5, D5). A release build has none of these: it is built without the feature, which
`scripts/check.sh` checks (CONTRIBUTING.md R33).

**Providers.** Scenarios A to D give the service one provider, and so do L1 and L2 of scenario L (6): there `rpc_ws`
names the anvil node's own WebSocket endpoint, with no proxy between. L9 gives it two, both the same anvil node, with
`rpc_threshold = 1`: `rpc_http` names its HTTP endpoint twice, and `rpc_ws` its WebSocket endpoint, provider 1's through
a **WebSocket fault proxy** (`tests/acceptance/support/ws_proxy.rs`). The proxy passes `eth_subscribe` notifications
through and, on the script's order and for its own provider alone, keeps every header of a named block back until told
to let it pass. L9 also puts the JSON-RPC proxy (`tests/acceptance/support/rpc_proxy.rs`) in front of provider 0's HTTP
endpoint: on the script's order, it holds every request, a batch included, for a given block, by its number or its logs
by its hash, until told to let them pass, or answers the first such request as a node without the block and holds the
later ones, or holds the balance reads of SYNC.md 5.1.

**Scripts.** Each scenario is a test in `tests/acceptance/`. It drives the chain, starts and kills processes, and
compares their results.

**Mining while a process reads the head.** Anvil (Foundry 1.8.5), asked for a read pinned by its head block's hash while
it mines the next block, can answer with the state after that next block; a read of any older block, the head's parent
included, gets that block's own state. A process in the live mode reads balances at its batch's last block (SYNC.md
5.1), the head, so a scenario mines block N + 1 only once every process that reads the head serves block N: otherwise a
balance read at N could see N + 1's transactions and report a reconciliation mismatch (SYNC.md 5.4) the chain never had.
An empty block leaves the state as it was, so it is mined without waiting; an `eth_call` at the head can then see its
block number and timestamp, which neither the balance reads nor the token metadata reads (SYNC.md 5.3) depend on.
`Stepwise` (`tests/acceptance/support/service.rs`) sends each step's transaction once every live process serves the
head; the random test (`live_random.rs`, VERIFICATION.md 8) mines each block once its follower serves the one before,
and the block it mines at once after a clone's creation holds only calls that move no balance. The fast chain
(`fast_chain.rs`) mines a block every 100 ms without waiting: it compares full hashes and the paths its blocks took, and
no balance read enters either (STATE.md 9.1).

**What "equal" means.**

| Compared | Equal when |
| --- | --- |
| State | The full hash (STATE.md 9.1) is equal, and so is the state's snapshot encoding (STATE.md 8.4, uncompressed: the `BookState` and the sections after it, with the carries read at that block), byte for byte but each token's `metadata_block`. The whole `DeploymentState` is not compared: its accounts' `balance` and `read_block` are a process's own reads (none after an import, SYNC.md 5.1), and neither hash nor snapshot holds them. A token's `metadata_block` is the head of the round that registered it in that run (SYNC.md 5.3), so a run made at another time holds another one; its metadata itself is compared, the fixture's tokens never changing theirs |
| Tables | Every table of SCHEMA.md 3 and 4, dumped in primary-key order (history tables in full-key order: `block_number`, `log_index`, then the table's sub-keys), is equal row for row, except `book_accounts.balance`, `book_accounts.read_block` and `tokens.metadata_block` (as for the state) and the columns a scenario lists |
| API | The responses of the listed endpoints are equal once `meta` is removed |

**The reference.** For every scenario, a **reference run** is a writer that replays the same chain from
`book.start_block` in one process with no fault. Its results are what the scenario's run must equal, except where the
scenario lists a difference.

**Fixtures are calibrated before they are frozen.** A scenario's log lists are those the pinned contracts emit on the
anvil chain: the receipts of a first run are checked against the tables here, and a difference is fixed here, not in
the service. Every request a scenario makes is checked against API.md (its required parameters included) before it is
used.

**Expected results.** Structural results are listed with each scenario: which records exist, their incarnations and
statuses, which rows exist, which answers the API gives. They are part of this document. Amounts and hashes follow
from EVENTS.md and ALGORITHMS.md formulas. They are worked out from the specification, by hand or by a second
implementation that shares no code with the service, into `tests/acceptance/expected/<scenario>.json`, and that file
is reviewed against the specification before the service is run against it. Two results need a keccak and the
canonical encoding, which that second implementation does not have: the full hash and the snapshot encoding (STATE.md
8.4, 9.1) are compared with the reference run, and olobook-core's own tests hold them to STATE.md 9.1. The book's own
state is compared with the chain itself: at each step's block, every market's `configOf`, every live position's
`orderWord` and every live slot's `batchOf` read from the chain equal the state's (STATE.md 9.2), so no other
implementation of the book is needed. A result the specification does not fix
uniquely is a defect of the specification: it is fixed there first, then here.

## 2. Scenario A: factory and order lifecycles, replayed in full

**Script.** One transaction a block, unless a step says otherwise:

| Step | Action | Logs |
| --- | --- | --- |
| A1 | list `M`, warming no positions | MarketListed (a listing that warms positions adds PoolWarmed; a configuration change, not a listing, logs MarketConfigSet) |
| A2 | `O` creates clone `C` and its FlipStrategy `S` in one transaction (`BrokerFactory.createWith`, one FlipStrategyFactory module with no policy, seating `S` with place, amend, cancel and claim on every market) | the strategy's Initialized, StrategyCreated, the clone's DelegateAdded, Initialized, BrokerCreated |
| A3 | `W1` places ask `a` at position `p` | Placed |
| A4 | `W2` takes part of `a` | Take |
| A5 | `W1` claims `a` | Claimed |
| A6 | `W2` takes the rest of `a` | Take |
| A7 | `W1` cancels `a` | Claimed, Cancelled |
| A8 | `W1` places ask `a'` at `p` | Placed |
| A9 | `W1` modifies `a'` to another tick | Modified |
| A10 | `O` deposits `QUOTE` through `C` (`depositToBook`) | Ops, Transfer (a multicall moves its tokens after it emits) |
| A11 | `C` posts batch slot 0 with four bids, indices 0 to 3, the lower two in lower decades of the grid (OI 1.2) | BatchUpdated (post) |
| A12 | `W2` takes part of index 0 | Take |
| A13 | `C` modifies index 0 to an ask (a continued modify that changes side) | BatchUpdated (modify) |
| A14 | `O` enables `S`'s policy (A2 seated `S`) | PolicySet |
| A15 | two transactions, each in its own block: `O` hosts pair `P` through `S` (`hostPairs`, from `C`'s account), its bid leg at position `q` and its ask leg at `q'`, both funded; `W2` takes all of the bid leg | Placed (bid), Placed (ask), PairSet; Take |
| A16 | `W2` swaps through the router, with a FLIPS hop that flips `P` (the bid leg's fills grow the resting ask leg) and takes all of that ask leg | Claimed, Modified, Flipped, Transfer (`W2` → book), Transfer (book → `W2`), Take |
| A17 | `O` withdraws `BASE` from `C` | Transfer, Withdraw, Withdrew |
| A18 | `C` posts batch slot 1: index 0 an ask at the tick of slot 0's best resting bid, indices 1 and 2 small bids, index 3 a bid above that tick | BatchUpdated (post) |
| A19 | `W2` takes indices 1 and 2 of slot 1 whole and part of index 3, in one take | Take |
| A20 | `C` claims indices 1 to 3 of slot 1 | BatchUpdated (claim) |
| A21 | `W1` flips `P` directly: the ask leg's fills (A16) go into the bid leg, empty since A16 claimed it | Claimed, Placed, Flipped |
| A22 | three transactions: `D` changes `M`'s fee (version 2); `W2` sells into `P`'s bid leg in version 1; `W1` flips `P` named by version 1's tag, which moves it into version 2 | MarketConfigSet; Take; Claimed, Cancelled (version 1), Placed (ask, version 2), Flipped, Placed (bid, version 2), PairSet |
| A23 | `O` cancels `P` (`cancelPairs`) | Cancelled (bid), Cancelled (ask), PairCancelled |
| A24 | `W1` trades across slot 1's crossing in version 1, buying from index 0's ask and selling to index 3's bid above it: a multicall of two TAKE ops alone, through its wallet | Take, Take, Transfer (book → `W1`) |
| A25 | `W2`'s multicall in its account: a TAKE with REST over `a'` (version 1), its rest a bid in version 2, then a PLACE of an ask in version 2 | Take, Placed, Ops |
| A26 | `C`'s Stream of one TAKE with AUTO: it buys all of A25's ask, the account's shortfall pulled from `O`'s wallet | Take, Transfer (`O` → book) |
| A27 | nine transactions (kept orders below minQuote, EVENTS.md 4.9): `W1` places two asks and `C` posts one; `W2` takes each down to an open below minQuote; `W1` modifies the first at its tick and open amount, then the second by a multicall MODIFY; `C` modifies its ask the same way | Placed; Placed; BatchUpdated (post); Take; Take; Take; Claimed, Modified; Ops; BatchUpdated (modify) |

**Expected.**

- **The prologue.** A2's logs are applied with `C` and `S` registered before their own Initialized and before `S`'s
  seat (EVENTS.md 2.1). No anomaly row exists.
- **Position `p`.** It has two records:
  - incarnation 1 (`a`) ends `cancelled` at A7's Cancelled. A7 is a cancel of a fully filled order: EVENTS.md 4.8 and
    1.8 "just claimed", whose settle row is A7's Claimed.
  - incarnation 2 (`a'`) is `filled`, with `modifications = 1`: A25's TAKE takes all of it.
  - `last_fill` of incarnation 1 is A6's fill; incarnation 2's is A25's.
- **Batch index 0.** One incarnation after A13 (a continued modify, EVENTS.md 4.12). Its side is ask.
  `proceeds_base_total` holds the A13 settle's proceeds as a bid, and `refunded_quote_total` the bid's refund (EVENTS.md
  1.7). The other two totals are 0.
- **`order_events`.** One row per settle and per change, with the kinds, seqs and `call_log_index` of EVENTS.md 4.13
  and 4.12. A7 gives a `claim` row and a `cancel` row with different log indices and one `call_log_index`, and so do
  A22's move of `P`'s bid leg (a `claim` and a `cancel` of an order still open) and A27's direct modify (a `claim` and
  a `modify`).
- **Router.** A16's router take has `flows_known = true`, `in_from = W2` and `out_to = W2` (EVENTS.md 7.3). Its swap row
  (ALGORITHMS.md 10.1) has both sides determined.
- **Broker.** A10's and A17's Transfers each give one `broker_transfers` row for `C` with `attributed = true`
  (EVENTS.md 7.4), and so does A26's pull: its Transfer follows the clone's Take, which settles after it (a Stream of
  TAKE ops alone logs no Ops, EVENTS.md 3.1.3). The flips of A16, A21 and A22 move no token between `O` and the book.
  `C`'s home market is `M` from A15, so A10's deposit is valued in A15's epilogue, and A17's `BASE` and A26's pull in
  their own, at `M`'s mid (ALGORITHMS.md 11.2). `unknown_transfers = 0`.
- **Pair `P`** (EVENTS.md 5.6; ALGORITHMS.md 11.4). A15 binds both legs' positions in version 1. A16 grows the ask leg
  by a modify; A21 rests the empty bid leg again, a round trip; A22's flip moves `P` into version 2, its ask leg grown
  from the bid's fills (`from_version` 1) and its bid leg rested again without growing, bound by the PairSet. A23
  retires `P`: it leaves `flip_pairs`, and `S` keeps its counts (`retired_flips` 3, `retired_round_trips` 1), so
  Hosting `flips` is 3 and `roundTrips` 1. The four bindings stay. Each `flips` row's `grown_by` is the leg's amount
  less its open before the flip, which is the ask's funded open for A16, and 0 for A21 (an empty leg) and A22 (the ask
  leg was empty in version 1). `P`'s `flip_pair_events` rows are three: `hosted` at A15 with both legs' funded amounts,
  `moved` at A22 with the two legs it rested in version 2, and `cancelled` at A23 with what each leg's cancel returned;
  none is `updated`, so `P`'s last update is null at every checkpoint.
- **Fills and flips** (API.md 3.3, 3.5, 5.2). The global fill feed with `flips=true`, read from the book's start block
  to its end, lists every fill the feed without it lists, and three flips, all of `P` and `O`: A16's of the ask leg,
  `paid` the bid leg's fills; A21's of the bid leg, `paid` the ask leg's; and A22's of the ask leg in version 2,
  `fromVersion` 1, `paid` the bid leg's in version 1. A page of one row at a time gives the same rows in log order,
  A16's flip before the fills of A16's take. After A15, `pair` is `P` for each fill of its legs, after A23's cancel
  too, and null for every other fill.
- **An order's pair** (EVENTS.md 5.6; API.md 3.1). Every record the pair logs of A15, A21 and A22 bound is of `P`,
  live or ended: its Order, its fills, and its `fill`, `claim` and `cancel` History rows name `P`. Every other record is
  of no pair.
- **Flip-pending** (ALGORITHMS.md 7.2, 7.3; API.md 3.1, 6.1, 6.7). `O`'s open orders, balances and pairs are read
  once the writer serves each of four steps' blocks. The expected file's `flipPending` gives, at each, the flip-pending
  legs, what a claim of each would pay, and the JIT order each shows (7.3 [product]; the API does not serve it, so it is
  compared with the derived layer's in process), and `pairs`, the live pairs of `O`'s strategies with their legs
  (EVENTS.md 5.6), each leg's stored amount, the pair's round trips, its hosting and its last update (ALGORITHMS.md
  11.4, 11.5), which the pairs read gives: each of `O`'s open orders that is one of those legs names its pair (API.md 3.1
  `pair`: `S`, `C` and `P`'s id), and every other open order's `pair` is null (both legs of `P` after A15, its ask leg
  after A16, its bid leg in version 1 after A22, no pair after A23). A2's seat holds every action these flips need:
  - after A15's take, `P` is in `M`'s current version, its bid leg filled and its ask leg resting. The bid leg is the
    one flip-pending order: its flip claims it and amends the ask leg (claim and amend), and its JIT order is an ask
    at the ask leg's tick of `n − o`, the bid's fills. The `flipPending` balances are those fills in `BASE` and their
    maker part in `QUOTE`;
  - after A16, the flip has claimed the bid leg and grown the ask leg by a modify (its stored amount is that modify's
    open after), and `W2` has taken the ask leg whole: the ask leg is the one flip-pending order, its flip claims it
    and places the bid leg again (claim and place), and its JIT order is a bid at the bid leg's tick (`o` is 0);
  - after A22's take, `P` is in version 1 and `M` in version 2. The bid leg A21 rested, now partly filled, is the one
    flip-pending order, and the ask leg is empty: its flip moves `P` (all four actions), and its JIT order is an ask
    in version 2 at the ask leg's tick, of the bid's fills (`o` is 0);
  - after A23, no order of `O` is flip-pending, and every `flipPending` balance is 0;
  - at each, every account of `O`'s balances has the `claimable` the expected file's `claimable` gives it (ALGORITHMS.md
    7.1 over the records it holds, the flip-pending legs left out; 0 where none is given), and each account it names
    is listed (API.md 6.1).
- **Hourly values** (ALGORITHMS.md 9; EVENTS.md 8; API.md 6.4). A run of the script until A15b, then one empty block
  at the next whole hour's time, whose prologue writes that hour's `wallet_hourly` rows from the state at the end of
  A15b's block, its flip-pending legs judged at that hour. The run ends there, since the block moves every later
  step's time, and no other run passes a whole hour. `O`'s row of `M` counts `P`'s ask leg on the book at its `open`
  and the bid leg's JIT order apart, `n − o` at the ask leg's tick (9.2); `W1`'s counts its resting orders, and `W2`
  has no row. Each owner's rebates read of `M` at that block gives the value now of the same orders (`openValue`), the
  24-hour rebate, `L` of 9.1 (`avgLiquidity24h`: the mean of that hour and the value now, every other hour 0, or the
  value of the orders that earned the rebates where that is more) and the APR of 9.1, as the expected file's `hourly`
  computes them.
- **Versions.** A22 makes version 2 (cause fee). A22's, A24's and A25's takes fill version 1's orders at version 1's
  fee; A25's rest and PLACE, A26 and A27 are in version 2.
- **TAKE ops** (EVENTS.md 3.1.3, 4.10). A24 logs two Takes and no Ops; they are two Market order rows in `W1`'s
  History (ALGORITHMS.md 10). A25's Ops skips its TAKE and applies its PLACE at `sub_index` 1. The REST's Placed, a bid
  above slot 1's index 0 ask, is crossing.
- **Kept orders** (EVENTS.md 4.9, 4.10, 4.12). A27's three modifies each keep an order below minQuote:
  no refund, no escrow. The multicall MODIFY writes a `claim` row (seq 0) and a `modify` row (seq 1) at its op's
  `sub_index`.
- **Crossing.** A18's index 0, an ask at the tick of slot 0's best resting bid, is resting: equal ticks never cross;
  and its index 3, a bid above that ask, is crossing (STATE.md 5.2).
- **Saved vs taking** (ALGORITHMS.md 8). A16's modify clears the reference of `P`'s ask leg, and A27's modifies those
  of A27's asks (8.1). The reference of `P`'s ask leg in version 2 (A22) takes the best bid's level and part of the
  next, and the levels it leaves untaken, two lower decades among them, do not count for its `exp` (8.2). The
  reference of A25's PLACE, an Ops PLACE, walks every resting bid, down across three decades.
- **A20's split.** Three sub-orders are paid in one call; the remainder of its maker part is handed out largest fee
  first, and the largest fee's share stops at that fee (ALGORITHMS.md 6.1).
- **Reconciliation.** In every batch with reads, each checked pair of `C` and the router reports `ok`, except at its
  first touch, which has no earlier read (`skipped_unread`, SYNC.md 5.4); none reports `mismatch`, `skipped_unknown` or
  `skipped_unexpected`. The expected file gives each account's count of every outcome for a run live from the
  prologue's end that sends each step once the writer serves the block before it, so that each step's block is a
  batch of its own: the counts are that run's, not the scenario's alone (a batch of several steps counts fewer).
- **History** (API.md 6.3) for `W1`:
  - the rows of A3 to A9 are listed newest first by the full key of ALGORITHMS.md 10;
  - the pages together list every row exactly once.

**Invariances.** Each of these runs MUST equal the reference run:

- the same chain applied in batches of every size from 1 block to all blocks;
- a run killed at every applied block boundary and restarted;
- a follower that follows the writer, compared at every block by its full hash.

## 3. Scenario B: a reused position, a reorg, a restart

**Script.**

1. Run scenario A to A7, and mine blocks until A7 is final.
2. Block `X`, in the tail, mined with both transactions (automine off): `W1` places ask `a'` at `p` (incarnation 2),
   and `W2` takes part of it.
3. `anvil_reorg` replaces `X` with `X'`, in which `W1` places ask `a''` at `p` at another tick, and nobody takes it.
4. The service detects the reorg, rolls back to `X − 1` (SYNC.md 4.2, 4.3) and applies `X'`. It is killed right after
   `X'`'s commit (SIGKILL), then started again.
5. The variant **B2** kills it instead between the rollback's commit and `X'`'s, then starts it again.
6. The variant **B3** stops the service right after it applied `X` (while `X` is in the tail), then makes the reorg
   and mines on until `X'` is final, and only then starts it. `X` is now below the chain's `Fz`, so a check against
   `Fz` alone would miss it; SYNC.md 4.2 checks the cursor's hash every round, finds `X` replaced (`X > fc`), and rolls
   back (SYNC.md 4.3).

**Expected**, after the restart and in B2 and B3 alike, at `X'`:

- **Records.**
  - `pool_orders (p, 1)` is A7's row, unchanged.
  - `(p, 2)` is `a''`, from `X'`.
  - No row of `X` remains. The rollback deleted `X`'s incarnation 2 by its full primary key, incarnation included, and
    `X'` inserted its own (SCHEMA.md 6).
- **History.** `X`'s Take and fill rows are gone. The take window is the reference's: `X`'s take was undone, and its
  `before` is unchanged (STATE.md 6).
- **State.** The state equals the reference run's at `X'`. The reference has never seen `X`.
- **API.**
  - While the first process still runs, a stream subscriber receives `rollback { toBlock: X − 1 }`, then `X'`
    (API.md 4.3).
  - `/events?after=X&hash=<X's hash>&generation=<g>` answers `410 reload_snapshot`, before and after the restart: `X`
    is not on the service's chain (API.md 4.2).

## 4. Scenario C: a snapshot import, an immediate restart, compared with a full replay

**Script.**

1. Writer `P_A`, on database `D_A`, replays scenario A's chain from its start, and the daily export (STATE.md 8.2) runs
   at a final block `S` after A27. The script moves block time past `snapshots.export.at` with
   `evm_setNextBlockTimestamp`; S3 and KMS are the local object store and signing key of the `fault-injection`
   build (1).
2. Writer `P_B`, on an empty database `D_B`, starts with `snapshot_import` set to `P_A`'s manifest. The
   `after_import` hook kills it right after the import transaction. It is then started again.
3. After `S`: D1, a block whose only logs are a clone's (5); then C1, `W1` rests an ask, and C2, `W2` takes all of it
   through the router, paid from its wallet: the router's second touch. One transaction a block. Both run to the same
   final block `H > S`, live, with their balances read.

**Expected.**

- **After the restart, before syncing on.** `P_B`'s full hash equals the manifest's `stateHash`, and its state equals
  `P_A`'s at `S`, which is `P_A`'s export clone: its snapshot encoding is the exported object's, decompressed. Both are
  read from `P_B`'s log (the full hash STATE.md 7 logs at the load) and its database, not from its API, which answers
  `503 syncing` until the deployment is live (API.md 1.5).
- **At `H`, equal:** the state, every state table of SCHEMA.md 3 but the rows the next table lists, and
  `wallet_hourly` (SCHEMA.md 4.5, state by STATE.md 8.6). That includes `hosting_totals`, `brokers`, the order records
  with `last_fill`, and `book_accounts` except `read_block`.
- **At `H`, different by design:**

| Item | `P_A` | `P_B` | By |
| --- | --- | --- | --- |
| history rows (every table of SCHEMA.md 4) | from the start | exactly `P_A`'s rows with `block_number > S` | STATE.md 8.6 |
| `take_window_seeds` | empty | `P_A`'s window takes and `before` at `S` | SCHEMA.md 3.10 |
| `pool_orders` and `batch_orders` rows of a record that a later incarnation of its position or index replaced at or before `S` | present | absent: a snapshot holds each position's and index's latest record only, and closed orders' rows are history | STATE.md 8.6 |
| `mismatch_carry` | empty | the clones with an `account_mismatches` row up to `S` (none in a clean run) | STATE.md 8.6 |
| `deployments.history_from_block`, `_time` | `book.start_block`, its parent's time | `S + 1`, `S`'s time | SCHEMA.md 2.1 |
| `deployments.imported_block` | null | `S` | SCHEMA.md 2.1; STATE.md 8.3 |
| `deployments.generation` | its own | its own | SCHEMA.md 2.1 |
| `book_accounts.read_block` | its reads | its reads | SYNC.md 5.1 |
| events window | its own | begins at `P_B`'s first published block | STATE.md 4.2 |

- **API at `H`.**
  - `meta.historyFrom` is `{ S + 1, S's time }` for `P_B`, and `historyComplete` is false.
  - Lists equal `P_A`'s restricted to rows with `block > S`, and end there. C2's take and fill are in them.
  - Hosting `flips`, `roundTrips`, `deposited` and `withdrawn` are equal: `P`, retired before `S`, counts in both
    (VERIFICATION.md 2, P6).
  - A 24-hour number is equal when `S`'s time `≤ H`'s time `− 86,400`. Otherwise it is null with `uncoveredReason =
    history_incomplete` for `P_B` (ALGORITHMS.md 1.5).
  - `W1`'s rebates `lifetime` (API.md 6.4; ALGORITHMS.md 6): `paid` is null for `P_B`, imported from a snapshot
    (`deployments.imported_block` is `S`, SCHEMA.md 2.1), and a number for `P_A`, replayed from the book's start;
    `unclaimed` is equal: it is the state's.
- **Reconciliation.** `P_A`'s count of each outcome of SYNC.md 5.4, by account, over the whole run is the expected
  file's: each checked pair of `C` and the router is `ok` at every touch after its first and `skipped_unread` at its
  first, and nothing else. C2's `ok` checks the router's equation. As in scenario A (2), the counts are those of a run
  that sends each step once the writer serves the block before it, each step's block a batch of its own.

## 5. Scenario D: the writer stops between commit and publish

**Script.**

1. Writer `P1`, follower `P2` following `P1`'s stream (SYNC.md 7.5), and a thick client `K` on `P2`'s stream, with
   `P1`'s last published block `M`.
2. The next batch ends at `N > M` and includes a block whose only logs are periphery logs (a clone's DelegateAdded).
   `after_commit_before_publish` kills `P1` once `COMMIT` has returned.
3. `P2` gets the lock, raises the epoch (SYNC.md 7.2) and loads.
4. Variants:
   - **D2**: `P1`'s `COMMIT` is cut off in flight and lands. Its outcome is unknown to `P1` (SYNC.md 6.2).
   - **D3**: the same, but the commit does not land.
   - **D4**: `P1` commits a tail rollback and is killed before publishing it.
   - **D5**: a command is left unfinished. `snapshots.export` is configured with scenario C's local object store
     and signing key. With automine off and every block `P1` committed published, an operator runs `export-snapshot
     --chain` with a `--wait` longer than the takeover; `P1` claims it, and `export_after_upload` kills `P1` after its
     upload and before its manifest write, instead of `after_commit_before_publish`. No block is mined between the
     claim and the kill. After `P2` has taken over, the script turns automine back on and mines further blocks.

**Expected.**

- **D, D2 and D4.** `P2`'s last block is not the cursor's, so `P2`:
  - loads the state from the database. Its full hash equals the reference's at the cursor: `N`, or the rollback's
    target in D4;
  - empties its events window and closes every stream with 4410 `reload_snapshot` before publishing anything (SYNC.md
    7.3);
  - answers `/events?after=M&hash=<M's hash>&generation=<g>` with `410 reload_snapshot`;
  - answers `/events?after=<cursor>&hash=<its hash>&generation=<g>` with the blocks after the cursor;
  - never publishes the blocks `M + 1 .. N`.
- **`K` after the takeover.** It loads a snapshot at the cursor or later. From there, its book hash equals `P2`'s at
  every block.
- **D3.** `P2`'s last block `M` is the cursor's, so it keeps its window and its streams, publishes nothing that was not
  committed, and fetches `M + 1 .. N` again itself. `K` sees no close.
- **D5.** `P2`'s last block is the cursor's (block and hash): nothing was committed after `P1`'s last publish, so, as
  in D3, `P2` keeps its window and its streams, and `K` sees no close. `P2` then commits and publishes the blocks mined
  after the takeover, and `K`'s book hash equals `P2`'s at each of them. The new writer finishes the command (SYNC.md
  7.4, "Lifecycle" step 7):
  - the `commands` row was claimed by `P1` (attempts 1, `P1`'s epoch) and then by `P2` after its takeover; it ends
    `succeeded` with attempts 2 (`P1` was killed, so it did not release the command) and `P2`'s `instance_writer`
    epoch, written by `P2`;
  - the stack's manifest names an object at a block at or above `P1`'s target, whose decoded state's full hash equals
    the reference run's at that block, and the manifest was written once by the command, never moved back;
  - the object `P1` uploaded is either that object (the same block) or left unnamed and untagged (STATE.md 8.2,
    "Retention": the sweep spares it for 24 hours);
  - the CLI that queued the command exits 0;
  - `P1`, restarted, follows `P2` and claims no command.
- **In every variant.**
  - The database holds each committed batch once, under the epoch that committed it.
  - `P1`, restarted, finds the lock held and follows `P2`. A batch `P1` still had in flight would fail its
    compare-and-set (SYNC.md 7.2).

## 6. Scenario L: the live mode

Scenarios A to D run with the rounds of SYNC.md 2 to 6. Scenario L runs the same chain through the live mode, whose
results must not depend on the path a block took: catch-up rounds or the per-block fetch. Each run is live before
the first step it covers (its writer has served the block before it) and sends each step only once the writer serves
the block before it, so each step's block is taken by the live mode (SYNC.md 10.1).

**Script and expected results.**

| Id | Script | Expected |
| --- | --- | --- |
| L1 | scenarios A to D again, with every step's block taken by the live mode | each scenario's expected results unchanged, its expected files included; in B, the rollback comes from the rollback handler (SYNC.md 10.5): a stream subscriber gets `rollback { toBlock: X − 1 }` then `X'` |
| L2 | L1's run of scenario A, whose step blocks the live mode took, against the reference run, which replays the chain already mined, by catch-up rounds alone (1) | at every block both applied, the same full hash; at the end, equal state and tables (1). The reference skips final blocks with no log (SYNC.md 6.1), so only the blocks both applied are compared |
| L9 | scenario A with two providers (1, "Providers"), run three times. L9a, `live.fetch_hedge_ms = 2500`, far above any block's answer on a loaded runner, so that the step's block is its one hedged ask: at A3, the JSON-RPC proxy holds every request for the block. L9b, `live.fetch_hedge_ms = 0`: at A3, the JSON-RPC proxy answers provider 0's first request for the block as a node without it and holds the later ones. L9c, `live.fetch_hedge_ms = 2500`: at A3, the JSON-RPC proxy holds provider 0's balance reads (SYNC.md 5.1), its other requests passing. In each, provider 1's WebSocket proxy keeps the block's header back until provider 0 was asked, so that provider 0, the only one to have named the block, is asked first; and each hold of the JSON-RPC proxy lasts until the block is published | the step's block published while provider 0's requests for it are still held, so from provider 1's answer (SYNC.md 10.4, "Hedged asks"): `olobook_fetch_hedges_total{provider="1",trigger="time",outcome="used"}` 1 in L9a and in L9c, `{provider="1",trigger="not_found",outcome="used"}` 1 in L9b, and no other hedged ask in any run; every block counted with `reason` `fetched` (SYNC.md 9); the reference's full hash at every block, and its state and tables at the end |

**The reference** for L9 is scenario A's (1).

## 7. Scenario H: a planned handover

A writer stopped by `SIGTERM` hands over to a follower that prepared while it went on writing (SYNC.md 7.8). Scenario
A's chain, its steps sent as in scenario L (6), each once the writer serves the block before it, so that the live mode
takes every block.

**Setup.**

- Two processes of one instance, each with its own API: writer `P1`, and follower `P2` on `P1`'s snapshot and stream
  (SYNC.md 7.5), their providers' WebSocket anvil's own. The stop is the planned one, `SIGTERM`.
  `service.handover_wait_ms` is 5,000 unless a run says otherwise, and `service.stop_delay_ms` 0 (1) but in H12 to
  H14.
- `P1`'s providers go through a JSON-RPC proxy (`tests/acceptance/support/rpc_proxy.rs`) that the script can hold:
  held, it answers no request, so `P1` reads no new block. That puts a block in the handover's window, read by `P2`
  alone. In H2 to H4 and H7 to H9, `P2`'s providers go through such a proxy too, held from the start, so that `P2` can
  claim but not prepare until the script lets it.
- A thick client `K` follows `P1`'s stream. When its stream closes with 1012 it resumes from its last applied block at
  `P2`, as a load balancer that took `P1` out of rotation would send it (SYNC.md 7.8, the writer's step 1).
- In H1 to H4, H7 to H9, H12 and H14, a writer goes on writing only once it read the claim of its handover within 1 s of
  its announcement (SYNC.md 7.8, the writer's step 3; its `claimed` step). A loaded machine can make the claim later
  (each of the follower's statements taking a second): the writer then stops at once as unclaimed, which is H2b's end,
  not the run's. It can also make a leaving process's delay pass before the run had it do what it is to do while
  leaving: in H12, before the three processes served A9; in H14, before `P2` served its block. Such a run is made again
  from its setup, at most three times; one that comes too late all three times fails. A run whose delay passed too early
  for it is held all the same to what a leaving process does: that process went on for its whole `stop_delay_ms` and
  announced nothing before; in H12 `P1` answered every request 200 meanwhile, and in H14 `P2` did not abandon the
  handover it had claimed.
- The **published gap** is counted in blocks, never in time: the blocks the chain holds above `P1`'s last published
  block when `P2` publishes its first.
- **The reference** is a process on a database of its own, stopped while the chain is mined, which then syncs it by
  catch-up rounds alone (1). At the end of each run both confirm the chain's finalized block, and the tested database
  holds the reference's state and tables.

**Script and expected results.**

| Id | Script | Expected |
| --- | --- | --- |
| H1 | scenario A to A7, live, `P1` started as release `0.4.1` and `P2` as `0.5.0` (`OLOBOOK_VERSION`, API.md 2.1); the script holds `P1`'s proxy, sends A8, then sends `P1` `SIGTERM`; A9 to A12 once `P2` writes | Before the stop, `P1`'s `/v1/info` names version `0.4.1` and role `writer`, `P2`'s `0.5.0` and `follower`; once `P2` writes, `0.5.0` and `writer`. The row: `P1`'s epoch, claimed by `P2`, `ready_at` and `taken_at` set; `P2` was ready once its first fetch, A8's, answered, A8's input then held (SYNC.md 7.8, the successor's steps 2 and 3). `P1` publishes A7 last, stops 1 s after reading the ready (it waits that long for a publish that cannot come; under 2 s on a loaded runner), and exits 0. `P2` takes over with no catch-up round: `olobook_takeovers_total{path="live"}` 1, none `catch_up`, its `started` step `live` with one input; its first published block is A8, from the input it fetched while it prepared (`olobook_live_blocks_total{reason="prepared"}` 1): the published gap is one block. A8 to A12 reach `K` once each, in order. `K` gets one close, 1012 at the announcement, resumes at `P2` with no 4410 and no snapshot load. `P1`, the first writer, exported `olobook_planned_handovers_total` at 0 for each outcome; `P2` counts `P1`'s handover `ready` 1, the others 0 (SYNC.md 9). At the end, the reference's state and tables |
| H2 | as H1, but `P2` cannot prepare (its providers held until it holds the lock), `handover_wait_ms` 10,000; after A7, `SIGTERM` to `P1`; A8 sent during the wait, A9 to A12 after the takeover. **H2b**: `P1` alone, with no follower | H2: `P1` goes on writing, A8 published by `P1`, and stops when the wait runs out: the row claimed by `P2`, `ready_at` null; `P1` logs `not_ready`. `P2`, queued for the lock, starts by SYNC.md 7.3: `path="catch_up"`, and counts `P1`'s handover `not_ready` 1, the others 0 (SYNC.md 9). `K` resumes at `P2` with no reload. At the end, the reference's state and tables. H2b: `P1` stops 1 s after its announcement and exits 0, the row unclaimed, `unclaimed` logged |
| H3 | `K` follows `P2`'s stream from the start (as in scenario D, 5); `P2` reaches `P1`'s API through a TCP proxy (`support/tcp_hold.rs`) at `P1`'s advertised endpoint; `P1`'s proxy is not held, `handover_wait_ms` 30,000. After A7, `SIGTERM` to `P1`; once `P2` has claimed and has resumed the stream that the announcement closed (SYNC.md 7.8, the writer's step 1), the TCP proxy holds what `P1` sends `P2`, without closing; the script sends A8, which `P1` commits and publishes, then lets `P2`'s providers through; once `P2` holds the lock, the TCP proxy lets everything held through. **H3b**: the TCP proxy cuts `P2`'s stream instead, A8 undelivered | H3: `P2` prepares from A7 (fetching A8) and is ready; at the lock it waits for A8 (SYNC.md 7.8, the successor's step 4: `caught_up` true), keeps its state at A8 and starts in the live mode (`path="live"`), its events window and `K`'s stream going on (`K` sees no close, and A8 once); `P2` never publishes A8. H3b: after 1 s, `P2`'s state is not at the cursor A8 (`caught_up` false): it empties its events window and closes every stream with 4410 (SYNC.md 7.3); `K` loads a snapshot at A8 or later; `path="catch_up"`. Both: the reference's state and tables at the end |
| H4 | scenario B's reorg during the preparation, `handover_wait_ms` 30,000: after A7 and the final lag's blocks, `SIGTERM` to `P1`; once `P2` has claimed, the script mines `X` in the tail, which `P1` publishes, then `anvil_reorg` replaces `X` with `X'`, which `P1` rolls back and applies; then it holds `P1`'s proxy, mines `X' + 1` and lets `P2`'s providers through | `P2` follows the rollback (SYNC.md 7.8, the successor's step 2), prepares on `X'`, fetching `X' + 1`, is ready, and takes over in the live mode (`path="live"`, its `started` step with one input); its first published block is `X' + 1`, from that input (`olobook_live_blocks_total{reason="prepared"}` 1), committed with the chain's hash of `X' + 1` and `X'`'s as its parent. `K`, at `P2` since the announcement, gets `rollback { toBlock: X − 1 }` then `X'`, then every later block once, with no reload. At the end, the reference's state and tables |
| H6 | a second deployment, the acceptance deployment's contracts on a second anvil node of chain id 31,338 loaded with the same prologue, on both processes; `P2` reaches that chain through a proxy held until it holds the lock, so that it cannot prepare that deployment; no `K`, no reference; `handover_wait_ms` 30,000; both deployments `live`, `SIGTERM` to `P1` | `P2` is ready with the first deployment alone (its `ready` step's `carried`), 2 s after its claim on the database's clock (`ready_at` − `claimed_at`, under 10 s on a loaded runner), and logs the second `left_out`, its head not read (`head_read` false, SYNC.md 9); `P1` logs `ready`, never `not_ready`, stops within 15 s of its announcement and exits 0. `P2` starts the first deployment in the live mode and the second by SYNC.md 7.3: `olobook_takeovers_total` `live` 1 for chain 31,337, `catch_up` 1 for chain 31,338; once its proxy lets it through, a block mined on the second chain is served |
| H7 | as H2, `handover_wait_ms` 30,000; after A7, `SIGTERM` to `P1`; once `P2` has claimed, `SIGTERM` to `P2`; then a second `SIGTERM` to `P1` | `P2` abandons the preparation (`abandoned`, why `shutdown`) and exits 0. `P1` stops at its second signal, within 5 s of it, logging neither `ready` nor `not_ready`, and exits 0 |
| H8 | as H2; after A7, `SIGTERM` to `P1`; once `P2` has claimed, `SIGKILL` to `P1`; A8 to A12 once `P2` writes | `P1` was killed during its wait: it logged `announced` and never `stopping`. `P2`, queued, is granted the lock as the successor of `P1`'s handover (`granted` with `handover`) and starts by SYNC.md 7.3 (`path="catch_up"`), its state at A7 kept; the row claimed, `ready_at` null. `K` resumes at `P2` with no reload. At the end, the reference's state and tables |
| H9 | as H8, `P2` following `P1` through a TCP proxy at `P1`'s advertised endpoint (`support/tcp_hold.rs`), `handover_wait_ms` 30,000; once `P2` has claimed, the proxy cuts `P2`'s stream and accepts its new connections without ever answering them; the script sends A8, which `P1` publishes, then `SIGKILL`s `P1` once `P2`'s follower has opened such a connection; A9 to A12 once `P2` writes | `P2`, queued, takes over: its state is not at the cursor A8 after 1 s (`caught_up` false), its following is stopped at once though it waits on its connection (`caught_up`'s `stopped_ms` under 1 s, not the rest of the connection's 5 s), and the deployment is loaded by SYNC.md 7.3 (`kept` false); `path="catch_up"`. At the end, the reference's state and tables |
| H10 | its own setup, as H6's: `P1` and `P2` on scenario A's prologue, each through a JSON-RPC proxy of its own, their WebSocket anvil's own, no `K`, no reference, `handover_wait_ms` 10,000. Once both serve the prologue's last block, `P1`'s proxy answers the per-block fetch's requests (SYNC.md 10.4: a header by its number, logs by a block's hash, a receipt) 2.5 s late and `P2`'s 2.6 s late, and anvil mines a block every second; once `P1`'s cursor is two blocks or more below the chain's head, `SIGTERM` to `P1`. After the takeover, the mining stops, `P2`'s proxy answers at once and one block is mined | `P2` fetches a block only once `P1` has published the one below it, 1 s before `P1` publishes it, so that its fetches, answered more than 1 s late, lose every block to `P1`: its inputs never reach its known head. It is prepared once its first fetch answers (SYNC.md 7.8, the successor's step 2): its `prepared` step with `answered` true and its known head above its cursor plus its inputs; it is ready with the deployment (`carried`) and logs no `left_out`. `P1` logs `ready`, never `not_ready`, stops within 9 s of its announcement and exits 0. `P2` takes over in the live mode: its `started` step `live`, `olobook_takeovers_total{path="live"}` 1 and none `catch_up`; then it serves the block mined after |
| H11 | its own setup: anvil's chain 31,337, which every process configures, and two more anvil nodes loaded with the same prologue, of chain ids 31,338 and 31,339, each the second deployment (the same contracts, as H6's) of some; no `K`, no reference; `handover_wait_ms` 30,000. A release that adds a chain and drops another: `P1` configures 31,338, `P2` 31,339; once `P1`'s deployments are `live` and `P2` passes its health check, `SIGTERM` to `P1`; then a block is mined on 31,339. Its rollback: a block is mined on 31,338, `P3` starts with `P1`'s config, and once it passes its health check, `SIGTERM` to `P2` | The writer answers `404 not_found` for the chain only its follower configures (SYNC.md 7.5); the follower passes its health check all the same (`/v1/live` 200, role `follower`) and answers `503 syncing` for that chain (`details` `{ "phase": "starting" }`) and `404 not_found` for the one only the writer configures. Both handovers are claimed and ready, the writer exiting 0. `P2` starts 31,337 in the live mode (`olobook_takeovers_total{path="live"}` 1) and first-starts 31,339 (`path="catch_up"` 1, its deployment's epoch 1), which is then `live` and serves the block mined on it; 31,338's deployment keeps `P1`'s epoch. `P3` starts 31,337 in the live mode and 31,338 by SYNC.md 7.3 (`path="catch_up"` 1, its epoch raised to 2), which serves the block mined while no process followed it; 31,339's deployment keeps epoch 1 |
| H12 | a rolling deploy that stops two old processes one after the other: H1's setup, `P1`'s proxy not held, and a third process `P3`, a follower of `P1`'s release, started after A7; `P1` and `P3` with `stop_delay_ms` 10,000 and `handover_wait_ms` 30,000. `SIGTERM` to `P1`, and 1 s later to `P3`; A8 and A9 sent while both are leaving, A10 to A12 once `P2` writes | `P1`, leaving, goes on as before: it publishes A8 and A9, its `/v1/info` still names it the writer, and it has announced nothing; `P3` follows it to A9. Every request sent to `P1` and to `P3` from the first signal until the process logs `shutting down`, 10 s after its own signal (`/v1/live` and the chain's takes, each on a connection of its own), is answered 200. `P1` then announces its handover, which `P2` alone claims, `P3` logging no `claimed` and never holding the lock: `handovers` has one row, `P1`'s, claimed by `P2`, ready and taken, and `P2` writes under the epoch after `P1`'s. `P2` takes over with no catch-up round (`path="live"` 1, none `catch_up`). A8 to A12 reach `K` once each, in order, with one close, 1012 at the announcement, no 4410 and no snapshot load. `P3` exits 0. At the end, the reference's state and tables |
| H13 | its own setup: `P1`, `stop_delay_ms` 3,000, and `P2`, `stop_delay_ms` 60,000, on scenario A's prologue, no `K`, no reference; `SIGTERM` to `P2`, then to `P1`; once `P2` writes, a block is mined; then a second `SIGTERM` to `P2` | `P2`, leaving, claims nothing: `P1`, its delay passed, announces its handover, stops 1 s later as unclaimed (`unclaimed` logged, the row's `successor` null) and exits 0. `P2`, still leaving, takes the lock no one holds (SYNC.md 7.2), starts by SYNC.md 7.3 (`path="catch_up"`) and serves the block mined after. At its second signal, during its delay, it stops within 5 s, announcing no handover, and exits 0 |
| H14 | its own setup: `P1`, `stop_delay_ms` 0, and `P2`, 15,000, on scenario A's prologue, `handover_wait_ms` 60,000 in every process, `P2`'s providers through a proxy held from the start, no `K`, no reference; `SIGTERM` to `P1`; once `P2` has claimed, a third process `P3` starts, `stop_delay_ms` 0; once it follows, `SIGTERM` to `P2`, then `P2`'s proxy lets its requests through; once `P2` has started, a block is mined, and another once `P3` writes | `P2`, leaving, goes on with the handover it claimed before its signal (SYNC.md 7.6), with no `abandoned`: it is ready, is granted the lock when `P1` stops, starts in the live mode (its `started` step `live`) and serves the block mined after, all before its delay has passed. It goes on for its whole delay, then announces its own handover, which `P3` claims, and exits 0; `P3` starts in the live mode and serves the block mined after. `handovers` has two rows, `P1`'s claimed by `P2` and `P2`'s claimed by `P3`, both ready and taken, and `P3` writes under the epoch after `P2`'s |

**In every run** `P1` exits 0 (but in H8 and H9, where it is killed), and every block a test's client applies after
the announcement reaches it once.

## 8. Scenario M: several routers and factories, and several strategies of a clone

**Setup.**

- **Set 1** is the acceptance chain's (1): the router `R1`, the BrokerFactory `B1` and the FlipStrategyFactory `F1`,
  which serves B1's clones. **Set 2** is deployed by the scenario's own first transactions, so the frozen chain stays as
  it is, with CREATE2, so that its addresses are known before (CONFIG.md 5.1): two routers over the same WETH, `R2` of
  R1's code and `R3`, the OloRouter that logs an event for each trade (EVENTS.md 3.2), with its rules FlipRules, which
  no list names; `F2`, a second FlipStrategyFactory for B1's clones; a BrokerFactory `B2`; and `F3`, which serves B2's
  clones, and whose strategies the FlipRules asks for.
- **Configuration 1** lists set 1 alone, one entry a list. **Configuration 2** lists set 2 before it, so that set 1
  stays the current one: `routers` `[R2, R3, R1]`, `broker_factories` `[B2, B1]`, `flip_strategy_factories`
  `[F2, F3, F1]`. **Configuration 3** has set 2 last: `[R1, R2, R3]`, `[B1, B2]`, `[F1, F2, F3]`.
- What the trades through `R3` name beside FlipRules is placed on the chain before the processes start: a second
  contract `Z2` of the code of M4's `Z`, so that two smart wallets trade; one contract that is both rules and an executor
  and does what a trade tells it (`tools/chain/Told.sol`); Permit2 at its address; and a token that no market lists.
- **The reference** (1) replays the chain from the book's first block under configuration 2, so with every address
  listed from the start.
- `P1` is the first writer, under configuration 1; `P2` the follower that takes over from it, under configuration 2; `K`
  a thick client, which has no address of any source in its own configuration. One transaction a block, unless a step
  says otherwise, each step sent as in scenario L (6).

**Script.** M1 is sent once the state lists set 2 and the block that listed it is final, unless a run says otherwise.
Every run ends with M6 but Ma, which goes on with M7:

| Step | Action |
| --- | --- |
| M1 | deploy set 2, one contract a transaction |
| M2 | `O` creates clone `C1` at `B1` with strategy `S1` of `F1` in one transaction (`createWith`), then `S2` for `C1` by `F2.create(C1)`; `O` creates `C2` at `B2` with `S3` of `F3` in one transaction. Each strategy is enabled, and seated with place, amend, cancel and claim on every market |
| M3 | `O` hosts a pair on each of `S1`, `S2` and `S3`, each strategy's pair 0, both legs funded |
| M4 | `W2` swaps through `R1`, then through `R2`; then, in one transaction each, through both by a contract `Z` that `W2` calls and that calls one router after the other with `W2` as the recipient: once paying both from its own tokens, once sending native ETH to both |
| M4b | T1 to T15, the trades through `R3` (below) |
| M5 | S1's pair `X` loses its bid leg at position `p`: `W2` takes it whole and a flip claims it into X's ask leg. `S2` hosts a pair `Y` whose bid leg rests at `p`, on the same side and at the same tick. `W2` takes the order at `p` whole |
| M6 | **a**: a flip of `X`, then one of `Y`. **b**: from the same block, a flip of `Y`, then one of `X`. **c**, after either: on two other pairs, `X'` of `S1` and `Y'` of `S2`, whose ask legs are one order that `Y'` placed, as M5's bid legs are, and whose bid legs rest at positions of their own: `W2` takes both bid legs whole, then swaps through `R2` with a FLIPS hop that flips `X'`, then `Y'`, and takes the whole ask leg |
| M7 | the configuration is changed to 3 by a planned restart; then `O` creates a clone at `B2` with a strategy of `F3`, and `W2` trades through `R3` |

**M4b.** One transaction each, after what they need: approvals, an ask of `W1`'s in `M` and its bid for BASE in
BASE/WETH, both beside the pairs' legs, and, for T7, a fill of the bid leg of `S3`'s pair. A trade is `W2`'s and pays
QUOTE for BASE to its sender, unless it says otherwise; "waits" is output that the trade's rules have wait (EVENTS.md 7.3).

| | Trade |
| --- | --- |
| T1 | one take, to `O`, with a channel |
| T2 | one take in BASE/WETH, paid in native ETH, most of which comes back |
| T3 | to `O`, paid out in native ETH: one take in BASE/WETH that sells BASE |
| T4 | a route, QUOTE to BASE to WETH, whose second take sells half of what the first gave: the other half goes back to `W2` after the event |
| T5 | two takes whose outputs wait, of which a part stays |
| T6 | one take whose output waits, all of which stays |
| T7 | one take by FlipRules, with a chance on `S3`'s filled bid leg: the flip makes an order at a better price than the list's, and what it brings above the expected amount stays |
| T8 | an executor alone, which gives a token that no market lists and answers 3,001 bytes of no form, with the largest channel |
| T9 | one take whose output waits, of which a part stays, and an executor for the rest |
| T10 | one transaction of `W2`'s through `Z`: a swap of `Z`'s through `R1`, a trade of `Z`'s through `R3`, a swap of `Z`'s through `R2`, both swaps to `W2`, and a trade of `Z2`'s through `R3` |
| T11 | one transaction of `W2`'s through `Z`: a trade all of whose output waits and stays, the sweep of R3's BASE, and another trade |
| T12 | one take, paid by Permit2 |
| T13 | two takes: the output of the first waits and all of it stays, that of the second goes to `W2` |
| T14 | the same two takes without rules, the first of which gives its output to the route. No other take spends it, so it goes back to `W2` after the event |
| T15 | to `O`, paid out in native ETH: one take in BASE/WETH that sells BASE, and an executor that sells more of it for WETH |

**Expected.**

- **Registration.** `C1` and `C2` are `O`'s, `C1` with the factory `B1` and `C2` with `B2`; `S1`, `S2` and `S3` have the
  factories `F1`, `F2` and `F3`. API.md 6.5 lists `C1`'s two strategies by address. No anomaly row exists.
- **The pairs are apart.** `S1`'s, `S2`'s and `S3`'s pair 0 are three pairs, listed by API.md 6.7 by clone, strategy and
  pair id.
- **Takes and swaps** (EVENTS.md 7.2, 7.3; ALGORITHMS.md 10.1). Every take of M4, of either router, has `W2`, the
  transaction's sender, as its owner, and `flows_known = true`. Each transaction of M4 is one swap row, whose two sides
  are determined: one through both routers has the sums of both, `recipient` `W2`, and `payer` `Z`, or, with native ETH
  in, null with `nativeIn` true, though the takes' `in_from` are two addresses, each take's its own router. Each
  router's reconciliation is its own: `ok` at every touch after its first, `skipped_unread` at its first (SYNC.md 5.4).
- **R3's trades** (EVENTS.md 3.2, 7.1 to 7.3; ALGORITHMS.md 10.1; API.md 6.3), held to what owes nothing to a log:
  - Each trade is one swap row of who called `R3`, by the node's call trace: `W2`'s own, and `Z`'s and `Z2`'s in T10 and
    T11, never the transaction's sender's. Its `channel` is the call's.
  - `amountIn` and `amountOut` are the `charged` and `received` that `R3` returned for it; `payer` is its sender, also of
    native ETH; `recipient` and `nativeOut` are the call's, also in T3, whose native ETH no log follows. In T6 and in
    T11's first trade nothing was received: `amountOut` is 0 of BASE and `flowsKnown` true.
  - In T3, and in T8, T9 and T15, whose executor pays `R3`, which sends on what came, `amountOut` is also what the
    recipient gained on the chain, of the token or in native ETH.
  - Its takes are its own, every one with `flowsKnown` true and its owner the trade's sender. T8 has none. T7's
    flip is a Flip row of `O`'s whose `caller` is the FlipRules.
  - `executor` is null but in T8, T9 and T15, where it is the contract called, `fillsLength` the length of what it
    answered and `fills` the first 2,048 bytes of it.
  - T10's two swaps through `R1` and `R2` are one row of `W2`'s, the transaction's sender's, with the sums of both.
  - `R3`'s book account adds up (SYNC.md 5.4): at each of the transactions, token by token, it changes on the chain by what
    the rows' takes and the book's own Withdraws say. T5, T6, T7, T9 and T13 each leave more there than they found, and
    every touch of it is `ok` after its first.
  - Each trade's `kept` is what it changed that account by, read from the chain: after each transaction the account holds,
    token by token, the `kept` of all trades so far less what was swept, and so it does at the end of Ma; T11's sweep
    answers that it found what the trades before it left. T13's row and T14's differ only in their places and in `kept`:
    all that the first take gave, and 0.
- **One order, two pairs** (ALGORITHMS.md 7.3; API.md 3.1, 6.7). After M5 the order at `p` is of the pair `Y`, and the
  bid leg of both `X` and `Y`. It is flip-pending once, by `Y`: the balances' `flipPending` and the JIT order count its
  fills once. With `S2` disabled, or its seat on `C1` retired, it is flip-pending by `X`.
- **M6a and M6b.** The first flip gets the fills: one `flips` row, of `X` in **a** and of `Y` in **b**. The second finds
  nothing to flip and logs nothing. The order's pair stays `Y`.
- **M6c.** Both bid legs' fills go into the one ask order: two `flips` rows, of `X'` and of `Y'`, each `grown_by` what
  its own flip added, so that the second's `leg_amount` is the first's and its own `grown_by` together. The order's pair
  is `Y'`, and what it holds open after the two flips is what the swap's take fills.
- **The chain agrees.** At the end of every step, for each strategy, the `bindings` equal its `legPairOf`, and each live
  pair's version, positions and ticks its `pairOf`, both read from the chain.
- **M7.** From the block that takes configuration 3 on, `/v1/info` gives `R3`, `B2` and `F3` as the current ones; no
  state but `sources` changes with it. At the end, Ma equals a replay under configuration 3 in state, tables and
  answers.

**Runs.** From the block that lists set 2 on, each run whose state then lists every address equals the reference by the
full hash at every block both applied, and after M6 in state, tables and the answers of the API (1). Before that block
the full hash differs from the reference's, whose state has other `sources`, and the book hash does not.

| Id | Script | Expected |
| --- | --- | --- |
| Ma | `P1` runs live under configuration 1. `P2` starts, and `SIGTERM` to `P1` hands over to it as in scenario H (7) | `P2` follows `P1` under set 1's lists, and takes over in the live mode. The first block it applies lists set 2: its message has `sources`, and every other message null. `olobook_sources_missing` is 0. `K` sees no reload |
| Mb | as Ma, and `anvil_reorg` replaces the block that lists set 2 before it is final | the rollback undoes the lists, and the first block of the new branch sets them again, in its message; `K` follows both |
| Mc | as Ma, with `P1` started again as a follower under configuration 1, `K`, and a second thick client that was away across the block that lists set 2; then a process of configuration 1 on an empty database imports an export made after that block | every one of them has the reference's full hash at each block it applies after it. The importer's lists stay the snapshot's |
| Md | as Ma, but M1 is sent before `P2` starts; then M2 to M6 | the chain is `live` throughout under set 1's lists, and `olobook_sources_missing` is 5. After `resync-chain --from-start` it is 0, and the run equals the reference |
| Me | one writer, under configuration 2 from its start: M1 to M4b, then a transaction with a swap through `R1` and a trade through `R3` whose output waits; `anvil_reorg` replaces its block by one with a trade of two takes through `R3`, then a swap through `R1` | after the rollback the block has the two swaps that replaced the others, and no row or take of those. The writer then equals a replay from the start, in state, tables and answers. And every account's history, by every filter of API.md 6.3 and in pages of 1, 3 and 7 rows, is the rows of its whole list that the filter's words keep |
| Mf | one writer as in Me, after M4b. `W1` trades to be misread, by rules of its own that make calls (`tools/chain/Meddler.sol`), each time in one block with a plain trade of `W2`'s: **first** a route from QUOTE to BASE and back whose last take pays QUOTE out of the route, while its rules send exactly what it costs from `W1`'s wallet into the book; **then** a route that pays the contract of its rules, whose last take's output waits, while that contract cancels a bid of its own in BASE/WETH that gives back exactly that output | both times `W2`'s row is, but for its place, that of the same trade alone in a block. The first trade's own row has `flowsKnown` false, no side and no `kept`, and no `account_mismatches` row stands (EVENTS.md 7.3, step 3). The second's own row has a take with a wrong `outTo`, no receive side and no `kept`, and `R3`'s account in WETH one `mismatch` (SYNC.md 5.4), which no other row shows anything of (ALGORITHMS.md 10.1). A replay from the start, which makes no such check, gives the same answers |
| Mg | one writer as in Me and a follower, after M4b: one transaction of `W1`'s through `Z`, a trade of `Z`'s through `R3` whose rules swap through `R1` before its take, paying `R3`, and whose executor takes from the book itself, paid by the trade's sender, swaps through `R1` too, has both pay `R3`, and answers 300,000 bytes | both processes have one full hash and the same rows: the trade is `Z`'s, with what `R3` returned, which is what `Z` got on the chain, a `kept` of 0, its one take, and the length and the first 2,048 of the executor's bytes; the two swaps through `R1` are one of `W1`'s, the transaction's sender's; the executor's own take is a market order of its own. No anomaly, and every router's account adds up |

## 9. The freeze

**What is frozen.**

- The schema: migrations `0001` to `0009` (SCHEMA.md).
- The wire formats:
  - the API's JSON (API.md);
  - the event and stream messages (API.md 4.2, 4.3);
  - the list cursor bytes (API.md 1.6);
  - the canonical encoding, the state hashes and the undo record (STATE.md 8.1, 9.1, 6.2);
  - the snapshot file and its manifest (STATE.md 8.4, 8.5).

**When it is frozen.** All of these must hold:

1. Each scenario's expected results, sections 2 to 8 and the files of 1, are written down.
2. They are reviewed against the specification, and every point where the specification allowed two answers has been
   fixed in the specification.
3. The service meets them, with its invariances.

**After the freeze.** Each changes only as its own rules allow:

- the API's JSON and the stream messages with a release, each change a client can see in its changelog (API.md 1.8);
- the schema changes only by migrations, additive, contract or rebuild (SCHEMA.md);
- the canonical encoding, the state hashes, the undo record and the snapshot file change only with a new
  `REDUCER_VERSION` or snapshot `format`, which is a rebuild release (SYNC.md 7.7).

The scenarios run in CI on every change from then on.

**The rebuild epoch.** The rebuild epoch is 2: migrations `0001` and `0009` are the rebuild migrations. SYNC.md 7.7's
rule, a new `REDUCER_VERSION` for every change of output, applies from the first deployment on.
