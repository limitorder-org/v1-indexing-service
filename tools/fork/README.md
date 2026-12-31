# The fork test

The check of docs/VERIFICATION.md 6, run by hand, worth running before deploying a version that changes how a block is
read: the live mode's per-block fetch and catch-up rounds against a deployment of the contracts on mainnet and the real
tokens of its markets. It reaches a mainnet provider, so it is never part of `scripts/check.sh` (CONTRIBUTING.md R28);
the gate only builds and lints it (the cargo example `fork`, `tools/fork/main.rs`).

## Running it

```bash
OLOBOOK_FORK_RPC_URL='<the provider URL>' tools/fork/run.sh <deployment>
```

The deployment is the first argument: a `[fork.<name>]` table of the deployments file, `tools/deployments.toml` or the
file `OLOBOOK_DEPLOYMENTS` names (`tools/deployments.rs`). `tools/deployments.example.toml` shows every key, with
placeholder contracts and the tokens, prices and holder searches of Ethereum, Robinhood Chain and Base: copy it and give
it the deployment's contracts and their start blocks (CONFIG.md 5). A deployment names its chain, its contracts and
their start blocks, its wrapped native token, the tokens a new market may list, a price its orders rest around, where
its holders are searched for, and whether its services start from the store's published snapshot of it
(`from_snapshot`, below) or replay from the start blocks.

**Its `router` has to be an earlier build, one with `swapRoute`.** The scenario sells through that entry, which an
OloRouter of one entry does not have. Nor does the tool find such a router's creation code, which the second set (below)
needs: it reads a creation transaction and the deterministic deployment proxy's, not a OneTimeDeployer's.

The script builds the service and the test, forks the chain at the provider's finalized block, starts the services,
runs the scenario and the checks, and exits 0 when every check holds. Its environment:

| Variable | Default | What |
| --- | --- | --- |
| `OLOBOOK_FORK_RPC_URL` | required | the provider of the chain, as `rpc_http` names it |
| `OLOBOOK_FORK_BLOCK` | the provider's finalized block | the block the fork starts from |
| `OLOBOOK_FORK_SNAPSHOT` | for a deployment with `from_snapshot`, the store's published snapshot of it, `<url>/<chainId>/<book>/latest.json` with the `[snapshots]` table's `url`; for another, none | the manifest the services import at their first start (below), verified by the `[snapshots]` table's key; `none` replays from the start blocks |
| `OLOBOOK_DEPLOYMENTS` | `tools/deployments.toml` | the deployments file |
| `OLOBOOK_TEST_PG_URL` | `postgres://localhost/postgres` | the PostgreSQL server; the test creates and drops its own `olobook_test_*` databases, as the tests do |
| `OLOBOOK_FORK_OUT` | `target/fork-runs/<chain>-<block>` | the run's directory |

**The provider's URL.** It stays in the environment. Anvil reaches the provider through a loopback proxy of the test, so
the URL, which may hold the provider's key, is on no command line, and nothing writes or logs it; the run's directory
holds none of it. Anvil sends the provider every read of the fork's state (the book, its tokens, the accounts the
scenario touches) and the service's reads of the history: use a provider your deployment uses, not a public node.

**The run's directory.** `follower.log` and `reference.log` (the two services), `anvil.log` (the
fork's node: each request it served, and its errors reading the provider through the proxy, every URL in it but a
loopback one redacted, as a provider's error may name a link of its own), `run.txt` (each
block's transactions and whether each succeeded), `verify.txt` (the `verify` command's answer at the last block) and
`report.json` (the chain, the fork block, the snapshot's block, the first block of history, the head, the blocks
compared, the empty blocks mined for tokens read late).

**The snapshot.** Each service imports the same manifest at its first start (STATE.md 8.3) and syncs on from its block,
so a run replays the day since the deployment's latest daily export at most (about 7,200 blocks on Ethereum), whatever
the deployment's age; a replay from the start blocks grows by that much every day, past what a run can take before its
fork's head is too old (below). The store serves the snapshots over HTTPS, so the run needs no credential; the public
key of the `[snapshots]` table verifies the manifest. Before any service starts, the tool reads the manifest and
refuses one of another reducer version, which the services would refuse, and one above the fork block. A **rebuild
release** (SYNC.md 7.7: another `REDUCER_VERSION` or rebuild epoch) cannot import the published snapshot, which the
running stack made: once its new stack has exported (daily, or by `export-snapshot`, SYNC.md 7.4),
`OLOBOOK_FORK_SNAPSHOT` names that stack's manifest, `<url>/<chainId>/<book>/stacks/<stack>/latest.json`. The history
before the snapshot is not replayed by the run: the rebuild's own replay, verified against the chain (SYNC.md 7.7,
docs/VERIFICATION.md 3), covers it, and `verify` compares the run's state with the chain at its last block.

## What a run on mainnet needs

- **A provider that serves the fork block's state** for the length of the run: an archive node, or one that keeps
  recent state long enough. The run takes minutes (below), and anvil reads the state at the fork block throughout; a
  full node that keeps only the last 128 blocks fails it on Robinhood Chain and Base (about 13 and 26 s of their
  blocks), and may on Ethereum (about 26 minutes, of which the fork block, its finalized one, is already about 13
  behind). Its rate limit must allow the
  history's `eth_getLogs` twice over (each service replays from the snapshot's block).
- **Tools**: anvil and cast (Foundry 1.8.5), PostgreSQL 16 (the test holds up to 31 connections at once: two
  databases' pools, two services and the `verify` command), the repository's Rust toolchain, and a few GB of disk
  for the build.
- **Time**: each service first imports the snapshot and replays from its block through the fork (up to a day, about
  7,200 blocks on Ethereum), then the scenario's dozen blocks. Until the scenario mines, the fork's head is
  the fork block, with its mainnet time, so each service's `max_head_age_secs` is 3,600, the key's most: the fork
  block's age (on Ethereum the provider's finalized block is about 13 minutes old, on Robinhood Chain about 20, on Base
  18 to 25) and the first sync must stay below an hour, or the services quarantine the fork as stale (SYNC.md 3.2). With
  `OLOBOOK_FORK_SNAPSHOT=none`, and for a deployment without `from_snapshot`, the first sync replays the deployment from
  its start blocks, which only a young deployment fits in that hour: Robinhood Chain makes about 830,000 blocks a day,
  so the replay of a deployment there grows by that much each day; Base makes about 430,000 a day. A fork block's
  state must be served for the whole run, which on Robinhood Chain takes an archive node: its public RPC keeps 5,000 to
  8,000 blocks of state, about 10 to 15 minutes.

## What it does

1. Anvil forks the chain at the fork block; the deployed book, router and factories and the real tokens of the first
   market are on it. Its finalized block is `2 × 2` blocks below its head, as the acceptance chain's, and every
   deployment's services read it (`finality = "finalized"`): the fork mines only the scenario's blocks, so the depth of
   64 a deployment configures on Robinhood Chain and Base (CONFIG.md 3.5) is the fast-chain test's
   (`tests/acceptance/fast_chain.rs`), not this one's. A deployment on Robinhood Chain or Base takes that chain's other
   defaults (CONFIG.md 3.5).
2. Two services start on the fork: the follower and the reference, each importing the snapshot first. Each lists the
   deployment's contracts and, before them, so that they stay the current ones (CONFIG.md 5.1), a **second set**
   (`second.rs`): a router, a FlipStrategyFactory for the
   deployment's BrokerFactory's clones, and a BrokerFactory with a FlipStrategyFactory of its own, at addresses that
   hold no code yet. Their creation code is that of the deployment's own contracts, read from the provider's
   transactions of their start blocks, so a start block is the block of the contract's deployment, by a creation
   transaction or through the deterministic deployment proxy. Once both serve
   the fork block and neither has a token pending (step 3), the reference is stopped (SIGSTOP).
3. The scenario (`scenario.rs`), each block mined once the follower serves the one before: anvil's funded accounts get
   both tokens (the wrapped native token by wrapping, the other from an impersonated holder of it, the largest among the
   recipients of its latest transfers, read back from the head in the deployment's windows, `holders`: in the example
   file, on Ethereum 10 blocks first, at most 500, up to 10,000 blocks back, as on the acceptance chain; on Robinhood
   Chain, whose blocks are about 0.1 s, 100 first, at most 10,000, up to 1,000,000 back, about a day; on Base, whose
   blocks are about 0.2 s, 20 first, at most 1,000, up to 20,000 back, about 4 s, 3.3 minutes and 67 minutes), allow the
   book and the router, and fund their book accounts; a maker rests an ask and a bid; a taker takes half the ask in the
   book and a payer sells into the bid through the router; an owner creates a clone and deposits into it in the same
   block; another creates a clone with its FlipStrategy and places an order through the new clone in the same block; the
   second set is deployed through the deterministic deployment proxy; the clone with a strategy takes a strategy of the
   second FlipStrategyFactory, a clone of the second BrokerFactory is made with a strategy of its own factory, each
   strategy hosts a pair, and the payer sells into a new bid through each router; the maker withdraws and the taker
   withdraws to the payer; the impersonated book owner lists a market over the first of
   the deployment's `new_tokens` the book has not registered (in the example file, on Ethereum USDC, WBTC, DAI and LINK;
   on Robinhood Chain USDe; on Base cbBTC, USDbC, DAI and AERO), at the first market's fee or, where that is higher, the
   pair's fee floor, paying the listing fee, so its metadata is read from the real token; the maker claims its first bid and
   cancels its ask. A token's first read goes through the fork to the provider and can outlast the second a batch gives
   it (SYNC.md 5.3); the token is then pending, and what is read later comes with a later block. So while the follower's
   `olobook_tokens_pending` is above 0, the run mines an empty block a second, for 60 s at most; then the finality lag's
   empty blocks. A transaction that reverts fails the run.
4. The reference resumes and syncs the new blocks by catch-up rounds alone: its `live.max_lag_blocks` is 1, so its
   live mode hands them over to catch-up mode at once (SYNC.md 10.1).
5. The checks: neither service has a token pending; from the reference's stop on, the follower took every block by the
   live mode's per-block fetch with no handover, and the reference none, handing over once (`olobook_live_blocks_total`,
   `olobook_live_handovers_total`, SYNC.md 9); the reference's every published block has the follower's full hash; the
   two end with the same state and tables (ACCEPTANCE.md 1), whose lists hold the second set; `olobook-indexer verify` finds the follower's state equal
   to the fork's at the last block (STATE.md 9.2).

The follower takes each block as the service does at the chain's head: by the live mode's per-block fetch (SYNC.md
10.4).

## Checking the tool itself

```bash
tools/fork/run.sh acceptance
```

runs the same test with no provider: a local anvil loaded with the acceptance chain (ACCEPTANCE.md 1) is the upstream,
with one token more that the book has not registered (`acceptance.py`), and the services replay it from its start
blocks. The gate runs it twice (`tests/acceptance/fork_tool.rs`): so, and from a snapshot that a writer of the
acceptance chain exports to the local store of the `fault-injection` build, served on the loopback as a store serves
published snapshots.
