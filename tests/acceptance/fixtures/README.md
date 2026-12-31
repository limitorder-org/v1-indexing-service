# Acceptance fixtures

The chain of docs/ACCEPTANCE.md 1, frozen. `tools/chain/generate.sh` made every file here except `params.json` and
those that name another tool below, once, from the core whose code v1-core `8ae05c4` publishes and an earlier build of
the periphery's contracts (their shipping builds, built offline from the commits' own trees; `generate.sh` takes the
periphery's as `--periphery-commit`) and anvil 1.8.5; it is not part of the gate. A file that changes is regenerated
whole, never edited by hand.

| File | What |
| --- | --- |
| `params.json` | The scenarios' only source, written by hand: the actors (anvil's default accounts by index), the tokens, the deployment's transactions in order (`prologue`), the markets, scenario A's order (`scenarioA`), every tick, amount, side, position, index and policy of every step, the chain's times and finality. `tools/chain/Acceptance.s.sol` builds every transaction from it; `tests/acceptance/expected/compute.py` computes the expected results from it |
| `chain.state.json.gz` | The anvil node after the deployment (the prologue, one transaction a block from block 1), as `anvil --dump-state` wrote it, gzipped. The tests load it with `anvil_loadState` |
| `deployment.json` | Every address of the deployment, each source's deployment block (its `startBlock`), the actors' addresses, the clone A2 makes (`clone`) and its strategy (`strategy`), market `M`'s id |
| `steps.json` | Every transaction of the scenarios by label (`A1` to `A27`, A15 as `A15a` and `A15b`, A22 as `A22a` to `A22c`, A27 as `A27a` to `A27i`; B's block X as `BX.place` and `BX.take`, its replacement X' as `BX2.place`; D's `D1`; C's `C1` and `C2`, after S): sender, contract and calldata, replayed with `eth_sendTransaction` |
| `multicall3.json` | The runtime code of `tools/chain/Aggregate3.sol`, Multicall3's `aggregate3` with its ABI, built by `tools/chain/placed.sh` (solc 0.8.38, offline). anvil has no Multicall3; the tests place this code at Multicall3's address after loading the state, so the balance reads of SYNC.md 5.1 work (ACCEPTANCE.md 1) |
| `calls.json` | The runtime code of `tools/chain/Calls.sol`, the contract `Z` of ACCEPTANCE.md 8, built by `tools/chain/placed.sh` too; scenario M places it at an address of its own, and once more as `Z2` |
| `told.json` | The runtime code of `tools/chain/Told.sol`, rules and an executor that do what a trade tells them, built by `tools/chain/placed.sh` too; scenario M and the attribution harness (VERIFICATION.md 2) place it at its address |
| `meddler.json` | The runtime code of `tools/chain/Meddler.sol`, rules and an executor that make the calls a trade tells them, built by `tools/chain/placed.sh` too; Mf and Mg of scenario M place it at its address |
| `router-6f0c2c8.json` | The creation code of the OloRouter that logs an event for each trade and of its rules FlipRules, v1-periphery's shipping builds, taken by `tools/chain/router.sh`: scenario M deploys both, and the attribution harness places the router |
| `permit2.json` | Permit2's runtime code (Uniswap, MIT) and its address, by which one trade of scenario M is paid; taken by `tools/chain/router.sh` too |
| `logs.json` | What each transaction logged on a fresh replay (`a`: scenario A, then D1; `b-x`: scenario A up to `scenarioB.after`, `finalLag` empty blocks, then X; `b-reorg`: X'; `c`: C1 and C2 after scenario A and D1), each log named by its emitter and event. The tests check every replay against it (`tests/acceptance/fixture.rs`) |

## The deployment

`params.json`'s `prologue`, one transaction a block, each sent by `D`, the book's owner: the book's extension, the book
(its fee recipient and global fee floor from `book`), WETH, BASE and QUOTE (all three logging every Transfer and
Approval: WETH is `AcceptanceWETH`, mainnet's WETH9 with its events, in place of the periphery's `MockWETH`, which logs
neither), the global maker share, two listings, WETH/QUOTE and BASE/WETH, which register the three tokens (the router
reads WETH's registry id when it is built, and only a registered token can be deposited), the router with WETH, the
BrokerFactory and the FlipStrategyFactory (with the book and that BrokerFactory), each from its shipping artifact; the
actors' tokens; `W1` and `W2` fund their book accounts (so their book calls move no token: ACCEPTANCE.md 2's tables list
only the book's logs for them), `W2` allows the router its QUOTE, and `O` allows the clone A2 will make (the
BrokerFactory's next `CREATE`) its QUOTE for A10 and A26.

## The numbers

The ticks are not round (a mantissa with a non-zero hundreds digit, OI 1.2) and the amounts carry odd digits, so every
rounding of the formulas acts on a value with a fraction at least once: a buy's quote (ceil) and a sell's (floor), a
take's fee (ceil), `feeDown` and the maker part (floor), a fill's rebate, a bid's escrow (`quoteUp`) and refund
(`quoteDown`), the Hosting valuation of A17's BASE (floor), and `toUnits` dropping digits (A3's and A15's amounts).
A20 splits a batch call's maker part over three sub-orders with a remainder that meets the cap of ALGORITHMS.md 6.1;
A18 rests an ask at the tick of the best resting bid; A25's PLACE walks the bids across three decades, and pair `P`'s
ask leg in version 2 leaves two lower decades untaken (ALGORITHMS.md 8.2); A27 takes three orders down to an open below
the market's minQuote, which their modifies then keep (EVENTS.md 4.9).

## The replay

A test starts `anvil --slots-in-an-epoch <slotsInAnEpoch>` (blocks final `finalLag` below the head), loads
`chain.state.json.gz`, sets `anvil_setBlockTimestampInterval` to `blockTime`, and sends `steps.json`'s transactions
with a gas limit of 5,000,000 each. Block numbers, times, transaction hashes and logs are the same on every replay;
block hashes are not (anvil's), so no expected value holds one.

## The independent fetch

`generate.sh` also fetches each replayed chain as the indexing service reads it, with an independent fetch script (not
published) that shares no code with this repository, into `tests/acceptance/expected/oracle/`: `a/` scenario A and D1,
`b/` scenario B's chain with X' and, in `orphan.jsonl`, the block X it replaced. Tests read these streams as a second
reading of the chain (`reads.rs`, and the integration tests that apply scenario A without anvil). C1 and C2 (params.json
`scenarioC`) are replayed after scenario A and D1 for their logs only (`logs.json`'s `c`).
