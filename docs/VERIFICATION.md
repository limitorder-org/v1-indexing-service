# Verification

The fund attribution reads the money of a router swap and of a Hosting from token Transfers. Each Transfer is assigned
to the book call that moved it (EVENTS.md 7.3, 7.4). The rules depend on how the deployed contracts order their logs and
transfers, so they can be wrong in two ways:

- a rule misreads a case the contracts allow;
- a later contract build breaks an assumption a rule depends on.

This document says how both can be found before a version is deployed and while the service runs. Sections 6 and 8 also
check the live mode (SYNC.md 10), whose paths to a block (catch-up rounds and the per-block fetch) must give one state,
and section 7 the providers it reads.

| # | Check | Finds | When |
| --- | --- | --- | --- |
| 1 | Re-reading the assumptions | a contract change that breaks an assumption a rule depends on | at every new deployment of the contracts |
| 2 | Differential fuzzing | a rule that misreads a case the contracts allow | every run of the gate, in full when the attribution rules, reconciliation or the harness change, and in the long run |
| 3 | Full-history replay in a rebuild | a misread on real history: the replayed state against the chain, and reconciliation from its live start | each rebuild (SYNC.md 7.7), before traffic moves to it |
| 4 | Metrics and alerts | drift, and a misread on a running deployment | continuously |
| 6 | Fork test | a path that misreads the real contracts and tokens | before deploying a version that changes how a block is read (SYNC.md 2.3, 10.4) |
| 7 | Providers | a provider that breaks an assumption the per-block fetch or the head trigger rests on | whenever a chain's providers change |
| 8 | Random test of the two paths | a path to a block that gives another state | before deploying a version that changes the live mode |

Reconciliation itself (SYNC.md 5.4) runs inside the service on every batch: it compares each clone's and each listed
router's book balance, read from the chain, with the gross flows of its calls plus its attributed transfers.

## 1. Contract assumptions

The rules hold only while the assumptions below do. Each is read from the source of **the contracts of this
document**: the book and its extension of v1-core `8ae05c4`, and the OloRouter, Broker, BrokerFactory, FlipStrategy and
FlipStrategyFactory of v1-periphery (`src/`), the contracts the configured deployments run (CONFIG.md 5). No
separate test suite checks the assumptions in the contract repositories. The fuzzing harness (2) runs these contracts
and fails when a rule's assumption breaks, and reconciliation (SYNC.md 5.4) reports what reaches a running deployment.

| Id | Assumption | Entries it covers | Rules that depend on it |
| --- | --- | --- | --- |
| A1 | **Pre-settle.** Every token Transfer of the entry happens before its book log, and that log is the entry's last book log | `place`; `take` in every settle mode; `takeAndPay`; `takeThenRest`, with and without fills; `deposit`; `withdraw`; `withdrawTo`; `collectFees` | EVENTS.md 7.3, 7.4 |
| A2 | **Post-settle.** The entry emits all its book logs first, then makes every Transfer | `claim`; `cancel` and `modify`, with and without fills; `manageBatchSubs`, every kind; `settlePositionToAddress`, pool and batch; `multicall` with every kind of op, DEPOSIT, WITHDRAW and TAKE (with and without REST) included | EVENTS.md 7.3, 7.4 |
| A3 | **Token-free entries.** Listing, configuration, settings, warming and `flash` emit no Transfer of their own. `flash` credits and debits the borrower's book account and leaves the lock open during its callback, whose book calls are ordinary entries with their own windows | the listing entries, the configuration and settings setters, warming, `flash` with a callback that calls settling entries | EVENTS.md 7.3 |
| A4 | **Lock.** While an entry that settles runs, a call into any book entry from a token hook or a pay callback reverts, so no book log comes between an entry's Transfers and its log. Two entries take no lock: `transferOwnership` and `acceptOwnership` (`OwnerProposed`, `OwnerSet`), which only the book's owner and its pending owner can call. The lock keeps out book calls, not transfers: a hook or a pay callback can still send any token to the book's address | every entry of A1 and A2, with a token whose `transfer` and `transferFrom` call back into the book, and with a pay callback that calls the book | EVENTS.md 7.3, 7.4 |
| A5 | **Exact amounts.** A pull delivers exactly its amount, or the entry reverts (FeeOnTransfer); a pull through a pay callback is checked as the book's balance, so the callback may make it in several Transfers. A Take's push carries `got` and is the last Transfer before the Take. A Withdraw's push and a Deposit's pull are the last Transfer before their log and carry the logged amount. A push is not measured: a token that takes a fee on a transfer out of the book logs less than the amount, and may log the fee as a Transfer of its own (S6, 2); a recipient's token hook can send a token to the book after the push | `take`, `takeAndPay`, `takeThenRest`, `withdraw`, `withdrawTo`, `deposit`, with a standard token and with a fee-on-transfer token | EVENTS.md 7.3 steps 1 and 2; the exact rule of 7.4 |
| A6 | **Caller only.** An entry credits and debits only `msg.sender`'s account and the fee pot (`balanceOf(id, 0)`), which a settle's fees credit and `collectFees`, open to anyone, empties to the fee recipient; no entry changes another address's book balance | every entry: the `balanceOf` of an unrelated address is unchanged | SYNC.md 5.4 |
| A7 | **Router.** <ul><li>A take from the sender (FROM_SENDER, FROM_PAYER of an earlier build) pulls exactly `paid` of its input token from the router's caller; for native ETH in, from the router itself after it wraps the ETH.</li><li>A TO_RECIPIENT take pushes exactly `got` to the recipient, or to the router itself only for an unwrap, unless its rules have it wait (A12).</li><li>A take with neither flag moves no token.</li><li>The router is never a recipient.</li></ul> Before a take, the router calls what the trade names: a FLIPS hop of an earlier build `flip` on each strategy of the route, any address; a take with rules its rules contract, any address too. A FlipStrategy moves no token there (its clone's book calls settle in the clone's account), and FlipRules calls nothing else that does, but another contract can make book calls and Transfers of its own between two takes | OloRouter's `swap`; an earlier build's `swap`, `swapRoute` (every flag combination, a FLIPS hop), `swapWithPermit`, `swapRouteWithPermit`; native in and out | EVENTS.md 7.3 |
| A8 | **Broker.** A clone moves money to or from the book only in three ways, all with its owner: <ul><li>its pay callback pulls from the owner;</li><li>`withdrawTo` pushes to the owner;</li><li>`settlePositionToAddress` pushes to the owner.</li></ul> It never calls `deposit` (`depositToBook` is a multicall DEPOSIT, paid by the pay callback), never withdraws to another address, and its own calls never push to it. Others can send tokens to its address, the book's pushes of their own calls included, and before it exists (`createAt`). `listOpenAndRun` pays a listing's fee in the native currency, which no Transfer logs. A bulk's Flip operation calls any contract but the book, which then acts as itself: the book is not locked then, so that contract's own book calls and transfers, and the calls of other clones on which it holds a seat, come between two of the clone's book calls | every Broker entry and every bulk op (a Stream and a Flip included), by the owner and by a delegate, under both settlements | EVENTS.md 7.4 (the candidates, and what a clone's call can move); SYNC.md 5.4 |
| A9 | **Gross flows.** Each entry changes its caller's account by its gross flow (SYNC.md 5.4's table), plus what it pulled from wallets, minus what it pushed to wallets, whoever received it. `collectFees` is the exception: it pushes the fee pot's money and leaves its caller's account as it is | every entry of A1 and A2 | SYNC.md 5.4 |
| A10 | **Deferred settle.** A multicall's TAKE ops run first: each logs its `Take` (when it filled) and a REST's `Placed` (when it rested) before the stream's other ops and its `Ops`, and the stream's Transfers, netted per token, come after its last log (its `Ops`, or, when the stream holds TAKE ops alone and logs no `Ops`, the last log its TAKE ops made: a TAKE op that neither fills nor rests logs nothing) | `multicall` with TAKE ops alone, with TAKE ops and other ops, and with a TAKE op with REST; a Broker clone's Stream sent with AUTO and CALLBACK | EVENTS.md 7.3 (a multicall TAKE op), 7.4 (the candidates) |
| A11 | **One pull per token.** An entry asks its caller for each token it pulls once: one `_fund` per token of the call, a multicall's pulls netted per token (`_commit`), a take-then-rest's escrow paid with its take (`_finishTake`); with CALLBACK, `oloPayCallback` once per token pulled (OLO_INDEXING 3). A route pulls once per FROM_PAYER hop, each hop its own `takeAndPay`. A Broker clone's `oloPayCallback` makes that pull in one `transferFrom` from its owner, OloRouter's in one Transfer from the payer, or of WETH from itself for native ETH in; another caller's callback may use several (A5). No entry moves an amount of 0: `_push` sends none, `deposit` refuses one, a settle pulls only a shortfall above 0, a take's `paid` and `got` are above 0, and a release pushes only what is above 0. Inside an entry, the code its token transfers call can still send tokens to the book: a token's hook, and in `takeAndPay` the recipient of the output push, which comes before the `Take` (A4, A5). A Transfer from an address of a value above 0 then needs that address's own code or a contract it approved | every entry of A1 and A2 under WALLET, AUTO and CALLBACK; a multicall that pulls one token for several ops (PLACE ops, a DEPOSIT, TAKE ops with REST); a Broker clone's single calls and bulks under AUTO, a batch that pulls both its tokens included; OloRouter's FROM_PAYER hops, native ETH in included; a token whose hook sends tokens to the book during a pull and during a push | EVENTS.md 7.3 (Transfers of value 0), 7.4 (one pull per token) |
| A12 | **A router's events.** Of a router that logs `TradedOnBook` and `Traded` (OLO_INDEXING 4.5): <ul><li>Every trade logs exactly one of the two, after its takes, naming the router's caller, whose tokens or ETH alone pay for it, and the recipient, whom alone the trade pays: `Traded` in fields of its own, `TradedOnBook` by the word `dest` of the call, as it is. No trade and no sweep runs inside another one of the router.</li><li>Its takes from the sender all pay one token, those to the recipient all give one, and the two differ. A take from what the route holds spends no more than its trade's earlier takes gave, so the first take is from the sender.</li><li>Output that waited for rules is paid by one Withdraw at most, after the last take and before the event, to the recipient, or to the router for an unwrap. What the route still holds goes back to the sender by a Withdraw a token, after the event. A sweep's Withdraw comes right before its `Swept`.</li><li>`Traded` states what the sender paid and what the recipient received, whole, but of an output of 2^128 or more its low 128 bits; of its executor's words only `fills` holds any.</li></ul> | `swap`, with takes in every mode, several takes, rules that keep nothing, a part or all, an executor called and not called, native in and out; `sweepToFees` | EVENTS.md 7.1 to 7.3; ALGORITHMS.md 10.1; SYNC.md 5.4 |

**At a new deployment.** Before a change of the contracts of this document (a new deployment, a new build) is relied
on:

1. each assumption is read again in the new source, over the entries it covers, and the result is noted with the
   change;
2. the fuzzing harness (2) passes at the new commits, at the long run's size.

An assumption that no longer holds is a design change: this document, EVENTS.md 7.3 or 7.4, and SYNC.md 5.4 are
updated first, then 2 is run again.

**What a listed contract keeps.** The rules read every listed router, factory, clone and strategy alike, whatever build
made it (EVENTS.md 1.1). A contract is listed (CONFIG.md 5) only when it keeps this:

- **A router**
  - It calls the book itself, one book call a hop, by `take` and `takeAndPay` alone: no `multicall`, no resting order,
    no `flash` (EVENTS.md 7.3; SYNC.md 5.4).
  - Each paying take pulls exactly what it costs, in one Transfer from the router's caller to the book; native ETH is
    wrapped first and comes from the router. The book pays the recipient, or the router for an unwrap. What a route
    leaves in the router's book account goes back by the book's `Withdraw` (A7, A11).
  - Its logs are those of EVENTS.md 3.2, with their meaning. It logs an event for every trade, and keeps A12; or it logs
    none, and the wallet that trades sends the transaction, since its takes are their transaction's sender's (EVENTS.md
    7.2).
  - It answers `book()`, and `weth()`, the one WETH of the deployment's routers (SYNC.md 7.9).
- **A BrokerFactory and its clones**
  - The factory logs `BrokerCreated(owner, broker)` in the clone's own creation transaction, after the clone's first
    logs (EVENTS.md 2.1), and answers `book()`.
  - A clone's owner is in its code from its creation, for good (EVENTS.md 1.4).
  - A clone's money moves only between its owner's wallet and the book, inside the clone's own book calls, one pull a
    token a call (A8, A11).
  - A clone's logs are those of EVENTS.md 3.4 with their meaning, its seats' action bits those of ALGORITHMS.md 7.3.
- **A FlipStrategyFactory and its strategies**
  - The factory logs `StrategyCreated(owner, broker, strategy)` in the strategy's own creation transaction, after the
    strategy's first logs, at most one a clone, and only for a broker whose `factory()` is its `brokerFactory()`, whose
    book its constructor checks (EVENTS.md 2.1, 5.5).
  - `PolicySet`, `PairSet`, `PairCancelled` and `Flipped` have the words of EVENTS.md 3.5, their unused bits 0; a
    strategy numbers its pairs from 0 and never uses an id again.
  - A pair's legs are placed or modified right before its log, the bid first, in a move the ask first. A stream's `Ops`
    logs hold PLACE ops alone, the pairs in order, each log filled before the next begins, and the pairs' logs follow
    them in a row (EVENTS.md 5.6, "Which records a pair log binds").
  - A `Flipped` is logged only for a leg that grew: its stored amount is more than what the strategy found open there
    (EVENTS.md 5.6, "Whose cancel it was").
  - What makes an order a leg (FlipStrategy `_leg`, `legPairOf`), and what a flip claims, adds and rounds (`_flipPair`,
    `_movePair`): ALGORITHMS.md 7.3 computes them.

One that differs, with another event or meaning of one, money that moves another way, a payer who is not the sender, or
another flip, needs rules of its own first.

## 2. Differential fuzzing

The harness is `tests/attribution/` in this repository (ARCHITECTURE.md). It runs the real contracts on a local
chain and generates transactions whose true money movements it knows. It then compares the service's rows with that
truth.

**Setup.**

- **Chain.** An anvil chain with the contracts of 1, built offline from their commits' own trees, and deployed as on
  mainnet: the book; two routers over one WETH; a BrokerFactory, and three FlipStrategyFactories that serve it, so that
  a clone can have up to three strategies; and markets over the tokens below. All of them are listed.
  `tools/attribution/generate.sh` makes it once, with the harness's own test contracts, and it is frozen in
  `tests/attribution/fixtures/`, as the acceptance chain is (ACCEPTANCE.md 1). Its two routers log no event for a trade.
  Beside them each run places the OloRouter that logs one (EVENTS.md 3.2), listed last, and the contract that its trades
  name as their rules and as their executor, which does what a trade tells it (`tools/chain/Told.sol`): the code of both
  is the acceptance fixtures'. A run's first transaction has every wallet allow that router its tokens.
- **Tokens:**
  - two standard ERC-20s;
  - WETH, as WETH9 logs its transfers;
  - a fee-on-transfer token, whose fee its owner sets: none at the start, turned on during the run (P4);
  - a token whose transfers call back into the book. Its book calls are expected to revert (A4);
  - for the corpus's cases: a token whose transfers into the book also send another token to the book, a token
    that calls its registered recipients' hook, with a recipient whose hook sends a token to the book, and a token
    that calls its registered holders' hook before another moves their tokens into the book.
- **Actors:**
  - three owners, each with one to three clones; some clones have one to three FlipStrategies, each of another factory,
    and delegates;
  - two plain wallets;
  - one third party;
  - the book's owner, whose fee changes make new versions of a market.

  Each actor but the book's owner is an EOA whose code is a delegation to the harness's `Actor` (EIP-7702): it pays the
  book's callbacks, and runs the hooks of those tokens as it sets them in a transaction (S8's forms).
- **Sequencer.** A test-only contract that runs a list of calls in one transaction, as a smart wallet or an aggregator
  would. A transaction can then mix any actions of any actors that authorized it. The book's owner has no code to act by
  there, so a fee change drawn beside other actions does nothing: only one that is a transaction of its own makes a new
  version.

**Scenarios.** Fixed cases the generator draws by their ids, each a tag of its own (below); the corpus holds a run of
each. O is an owner and C one of O's clones.

| Id | Scenario |
| --- | --- |
| S1 | O withdraws from its own account to itself in a transaction where C acts: the Withdraw's caller is O, not C, so it makes no row (EVENTS.md 7.4) |
| S2 | a third party flips C, then sends to O, by `withdrawTo(…, O)` from its own account or by a swap whose recipient is O: the Transfer is the Withdraw's or the Take's alone (EVENTS.md 7.4's exact rule) |
| S3 | O interleaves the calls of two of its clones: one pull per token tells the two calls' pulls of one token from O apart; a Transfer of which both calls stay candidates gets `attributed = false` on both rows (EVENTS.md 7.4) |
| S4 | a Transfer with O placed between a post-settle and a pre-settle call, one of them C's (a flip makes C act); a Transfer of value 0, which anyone can log either way, is left out (EVENTS.md 7.3) |
| S5 | another Transfer to or from the book in a router take's transaction: a plain transfer to the book's address equal to the take's `paid`, just before the take's output Transfer (EVENTS.md 7.3: only the take's own window, exact values, settle order); the takes whose payer is read from it are counted (P3) |
| S6 | a fee-on-transfer token, whose pushes log less than the book moves: its pairs show a `mismatch` (SYNC.md 5.4; P4) |
| S7 | no transactions: a later contract build that breaks a rule, which 1 finds by re-reading the assumptions and this harness by running at the new commits |
| S8 | O's own code sends O's tokens to the book's address in a transaction where C acts: from O's wallet (a smart wallet, an EIP-7702 account) right after or right before C's call, from a token's hook inside C's settle, or as the recipient of a swap O pays (EVENTS.md 7.4: one pull per token, and what a clone's call can move); the rows that read such a transfer as C's are counted (P1, P2) |

**Generator.** Each transaction is one to eight actions, drawn with weights from:

- clone calls by the owner or a delegate:
  - place, amend, cancel, take, take-then-rest, and the batch calls;
  - claim, with Internal and with OwnerWallet settlement;
  - bulks with a Stream operation, and with a Flip operation before a take, the Flip naming a strategy of another
    clone, one of the same clone (skipped: Locked), or a contract that is no strategy (A8);
  - `depositToBook`, and `withdraw` of an amount and of the whole balance (`type(uint256).max`);
- clones made during the run with `createAt`, their first calls in the transaction that makes them, by a wallet that
  approved the clone's address before it existed;
- the owner's own book calls: place, take, take-then-rest, claim with WALLET settlement, `deposit`, `withdraw`,
  `withdrawTo`, a place and a take paid by CALLBACK (the wallet's `oloPayCallback`, which first tries a book call: A4);
- trades through the router that logs events, by one take, by two of one market, or by a route's takes, now and then
  with half of a take's output left for the sender; to anyone, native ETH in and out, a random channel; one in three with
  rules that have the output wait and keep none, a part or all of it, and one in five with an executor;
- router swaps through either of the other two routers, and through both in one transaction: `swap` and `swapRoute`, with
  these variations:
  - one to four hops, random hop flags, a FLIPS hop;
  - payer an owner or a wallet; recipient anyone, an owner included;
  - native ETH in and out;
- third-party calls:
  - `flip` on any strategy, and pairs hosted, amended and cancelled through it (some cancelled after flips, and one
    moved into a newer version by a fee change and a flip, then cancelled); pairs hosted with one leg empty, alone and
    three or more at once, some naming a position another pair of the same call or of another strategy of the clone
    names;
  - orders the clone places itself at the positions its strategies' pairs name, on a leg's side and at its tick, right
    before a strategy's call among them;
  - `withdrawTo` to an owner;
  - a swap whose recipient is an owner;
- a plain ERC-20 transfer to the book's address.

One transaction in five is, when the model has something for it to act on, one of these biased sequences instead, each
drawn as often as the others and tagged with its name; the corpus holds a run of each:

- `B1`: a post-settle call followed by pre-settle calls of other callers on the same token, the clone's owner's own
  `deposit` first (EVENTS.md 7.4's exact rule);
- `B2`: equal amounts in adjacent calls;
- `B3`: two clones of one owner interleaved;
- `B4`: a router take followed by the clone's pull of its input, right after the take's log (no router take is a
  candidate of what follows it: EVENTS.md 7.3);
- each scenario by its id (`S1` to `S5`; S6's are the fixed fee-on-transfer steps every run makes, tagged `S6`),
  and `S8`: an owner's plain transfer of a token its clone's call, paid from the clone's account, did not
  pull, then the clone's account emptied of it and the owner's plain transfer right before the clone's call that
  pulls it (EVENTS.md 7.4, "One pull per token");
- `S5a` and `S5b`: S5's route whose plain transfer is one more than `paid`, or `paid` of another token than the
  take's input, which EVENTS.md 7.3 tells from the take's input;
- S8's other forms, the owner's own code sending the owner's tokens to the book inside another's settle: `S8a`, a
  token's hook of the owner run when its clone's Stream pulls that token after its `Ops`, sending the token the stream
  pulls next (the book takes a pull only when its balance of the token grows by exactly the amount, so a hook inside a
  pull sends another token): the hook's transfer comes first and is read as the clone's, and the clone's pull of that
  token loses its row; `S8b`, the owner the recipient of a swap it pays, whose hook sends a token of its clone's market
  right after the clone's call;
- `R1`: a router take paid by a clone's owner whose recipient's token hook sends the input token to the book;
- `H1`: a clone's batch in the market of a token that, pulled into the book, sends another token to it;
- `H2`: a router take selling that token, whose pull puts the other token's Transfer between the take's input and its
  output (EVENTS.md 7.3: a window that holds more than the take's own Transfers);
- `EV`: a trade of one wallet through the router that logs events, a swap of another through one that does not, and a trade
  of a third through the first again, in one transaction (EVENTS.md 7.3: two swaps with an event, one without);
- `MV` and `MVa`: after a fee change, a transaction of its own, that makes a new version of a pair's market: a wallet's
  take of part of one of the pair's legs, the clone's own cancel of the other, and a flip that moves the pair, whose
  other leg then holds what that part makes alone (EVENTS.md 5.6, "Whose cancel it was"). In `MV` that is less than the
  clone cancelled; in `MVa` more, a take of the other leg having left little of it before the cancel;
- `TR`, `ST`, `CT`, `CB`: a wallet's and a clone's take-then-rest; a clone's bulk of a Stream operation, a TAKE op
  with a PLACE op (its `Ops` the stream's last log) and a TAKE op alone (its `Take` the last), whose pulls follow that
  log (A10); a clone's single take; a wallet's place and take paid by CALLBACK.

The corpus's scenarios' run checks that each took the effect it is for: all its actions succeeded, S5's take was counted
and S5a's and S5b's hostile transfer was sent with their second take's flows unknown, an S8 was counted (P1's and P2's
for S8a), S2's and S4's flip ran, MV's and MVa's pair moved after the clone's own cancel of as much as its flip logs or
more, and of less, R1's, H1's and H2's hooks sent to the book, B4's clone pulled right after the router take's log, ST's
clone pulled after the transaction's last book log (the stream's deferred settle), CB's wallet paid itself in its pay
callback, CT's take was a clone's, TR's a clone's or a wallet's, and EV's two trades and its swap each took something.

Every other transaction is tagged `random`.

**Truth.**

- **Who moved each Transfer.** The local anvil chain's `debug_traceTransaction` with the call tracer gives each
  transaction's call tree; no external provider is involved. A Transfer is a book call's own when the token call that
  logged it was made by that call of the book itself (a pull or a push of the book) or by the pay callback the book
  called on that call's caller. The money is that call's caller's. A Transfer that other code made while a book call
  ran, deeper in its subtree (a token's hook, a recipient's hook), is no book call's, as a plain transfer is not: it has
  no caller.
- **Swaps.** The router's return values give each call's `charged` and `received`. Through the routers that log no event
  a transaction's calls are one swap, with their sums; each call of the router that logs one is a trade of its own, whose
  sender, recipient, channel and native ETH in or out are the call's (`docs/OLO_ROUTER.md`, "The entry"). A router take's
  own Transfers (above) give its true payer and recipient: the payer of the one into the
  book, the recipient of the one out of it, none when it has none.
- **Pairs.** Each strategy's `legPairOf`, read from the chain after each transaction at every position a pair of it has
  named, and who placed each order, the strategy or its clone's other callers, from the call tree. What a leg held before
  a move: what the book answered the strategy that read it (`orderOf`), from the call tree too.
- **Assumptions.** The same call trees show what A4, A5, A7 and A8 of 1 say of each transaction, and of A12 that a trade
  logs one event, which names its caller and, a `TradedOnBook`, holds the call's `dest`. A transaction that breaks one
  fails the run, naming it. A push of the fee-on-transfer token once its fee is on logs the fee as a Transfer of its own
  to the token's owner: that Transfer is the token's (S6), not a clone's or a router take's money with another address.

**Properties.** Every failure prints its seed and transaction.

| Id | Property |
| --- | --- |
| P1 | **Sound.** Every `broker_transfers` row is of its Transfer (its token, amount, direction and owner) and of a registered clone of that owner, and no row has a Transfer of value 0 (EVENTS.md 7.3). A row with `attributed = true` belongs to the true caller, except S8's case: a plain transfer of the clone's owner's own tokens into the book whose only candidate is the clone's call. The rows of a push of the fee-on-transfer token once its fee is on are not read against a caller: its Transfers do not carry the amount the book moved, so no rule can read them as their call's (S6: the row's pair mismatches, P4). A row with `attributed = false` has its clone's call and another caller's among its Transfer's candidates. The candidates are EVENTS.md 7.4's, read by the harness from the chain's own logs (their kind, settle position, named caller and what they can move). S8's rows are counted and reported, not failed |
| P2 | **Nothing lost.** Every true external flow of a clone has a row for that clone, with `attributed` true or false, except a push of the fee-on-transfer token once its fee is on, whose Transfers do not carry the amount the book moved (S6), and S8's: a clone's pull whose row a plain transfer of its owner's, before it inside the clone's settle, took |
| P3 | **Router.** <ul><li>A take with `flows_known = true` has the true `in_from` and `out_to`.</li><li>The swap rows are the swaps that moved something, no more and no fewer: one a transaction for its calls of the routers that log no event, its sender's, and one a trade through the router that logs one, its caller's, with its channel.</li><li>A swap row with a determined side has `amountIn = charged`, or `amountOut = received` for the receive side.</li><li>Its payer and recipient are the true ones, null for native ETH as ALGORITHMS.md 10.1 says.</li><li>`kept` is null exactly for a swap without an event and for one with a take of unknown flows. Where a transaction's trades through the router that logs events all have it, their `kept`, summed by `tokenOut`, are what its book account of every token gained in that transaction, by the balances read from the chain.</li></ul> P3 holds for every take except S5's case: a take whose input came from the router's account and whose `in_from` is the sender of a plain transfer of its input token to the book, of value `paid`, in its window (after the book log before it), its `out_to` the true one. Such takes are counted and reported as S5, not failed, and a swap row's payer that one of them read is not failed either |
| P4 | **Reconciled.** No batch has a `mismatch` outcome (SYNC.md 5.4, with balances read every batch), except on a pair of the fee-on-transfer token once its fee is on, whose pushes then log less than the book moves (S6). There a mismatch is allowed, and one is required for the withdrawal of that token the run makes from a clone, alone in its transaction, after the fee is turned on: S6 is reported, not hidden. A mismatch of a clone or the router and a token in a batch that holds a case P1, P2 or P3 counts of them (S5, S8) is that case's |
| P5 | **Deterministic.** A chain generated twice from the same seed gives the same transactions, rows and state hashes, and so does each split of its blocks into batches that the seed draws: one block a batch, a few blocks a batch, and the whole chain in one range. The balance reads of SYNC.md 5.1, which follow the batches' ends, are left out |
| P6 | **Flip counts through an import.** A deployment imported from a snapshot at any block of the run and synced on to its end gives every strategy the same `flips` and `roundTrips` (ALGORITHMS.md 11.4), and the same full hash, as the replay from the start, pairs cancelled before the snapshot's block included. Both count the strategies' own `Flipped` logs, each of which has its `flips` row. A move's row has as `grown_by` the leg's amount less what the leg held right before, 0 for a leg that `legPairOf` does not give the pair; it is not judged where the service has the leg's position bound otherwise, which P7 judges. The moves after the clone's own cancel of the leg are counted and reported, by whether it ended less than the `Flipped` logs |
| P7 | **Pairs.** After every transaction, each strategy's bindings equal its `legPairOf` at every position a pair of it has named (EVENTS.md 5.6, "Pairs and legs"). Each record created in the transaction is of the pair for which the strategy that placed it placed it, and of none when no strategy did ("An order's pair"). The two shapes that the logs do not tell (EVENTS.md 5.6) are counted and reported, not failed |

The share of Transfers with `attributed = false`, and of router takes with `flows_known = false`, is reported per
scenario: the tag the generator gives each transaction (`random`, each biased sequence, each scenario). Each share
is stored as a baseline in `tests/attribution/baseline.json`, as its counts (unknown, all), by run: each fixed seed's
run in each set (Runs, below), each corpus file's, and the long run. CI fails when either share of a tag rises more
than one percentage point above its baseline, or a tag has none: a rule has become less precise. Each tag's baseline
of a fixed seed's run and of a corpus file also holds the cases counted in it (S5, S8), which the run must count
exactly, so that a case counted anew, or one no longer counted, fails; the long run, whose seeds change on each run,
sums them and reports them. A change that moves a baseline rewrites it with the change
(`OLOBOOK_ATTRIBUTION_BASELINE=write` writes the runs' shares).

**Corpus.** `tests/attribution/corpus/` holds `scenarios.json`, a run of each scenario and of each biased
sequence: 270 transactions, every third one the next biased sequence or scenario in turn, made once
(`OLOBOOK_ATTRIBUTION_CORPUS=write`) from the first seed whose run passes and in which each took the effect it is for
(the effects listed under Generator, which every replay checks again). It also holds every failing seed's run. Each is the list of the transactions
it sent, replayed as written, so it still reproduces its case when the generator's draws change; a failing seed's
file also keeps the blocks its reference mined while it awaited the daily export, which a replay mines at once.

**Runs.**

- Every run of `scripts/check.sh`: the smoke set, which is the corpus and a run of 60 transactions of the first fixed
  seed.
- When a change moves the pinned `olobook-core` commit (the attribution rules and the flows are core's,
  ARCHITECTURE.md), or changes `src/pipeline/reconcile.rs`, the rows the harness reads (their writers
  `src/store/rows/periphery.rs` and `history.rs`, the reads `read_takes.rs` and `read_swaps.rs`,
  `src/api/account_history.rs`) or the harness (`tests/attribution/`, `tools/attribution/`, the support files it compiles in
  by `#[path]`, and the contracts it places): the full set, 250 transactions of each of
  8 fixed seeds (2,000) plus the corpus.
  `scripts/check.sh` reads this from the change since its base, its commits and its uncommitted files, the base being
  `OLOBOOK_ATTRIBUTION_BASE`, else `origin/main` (`scripts/check/attribution-set.sh`).
- The long run (`tests/attribution/nightly.rs`), which a scheduler may run as shards: for example 200,000 transactions
  drawn as above (one in five a biased sequence or a scenario, the rest random), 25 shards of 16 seeds of 500
  transactions each, a shard running its seeds one after another, each within 10 minutes, the seeds new on each run. A
  shard runs every seed, failing or not; a failing run writes its transactions as a corpus file, with the blocks the
  reference mined while it awaited the daily export so that it replays the same chain, and the change that fixes the
  failure adds that file to the corpus (a failing run of the gate writes it as `candidate.json` next to its `run.txt`).
  After each seed a shard writes its counts so far and each seed's seconds; summed over every shard, the counts by tag
  are checked against `nightly` in `tests/attribution/baseline.json`, as above. Without that entry nothing is checked,
  and a run's sums can become it; a change of the generator, which changes what every seed draws, removes the entry.

## 3. Full-history replay in a rebuild

No release replays the full history beforehand: such a replay grows with each chain's history, and a release that
changes neither `REDUCER_VERSION` nor the rebuild epoch makes of the logs what the running one made (SYNC.md 7.7), so
the history it serves stays valid. A release that changes either number is a rebuild (SYNC.md 7.7): its new stack
replays every chain from its start beside the serving one, and traffic moves to it only once it is ready (SYNC.md 7.7
step 2: every deployment `live`, `verify` passing for each, and no reconciliation `mismatch` since it went live).

Reconciliation (SYNC.md 5.4) reads no balance in backfill, so the replayed history before the new stack went live is
not reconciled. A replay that reconciles it too (`reconcile_in_backfill = true`, CONFIG.md, with providers that serve
archive state, into a scratch database) is no step of a release or of a rebuild; it stays a diagnostic, run by hand.

The baselines of 4 are the shares of unknown rows and of unknown takes over the first 7 days live, and again over a
rebuild's first 7 days live, whose rules may attribute otherwise.

**What no check covers.** Reconciliation compares balances, so it does not see:

- the display fields of swap rows (payer, recipient);
- attributions that cancel out within one batch;
- which candidate was the true one for an unknown row.

The fuzzing harness (2) covers these cases on generated transactions, not on mainnet.

## 4. Metrics and alerts

| Signal | Source | Alert when |
| --- | --- | --- |
| Account mismatches | `olobook_reconcile_total{outcome="mismatch"}` (SYNC.md 9) | any |
| Unknown attributions | `olobook_attribution_unknown_total{kind}` per day, divided by that day's `broker_transfers` rows (kind `transfer`) or router takes (kind `router_take`) | above twice its baseline (3) for three days in a row |

The live mode's other alerts are SYNC.md 9's.

## 6. Fork test

The acceptance chain (ACCEPTANCE.md 1) and the random test's chain (8) run the pinned contracts with tokens made for
them. The fork test runs the service against the contracts and tokens deployed on mainnet, worth running before
deploying a version that changes how a block is read (SYNC.md 2.3, 10.4):

1. **Chain.** An anvil node forks a mainnet at a recent block, from a provider that serves the state of that block.
   A deployment's book, routers and factories (CONFIG.md 5), and the real tokens of their markets, are on it as on
   mainnet.
2. **Transactions.** Accounts impersonated on the fork (`anvil_impersonateAccount`: holders of the markets' tokens,
   and the book's owner where an action needs it) send OLO transactions: a clone and its strategy created, a call to
   the new clone in the creation's block, router swaps, deposits and withdrawals, a market listed over a token the
   book has not registered yet, so that its metadata is read from the real token.
3. **Runs.** The same blocks are synced by catch-up rounds alone and by the live mode with the per-block fetch. Each
   run of a deployment whose snapshots are published first imports the same snapshot of the deployment (STATE.md
   8.3), and syncs on from its block, so a run replays a day of history at most, whatever the deployment's age; a
   rebuild release (SYNC.md 7.7) imports a manifest of its own new stack instead. A run of a deployment without a
   published snapshot replays it from the book's start block.
4. **Checks.** The runs have the same full hash at every block both applied and the same state and tables at the end
   (ACCEPTANCE.md 1); the state matches the forked chain at the last block (STATE.md 9.2).

Before a router or a factory is added to a deployment (CONFIG.md 5.1), the same test is run with it: a second set, a
router, a FlipStrategyFactory for the listed BrokerFactory's clones, and a BrokerFactory with a FlipStrategyFactory of
its own, is listed before it is deployed on the fork, with CREATE2, and used after, a clone with a strategy of each
FlipStrategyFactory and a swap through each router among its transactions. The checks are the same. The set's contracts
are the deployment's own again, from the creation code of a creation transaction or of the deterministic deployment
proxy.

The deployment's router has to be an earlier build, one with `swapRoute`, which the swaps call. An OloRouter of one entry
does not have it, and the test does not read its creation code from a OneTimeDeployer's transaction: the acceptance
tests run that router (ACCEPTANCE.md 8, `R3`).

It is `tools/fork/`, run by hand before such a release, with the provider's URL in the environment, on a deployment of
the deployments file (`tools/deployments.toml`, whose keys `tools/deployments.example.toml` shows). It reaches a mainnet
provider, so it is not a test of the suite: nothing `scripts/check.sh` runs reaches the internet (CONTRIBUTING.md R28).

## 7. Providers

The live mode rests on what providers do, which no local test can show. So each provider of a chain is probed, with the
key its deployment uses, before it is configured and again whenever it changes (a new provider, or a new endpoint or
plan of one). The probe is `tools/probe/`, run by hand with `tools/probe/run.sh <deployment>`, a deployment of the same
file, which asks for each provider's `rpc_http` and `rpc_ws` URLs with a hidden prompt and prints, per provider and per
check, pass, FAIL or needs-judgement with its evidence, never a URL or a key (tools/probe/README.md). It reads only. It
checks:

- **The chain id**, over HTTP and over the WebSocket: the configured chain's (SYNC.md 3.2).
- **An unknown block.** An `eth_getBlockByNumber` of numbers far above the provider's head answers `null`, or an error
  that SYNC.md 2.5 reads as not found ("Not found"): that answer is what sends the per-block fetch's hedged ask to
  another provider at once (SYNC.md 10.4, "Hedged asks"). Any other error is asked again 3 s later and, still such,
  needs judgement. A known block, the provider's head − 5, answers its header.
- **An unknown hash.** An `eth_getLogs` by a hash that no block has, asked alone and in a batch beside a header, 30
  times each, answers an error that SYNC.md 2.5 reads as not found. A list fails, an empty one above all: the live mode
  reads a block's logs on their own by its hash (SYNC.md 10.4), and would take a block the provider does not have yet
  for one without logs. Another error needs judgement.
- **Batches**: a JSON-RPC batch, which a provider may refuse (SYNC.md 2.5).
- **Finality tags**: it answers `safe` and `finalized`, and how many blocks and seconds each is behind its head
  (SYNC.md 3.4). A provider without a tag needs judgement: a `finality` tag that names it reads that provider's latest
  block less the depth instead; a `finality` depth reads no tag.
- **State depth**: an `eth_call` pinned by the hash of the block a depth set by chain below its head answers, where the
  verification reads the state (STATE.md 9.2): 100 blocks on Ethereum, whose `finality` is `"finalized"`;
  2,000 on Robinhood Chain and 1,000 on Base, whose `finality` is the depth 64 (about 3.3 minutes of each). A provider
  that answers at a recent block but not there fails: a verification against it would end without a verdict.
- **Code by hash**: an `eth_getCode` pinned by a recent block's hash answers the book's code, and none for an address
  that has none; and one at a hash of no block fails. A start whose configuration names a new router or factory lists it
  when it has no code (SYNC.md 7.9), so a provider with an empty answer for a contract, or for a block it lacks, fails:
  an address whose past was never read could be listed by it.
- **Metadata gas**: an `eth_call` naming the gas a token's metadata call names (30,000,000, SYNC.md 5.3), pinned by a
  recent block's hash, answers, and one of code that answers the gas it starts with, placed by the call's state
  override, starts with 29,000,000 or more. A provider that refuses the gas while it answers the same call naming none
  fails: a token's metadata call gets no answer from it, so the token stays pending. One that starts the call with
  less (a cap it lowers the gas to, or a fee for the call's data taken out of it), or without state overrides, needs
  judgement: a metadata call may then run with less gas on it than on the others.
- **Execution failures**: three calls of code placed by a state override, one that reverts with no data, one that
  reverts with data and one that runs an invalid opcode, each answered with an error that SYNC.md 5.3 reads as a
  failure in execution. A provider with an error that reads otherwise fails: a token whose `symbol()` reverts would be
  no answer from it, and with too few other answers the token would stay pending through all its tries. A call
  answered as a success, or a provider without state overrides, needs judgement.
- **Metadata time**: how long a call takes that burns all of a metadata call's gas (30,000,000), its code, a loop of
  `KECCAK256`, placed by a state override. One that ends out of gas passes, with its time and that of a call that burns
  nothing beside it: the provider ran the most a metadata call can ask of it within its own time limit. One the provider
  stopped before, with another error, shows that limit and needs judgement, as does one with no answer within the 30 s
  of SYNC.md 2.5, or a provider without state overrides: a token whose call takes that long has no answer from it.
- **Heads**: its WebSocket sends at least two `newHeads` notifications within the wait (SYNC.md 10.3).
- **Canonical heads**: each head it notified is the block its number reads as over HTTP a moment later. A head of
  another hash, such as a preconfirmation the chain did not keep, needs judgement: a block's header is taken from its
  pushes (SYNC.md 10.4, "Pushed headers"), so enough such providers would have the service take blocks the chain drops,
  and roll each back. A chain with them sets `live.push_headers = false` (CONFIG.md 3.4).
- **Pushed headers**, all providers watched side by side for some minutes: each notified header gives the hash it states
  (SYNC.md 10.4), and one block in 2 s has the same header fields over HTTP. Another hash or another field fails; a
  header that lacks a field of its hash needs judgement, since it never counts and every block of the chain may then be
  read over HTTP. The evidence says how long after the first provider's push of a block this provider's comes: past the
  250 ms the live mode waits, it does not count.
- **Logs at a push.** For the same blocks, the logs of a contract with many are asked for by the block's hash as the
  provider's own push of it comes, as the live mode asks for them, and again 3 s later; and in a batch beside the header
  as the first push of any provider comes. None at first and some later fails: the provider says of a block that it does
  not have yet that it has no logs.
- **One backend.** No two providers resell one backend (CONFIG.md 3.4), which no probe can prove: it prints their
  fingerprints side by side (client versions, the errors of the same bad requests, an `eth_getBlockByNumber` of an
  unknown block among them, the head read at one moment), for a person to judge.

A provider with a FAIL should not be configured, and each needs-judgement is best decided before the provider is, with
the report kept beside the decision.

## 8. Random test of the two paths

The live mode reaches a block by two paths, catch-up rounds (SYNC.md 2) and the per-block fetch (SYNC.md 10.4), which
must give one state. ACCEPTANCE.md 6 checks that on fixed scripts; this test checks it on random ones. It stands on
its own: it needs neither the fuzzing harness of 2 nor its truth.

**Chain and service.** An anvil chain with the pinned contracts deployed as for the acceptance scenarios (ACCEPTANCE.md
1, "Chain"), and the service with one provider, the anvil node and its own WebSocket, as for scenario L's L1 and L2
(ACCEPTANCE.md 1, "Providers").

**A run** is drawn from its seed:

- **transactions**, OLO ones at random: clones and strategies created, calls to a new clone in its creation's block
  and in the block after it, mined at once, so that the live mode reads that block before it knows the creation
  (SYNC.md 10.4, "Discovery in flight"), orders placed, taken, modified, cancelled and claimed, router swaps,
  deposits and withdrawals, markets listed over tokens the book has not registered yet; several of them in one block
  at times (automine off, blocks mined by the test);
- **reorgs**: `anvil_reorg` of the last few blocks.

Everything a run does follows from its seed and the blocks the test mines, never from the wall clock's order of
events, so a seed replays the same run. A failure prints its seed. How many runs a release takes, and of what length,
the implementation decides.

**Checks.** While the run mines the chain, a service follows it in the live mode, which takes blocks only at the head;
once mined, the chain is synced again by catch-up rounds alone. Then the two syncs have the same full hash (STATE.md
9.1) at every block both of them published (catch-up skips final blocks with no log, SYNC.md 6.1), and the same state
and tables at the end (ACCEPTANCE.md 1). Runs whose live mode goes by the logs bloom, and takes blocks from pushed
headers (SYNC.md 10.4), must give it too.

**Three providers.** One `anvil` cannot show a reorg that the providers follow one after another. A second random test
does, `tests/integration/live_reorgs_random.rs`, over three scripted providers, two of which must agree. The chain grows
a block or two at a time, and one step in three replaces up to four of its last blocks. Each provider's HTTP side and
WebSocket follow at times of their own, the third provider further and further behind; after a reorg some push their new
head alone, as geth does, the others every block of the new branch; now and then a push is left out, sent twice or out
of order, or one connection or every one is lost. Runs go by the logs bloom or without it, with `finality` a tag or a
depth, and beside planned handovers (SYNC.md 7.8), beside kills of the process, or beside neither. The deployment must
reach the heads, publish no block twice (one that was replaced is never taken again), never pause, keep `fc` on the
chain, and end with the tables of a reference that saw the last chain alone. The gate runs a few seeds; a change to
SYNC.md 10 takes some hundreds.

It is worth running before deploying a version that changes SYNC.md 10 or its code. The first is
`tests/acceptance/live_random.rs` (ARCHITECTURE.md, "Code layout"), beside the scenarios whose support it uses; it
reaches nothing outside the machine.
