# Attribution harness fixtures

The chain of docs/VERIFICATION.md 2 ("Setup"), frozen. `tools/attribution/generate.sh` made every file here but
`params.json`, once, from v1-periphery and v1-core `8ae05c4` (the contracts of VERIFICATION.md 1: their shipping builds,
built offline from the commits' own trees; `generate.sh` takes the periphery's as `--periphery-commit`) and anvil 1.8.5;
it is not part of the gate. A file that changes is regenerated whole, never edited by hand.

| File | What |
| --- | --- |
| `params.json` | Written by hand: anvil's parameters (the mnemonic, the chain id, the genesis time, the block time, the finality lag) and each actor's anvil account index, which `tools/attribution/Setup.s.sol` holds as constants too |
| `chain.state.json.gz` | The anvil node after `Setup.s.sol`'s `deploy()` (one transaction a block from block 1) and the actors' delegations, as `anvil --dump-state` wrote it, gzipped. The harness loads it with `anvil_loadState` |
| `deployment.json` | Every address of the deployment and of the harness's contracts (the hooked recipient's included), the book's deployment block (its `startBlock`), the chain's last block (`prologueLastBlock`), the tokens, the markets (id, base, quote), the clones (owner, strategies, delegate) and the actors' addresses |

## The deployment

As on mainnet, from the shipping artifacts, sent by `D`, the book's owner: the book's extension and the book (`D` its
fee recipient, a global fee floor of 50 ppm), the global maker share (75%), WETH, the tokens and the hooked recipient,
eight markets (TKA/TKB, WETH/TKB, TKA/WETH, FEE/TKB, HOOK/TKB, HOST/TKB, RCPT/TKB, SHK/TKB, each at 500 ppm with 4
significant figures), then two routers with WETH (each reads WETH's registry id when it is built), the BrokerFactory
and three FlipStrategyFactories that serve it, all listed, and the harness's Sequencer, `Actor` code and the strategy
that is no FlipStrategy
(`hostileStrategy` in deployment.json: its `flip` sends the amount its order word's position and its rest position
name (the low and the high 32 bits), when that is not 0, of its TKB, or of its TKA when its `probes` is 1, to the
book's address: S5's transfer of a hop's `paid` and its kinds; otherwise it deposits 1 TKB of its own into its own
book account and sends 1 TKB to the book's address, while it holds them; it holds 10^6 TKB and 10^6 TKA). SHK, the
token with holders' hooks, calls a registered holder's `tokensToSend` when another than the holder moves the holder's
SHK into the book, before the move. Each actor but `D` and `X` is given 10^12 of each token and 1,000 WETH, allows
both routers and the book every token, and registers with SHK; the owners also register with RCPT, the token with
recipients' hooks. Their `Actor` code runs those hooks as the actor sets them (tools/attribution/Sequencer.sol,
`setHooks`), doing nothing until it does. The owners make their clones with `createWith` and allow each every token:

| Owner | Clone | FlipStrategies, by factory | Delegate |
| --- | --- | --- | --- |
| O1 | 1 | none | none |
| O2 | 2 | first, second | W1 |
| O2 | 3 | none | none |
| O3 | 4 | first, second, third | W2 |
| O3 | 5 | none | T |
| O3 | 6 | third | none |

A delegate is seated on every market with every action. Each FlipStrategy's owner enables its flips (`setPolicy`, any
fill eligible) when it makes the clone.

## The tokens

- `TKA` (18 decimals) and `TKB` (6 decimals): standard ERC-20s that log every Transfer at its amount.
- `WETH`: WETH9, its events included (`HarnessWETH`): every transfer logs a Transfer. The periphery's MockWETH logs
  none, which no chain's WETH does, so the book's WETH flows would show only as mismatches.
- `FEE` (18 decimals): takes its owner's fee on every transfer once `D` sets one (none in the fixture), logged as a
  Transfer of its own before the rest (VERIFICATION.md 2, P4).
- `HOOK` (18 decimals): each transfer the book makes calls the book back, which the book refuses under its lock (A4).
- `HOST` (18 decimals): each transfer of it into the book also sends 1 TKB, which it holds (10^6 TKB), to the book from
  inside the pull.
- `RCPT` (18 decimals): calls a registered recipient's `tokensReceived` after each transfer to it, as ERC-777 does. The
  hooked recipient (`recipient` in deployment.json), registered when it is made, sends 1 TKB, which it holds (10^6
  TKB), to the book from its hook.

The random draws use the first five markets; HOST's and RCPT's are the corpus's cases (VERIFICATION.md 2).

## The actors

`O1` to `T` are EOAs whose code is a delegation (EIP-7702) to `Actor`, set with `anvil_setCode`: each sends its own
transactions as any EOA does, and acts as itself in the Sequencer's transactions, which `X` sends. `D` and `X` have no
code.
