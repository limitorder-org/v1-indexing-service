# The provider probe

The check of docs/VERIFICATION.md 7: whenever one of a chain's providers changes, each provider is asked, with the key
its deployment uses, what the live mode's reads rest on. It reaches the providers, so it is never part of
`scripts/check.sh` (CONTRIBUTING.md R28); the gate builds and lints it (the cargo example `probe`,
`tools/probe/main.rs`) and tests its checks against local providers (below).

## Running it

```bash
tools/probe/run.sh <deployment>
```

The deployment is a `[probe.<name>]` table of the deployments file, `tools/deployments.toml` or the file
`OLOBOOK_DEPLOYMENTS` names (`tools/deployments.rs`): its chain, its contracts (only the book is read), how long the
heads are waited for, how deep the state is read and how long the pushes are watched (below).
`tools/deployments.example.toml` has `ethereum`, `robinhood` and `base`, with placeholder contracts. The script builds
the probe, checks the deployment (`probe --deployment`), and only then asks for each provider's `rpc_http` URL and
`rpc_ws` URL, in `rpc_http`'s order (provider 0 first, the index the service's logs and `/v1/info` use), with a hidden
prompt: paste each and press Enter. An empty `rpc_http` URL ends the list; an empty `rpc_ws` URL is a provider without a
WebSocket. Before the prompts it turns tracing off (`set +x`) and drops any `OLOBOOK_PROBE_HTTP_<i>` or
`OLOBOOK_PROBE_WS_<i>` the calling shell had, so that only the URLs typed are probed. The report goes to stdout, the
prompts and the progress to stderr, so

```bash
set -o pipefail; tools/probe/run.sh ethereum | tee target/probe-ethereum.txt
```

keeps the report, which holds no URL (below). It exits 0 when no check failed, 1 when one did, 2 without its inputs.
Behind `| tee`, the exit code is the probe's only with `pipefail` set (`set -o pipefail` in bash and zsh, as above;
zsh also has `setopt pipefail`); the report's last line, `result: ...`, says the same in any case.

The providers are probed at the same time, so a run takes as long as its slowest provider, and then the time their
pushed headers are watched side by side (`watch_secs`, 3 to 5 minutes). Before that, a provider that answers takes well
under a minute: its unknown block check pauses 3 s and asks again when a block above its head draws an error that says
nothing of the block, its heads check waits for three heads, up to the chain's wait (below), and its canonical heads
check reads them 3 s later. A provider whose HTTP side times out, 30 s a request, takes up to about 12 minutes, its
unknown block check alone about 6.5: its head, five reads, the pause, five more, and the known block's.

The probe itself takes its inputs from the environment only, never from its command line:

| Variable | What |
| --- | --- |
| `OLOBOOK_PROBE_CHAIN` | the deployment, a `[probe.<name>]` table of the deployments file |
| `OLOBOOK_DEPLOYMENTS` | the deployments file, default `tools/deployments.toml` |
| `OLOBOOK_PROBE_HTTP_<i>`, `OLOBOOK_PROBE_WS_<i>` | provider `i`'s entries of `rpc_http` and `rpc_ws`, `i` from 0, up to the first `i` without an HTTP URL; the script sets them from its prompts |

## What it never prints or sends

- **No URL.** A provider's URL may hold its key (CONFIG.md 1). The script reads it with `read -s`, so it reaches
  neither the screen, the shell's history nor a command line, only the probe's environment, which other processes of
  the same user can read while the probe runs. The report names providers by index. Every text a provider sent (an
  error's message and data, `web3_clientVersion`) is masked before it is printed. Each configured URL becomes
  `<redacted>`, and so do these parts of it: its host, with and without the brackets of an IPv6 address; each host
  label, path segment, user, query key or value and fragment of six characters or more, as written and
  percent-decoded; and its password, whatever its length. Every other URL becomes `<url>`, every other host name
  ending in a common top-level domain (`com`, `io`, `org`, `net`, `xyz`, `dev`, `cloud`, `app` and a few more) becomes
  `<host>`, and a text is cut at 240 characters. A text is masked before anything shortens it: the unknown block check
  masks each error it lists, and the fingerprint of an unknown block's answer, before it folds their hex and cuts them
  at 80 characters, so that no cut can leave part of a key unmatched; the report masks every text again as it prints
  it.
- **No write.** Every request is a read: over HTTP `eth_chainId`, `eth_blockNumber`, `eth_getBlockByNumber`,
  `eth_getLogs`, `eth_call` (the book's `owner()`, pinned by a block's hash, naming no gas and naming a metadata call's;
  and code that answers the gas it starts with, that fails, or that burns all its gas, which the call's state override
  places at an address for that call alone), `eth_getCode` of the book and of an address without code,
  `web3_clientVersion` and one method no node has (`eth_noSuchMethod`, a fingerprint); over the WebSocket `eth_chainId`,
  `web3_clientVersion` and `eth_subscribe` (`newHeads`). No transaction.

## The checks

Each check prints `pass`, `FAIL` or `needs-judgement` for each provider, with its evidence: codes and messages as the
provider sent them (masked), counts and timings.

| Check | What it asks | pass | FAIL | needs-judgement |
| --- | --- | --- | --- | --- |
| `chain id` | `eth_chainId` over HTTP | the chain's | another chain's, or no answer (SYNC.md 3.2) | |
| `unknown block` | `eth_getBlockByNumber` of 5 blocks far above the provider's head (its head + 2^32 and on), as the per-block fetch asks a block a provider has not reached (SYNC.md 10.4 step 1), then of the block 5 below its head | each block above its head answered `null` or with an error SYNC.md 2.5 reads as not found, the known block with its header: a hedged ask then goes to a provider that has named the block at once (SYNC.md 10.4, "Hedged asks") | | an answer above its head that is neither (a rate limit, an overload, a timeout, a gateway's HTTP status, method not found), asked again 3 s later and still so: such a provider's reads of a block it lacks wait for `live.fetch_hedge_ms`; a header for a block above its head; or the known block answered with an error: the errors may then not be about the block. The evidence gives the counts and the known block's answer first, then every distinct error, masked, its `0x` hex runs of 8 digits or more written `0x..`, and cut at 80 characters |
| `unknown hash` | `eth_getLogs` of the book by a hash that no block has, 30 times alone and 30 in a batch beside the latest header, each hash another | every answer an error SYNC.md 2.5 reads as not found | an answer that is a list: the service would take a block the provider does not have yet for one without logs (SYNC.md 10.4) | an answer that says nothing of the block (a rate limit, a plan's limit), asked again once 3 s later |
| `batches` | a JSON-RPC batch of two calls (SYNC.md 2.5) | an array with each call's result | | refused (an HTTP 4xx other than 429, or no array): the service sends that provider's calls as single requests for 10 minutes, then tries a batch again, the wait doubling up to an hour while it is refused, one round trip each; an array with errors or without a call's answer: no refusal, so the service keeps batching and retries those calls, and its batched reads of the provider fail; no answer (a 429, a 5xx, a timeout): retried by the service, unknown to the probe |
| `finality tags` | `eth_getBlockByNumber` of `safe` and `finalized`, then of `latest` (SYNC.md 3.4) | both answered a header at or below the head; the evidence says which blocks, and how many blocks and seconds each is behind the head | | either answered `null`, an error or a block above the head: a `finality` tag that names it reads that provider's latest block less the depth instead, 64 for a tag; a `finality` depth reads no tag (SYNC.md 3.4) |
| `state depth` | `eth_call` of the book's `owner()` pinned by the hash of the block the chain's depth (below) below the provider's head, where the verification reads the state (STATE.md 9.2; SYNC.md 3.3, "Pinning"), then the same at the block 5 below its head | the deep call answered | the deep call failed and the recent one answered: it does not keep the state that far back, so a verification against it would end without a verdict | both failed: the errors may not be about the state |
| `code by hash` | at the block 5 below its head, pinned by its hash: `eth_getCode` of the book and of `0x5a5a…5a`; then of the book at the hash `0x5a5a…5a` of no block (SYNC.md 7.9: a start whose configuration names a new router or factory lists it when it has no code) | the book's code, none for the other address, an error for the hash of no block | anything else: an empty answer for a contract, or for a block the provider lacks, would list an address whose past was never read | the block itself was not read |
| `metadata gas` | at the block 5 below its head, pinned by its hash: `eth_call` of the book's `owner()` naming 30,000,000 gas, as a token's metadata call names it (SYNC.md 5.3), then a call naming the same of code (`GAS`, returned) its state override places at `0x5a5a…5a` | both answered, the second with 29,000,000 gas or more; the evidence says how much | the first failed and the same naming no gas answered: the provider refuses the gas, so a token's metadata call gets no answer from it, and the token stays pending | the call starts with less (a cap the provider lowers the gas to, or a fee for its data taken out of it, as an L1 fee), the override is not supported, or both calls failed: a metadata call may then run with less gas on it than on the others |
| `execution failures` | at the same block, three calls naming that gas of code its state override places at `0x5a5a…5a`: one that reverts with no data (`PUSH1 0 PUSH1 0 REVERT`), one that reverts with a word of data, one that runs `INVALID` | each answered with an error the service reads as a failure in execution (SYNC.md 5.3: code 3, or a message of a revert or a halt); the evidence gives each error, masked | one answered with another error: the service would take a token whose call fails so for no answer from this provider, and with too few others the token would stay pending through all its tries (SYNC.md 5.3) | one answered as a success, or no state override (the `metadata gas` check's code first): the failures are not asked |
| `metadata time` | at the same block, a call naming that gas of code its state override places at `0x5a5a…5a` that burns all of it, a loop of `KECCAK256`, timed beside one that burns nothing | it ended out of gas, or with another error the service reads as a failure in execution: the provider runs the most a token's metadata call can ask of it within its own time limit (SYNC.md 5.3). The evidence gives both times, a round trip in each: a time near a limit the provider documents is worth a look | | the provider stopped it before with another error, such as geth's `execution aborted (timeout = 5s)`, whose text and time show its own limit, or gave no answer within the service's 30 s (SYNC.md 2.5): a token whose call takes that long has no answer from this provider; answered as a success; or no state override: the time is not taken |
| `ws chain id` | `eth_chainId` over the WebSocket | the chain's | another chain's, or no connection: the service closes it (SYNC.md 3.2); the WebSocket's other check is skipped | |
| `heads` | `newHeads` on a connection of its own, until three heads came (SYNC.md 10.3) | at least two heads within the wait; the evidence says of which blocks and how far apart | fewer | |
| `canonical heads` | `eth_getBlockByNumber` over HTTP, 3 s after the watch, of each head's number (SYNC.md 10.3, 10.4) | each head notified is the block its number reads as | | a head of another hash, such as a Flashblocks preconfirmation (some providers' `newHeads` on Base follow them), or one not read: a header is taken from its pushes, so enough such providers would have the service take blocks the chain drops and roll each back; such a chain sets `live.push_headers = false` (CONFIG.md 3.4). The evidence gives the first such head, its number, the hash notified and the hash read. Not run when no head came |
| `pushed headers` | every `newHeads` notification of all providers, side by side for `watch_secs`; for one block in 2 s, `eth_getBlockByNumber` 3 s later (SYNC.md 10.4, "Pushed headers") | each gives the hash it states, no field differs from the block's. The evidence names the fields pushed otherwise, and those not pushed, which may be fields that are not the header's | one gives another hash, or a field differs | one lacks a field of its hash: it never counts, so the chain's headers may all be read over HTTP |
| `push delay` | the same notifications | always: how long after the first provider's push of a block this one's comes. The service waits 250 ms | | |
| `logs at a push` | for the sampled blocks, `eth_getLogs` by the block's hash of the contract with the most logs in a recent block, as the provider's own push comes and 3 s later | the first answer the second one, or an error that says that it lacks the block; the evidence counts both | none at first and some later: the service would take the block for one without logs | another error, or two answers of other lengths |
| `logs too early` | the same in a batch beside the header, as the first push of any provider comes, and how often the logs came without the header | as above | as above | as above |
| `same backend` | nothing more: the fingerprints below | | | always, with two providers or more: two resellers of one backend lack the same blocks and fail together, and count as one (CONFIG.md 3.4), which no probe can prove |

Without a WebSocket, a provider's WebSocket checks are one `needs-judgement` (`websocket`): the head trigger hears no
head from it, so its hedged asks come only by time or after another provider's (SYNC.md 10.3, 10.4).

**By chain**, the pushes are watched (`watch_secs`) for 5 minutes on Ethereum, some 25 blocks, and for 3 on the faster
chains; the heads' wait (`wait_secs`) is long enough for a few blocks at the chain's block time; and the state's
depth (`state_depth`) is that of the state the verification reads (STATE.md 9.2: at the confirmed block, `fc`), with
room; the example file sets them so:

| Chain | Heads' wait | State depth | Why the depth |
| --- | --- | --- | --- |
| `ethereum` | 90 s | 100 blocks | `finality = "finalized"`: Ethereum's is 64 to 95 blocks behind, two to three epochs; 100 is within the 128 latest blocks whose state a geth full node keeps |
| `robinhood` | 10 s | 2,000 blocks | `finality = 64`, a depth rather than a tag, whose `fc` is about 7 s behind the head: 2,000 blocks are about 3.4 minutes at its about 9.7 blocks a second. Its `finalized` block lags about 20 minutes, beyond the 5,000 to 8,000 blocks of state its public RPC keeps |
| `base` | 20 s, about 100 of its 0.2 s blocks | 1,000 blocks | `finality = 64`, as on Robinhood Chain, whose `fc` is about 13 s behind the head: 1,000 blocks are about 3.3 minutes at its about 5 blocks a second. Its `finalized` block lags 18 to 25 minutes (5,500 to 7,600 blocks) |

**The fingerprints**, printed side by side, `[same as provider 0]` marking a value equal to provider 0's: each side's
`web3_clientVersion`, the answers to the same requests (a block above its head, a malformed block number, a method no
node has), and each provider's latest block number and hash read at the same moment, with its answer time. Two
providers with the same client version, the same error texts and the same head at every read are likely one backend
resold; different texts or heads that differ by a block show two. A person decides, and a pair judged one backend is
configured as one provider (CONFIG.md 3.4).

## Reading the report

```text
provider probe of ethereum (chain 1), providers: 2

provider 0
  pass             chain id         eth_chainId 1
  pass             unknown block    5 of 5 blocks above its head answered that it lacks them; block ... answered its header
  needs-judgement  batches          a batch refused: HTTP 404: ...: the service sends its calls as single requests for 10 minutes or more (SYNC.md 2.5)
  pass             finality tags    head #...; safe #..., ... blocks and ... s behind it; finalized #..., ... blocks and ... s behind it
  pass             state depth      an eth_call at block ..., 100 below its head ..., answered
  ...

all providers
  needs-judgement  same backend     compare the fingerprints below: ...

fingerprints, side by side (CONFIG.md 3.4: two resellers of one backend count as one)
  web3_clientVersion over HTTP
    provider 0  ...
    provider 1  ...   [same as provider 0]
  ...

result: 0 FAIL, 2 needs-judgement, 9 pass
```

A provider with a `FAIL` should not be configured until it passes (VERIFICATION.md 7). Each `needs-judgement` is best
read and decided before the provider is configured, with the report kept beside the decision.

## Checking the tool itself

`tests/integration/probe_tool.rs` and `tests/integration/probe_tool/unknown_block.rs` run the checks against local
providers (`tests/integration/support/probe_provider.rs`, HTTP and WebSocket on one loopback port) that answer as a
node does or misbehave as each test says: a block above its head answered with `null` (pass), with a not-found error
(pass), with a rate limit (needs-judgement) and with one that ends before the probe asks again (pass); every read by
number failing with errors that quote the block asked, listed as one; an error that quotes the key across the 80th
character, masked before the cut; a WebSocket that sends heads (pass) and one that sends nothing (FAIL); a batch
refused with HTTP 404, and one answered with an error for each call; another chain; and providers whose answers quote
their own URL and key, which the report masks, with the encoded, short and host forms of a URL's parts.
`tests/integration/probe_tool/tags_and_state.rs` runs the finality tags check against a provider that answers both
tags and one that refuses them, and the state depth check against an archive, a provider that keeps only half the
depth's state (FAIL) and one without `eth_call`, the metadata gas check against providers that take the gas a call
names (pass), refuse it above a cap (FAIL), lower it to a cap (needs-judgement) and have no `eth_call` (needs-judgement),
the execution failures check against providers whose failures read as geth's (pass), say nothing of the call (FAIL)
and have no `eth_call` (needs-judgement), the metadata time check against providers that run the call to its end (pass),
stop it with an error of their own (needs-judgement) and have no `eth_call` (needs-judgement); and it checks the example
file's deployments, waits and depths.
`tests/integration/probe_tool/canonical_heads.rs` runs the canonical heads check against a provider whose heads are
the blocks it keeps and one whose heads are preconfirmations of other hashes (needs-judgement).
`tests/integration/probe_tool/pushed_headers.rs` runs the unknown hash check against a provider that answers an error
(pass) and one that answers no logs (FAIL), the pushed headers check against providers that push a field less
(needs-judgement) or another value (FAIL), and the logs at a push against one that has a block's logs only a while after
it pushed it, answering none until then (FAIL). The gate runs them with the rest of the integration tests.
