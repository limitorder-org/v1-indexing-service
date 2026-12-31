# Test fixtures

## devnet-head

The first 56 lines of v1-sdk's frozen `testdata/streams/devnet-full` stream (its `testdata/README.md` gives the
format and how it was made): blocks 2 to 139 of a local anvil chain running an earlier core and periphery, with every
log the indexing service's filters return (EVENTS.md 2), the senders it reads, and the oracle's book hash after each
block (`ts-book-hashes.jsonl`; the oracle is an independent reference reducer, not published). `meta.json` is the
stream's own,
unchanged; it describes the whole stream, of which these lines are the start. Its Uncross source is that copied metadata
only: no test reads it, and the retired Uncross source (CONFIG.md 5) is never configured.

The excerpt covers the book's constructor logs, listings and warmed positions, settings, deposits, a placement, a take
and a claim. The oracle's hashes owe nothing to this repository's code: a test that applies the excerpt through the
service compares its published book hashes with them, block by block.

## pushed-heads

The headers that public nodes of Robinhood Chain (Arbitrum Nitro), Base (the OP Stack) and Ethereum pushed to a
`newHeads` subscription on 2026-12-11, one each, as they came but for their keys' order. Each states its block's hash,
which the Keccak-256 of the RLP of its fields gives (SYNC.md 10.4, "Pushed headers"): the chains' own values, which owe
nothing to this repository's code.
