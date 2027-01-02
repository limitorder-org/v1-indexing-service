# The attribution harness's corpus

Runs of the harness (docs/VERIFICATION.md 2, "Corpus"), each kept as the transactions it sent and replayed as written
by the `corpus` test (tests/attribution/corpus.rs), whatever the generator now draws. Every file here is replayed on
every run of `scripts/check.sh`, checked as a drawn run is (P1 to P7), with its own precision baseline in
`../baseline.json`.

| File | What it holds |
| --- | --- |
| `scenarios.json` | 270 transactions, every third one the next biased sequence or scenario in turn (B1 to B4, S1 to S5, S5a, S5b, S8, S8a, S8b, R1, H1, H2, TR, ST, CT, CB, EV, MV, MVa), drawn from the first seed whose run passes and in which each took the effect it is for (corpus.rs: all its actions succeeded, and its case: S5 counted, an S8 counted, the flip, the move after a clone's own cancel, the hook, the pull after a router take), which the corpus test checks again on every replay. Made with `OLOBOOK_ATTRIBUTION_CORPUS=write cargo nextest run --all-features --test attribution -E 'test(=corpus)'` |

A file is a JSON object: `what` it reproduces, the `seed` it was drawn from (the run's other draws, P5's split, still
come from it), `first_part` (the transactions sent before the chain's time passes the daily export's) and
`transactions`, each with its `tag`, `from`, `to`, `value`, `data`, its fee-on-transfer `step` when it is one, and its
`actions` (their kind, description, and the clone `createAt` made or the market whose new version the run reads back).

A failing run writes its transactions as `candidate.json` next to its `run.txt` in its scratch directory (the path is
in the failure). The change that fixes the failure adds that file here under a name that says what it
reproduces, and its baseline (`OLOBOOK_ATTRIBUTION_BASELINE=write`).
