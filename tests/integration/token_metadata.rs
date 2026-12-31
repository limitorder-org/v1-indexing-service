//! Token metadata beside the pipeline (SYNC.md 5.3): the devnet chain laid on consecutive numbers, whose block 17 lists
//! a market with a token of its own, and a provider that takes a token's calls and does not answer them. The block
//! commits without them; what is read later comes with a later block, to the database, the stream and the served state
//! alike, and a rollback of that block makes the token pending again.

use alloy_primitives::{Address, B256};
use olobook_core::protocol::ids::TokenId;
use olobook_core::state::{DeploymentState, TokenMetadata};
use olobook_indexer::apply::apply_blocks;
use olobook_indexer::fetch::FetchedBlock;
use olobook_indexer::fetch::plan::Contracts;
use olobook_indexer::fetch::sizer::RangeSizer;
use olobook_indexer::pipeline::batch::{self, Committed, Context, Mode, Plan};
use olobook_indexer::pipeline::chain_reads::{self, BlockTokens, MetadataAt};
use olobook_indexer::pipeline::control::Control;
use olobook_indexer::pipeline::pause::PauseReason;
use olobook_indexer::pipeline::pending::{Key, Pending};
use olobook_indexer::pipeline::reorg;
use olobook_indexer::pipeline::run::Ended;
use olobook_indexer::store::cursor::CursorStatus;
use olobook_indexer::store::partitions::Months;
use olobook_indexer::store::{self, Held};
use olobook_indexer::view::Served;
use olobook_indexer::view::wire::{self, Incoming};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::live::{Harness, cursor, devnet_chain, harness, is_block, until_cursor, until_message};
use crate::live_modes::{at, caught_up, hash_of, status, until_hash};
use crate::support::fake_chain::StreamBlock;
use crate::support::metrics::{until_live_mode, until_value};
use crate::support::pg::TestDb;
use crate::support::scripted::{Scripted, Tokens, forked};

/// The devnet deployment's pending tokens (SYNC.md 9).
const PENDING: &str = "olobook_tokens_pending{chain=\"31337\"}";

/// The block that lists a market with a token of its own.
const LISTED: u64 = 17;

/// The address of that token.
const TOKEN: &str = "0165878a594ca255338adfa4d48449f69242eb8f";

/// A token's row: its id, the block it was registered at, what is known of it and the block it was read at.
type Row = (i64, i64, Option<String>, Option<String>, Option<i16>, i64);

/// The row of the token registered at [`LISTED`].
async fn rows(db: &TestDb) -> Vec<Row> {
    sqlx::query_as(
        "SELECT token_id::bigint, registered_block, symbol, name, decimals, metadata_block FROM tokens \
         WHERE registered_block = $1 ORDER BY token_id",
    )
    .bind(i64::try_from(LISTED).unwrap())
    .fetch_all(&db.pool)
    .await
    .unwrap()
}

/// Whether every one of `rows` is pending, with nothing known.
fn pending(rows: &[Row]) -> bool {
    !rows.is_empty()
        && (rows.iter()).all(|row| (&row.2, &row.3, row.4, row.5) == (&None, &None, None, 0))
}

/// The `tokens` of the message of block `number` published last.
fn tokens_of(h: &Harness, number: u64) -> Vec<Value> {
    let messages = h.received.messages.lock().unwrap();
    let message = (messages.iter().rev())
        .find(|message| message["type"] == "block" && message["number"] == json!(number))
        .unwrap();
    message["tokens"].as_array().unwrap().clone()
}

/// Grows `h`'s chain from the block after `from`, one block each 200 ms, until [`LISTED`]'s token is read.
/// The block that set them.
async fn grown_until_read(h: &Harness, chain: &[StreamBlock], from: u64) -> u64 {
    for index in at(chain, from) + 1..chain.len() {
        h.grow(chain, index);
        let number = chain[index].number;
        until_cursor(&h.db, h.deployment.dep, number).await;
        if rows(&h.db).await.iter().all(|row| row.5 != 0) {
            return number;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("the tokens are still pending at the chain's end");
}

/// Every message published, applied in order to the state the deployment started from, as a follower applies them; its
/// state's hash, and the tokens' metadata.
fn followed(h: &Harness, start: DeploymentState) -> Served {
    let mut served = Served::new(start);
    for message in h.received.messages.lock().unwrap().iter() {
        match wire::parse(&message.to_string()).unwrap().unwrap() {
            Incoming::Block(block) => served.apply(&block).unwrap(),
            Incoming::Rollback { to_block, .. } => served.rollback(to_block).unwrap(),
            Incoming::Finalized { block, hash } => served.finalize(block, hash).unwrap(),
            Incoming::Hello { .. } | Incoming::Heartbeat { .. } => {}
        }
    }
    served
}

/// The token registered at [`LISTED`] in `served`, as its row.
fn served_rows(served: &Served) -> Vec<Row> {
    let number = |value: u64| i64::try_from(value).unwrap();
    (served.state().book().tokens())
        .filter(|(_, token)| token.registered_block == LISTED)
        .map(|(id, token)| {
            (
                i64::from(id.0),
                number(token.registered_block),
                token.symbol.clone(),
                token.name.clone(),
                token.decimals.map(i16::from),
                number(token.metadata_block),
            )
        })
        .collect()
}

/// The chain grows to block 17 while its token does not answer: the block commits after a second, the token pending.
/// The token as the block's message has it.
async fn registered_pending(h: &Harness, chain: &[StreamBlock]) -> Value {
    h.scripted.set_tokens(Tokens::Hang);
    let asked = Instant::now();
    h.grow(chain, at(chain, LISTED));
    until_cursor(&h.db, h.deployment.dep, LISTED).await;
    let took = asked.elapsed();
    assert!(
        (Duration::from_secs(1)..Duration::from_secs(4)).contains(&took),
        "{took:?}"
    );
    let registered = rows(&h.db).await;
    assert!(pending(&registered), "{registered:?}");
    until_value(PENDING, 1.0).await;
    let hash = &chain[at(chain, LISTED)].hash;
    until_message(h, |message| is_block(message, LISTED, hash)).await;
    let tokens = tokens_of(h, LISTED);
    assert_eq!(tokens.len(), 1);
    for field in ["symbol", "name", "decimals", "metadataBlock"] {
        assert_eq!(tokens[0].get(field), Some(&Value::Null), "{field}");
    }
    tokens[0].clone()
}

/// The provider answers its tokens now: the chain grows from the block after `from` until the token is read. The block
/// whose message has it, and whose number its row's is not above.
async fn read_later(h: &Harness, chain: &[StreamBlock], from: u64, token: &Value) -> u64 {
    h.scripted.set_tokens(Tokens::Answer);
    let set = grown_until_read(h, chain, from).await;
    let row = &rows(&h.db).await[0];
    let known = (row.2.as_deref(), row.3.as_deref(), row.4);
    assert_eq!(known, (Some("TKN"), Some("Token"), Some(18)));
    assert!(
        (17..i64::try_from(set).unwrap()).contains(&row.5),
        "{row:?}"
    );
    let hash = &chain[at(chain, set)].hash;
    until_message(h, |message| is_block(message, set, hash)).await;
    let mut expected = token.clone();
    expected["symbol"] = json!("TKN");
    expected["name"] = json!("Token");
    expected["decimals"] = json!(18);
    expected["metadataBlock"] = json!(row.5);
    assert_eq!(tokens_of(h, set), vec![expected]);
    until_value(PENDING, 0.0).await;
    set
}

/// Spec: SYNC 5.3 (a token that does not answer holds no batch longer than 1 s; the token commits with
/// `metadata_block` 0 and its fields null; what is agreed later is set in the last block of the next batch), 9
/// (`olobook_tokens_pending`), 6.3 and 7.5 step 3 (the served state and a follower's take it from the messages), 4.3 (a
/// rollback of the block that set it: pending again, and read again); API 4.3 (`tokens`: `metadataBlock` null until the
/// metadata is read, then the token again with it); SCHEMA 3.3
#[tokio::test]
async fn a_tokens_metadata_comes_with_a_later_block_and_a_rollback_takes_it_back() {
    let chain = devnet_chain();
    let caught = at(&chain, LISTED - 1);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let start = state.clone();
    let (h, chain) = (&h, &chain);
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, chain, caught).await;
            until_value(PENDING, 0.0).await;
            let token = registered_pending(h, chain).await;
            let set = read_later(h, chain, LISTED, &token).await;

            // the block that set it is undone, and the new branch's has nothing of it until it is read again
            h.scripted.set_tokens(Tokens::Hang);
            let fork = &forked(chain, set);
            let top = at(fork, set);
            // its header is late, so the rollback's publish is the last for a while
            h.scripted.delay_header(set, Duration::from_millis(1_500));
            h.scripted.serve(&fork[..=top]);
            h.source.send(&fork[top]);
            until_value(PENDING, 1.0).await;
            assert_eq!(cursor(&h.db, h.deployment.dep).await, set - 1);
            until_hash(&h.db, h.deployment.dep, hash_of(&fork[top])).await;
            assert!(pending(&rows(&h.db).await));
            until_message(h, |message| is_block(message, set, &fork[top].hash)).await;
            assert_eq!(tokens_of(h, set), Vec::<Value>::new());
            read_later(h, fork, set, &token).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let served = followed(h, start);
    assert_eq!(served_rows(&served), rows(&h.db).await);
    assert_eq!(h.publisher.served_hashes(), served.state().hashes());
}

/// Spec: SYNC 5.3 (catch-up mode: a batch's tokens are read at the round's head within 1 s together, and are pending
/// when it is over; the tries go on through the rounds and a start: a token pending in the state a pipeline starts from
/// is read, and set by its first batch after)
#[tokio::test]
async fn a_token_pending_at_a_start_is_read_after_it() {
    let chain = devnet_chain();
    let caught = at(&chain, 30);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    h.scripted.set_tokens(Tokens::Hang);
    let state = h.take_state();
    let ended = {
        let (h, chain) = (&h, &chain);
        h.run((state, None), |cancel| async move {
            until_cursor(&h.db, h.deployment.dep, 30).await;
            until_live_mode().await;
            assert_eq!(chain[caught].number, 30);
            cancel.cancel();
        })
        .await
    };
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let all: Vec<Row> = sqlx::query_as(
        "SELECT token_id::bigint, registered_block, symbol, name, decimals, metadata_block FROM tokens",
    )
    .fetch_all(&h.db.pool)
    .await
    .unwrap();
    assert!(pending(&all), "{all:?}");
    let loaded = loaded(&h).await;
    let still = (loaded.book().tokens()).filter(|(_, token)| token.metadata_block == 0);
    assert_eq!(still.count(), all.len());

    h.scripted.set_tokens(Tokens::Answer);
    let ended = {
        let (h, chain) = (&h, &chain);
        h.run((loaded, None), |cancel| async move {
            let count = f64::from(u32::try_from(all.len()).unwrap());
            until_value(PENDING, count).await;
            // every token's first try is due a second after the start
            tokio::time::sleep(Duration::from_secs(3)).await;
            h.subscribed().await;
            h.grow(chain, at(chain, 31));
            until_cursor(&h.db, h.deployment.dep, 31).await;
            until_value(PENDING, 0.0).await;
            cancel.cancel();
        })
        .await
    };
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    assert_eq!(cursor(&h.db, h.deployment.dep).await, 31);
    let read: Vec<i64> = sqlx::query_scalar("SELECT metadata_block FROM tokens")
        .fetch_all(&h.db.pool)
        .await
        .unwrap();
    assert!(
        read.iter().all(|block| *block == 30),
        "read at the cursor: {read:?}"
    );
}

/// The deployment's state as the database holds it: what a pipeline that starts again starts from (STATE.md 7).
async fn loaded(h: &Harness) -> DeploymentState {
    let mut conn = h.db.pool.acquire().await.unwrap();
    olobook_indexer::store::load::state(&mut conn, h.deployment.dep, h.deployment.config)
        .await
        .unwrap()
        .unwrap()
}

/// Waits until the deployment's status is `expected` (SCHEMA.md 1.3), at most 30 s.
async fn until_status(h: &Harness, expected: i16) {
    let start = Instant::now();
    while status(&h.db, h.deployment.dep).await.0 != expected {
        assert!(start.elapsed() < Duration::from_secs(30), "not {expected}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Spec: SYNC 5.3 (no token is read while the deployment is paused), 3.6 (paused with `rpc_unavailable`, then resumed)
#[tokio::test]
async fn a_pending_token_waits_out_a_pause() {
    let chain = devnet_chain();
    let caught = at(&chain, LISTED);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    h.scripted.set_tokens(Tokens::Hang);
    let state = h.take_state();
    let (sender, mut controls) = mpsc::channel(8);
    let (h, chain) = (&h, &chain);
    let ended = h
        .run((state, Some(&mut controls)), |cancel| async move {
            caught_up(h, chain, caught).await;
            h.scripted.set_down(true);
            h.grow(chain, caught + 1);
            until_status(h, 2).await;
            // past any try that was running as it paused
            tokio::time::sleep(Duration::from_millis(5_500)).await;
            let reads = h.scripted.token_reads();
            tokio::time::sleep(Duration::from_secs(6)).await;
            assert_eq!(h.scripted.token_reads(), reads);
            h.scripted.set_tokens(Tokens::Answer);
            h.scripted.set_down(false);
            // a request between two rounds ends the 60 s wait of an rpc_unavailable pause
            let (reply, _answer) = oneshot::channel();
            sender.send(Control::ExportTarget(reply)).await.unwrap();
            until_status(h, 1).await;
            grown_until_read(h, chain, chain[caught + 1].number).await;
            assert!(h.scripted.token_reads() > reads);
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Spec: SYNC 5.3 (no token is read while the deployment is paused), 7.3 (a start under an `rpc_unavailable` pause)
#[tokio::test]
async fn a_start_under_a_pause_reads_no_token_until_it_is_lifted() {
    let chain = devnet_chain();
    let caught = at(&chain, LISTED);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    h.scripted.set_tokens(Tokens::Hang);
    let state = h.take_state();
    let first = h.run((state, None), |cancel| {
        let (db, dep) = (&h.db, h.deployment.dep);
        async move {
            until_cursor(db, dep, LISTED).await;
            cancel.cancel();
        }
    });
    assert_eq!(first.await.unwrap(), Ended::Cancelled);
    let row = PauseReason::RpcUnavailable.row();
    let mut conn = h.db.pool.acquire().await.unwrap();
    let paused = store::cursor::pause(&mut conn, h.deployment.dep, h.deployment.epoch, &row);
    assert!(paused.await.unwrap());
    drop(conn);
    h.scripted.set_down(true);
    h.unavailable = true;
    let (state, reads) = (loaded(&h).await, h.scripted.token_reads());
    let (sender, mut controls) = mpsc::channel(8);
    let h = &h;
    let ended = h
        .run((state, Some(&mut controls)), |cancel| async move {
            // past the first try's second and the next one's two
            tokio::time::sleep(Duration::from_secs(4)).await;
            assert_eq!(h.scripted.token_reads(), reads);
            h.scripted.set_tokens(Tokens::Answer);
            h.scripted.set_down(false);
            let (reply, _answer) = oneshot::channel();
            sender.send(Control::ExportTarget(reply)).await.unwrap();
            until_status(h, 1).await;
            let start = Instant::now();
            while h.scripted.token_reads() == reads {
                assert!(start.elapsed() < Duration::from_secs(30), "no try");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// What a batch or a rollback of `h`'s deployment reads, outside its pipeline.
fn context<'a>(
    h: &'a Harness,
    pending: &'a Pending,
    (held, months): (&'a Held, &'a Months),
) -> Context<'a, Scripted> {
    Context {
        pool: &h.db.pool,
        rpc: &h.rpc,
        deployment: &h.deployment,
        contracts: (h.publisher).with_served(|served| Contracts::of(served.state())),
        publisher: &h.publisher,
        cancel: CancellationToken::new(),
        held,
        months,
        pending,
    }
}

/// One catch-up batch up to `to` of a round whose head is `head`, every block final.
async fn caught_up_to(
    h: &Harness,
    pending: &Pending,
    state: DeploymentState,
    (to, head): (u64, u64),
) -> (DeploymentState, Committed) {
    let plan = Plan {
        head,
        ..Plan::final_to(to)
    };
    batch_of(h, pending, state, plan).await
}

/// The catch-up batch of `plan`.
async fn batch_of(
    h: &Harness,
    pending: &Pending,
    state: DeploymentState,
    plan: Plan,
) -> (DeploymentState, Committed) {
    let (held, months) = (Held::new(&h.db.pool), Months::default());
    let context = context(h, pending, (&held, &months));
    let mut sizer = RangeSizer::new(5_000, 100_000);
    let (state, batch) = batch::run(&context, &mut sizer, state, plan, Mode::BACKFILL).await;
    (state, batch.unwrap())
}

/// Spec: SYNC 5.3 (catch-up mode: the agreement on the round's head is part of the batch's second; a pending token is
/// read at the round's head while the batches end below it, and set in the last block of the next batch, its
/// `metadata_block` the block read at)
#[tokio::test]
async fn a_catch_up_sets_a_settled_token_in_the_next_batchs_last_block() {
    let chain = devnet_chain();
    let Some(mut h) = harness(&chain, at(&chain, 40), "").await else {
        return;
    };
    h.scripted.set_tokens(Tokens::Answer);
    h.scripted.delay_header(40, Duration::from_secs(4));
    let state = h.take_state();
    let (pending, cancel) = (Pending::default(), CancellationToken::new());
    pending.spawn(Arc::clone(&h.rpc), cancel.clone());
    let asked = Instant::now();
    let (state, _) = caught_up_to(&h, &pending, state, (LISTED, 40)).await;
    assert!(
        asked.elapsed() < Duration::from_secs(3),
        "{:?}",
        asked.elapsed()
    );
    let all = state.book().tokens().count();
    assert!(all > 1);
    assert!(
        state
            .book()
            .tokens()
            .all(|(_, token)| token.metadata_block == 0)
    );
    assert_eq!(
        h.scripted.token_reads(),
        0,
        "the head was not agreed in time"
    );

    h.scripted.answer_headers_at_once();
    let start = Instant::now();
    while pending.settled().len() < all {
        assert!(start.elapsed() < Duration::from_secs(30), "not settled");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let (state, batch) = caught_up_to(&h, &pending, state, (30, 40)).await;
    cancel.cancel();
    let set: Vec<(u64, usize)> = (batch.messages.iter())
        .map(|message| (message.number, message.tokens.len()))
        .filter(|(_, tokens)| *tokens > 0)
        .collect();
    assert_eq!(set, vec![(30, all)]);
    assert!(batch.messages.len() > 1);
    assert!(
        state
            .book()
            .tokens()
            .all(|(_, token)| token.metadata_block == 40)
    );
    assert_eq!(rows(&h.db).await[0].5, 40);
    assert_eq!(pending.settled(), vec![], "none is left to set");
}

/// Spec: SYNC 5.3 (what was read for a token is set only while the state holds that token, the same address registered
/// at the same height, still pending: read for one whose id a rollback gave to another token, or registered at another
/// height, or took away, it is dropped, the token the state has stays pending, and the batch goes on)
#[tokio::test]
async fn what_was_read_for_a_token_a_rollback_took_is_dropped() {
    let chain = devnet_chain();
    let Some(mut h) = harness(&chain, at(&chain, 40), "").await else {
        return;
    };
    h.scripted.set_tokens(Tokens::Hang);
    let state = h.take_state();
    let (mut state, _) = caught_up_to(&h, &Pending::default(), state, (LISTED, LISTED)).await;
    let empty = FetchedBlock {
        number: LISTED + 1,
        hash: B256::repeat_byte(18),
        parent_hash: None,
        time: state.book().cursor().time,
        logs: Vec::new(),
        senders: BTreeMap::new(),
    };
    let sources = state.book().sources().clone();
    let applied = apply_blocks(&mut state, &[empty], &sources).unwrap();
    let held = (state.book().tokens())
        .find(|(_, token)| token.registered_block == LISTED)
        .map(|(id, token)| Key {
            id: *id,
            address: token.address,
            registered: token.registered_block,
        })
        .unwrap();
    let read = TokenMetadata {
        symbol: Some("TKN".to_owned()),
        name: None,
        decimals: Some(18),
        block: LISTED,
    };
    let gone = [
        (
            "another token",
            Key {
                address: Address::repeat_byte(9),
                ..held
            },
        ),
        (
            "another height",
            Key {
                registered: LISTED - 1,
                ..held
            },
        ),
        (
            "no token",
            Key {
                id: TokenId(999),
                ..held
            },
        ),
    ];
    for (what, key) in gone {
        let settled = (MetadataAt::Block, vec![(key, read.clone())]);
        let set = chain_reads::token_metadata(&*h.rpc, &mut state, &applied, settled).await;
        assert_eq!(set.unwrap(), BlockTokens::new(), "{what}");
        assert!(held.is_pending_in(&state), "{what}");
    }
    let settled = (MetadataAt::Block, vec![(held, read)]);
    let set = chain_reads::token_metadata(&*h.rpc, &mut state, &applied, settled).await;
    let blocks: Vec<u64> = set.unwrap().into_keys().collect();
    assert_eq!(blocks, vec![LISTED + 1], "the batch's last block");
    assert!(!held.is_pending_in(&state));
}

/// Spec: SYNC 5.3 (a pending token is read at the cursor: after a rollback, at the block it went back to), 4.3
#[tokio::test]
async fn a_rollback_has_the_pending_tokens_read_at_its_target() {
    let chain = devnet_chain();
    let Some(mut h) = harness(&chain, at(&chain, 20), "").await else {
        return;
    };
    h.scripted.set_tokens(Tokens::Hang);
    let state = h.take_state();
    let pending = Pending::default();
    let (state, _) = caught_up_to(&h, &pending, state, (LISTED, LISTED)).await;
    let tail = Plan {
        finalized: (LISTED, hash_of(&chain[at(&chain, LISTED)])),
        ..Plan::final_to(20)
    };
    let (mut state, _) = batch_of(&h, &pending, state, tail).await;
    assert_eq!(state.book().cursor().block, 20);
    let before = h.scripted.token_reads();

    let (held, months) = (Held::new(&h.db.pool), Months::default());
    let context = context(&h, &pending, (&held, &months));
    let back = (18, [20, 19].as_slice());
    let rolled_back = reorg::roll_back(&context, &mut state, back, CursorStatus::Backfill);
    rolled_back.await.unwrap();
    h.scripted.set_tokens(Tokens::Answer);
    let cancel = CancellationToken::new();
    pending.spawn(Arc::clone(&h.rpc), cancel.clone());
    let start = Instant::now();
    while pending.settled().is_empty() {
        assert!(start.elapsed() < Duration::from_secs(30), "not settled");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cancel.cancel();
    let target = json!(hash_of(&chain[at(&chain, 18)]));
    let asked = h.scripted.token_blocks().split_off(before);
    assert!(asked.iter().all(|block| *block == target), "{asked:?}");
    assert!((pending.settled().iter()).all(|(_, metadata)| metadata.block == 18));
}

/// `chain` from [`LISTED`] on as another branch, whose listing names another token.
fn listing_another(chain: &[StreamBlock]) -> Vec<StreamBlock> {
    let mut fork = forked(chain, LISTED);
    let index = at(&fork, LISTED);
    let log = &mut fork[index].logs[0];
    let data = log["data"].as_str().unwrap();
    let other = data.replace(TOKEN, &"9".repeat(40));
    assert_ne!(data, other);
    log["data"] = json!(other);
    fork
}

/// Spec: SYNC 5.3 (a rollback of the block that registered a token drops what was read for it: the next branch's token
/// of the same id is pending with nothing known, and is read for itself; the live mode goes on), 4.3
#[tokio::test]
async fn a_rollback_gives_a_pending_tokens_id_to_another_token() {
    let chain = devnet_chain();
    let caught = at(&chain, LISTED - 1);
    let Some(mut h) = harness(&chain, caught, "").await else {
        return;
    };
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let start = state.clone();
    let (h, chain) = (&h, &chain);
    let ended = h
        .run((state, None), |cancel| async move {
            caught_up(h, chain, caught).await;
            let first = registered_pending(h, chain).await;
            h.scripted.set_tokens(Tokens::Answer);
            // past the first try, still held when the answers came, and the second: read, and no block to set it yet
            tokio::time::sleep(Duration::from_secs(9)).await;
            assert!(pending(&rows(&h.db).await));
            h.scripted.set_tokens(Tokens::Hang);

            let fork = &listing_another(chain);
            for number in [LISTED, LISTED + 1] {
                let index = at(fork, number);
                h.scripted.serve(&fork[..=index]);
                h.source.send(&fork[index]);
                until_hash(&h.db, h.deployment.dep, hash_of(&fork[index])).await;
                assert!(pending(&rows(&h.db).await), "block {number}");
            }
            let hash = &fork[at(fork, LISTED + 1)].hash;
            until_message(h, |message| is_block(message, LISTED + 1, hash)).await;
            assert_eq!(tokens_of(h, LISTED + 1), Vec::<Value>::new());
            let second = &tokens_of(h, LISTED)[0];
            assert_eq!(second["tokenId"], first["tokenId"]);
            assert_eq!(second["address"], json!(format!("0x{}", "9".repeat(40))));
            read_later(h, fork, LISTED + 1, second).await;
            cancel.cancel();
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let served = followed(h, start);
    assert_eq!(served_rows(&served), rows(&h.db).await);
    assert_eq!(h.publisher.served_hashes(), served.state().hashes());
}
