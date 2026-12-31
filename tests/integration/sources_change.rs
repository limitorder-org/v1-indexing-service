//! The routers and factories of a running deployment, as its configuration changes them (SYNC.md 7.9): the block that
//! sets the lists, its message, a rollback of it, the next start, a planned handover's prepared blocks, and the blooms
//! by which the blocks after it are read.

use alloy_primitives::{Address, B256};
use olobook_core::protocol::topics;
use olobook_core::state::{DeploymentState, FlipFactory, Sources};
use olobook_indexer::fetch::plan::Created;
use olobook_indexer::pipeline::instructions::{BlockInput, Reason};
use olobook_indexer::pipeline::run::Ended;
use olobook_indexer::store::cursor::CursorStatus;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::live::{self, Harness, devnet_chain, harness, is_block, until_cursor, until_message};
use crate::live_modes::caught_up;
use crate::sample_batch::devnet_sources;
use crate::support::fake_chain::{StreamBlock, empty_after};
use crate::support::metrics::{recorder, value_of};
use crate::support::scripted::forked;
use crate::support::sealed::{bloom_of, sealed};

/// A router, a BrokerFactory and its FlipStrategyFactory not deployed yet, and a router that is.
const ROUTER: Address = Address::repeat_byte(0x71);
const BROKERS: Address = Address::repeat_byte(0x72);
const FLIPS: Address = Address::repeat_byte(0x73);
const DEPLOYED: Address = Address::repeat_byte(0x74);

/// The devnet's lists with the second set in front of its own.
fn both_sets() -> Sources {
    let mut lists = devnet_sources();
    lists.routers.insert(0, ROUTER);
    lists.broker_factories.insert(0, BROKERS);
    let factory = FlipFactory {
        address: FLIPS,
        broker_factory: BROKERS,
    };
    lists.flip_factories.insert(0, factory);
    lists
}

/// `olobook_sources_missing`.
fn missing() -> Option<f64> {
    value_of(
        &recorder().render(),
        "olobook_sources_missing{chain=\"31337\"}",
    )
}

fn at(chain: &[StreamBlock], number: u64) -> usize {
    chain.iter().position(|b| b.number == number).unwrap()
}

/// The deployment's state as the database holds it (STATE.md 7).
async fn loaded(h: &Harness) -> DeploymentState {
    let mut conn = h.db.pool.acquire().await.unwrap();
    olobook_indexer::store::load::state(&mut conn, h.deployment.dep, h.deployment.config)
        .await
        .unwrap()
        .unwrap()
}

/// The deployment synced to block 30 of `chain` under the devnet's lists, `live` its `[chains.live]` keys, its last five
/// blocks tail blocks.
async fn at_30(chain: &[StreamBlock], live: &str) -> Option<Harness> {
    let mut h = harness(chain, at(chain, 30), live).await?;
    h.scripted.set_finality_lag(5);
    let state = h.take_state();
    let ended = h
        .run((state, None), |cancel| {
            let h = &h;
            async move {
                until_cursor(&h.db, h.deployment.dep, 30).await;
                cancel.cancel();
            }
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    h.received.messages.lock().unwrap().clear();
    Some(h)
}

/// The `sources` of each `block` message published, by its number, and each rollback's block, in order.
fn published(h: &Harness) -> Vec<(u64, Value)> {
    let messages = h.received.messages.lock().unwrap();
    (messages.iter())
        .filter_map(|message| match message["type"].as_str().unwrap() {
            "block" => Some((
                message["number"].as_u64().unwrap(),
                message["sources"].clone(),
            )),
            "rollback" => Some((message["toBlock"].as_u64().unwrap(), json!("rollback"))),
            _ => None,
        })
        .collect()
}

/// `sources` as a block message has them (API.md 4.3).
fn message_of(sources: &Sources) -> Value {
    let factories = sources.flip_factories.iter();
    json!({
        "routers": sources.routers,
        "brokerFactories": sources.broker_factories,
        "flipFactories": factories
            .map(|f| json!({ "address": f.address, "brokerFactory": f.broker_factory }))
            .collect::<Vec<_>>(),
    })
}

/// Spec: SYNC 7.9 (the lists set with the next block applied and again after a rollback of that one, carried by its
/// message, null in every other; an address with code refused, and counted in `olobook_sources_missing`; one batch a
/// start, and none when the lists are equal), API 4.3 (`sources`), STATE 6.1 (a rollback undoes the change)
#[tokio::test]
async fn the_next_block_sets_the_lists_and_again_after_its_rollback() {
    let chain = devnet_chain();
    let Some(mut h) = at_30(&chain, "").await else {
        return;
    };
    h.scripted.deploy(&[DEPLOYED]);
    let lists = both_sets();
    let mut configured = lists.clone();
    configured.routers.insert(1, DEPLOYED);
    h.configured = Some(configured);
    let fork = forked(&chain, 31);
    let ended = h
        .run((loaded(&h).await, None), |cancel| {
            let (h, chain, fork) = (&h, &chain, &fork);
            async move {
                h.subscribed().await;
                h.grow(chain, at(chain, 31));
                until_message(h, |m| is_block(m, 31, &chain[at(chain, 31)].hash)).await;
                let top = at(fork, 32);
                h.scripted.serve(&fork[..=top]);
                h.source.send(&fork[top]);
                until_message(h, |m| is_block(m, 32, &fork[top].hash)).await;
                cancel.cancel();
            }
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    let set = message_of(&lists);
    let expected = [
        (31, set.clone()),
        (30, json!("rollback")),
        (31, set),
        (32, Value::Null),
    ];
    assert_eq!(published(&h), expected);
    assert_eq!(h.scripted.code_reads(), [ROUTER, DEPLOYED, BROKERS, FLIPS]);
    assert_eq!(missing(), Some(1.0));
    let state = loaded(&h).await;
    assert_eq!(*state.book().sources(), lists);

    // the next start, its configuration the state's lists: nothing is asked, and no block sets them
    h.configured = Some(lists.clone());
    h.received.messages.lock().unwrap().clear();
    let ended = h
        .run((state, None), |cancel| {
            let (h, fork) = (&h, &fork);
            async move {
                let top = at(fork, 33);
                h.scripted.serve(&fork[..=top]);
                until_message(h, |m| is_block(m, 33, &fork[top].hash)).await;
                cancel.cancel();
            }
        })
        .await;
    assert_eq!(ended.unwrap(), Ended::Cancelled);
    assert_eq!(published(&h), [(33, Value::Null)]);
    assert_eq!(h.scripted.code_reads().len(), 4, "nothing asked again");
    assert_eq!(missing(), Some(0.0));
}

/// The deployment's next start in `live` status, from `state` and, a handover's, with the inputs `seeded`, until `driver`,
/// begun once its head trigger is subscribed, is done.
async fn start(
    h: &Harness,
    (state, seeded): (DeploymentState, Option<Vec<BlockInput>>),
    driver: impl Future<Output = ()>,
) {
    let cancel = CancellationToken::new();
    let before = h.source.subscribes();
    let from = live::From {
        pool: h.db.pool.clone(),
        state,
        seeded,
        status: CursorStatus::Live,
        deployment: h.deployment.clone(),
        publisher: Arc::clone(&h.publisher),
        opened: h.open(Arc::clone(&h.rpc), &cancel),
    };
    let driver = async {
        // the start before had a subscription of its own
        while h.source.subscribes() == before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        driver.await;
        cancel.cancel();
    };
    let ((_, ended), ()) = tokio::join!(h.task(from, None, &cancel), driver);
    assert_eq!(ended.unwrap(), Ended::Cancelled);
}

/// Block `number` of `chain`, which has no log, as a successor prepares it with `state`'s clones and strategies.
fn prepared(chain: &[StreamBlock], number: u64, state: &DeploymentState) -> BlockInput {
    let block = &chain[at(chain, number)];
    assert!(block.logs.is_empty());
    let cursor = state.book().cursor();
    BlockInput {
        number,
        hash: block.hash.parse::<B256>().unwrap(),
        parent_hash: block.parent_hash.parse::<B256>().unwrap(),
        time: block.time,
        logs: Vec::new(),
        senders: BTreeMap::new(),
        reason: Reason::Prepared,
        finalized: (cursor.finalized_block, cursor.finalized_hash),
        watched: Created::of(state),
        creations: Created::default(),
    }
}

/// A successor takes over at block 30 with blocks 31 and 32 prepared and `configured` its configuration's lists, and
/// publishes both: their `sources`, and how often it read block 31's header; none without a database.
async fn taken_over(configured: Sources) -> Option<(Vec<(u64, Value)>, usize)> {
    let chain = devnet_chain();
    let mut h = at_30(&chain, "").await?;
    let state = loaded(&h).await;
    h.configured = Some(configured);
    h.scripted.serve(&chain[..=at(&chain, 32)]);
    let before = h.scripted.header_reads(31);
    let seeded = [31, 32].map(|n| prepared(&chain, n, &state)).to_vec();
    let head = &chain[at(&chain, 32)];
    let both = async {
        h.source.send(head);
        until_message(&h, |m| is_block(m, 32, &head.hash)).await;
    };
    start(&h, (state, Some(seeded)), both).await;
    Some((published(&h), h.scripted.header_reads(31) - before))
}

/// Spec: SYNC 7.9 (a planned handover's successor asks once it has the lock: the blocks it prepared were read by the
/// state's lists, and are fetched again when these change), 7.8
#[tokio::test]
async fn a_successor_fetches_its_prepared_blocks_again_when_the_lists_change() {
    let Some((blocks, reads)) = taken_over(devnet_sources()).await else {
        return;
    };
    assert_eq!(blocks, [(31, Value::Null), (32, Value::Null)]);
    assert_eq!(reads, 0, "31 is taken as prepared");
    let (blocks, reads) = taken_over(both_sets()).await.unwrap();
    assert_eq!(blocks, [(31, message_of(&both_sets())), (32, Value::Null)]);
    assert!(reads > 0, "31 is fetched again");
}

/// Spec: SYNC 7.9 (every block is fetched by the new lists, the one that sets them too), 10.4 ("The logs bloom": a
/// pushed block's logs are read when its bloom may hold a contract listed and an event of its kind; else it is taken
/// with no request)
#[tokio::test]
async fn a_pushed_block_is_read_for_the_events_of_an_added_router() {
    let mut stream = devnet_chain();
    stream.truncate(at(&stream, 31));
    let last = stream.last().unwrap().clone();
    stream.extend(empty_after(&last, 3));
    // the added router's `Swept`, another event of it, and a `Swept` of a contract that is not listed
    let another = B256::repeat_byte(0x5a);
    let logged = [
        (31_u8, ROUTER, topics::SWEPT),
        (32, ROUTER, another),
        (33, DEPLOYED, topics::SWEPT),
    ];
    for (number, address, event) in logged {
        let block = at(&stream, number.into());
        stream[block].logs = vec![json!({
            "address": address, "topics": [event, BROKERS.into_word(), FLIPS.into_word()],
            "data": format!("0x{}", "00".repeat(64)), "logIndex": 0,
            "txHash": B256::repeat_byte(number), "txIndex": 0,
        })];
    }
    let (chain, heads): (Vec<_>, Vec<_>) = sealed(&stream, bloom_of).into_iter().unzip();
    let Some(mut h) = at_30(&chain, "logs_bloom = true").await else {
        return;
    };
    h.configured = Some(both_sets());
    let pushed = async {
        caught_up(&h, &chain, at(&chain, 30)).await;
        for block in at(&chain, 31)..chain.len() {
            h.scripted.serve(&chain[..=block]);
            h.source.send_head(heads[block].clone());
            let (number, hash) = (chain[block].number, &chain[block].hash);
            until_message(&h, |m| is_block(m, number, hash)).await;
        }
    };
    start(&h, (loaded(&h).await, None), pushed).await;
    let set = message_of(&both_sets());
    let sources = [(31, set), (32, Value::Null), (33, Value::Null)];
    assert_eq!(published(&h), sources);
    let of = |number: u64| &chain[at(&chain, number)].hash;
    let read = [31, 32, 33].map(|number| h.scripted.log_reads(of(number)));
    assert_eq!(read, [1, 0, 0]);
    let messages = h.received.messages.lock().unwrap();
    let block = (messages.iter()).find(|m| is_block(m, 31, of(31))).unwrap();
    assert_eq!(block["logs"][0]["address"], json!(ROUTER));
}
