//! Tests of one range's reads (SYNC.md 2.3, 2.4; EVENTS.md 7.1).

use super::*;

const BOOK: Address = Address::repeat_byte(0xb0);
const ROUTER: Address = Address::repeat_byte(0xa0);
const WALLET: Address = Address::repeat_byte(0x77);

/// A `Take` at log `index` of transaction `tx`, its taker `taker`.
fn take(index: u32, tx: u8, taker: Address) -> RawLog {
    let fills = [
        vec![0, 0, 0, 9],
        7u32.to_be_bytes().to_vec(),
        vec![4],
        3u32.to_be_bytes().to_vec(),
    ]
    .concat();
    let mut data = vec![0u8; 32 * 7];
    data[30] = 1;
    data[32 * 4 + 31] = 0xa0;
    data[32 * 5 + 31] = 13;
    data[32 * 6..32 * 6 + 13].copy_from_slice(&fills);
    RawLog {
        address: BOOK,
        topics: vec![topics::TAKE, B256::with_last_byte(1), taker.into_word()],
        data,
        log_index: index,
        tx_hash: B256::repeat_byte(tx),
        tx_index: index,
    }
}

/// Spec: EVENTS 7.1 (a `Take` whose taker is the router needs its transaction's sender; another taker's does not),
/// SYNC 2.4 (the senders a range reads)
#[test]
fn only_a_routers_take_needs_a_sender() {
    let config = DeploymentConfig {
        chain_id: 56,
        book: BOOK,
        router: Some(ROUTER),
        broker_factory: None,
        flip_factory: None,
    };
    let block = BlockLogs {
        hash: None,
        time: None,
        logs: [take(0, 0x71, ROUTER), take(1, 0x72, WALLET)]
            .into_iter()
            .map(|log| (log.log_index, log))
            .collect(),
    };
    let by_block = BTreeMap::from([(11, block)]);
    assert_eq!(
        needed_senders(&config, 1, &by_block),
        vec![B256::repeat_byte(0x71)]
    );
}

const BROKERS: Address = Address::repeat_byte(0xbf);
const FLIPS: Address = Address::repeat_byte(0xf1);
const OWNER: Address = Address::repeat_byte(0x0e);

/// Every periphery source configured.
fn hosting() -> DeploymentConfig {
    DeploymentConfig {
        chain_id: 8453,
        book: BOOK,
        router: Some(ROUTER),
        broker_factory: Some(BROKERS),
        flip_factory: Some(FLIPS),
    }
}

/// An RPC log of `address` at `index` of block 101's transaction `tx`.
fn rpc_log(address: Address, topics: Vec<B256>, (index, tx): (u64, u8)) -> RpcLog {
    serde_json::from_value(serde_json::json!({
        "address": address, "topics": topics, "data": "0x",
        "blockNumber": "0x65", "blockHash": B256::repeat_byte(1),
        "transactionHash": B256::repeat_byte(tx), "transactionIndex": format!("0x{tx:x}"),
        "logIndex": format!("0x{index:x}"), "removed": false,
    }))
    .unwrap()
}

/// `BrokerCreated(owner, clone)` of `factory`.
fn broker_created(factory: Address, clone: Address, at: (u64, u8)) -> RpcLog {
    rpc_log(
        factory,
        vec![topics::BROKER_CREATED, OWNER.into_word(), clone.into_word()],
        at,
    )
}

/// `StrategyCreated(owner, broker, strategy)` of the configured FlipStrategyFactory.
fn strategy_created(broker: Address, strategy: Address, at: (u64, u8)) -> RpcLog {
    rpc_log(
        FLIPS,
        vec![
            topics::STRATEGY_CREATED,
            OWNER.into_word(),
            broker.into_word(),
            strategy.into_word(),
        ],
        at,
    )
}

/// Spec: EVENTS 2.1 ("Creations of a read": every clone; a strategy only when its broker is a clone the read is made
/// with or one of its own, before or after it), 5.5 (a strategy of any other broker registers nothing)
#[test]
fn a_strategy_counts_only_with_a_clone_the_read_knows() {
    let known = Address::repeat_byte(0xc1);
    let new = Address::repeat_byte(0xc2);
    let other = Address::repeat_byte(0xc3);
    let answering = Address::repeat_byte(0xbb);
    let strategies = [0x51, 0x52, 0x53, 0x54, 0x55].map(Address::repeat_byte);
    let logs = [
        // create(broker) of a clone registered before the read
        strategy_created(known, strategies[0], (0, 1)),
        // createWith: the strategy's creation log comes before the clone's
        strategy_created(new, strategies[1], (1, 2)),
        broker_created(BROKERS, new, (2, 2)),
        // create(broker) of a contract that answers as a clone
        strategy_created(answering, strategies[2], (3, 3)),
        // a clone of another factory, and a strategy of it
        broker_created(Address::repeat_byte(0xfe), other, (4, 4)),
        strategy_created(other, strategies[3], (5, 4)),
        // a later create(broker) of the clone the read made
        strategy_created(new, strategies[4], (6, 5)),
    ];
    let watched = [known];
    let found = creations(&hosting(), |a| watched.contains(a), logs.iter()).unwrap();
    assert_eq!(
        found,
        vec![strategies[0], strategies[1], new, strategies[4]]
    );
    // the same logs read with no address known: only the read's own clone counts
    let alone = creations(&hosting(), |_| false, logs.iter()).unwrap();
    assert_eq!(alone, vec![strategies[1], new, strategies[4]]);
}

/// Spec: EVENTS 5.5 (a StrategyCreated whose broker is no registered clone registers nothing and no F7 address: its own
/// logs are never fetched), 2.1 (the prologue)
#[test]
fn a_strategy_of_an_unregistered_broker_leaves_its_block_applicable() {
    use olobook_core::state::types::Cursor;
    let config = hosting();
    let (answering, strategy) = (Address::repeat_byte(0xbb), Address::repeat_byte(0x5b));
    // FlipStrategyFactory.create(broker): the factory's StrategyCreated
    let created = strategy_created(answering, strategy, (1, 1));
    let watched = creations(&config, |_| false, [&created].into_iter()).unwrap();
    assert!(watched.is_empty(), "no address of the strategy");
    assert!(
        !plan::requests(&config, &watched)
            .q2
            .addresses
            .contains(&strategy)
    );
    let cursor = Cursor {
        block: 100,
        hash: B256::ZERO,
        time: 1_699_999_990,
        finalized_block: 100,
        finalized_hash: B256::ZERO,
    };
    let block = |logs: Vec<&RpcLog>| {
        let mut by_block = group(logs.into_iter()).unwrap();
        let logs = by_block.remove(&101).unwrap().logs;
        fetched(
            101,
            B256::repeat_byte(1),
            None,
            1_700_000_000,
            logs,
            &BTreeMap::new(),
        )
    };
    // what the reads fetch: the factory's log alone, an anomaly of the periphery
    let mut state = olobook_core::state::DeploymentState::new(config, OWNER, cursor);
    let applied = crate::apply::apply_blocks(&mut state, &[block(vec![&created])]).unwrap();
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].output.rows.anomalies.len(), 1);
    assert!(state.book().strategy(strategy).is_none());
}
