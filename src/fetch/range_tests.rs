//! Tests of one range's reads (SYNC.md 2.3, 2.4; EVENTS.md 7.1).

use super::*;
use crate::fetch::plan::Contracts;
use olobook_core::protocol::topics;
use olobook_core::state::{FlipFactory, Sources};

const BOOK: Address = Address::repeat_byte(0xb0);
const ROUTER: Address = Address::repeat_byte(0xa0);
const SECOND_ROUTER: Address = Address::repeat_byte(0xa1);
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

/// A router's log at `index` of transaction `tx`: the event `topic0` of a trade that `WALLET` sent.
fn event(index: u32, tx: u8, router: Address, topic0: B256) -> RawLog {
    RawLog {
        address: router,
        topics: vec![topic0, WALLET.into_word()],
        data: vec![0; 32],
        ..take(index, tx, router)
    }
}

/// Spec: EVENTS 7.1 (a router take that no event of its router follows in the transaction needs the transaction's sender;
/// one with an event does not, nor another taker's), 7.3 ("A swap"); SYNC 2.4 (the sender of the book's first log)
#[test]
fn only_a_routers_take_without_an_event_needs_a_sender() {
    let contracts = Contracts {
        book: BOOK,
        sources: Sources {
            routers: vec![ROUTER, SECOND_ROUTER],
            broker_factories: Vec::new(),
            flip_factories: Vec::new(),
        },
    };
    let block = |logs: Vec<RawLog>| BlockLogs {
        hash: None,
        time: None,
        logs: logs.into_iter().map(|log| (log.log_index, log)).collect(),
    };
    let on_book = topics::TRADED_ON_BOOK;
    let logs = || {
        vec![
            // the block's first log is the router's, the book's first the wallet's take
            event(0, 0x70, ROUTER, on_book),
            take(1, 0x71, WALLET),
            take(2, 0x72, ROUTER),
            take(3, 0x73, SECOND_ROUTER),
            event(4, 0x73, SECOND_ROUTER, on_book),
            // a trade of each router, one with an event: the other's is no event of it, nor is a later transaction's
            take(5, 0x74, ROUTER),
            take(6, 0x74, SECOND_ROUTER),
            event(7, 0x74, SECOND_ROUTER, on_book),
            event(8, 0x75, ROUTER, on_book),
            // a sweep is no trade
            take(9, 0x76, ROUTER),
            RawLog {
                topics: [topics::SWEPT, WALLET.into_word(), WALLET.into_word()].into(),
                data: vec![0; 64],
                ..event(10, 0x76, ROUTER, topics::SWEPT)
            },
        ]
    };
    let by_block = BTreeMap::from([(11, block(logs()))]);
    let needing = [0x72, 0x74, 0x76].map(B256::repeat_byte);
    assert_eq!(needed_senders(&contracts, 1, &by_block), needing);
    let first = [0x71, 0x72, 0x74, 0x76].map(B256::repeat_byte);
    assert_eq!(needed_senders(&contracts, 11, &by_block), first);
}

const BROKERS: Address = Address::repeat_byte(0xbf);
const FLIPS: Address = Address::repeat_byte(0xf1);
const OWNER: Address = Address::repeat_byte(0x0e);

/// Every periphery source configured.
fn hosting() -> Contracts {
    Contracts {
        book: BOOK,
        sources: Sources {
            routers: vec![ROUTER],
            broker_factories: vec![BROKERS],
            flip_factories: vec![FlipFactory {
                address: FLIPS,
                broker_factory: BROKERS,
            }],
        },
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
    let created = |strategies: &[Address]| Created {
        clones: [new].into(),
        strategies: strategies.iter().copied().collect(),
    };
    let watched = Created {
        clones: [known].into(),
        ..Created::default()
    };
    let found = creations(&hosting(), &watched, logs.iter()).unwrap();
    assert_eq!(
        found,
        created(&[strategies[0], strategies[1], strategies[4]])
    );
    // the same logs read with no address known: only the read's own clone counts
    let alone = creations(&hosting(), &Created::default(), logs.iter()).unwrap();
    assert_eq!(alone, created(&[strategies[1], strategies[4]]));
}

/// Spec: EVENTS 2.1 (the creations of every listed BrokerFactory and FlipStrategyFactory; a clone may have several
/// strategies)
#[test]
fn every_listed_factorys_creations_count() {
    let mut contracts = hosting();
    let [brokers, flips, first, second] = [0xbe, 0xf2, 0xc1, 0xc2].map(Address::repeat_byte);
    contracts.sources.broker_factories.push(brokers);
    contracts.sources.flip_factories.push(FlipFactory {
        address: flips,
        broker_factory: BROKERS,
    });
    let strategies = [0x51, 0x52].map(Address::repeat_byte);
    let of_the_second = RpcLog {
        address: flips,
        ..strategy_created(first, strategies[1], (2, 2))
    };
    let logs = [
        broker_created(BROKERS, first, (0, 1)),
        strategy_created(first, strategies[0], (1, 1)),
        of_the_second,
        broker_created(brokers, second, (3, 3)),
    ];
    let found = creations(&contracts, &Created::default(), logs.iter()).unwrap();
    let expected = Created {
        clones: [first, second].into(),
        strategies: strategies.into(),
    };
    assert_eq!(found, expected);
}

/// Spec: EVENTS 5.5 (a StrategyCreated whose broker is no registered clone registers nothing and no F7 address: its own
/// logs are never fetched), 2.1 (the prologue)
#[test]
fn a_strategy_of_an_unregistered_broker_leaves_its_block_applicable() {
    use olobook_core::state::types::Cursor;
    let contracts = hosting();
    let (answering, strategy) = (Address::repeat_byte(0xbb), Address::repeat_byte(0x5b));
    // FlipStrategyFactory.create(broker): the factory's StrategyCreated
    let created = strategy_created(answering, strategy, (1, 1));
    let watched = creations(&contracts, &Created::default(), [&created].into_iter()).unwrap();
    assert_eq!(watched, Created::default(), "no address of the strategy");
    assert!(
        !plan::requests(&contracts, &watched)
            .q2
            .addresses
            .contains(&strategy)
    );
    let deployment = olobook_core::state::DeploymentConfig {
        chain_id: 8453,
        book: contracts.book,
    };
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
    let mut state = olobook_core::state::DeploymentState::new(
        deployment,
        contracts.sources.clone(),
        OWNER,
        cursor,
    );
    let applied =
        crate::apply::apply_blocks(&mut state, &[block(vec![&created])], &contracts.sources)
            .unwrap();
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].output.rows.anomalies.len(), 1);
    assert!(state.book().strategy(strategy).is_none());
}
