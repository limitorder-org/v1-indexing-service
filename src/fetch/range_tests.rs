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
