//! The fetch plan (EVENTS.md 2; SYNC.md 2.3): the filters F1 to F9 of one deployment, sent as the four requests Q1 to
//! Q4. Sources that are not configured leave their addresses out; Q1 is not sent without the Broker source, Q3 and
//! Q4 not without the Broker or the Router source.

use alloy_primitives::{Address, B256};
use olobook_core::protocol::topics;
use olobook_core::state::DeploymentConfig;

use crate::rpc::LogFilter;

/// The four requests of one range (SYNC.md 2.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Requests {
    /// F4 and F6: the factories' creation logs, read first (EVENTS.md 2.1).
    pub q1: Option<LogFilter>,
    /// F1, F2, F5 and F7: every log of the book, the router and the registered clones and strategies.
    pub q2: LogFilter,
    /// F8: Transfers into the book.
    pub q3: Option<LogFilter>,
    /// F9: Transfers out of the book.
    pub q4: Option<LogFilter>,
}

/// Q1: `address: [brokerFactory, flipFactory]`, `topics: [[BrokerCreated, StrategyCreated]]`, of the factories
/// configured.
pub fn q1(config: &DeploymentConfig) -> Option<LogFilter> {
    let broker_factory = config.broker_factory?;
    let mut addresses = vec![broker_factory];
    let mut creations = vec![topics::BROKER_CREATED];
    if let Some(flip_factory) = config.flip_factory {
        addresses.push(flip_factory);
        creations.push(topics::STRATEGY_CREATED);
    }
    Some(LogFilter {
        addresses,
        topics: vec![Some(creations)],
    })
}

/// The four requests, Q2 over `watched`: the clones and strategies registered by the discovery watermark and those
/// the range's own Q1 found (SYNC.md 2.1, 2.3).
pub fn requests(config: &DeploymentConfig, watched: &[Address]) -> Requests {
    let mut addresses = vec![config.book];
    addresses.extend(config.router);
    addresses.extend_from_slice(watched);
    let transfers = config.broker_factory.is_some() || config.router.is_some();
    let book = config.book.into_word();
    Requests {
        q1: q1(config),
        q2: LogFilter {
            addresses,
            topics: Vec::new(),
        },
        q3: transfers.then(|| LogFilter {
            addresses: Vec::new(),
            topics: vec![Some(vec![topics::TRANSFER]), None, Some(vec![book])],
        }),
        q4: transfers.then(|| LogFilter {
            addresses: Vec::new(),
            topics: vec![Some(vec![topics::TRANSFER]), Some(vec![book])],
        }),
    }
}

/// SYNC.md 2.3: a request names at most this many addresses; a longer list is sent as several requests, whose logs
/// are merged before agreement. A common provider limit, and no configuration key.
pub const ADDRESSES_PER_REQUEST: usize = 1_000;

/// `filter` as the requests SYNC.md 2.3 sends it as: one, or one per `ADDRESSES_PER_REQUEST` addresses.
pub fn parts(filter: &LogFilter) -> Vec<LogFilter> {
    if filter.addresses.len() <= ADDRESSES_PER_REQUEST {
        return vec![filter.clone()];
    }
    filter
        .addresses
        .chunks(ADDRESSES_PER_REQUEST)
        .map(|addresses| LogFilter {
            addresses: addresses.to_vec(),
            topics: filter.topics.clone(),
        })
        .collect()
}

/// The topic that holds `address` (EVENTS.md 1.1: top 12 bytes zero).
pub fn address_topic(address: Address) -> B256 {
    address.into_word()
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::address;

    fn config() -> DeploymentConfig {
        DeploymentConfig {
            chain_id: 56,
            book: address!("0x1111111111111111111111111111111111111111"),
            router: Some(address!("0x2222222222222222222222222222222222222222")),
            broker_factory: Some(address!("0x3333333333333333333333333333333333333333")),
            flip_factory: None,
        }
    }

    /// Spec: SYNC 2.3 (Q1 to Q4 of the configured sources); EVENTS 2 (F1 to F9)
    #[test]
    fn requests_follow_the_sources() {
        let clone = address!("0x00000000000000000000000000000000000000c1");
        let plan = requests(&config(), &[clone]);
        let c = config();
        assert_eq!(
            plan.q1,
            Some(LogFilter {
                addresses: vec![c.broker_factory.unwrap()],
                topics: vec![Some(vec![topics::BROKER_CREATED])],
            })
        );
        assert_eq!(plan.q2.addresses, vec![c.book, c.router.unwrap(), clone]);
        assert!(plan.q2.topics.is_empty());
        let book = address_topic(c.book);
        assert_eq!(
            plan.q3.unwrap().topics,
            vec![Some(vec![topics::TRANSFER]), None, Some(vec![book])]
        );
        assert_eq!(
            plan.q4.unwrap().topics,
            vec![Some(vec![topics::TRANSFER]), Some(vec![book])]
        );
    }

    /// Spec: SYNC 2.3 (Q1 is not sent without the Broker source, Q3 and Q4 not without Broker or Router)
    #[test]
    fn a_book_alone_reads_only_its_logs() {
        let book = DeploymentConfig::book_only(1, config().book);
        let plan = requests(&book, &[]);
        assert!(plan.q1.is_none() && plan.q3.is_none() && plan.q4.is_none());
        assert_eq!(plan.q2.addresses, vec![book.book]);
    }
}
