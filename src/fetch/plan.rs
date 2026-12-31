//! The fetch plan (EVENTS.md 2; SYNC.md 2.3, 10.4): which contracts' logs a deployment's blocks need, by kind, and the
//! filters F1 to F9 over them, sent as the four requests Q1 to Q4, or as one for a block read on its own. Q1 is not sent
//! without a BrokerFactory listed, Q3 and Q4 not without a router or a BrokerFactory. The logs bloom's gate asks the
//! same contracts (`live/bloom.rs`).

use alloy_primitives::{Address, B256};
use olobook_core::protocol::topics;
use olobook_core::state::{DeploymentState, Emitter, SourceKind, Sources};
use std::collections::BTreeSet;

use crate::rpc::LogFilter;

/// The contracts whose logs a deployment's blocks are read of (EVENTS.md 1.1, 2): its book, and the routers and the
/// factories listed. What these create is given with each read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contracts {
    /// The book.
    pub book: Address,
    /// The routers, BrokerFactories and FlipStrategyFactories.
    pub sources: Sources,
}

/// What the factories listed have created, whose logs are read beside those of the contracts listed (EVENTS.md 2: F5
/// and F7): what a read is made with, or what it finds (2.1, "Creations of a read").
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Created {
    /// The Broker clones.
    pub clones: BTreeSet<Address>,
    /// The strategies.
    pub strategies: BTreeSet<Address>,
}

impl Created {
    /// Those `state` registers.
    pub fn of(state: &DeploymentState) -> Self {
        let book = state.book();
        Self {
            clones: book.brokers().map(|(clone, _)| *clone).collect(),
            strategies: book.strategies().map(|(strategy, _)| *strategy).collect(),
        }
    }

    /// Adds `more`.
    pub fn extend(&mut self, more: &Self) {
        self.clones.extend(&more.clones);
        self.strategies.extend(&more.strategies);
    }

    /// Whether `other` has each of them.
    pub fn is_subset(&self, other: &Self) -> bool {
        self.clones.is_subset(&other.clones) && self.strategies.is_subset(&other.strategies)
    }

    /// Each one's address.
    pub fn addresses(&self) -> impl Iterator<Item = Address> {
        self.clones.iter().chain(&self.strategies).copied()
    }
}

/// The four requests of one range (SYNC.md 2.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Requests {
    /// F4 and F6: the factories' creation logs, read first (EVENTS.md 2.1).
    pub q1: Option<LogFilter>,
    /// F1, F2, F5 and F7: every log of the book, the routers and the registered clones and strategies.
    pub q2: LogFilter,
    /// F8: Transfers into the book.
    pub q3: Option<LogFilter>,
    /// F9: Transfers out of the book.
    pub q4: Option<LogFilter>,
}

impl Contracts {
    /// Those `state` goes by.
    pub fn of(state: &DeploymentState) -> Self {
        Self {
            book: state.config().book,
            sources: state.book().sources().clone(),
        }
    }
}

/// A kind of contract whose logs are read, and the addresses of that kind.
pub type Group = (Emitter, Vec<Address>);

/// Which contracts' logs a block needs, each kind with its addresses (EVENTS.md 2, F1 to F7): those listed, and
/// `created`, what the factories have created.
pub fn emitters(contracts: &Contracts, created: &Created) -> Vec<Group> {
    let mut groups = whole(contracts, created);
    groups.extend(factories(contracts));
    groups
}

/// F1, F2, F5 and F7: those whose every log is read.
fn whole(contracts: &Contracts, created: &Created) -> Vec<Group> {
    let of = |addresses: &BTreeSet<Address>| addresses.iter().copied().collect();
    vec![
        (Emitter::Book, vec![contracts.book]),
        (
            Emitter::Listed(SourceKind::Router),
            contracts.sources.routers.clone(),
        ),
        (Emitter::Clone, of(&created.clones)),
        (Emitter::Strategy, of(&created.strategies)),
    ]
}

/// F4 and F6: the factories, whose creation logs are read.
fn factories(contracts: &Contracts) -> Vec<Group> {
    let sources = &contracts.sources;
    let flips = sources.flip_factories.iter().map(|factory| factory.address);
    vec![
        (
            Emitter::Listed(SourceKind::BrokerFactory),
            sources.broker_factories.clone(),
        ),
        (Emitter::Listed(SourceKind::FlipFactory), flips.collect()),
    ]
}

/// Every address of `groups`.
fn addresses(groups: Vec<Group>) -> Vec<Address> {
    (groups.into_iter())
        .flat_map(|(_, addresses)| addresses)
        .collect()
}

/// Q1: `address: [every BrokerFactory, every FlipStrategyFactory]`, `topics: [[BrokerCreated, StrategyCreated]]`, of
/// the factories listed.
pub fn q1(contracts: &Contracts) -> Option<LogFilter> {
    let factories = factories(contracts);
    let creations = factories.iter().flat_map(|(kind, _)| kind.topics());
    let topics = vec![Some(creations.collect())];
    let addresses = addresses(factories);
    (!addresses.is_empty()).then_some(LogFilter { addresses, topics })
}

/// The logs of a block read on its own: F1, F2 and F4 to F7 as one request, with no topics (SYNC.md 10.4 step 2).
pub fn block(contracts: &Contracts, created: &Created) -> LogFilter {
    LogFilter {
        addresses: addresses(emitters(contracts, created)),
        topics: Vec::new(),
    }
}

/// The four requests, Q2 over `watched`: the clones and strategies registered by the discovery watermark and those
/// the range's own Q1 found (SYNC.md 2.1, 2.3).
pub fn requests(contracts: &Contracts, watched: &Created) -> Requests {
    let sources = &contracts.sources;
    let transfers = !sources.broker_factories.is_empty() || !sources.routers.is_empty();
    let book = contracts.book.into_word();
    Requests {
        q1: q1(contracts),
        q2: LogFilter {
            addresses: addresses(whole(contracts, watched)),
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
    use olobook_core::state::FlipFactory;

    const BOOK: Address = address!("0x1111111111111111111111111111111111111111");

    /// Spec: SYNC 2.3 (Q1 of every BrokerFactory and every FlipStrategyFactory; Q2 of the book, every router and every
    /// registered clone and strategy; Q3 and Q4 of the Transfers into and out of the book); EVENTS 2 (F1 to F9)
    #[test]
    fn requests_name_every_listed_contract() {
        let [r1, r2, b1, b2, f1, f2] = [1, 2, 3, 4, 5, 6].map(Address::repeat_byte);
        let [clone, strategy] = [7, 8].map(Address::repeat_byte);
        let serving = |address, broker_factory| FlipFactory {
            address,
            broker_factory,
        };
        let sources = Sources {
            routers: vec![r1, r2],
            broker_factories: vec![b1, b2],
            flip_factories: vec![serving(f1, b1), serving(f2, b2)],
        };
        let mut contracts = Contracts {
            book: BOOK,
            sources,
        };
        let watched = Created {
            clones: [clone].into(),
            strategies: [strategy].into(),
        };
        let plan = requests(&contracts, &watched);
        let creations = vec![topics::BROKER_CREATED, topics::STRATEGY_CREATED];
        assert_eq!(
            plan.q1,
            Some(LogFilter {
                addresses: vec![b1, b2, f1, f2],
                topics: vec![Some(creations.clone())],
            })
        );
        assert_eq!(plan.q2.addresses, vec![BOOK, r1, r2, clone, strategy]);
        assert!(plan.q2.topics.is_empty());
        let block = block(&contracts, &watched);
        let every: BTreeSet<Address> = block.addresses.into_iter().collect();
        assert_eq!(
            every,
            [BOOK, r1, r2, b1, b2, f1, f2, clone, strategy].into()
        );
        assert!(block.topics.is_empty());
        let book = address_topic(BOOK);
        let transfer = Some(vec![topics::TRANSFER]);
        let into = vec![transfer.clone(), None, Some(vec![book])];
        assert_eq!(plan.q3.unwrap().topics, into);
        assert_eq!(plan.q4.unwrap().topics, vec![transfer, Some(vec![book])]);
        // the filter's topics are the same without a FlipStrategyFactory
        contracts.sources.flip_factories.clear();
        let q1 = q1(&contracts).unwrap();
        assert_eq!(q1.addresses, vec![b1, b2]);
        assert_eq!(q1.topics, vec![Some(creations)]);
    }

    /// Spec: SYNC 10.4 ("Discovery in flight": a block is taken only when its logs were read with every clone and every
    /// strategy registered below it), EVENTS 2.1
    #[test]
    fn what_is_created_is_known_by_its_kind() {
        let [clone, strategy] = [7, 8].map(Address::repeat_byte);
        let clones = Created {
            clones: [clone].into(),
            ..Created::default()
        };
        let strategies = Created {
            strategies: [strategy].into(),
            ..Created::default()
        };
        let mut both = clones.clone();
        both.extend(&strategies);
        assert!(clones.is_subset(&both) && strategies.is_subset(&both));
        assert!(!both.is_subset(&clones) && !both.is_subset(&strategies));
    }

    /// Spec: SYNC 2.3 (Q1 is not sent without a BrokerFactory listed, Q3 and Q4 not without a router or a BrokerFactory)
    #[test]
    fn a_book_alone_reads_only_its_logs() {
        let book = Contracts {
            book: BOOK,
            sources: Sources::default(),
        };
        let plan = requests(&book, &Created::default());
        assert!(plan.q1.is_none() && plan.q3.is_none() && plan.q4.is_none());
        assert_eq!(plan.q2.addresses, vec![book.book]);
    }
}
