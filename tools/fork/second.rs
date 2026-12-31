//! The second set of the fork test (VERIFICATION.md 6): a router, a FlipStrategyFactory for the deployment's
//! BrokerFactory's clones, and a BrokerFactory with a FlipStrategyFactory of its own, listed in every process's config
//! before the scenario deploys them through the deterministic deployment proxy. Their creation code is that of the
//! deployment's own contracts, read from the transactions that deployed them.

use alloy_primitives::{Address, B256, keccak256};
use olobook_core::state::{FlipFactory, Sources};
use serde_json::{Value, json};

use super::actions::{PROXY, Tx};
use super::chain::{Deployment, quantity, request};

/// The second set: its addresses, and the proxy's calldata that deploys each.
pub(crate) struct SecondSet {
    pub(crate) router: Address,
    pub(crate) broker_factory: Address,
    /// The FlipStrategyFactory that serves the deployment's BrokerFactory.
    pub(crate) flip_factory: Address,
    /// The FlipStrategyFactory that serves the second BrokerFactory.
    pub(crate) own_flip_factory: Address,
    deployments: [Vec<u8>; 4],
}

impl SecondSet {
    /// The second set of `dep`, whose contracts' deployment transactions `upstream` serves.
    pub(crate) async fn of(upstream: &str, dep: &Deployment) -> SecondSet {
        let client = reqwest::Client::new();
        let router = creation(&client, upstream, dep.router).await;
        let broker_factory = creation(&client, upstream, dep.broker_factory).await;
        let flip_factory = creation(&client, upstream, dep.flip_factory).await;
        let salt = keccak256(b"the fork test's second set");
        let made = |init: &[u8]| PROXY.create2(salt, keccak256(init));
        let second_broker_factory = made(&broker_factory);
        // a FlipStrategyFactory's last constructor argument is the BrokerFactory it serves
        let mut own_flip_factory = flip_factory.clone();
        let end = own_flip_factory.len();
        own_flip_factory[end - 20..].copy_from_slice(second_broker_factory.as_slice());
        SecondSet {
            router: made(&router),
            broker_factory: second_broker_factory,
            flip_factory: made(&flip_factory),
            own_flip_factory: made(&own_flip_factory),
            deployments: [router, broker_factory, flip_factory, own_flip_factory]
                .map(|init| [salt.as_slice(), &init].concat()),
        }
    }

    /// The sources every process lists: the second set's, then the deployment's, which stay the current ones while the
    /// second set has no code (CONFIG.md 5.1).
    pub(crate) fn sources(&self, dep: &Deployment) -> Sources {
        let flip = |address, broker_factory| FlipFactory {
            address,
            broker_factory,
        };
        Sources {
            routers: vec![self.router, dep.router.0],
            broker_factories: vec![self.broker_factory, dep.broker_factory.0],
            flip_factories: vec![
                flip(self.flip_factory, dep.broker_factory.0),
                flip(self.own_flip_factory, self.broker_factory),
                flip(dep.flip_factory.0, dep.broker_factory.0),
            ],
        }
    }

    /// The set's four addresses.
    pub(crate) fn addresses(&self) -> [Address; 4] {
        [
            self.router,
            self.broker_factory,
            self.flip_factory,
            self.own_flip_factory,
        ]
    }

    /// The transactions of `from` that deploy the set.
    pub(crate) fn deploy(&self, from: Address) -> Vec<Tx> {
        (self.deployments.iter())
            .map(|data| Tx {
                from,
                to: Some(PROXY),
                data: data.clone(),
                what: "deploy",
            })
            .collect()
    }
}

/// The creation code and arguments that `contract` was deployed with in the block `block`, which `upstream` serves:
/// by a creation transaction, or by one to the deterministic deployment proxy.
async fn creation(
    client: &reqwest::Client,
    upstream: &str,
    (contract, block): (Address, u64),
) -> Vec<u8> {
    let params = json!([format!("{block:#x}"), true]);
    let answer = request(client, upstream, "eth_getBlockByNumber", params)
        .await
        .unwrap_or_else(|e| panic!("block {block}: {e}"));
    let text = |tx: &Value, key: &str| tx[key].as_str().map(str::to_owned);
    for tx in answer["transactions"].as_array().unwrap() {
        let input = alloy_primitives::hex::decode(text(tx, "input").unwrap()).unwrap();
        match text(tx, "to").map(|to| to.parse::<Address>().unwrap()) {
            None => {
                let from: Address = text(tx, "from").unwrap().parse().unwrap();
                if from.create(quantity(&tx["nonce"])) == contract {
                    return input;
                }
            }
            Some(PROXY) if input.len() > 32 => {
                let (salt, init) = input.split_at(32);
                if PROXY.create2(B256::from_slice(salt), keccak256(init)) == contract {
                    return init.to_vec();
                }
            }
            Some(_) => {}
        }
    }
    panic!(
        "no transaction of block {block} deployed {contract:#x}, directly or through the deterministic deployment \
         proxy: its start block is the block of its deployment"
    );
}
