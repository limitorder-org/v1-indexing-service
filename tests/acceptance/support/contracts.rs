//! A deployment's contracts in the tests' configs (CONFIG.md 3.4): the acceptance deployment's, as
//! tests/acceptance/fixtures/deployment.json names them, or any other's.

use alloy_primitives::Address;
use olobook_core::state::{FlipFactory, Sources};
use serde_json::Value;

/// The router and the factories of the fixture's deployment `d`.
pub(crate) fn sources(d: &Value) -> Sources {
    let broker_factory = address(d, "brokerFactory");
    Sources {
        routers: vec![address(d, "router")],
        broker_factories: vec![broker_factory],
        flip_factories: vec![FlipFactory {
            address: address(d, "flipFactory"),
            broker_factory,
        }],
    }
}

/// The lists of the fixture's deployment `d` and its `[chains.book]` after them: a `[[chains]]` table's own keys end.
pub(crate) fn toml(d: &Value) -> String {
    toml_with(d, &sources(d))
}

/// As [`toml`], with `sources` in place of the fixture's lists.
pub(crate) fn toml_with(d: &Value, sources: &Sources) -> String {
    let start = d["startBlocks"]["book"].as_u64().unwrap();
    toml_of((address(d, "book"), start), sources)
}

/// As [`toml`], for the book `(address, start block)` and `sources`.
pub(crate) fn toml_of((book, start): (Address, u64), sources: &Sources) -> String {
    let addresses = |list: &[Address]| -> Vec<String> {
        list.iter()
            .map(|address| format!("\"{address:#x}\""))
            .collect()
    };
    let factories: Vec<String> = (sources.flip_factories.iter())
        .map(|factory| {
            format!(
                "{{ address = \"{:#x}\", broker_factory = \"{:#x}\" }}",
                factory.address, factory.broker_factory
            )
        })
        .collect();
    format!(
        "routers = [{}]\nbroker_factories = [{}]\nflip_strategy_factories = [{}]\n\
         \x20 [chains.book]\n  address = \"{book:#x}\"\n  start_block = {start}\n",
        addresses(&sources.routers).join(", "),
        addresses(&sources.broker_factories).join(", "),
        factories.join(", "),
    )
}

fn address(d: &Value, name: &str) -> Address {
    d[name].as_str().unwrap().parse().unwrap()
}
