//! Hourly values and the APR at a whole hour (ALGORITHMS.md 9; EVENTS.md 8, step 2; ACCEPTANCE.md 2, "Hourly
//! values"): scenario A until A15b on a live writer, then one empty block at the next whole hour's time. Its prologue
//! writes that hour's `wallet_hourly` rows, an owner's value counting the JIT orders of its flip-pending legs (9.2), and
//! each owner's rebates read of market M then has that hour and its value now for its mean, and for 9.1's L that mean or
//! the value of the orders that earned the rebates where that is more: A.json's `hourly`.

use serde_json::{Value, json};

use crate::scenario_a::read_expected;
use crate::support::anvil::{Anvil, Fixture, quantity};
use crate::support::dump;
use crate::support::expected;
use crate::support::pg::TestDb;
use crate::support::service::{
    self, Options, Process, Stepwise, database_url, scratch, wait_for_synced,
};

/// Spec: ACCEPTANCE 2 (hourly values: after A15b, an empty block at the next whole hour writes that hour's rows, the
/// owner's of market M counting pair P's ask leg on the book and its bid leg's JIT order, and each owner's rebates read
/// of M has them, as A.json's `hourly` computes them); ALGORITHMS 7.3, 9.1, 9.2; EVENTS 8; API 6.4; SCHEMA 4.5
#[tokio::test]
async fn the_hourly_values_and_the_apr_count_the_jit_orders_of_flip_pending_legs() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = TestDb::new().await else {
        return;
    };
    let hourly = read_expected("A.json")["hourly"].clone();
    let dir = scratch("hourly");
    let config = service::config(
        &fixture,
        (&anvil.url, &database_url(&db)),
        &Options::default(),
    );
    let mut writer = Process::start(&config, &[], &dir.join("writer.log")).await;
    let chain = Stepwise::new(&anvil, &[&writer.base]);
    for label in fixture.params["scenarioA"].as_array().unwrap() {
        chain.send(fixture.step(label.as_str().unwrap())).await;
        if *label == hourly["after"] {
            break;
        }
    }
    chain.caught_up().await;
    // one empty block at the next whole hour's time: its prologue writes that hour (EVENTS.md 8, step 2)
    let time = hourly["time"].as_u64().unwrap();
    let _: Value = anvil.call("evm_setNextBlockTimestamp", json!([time])).await;
    chain.mine(1).await;
    let head = anvil.head().await;
    assert_eq!(head, hourly["block"].as_u64().unwrap(), "the empty block");
    let mined = anvil.block(head).await;
    assert_eq!(quantity(mined["timestamp"].as_str().unwrap()), time);
    wait_for_synced(&writer.base, head).await;
    let dep = dump::only_dep(&db.pool).await;
    let rows = dump::table(&db.pool, dep, "wallet_hourly").await;
    let names = expected::names(&fixture.deployment);
    expected::assert_table(
        "wallet_hourly",
        &hourly["walletHourly"],
        &rows,
        &names,
        "the hour after A15b",
    );
    let market = &fixture.deployment["marketId"];
    for (name, want) in hourly["rebates"].as_object().unwrap() {
        let what = format!("{name}'s rebates read of M at the hour after A15b");
        let owner = fixture.deployment["actors"][name].as_str().unwrap();
        let url = format!(
            "{}/v1/31337/accounts/{owner}/rebates?market={market}",
            writer.base
        );
        let (status, read) = service::get(&url).await;
        assert_eq!(status, 200, "{what}: {read}");
        assert_eq!(read["meta"]["syncedBlock"], hourly["block"], "{what}");
        assert_eq!(read["covered24h"], true, "{what}");
        for field in ["openValue", "avgLiquidity24h", "rebate24h", "apr"] {
            assert_eq!(read[field], want[field], "{what}: {field}");
        }
    }
    assert!(writer.terminate().await.success());
}
