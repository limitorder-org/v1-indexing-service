//! Scenario L's hedged asks (ACCEPTANCE.md 6, L9; SYNC.md 10.4, "Hedged asks"): scenario A's chain taken by the live
//! mode from two providers, the one anvil node under two URLs. Provider 0's HTTP goes through the
//! JSON-RPC proxy (support/rpc_proxy.rs) and its WebSocket through a fault proxy (support/ws_proxy.rs). At one step the
//! JSON-RPC proxy holds every request naming the step's block, provider 0's WebSocket never naming it (L9a), or answers
//! the first such request `null` and holds the later ones (L9b). The block must be published while they are held, so
//! from provider 1's answer: a hedged ask, by time in L9a and on the lacking answer in L9b. Order, not time, decides:
//! without the hedged ask no block could be published before the hold ends. The reference syncs the chain by catch-up
//! rounds alone (ACCEPTANCE.md 1).

use std::collections::BTreeMap;

use crate::scenario_a::{assert_equal, outcome};
use crate::support::anvil::{Anvil, Fixture};
use crate::support::live_run::{Run, catch_up_only, config_with};
use crate::support::metrics::{live_blocks, series};
use crate::support::pg::TestDb;
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::{
    self, Options, Stepwise, database_url, scratch, wait_for_finalized, wait_for_synced,
};
use crate::support::ws_proxy::{WsProxy, ws_of};

/// The step whose block the JSON-RPC proxy holds: A3, a block with the book's logs after A2's creations.
const HELD: &str = "A3";

/// One run of L9: the tested process (provider 0 behind the proxies), the reference (stopped while the
/// chain is mined).
struct Hedged {
    fixture: Fixture,
    anvil: Anvil,
    rpc: RpcProxy,
    ws: WsProxy,
    tested: Run,
    reference: Run,
}

impl Hedged {
    /// The processes started and serving the prologue's last block, `live.fetch_hedge_ms` set to `hedge_ms`, the
    /// reference stopped; none when anvil or PostgreSQL is missing.
    async fn start(name: &str, hedge_ms: u32) -> Option<Hedged> {
        let fixture = Fixture::load();
        let anvil = Anvil::start(&fixture).await?;
        let (tested_db, reference_db) = (TestDb::new().await?, TestDb::new().await?);
        let rpc = RpcProxy::start(&anvil.url).await;
        let ws = WsProxy::start(&ws_of(&anvil.url)).await;
        let other = anvil.url.replacen("127.0.0.1", "localhost", 1);
        let mut config = config_with((&fixture, &anvil, &tested_db), [&ws.url, &ws_of(&other)]);
        let direct = format!("rpc_http = [\"{}\", \"{other}\"]", anvil.url);
        assert_eq!(config.text.matches(&direct).count(), 1, "{}", config.text);
        config.text = config.text.replacen(
            &direct,
            &format!("rpc_http = [\"{}\", \"{other}\"]", rpc.url),
            1,
        );
        let table = "  [chains.live]\n";
        assert_eq!(config.text.matches(table).count(), 1, "{}", config.text);
        config.text =
            config
                .text
                .replacen(table, &format!("{table}  fetch_hedge_ms = {hedge_ms}\n"), 1);
        let dir = scratch(name);
        let head = anvil.head().await;
        let tested = Run::start(&config, tested_db, &dir.join("tested.log"), head).await;
        let mut catch_up = service::config(
            &fixture,
            (&anvil.url, &database_url(&reference_db)),
            &Options {
                metrics: true,
                ..Options::default()
            },
        );
        catch_up_only(&mut catch_up);
        let reference = Run::start(&catch_up, reference_db, &dir.join("reference.log"), head).await;
        reference.process.pause();
        Some(Hedged {
            fixture,
            anvil,
            rpc,
            ws,
            tested,
            reference,
        })
    }
}

/// Runs L9 with `hedge_ms` and the held step's first request answered `null` or not: every step mined once the tested
/// process serves the block before it; the held step's block published while provider 0's requests for it are held.
/// The hedged asks counted, by `provider/trigger/outcome` (SYNC.md 9).
async fn run(name: &str, hedge_ms: u32, null_first: bool) -> Option<BTreeMap<String, u64>> {
    let mut s = Hedged::start(name, hedge_ms).await?;
    let live = [s.tested.process.base.as_str()];
    let chain = Stepwise::new(&s.anvil, &live);
    let first = s.anvil.head().await;
    for label in s.fixture.params["scenarioA"].as_array().unwrap() {
        let label = label.as_str().unwrap();
        if label == HELD {
            chain.caught_up().await;
            let number = s.anvil.head().await + 1;
            s.rpc.hold_block(number, null_first);
            if !null_first {
                s.ws.drop_header(number);
            }
            s.anvil.send(s.fixture.step(label)).await;
            wait_for_synced(&s.tested.process.base, number).await;
            assert!(
                s.rpc.block_requests() >= 1,
                "{name}: provider 0 was asked for block {number}, and its requests are held"
            );
            s.rpc.let_block_pass();
        } else {
            chain.send(s.fixture.step(label)).await;
        }
        chain.caught_up().await;
    }
    chain
        .mine(s.fixture.params["anvil"]["finalLag"].as_u64().unwrap())
        .await;
    chain.caught_up().await;
    let text = s.tested.metrics().await;
    let blocks = live_blocks(&text);
    assert!(
        blocks.keys().all(|key| key == "fetched"),
        "{name}: every block fetched on its own over HTTP: {blocks:?}"
    );
    let hedges = series(
        &text,
        "olobook_fetch_hedges_total",
        &["provider", "trigger", "outcome"],
    );
    let head = s.anvil.head().await;
    s.reference.process.resume();
    wait_for_synced(&s.reference.process.base, head).await;
    let finalized = s.anvil.finalized().await;
    for run in [&s.tested, &s.reference] {
        wait_for_finalized(&run.process.base, finalized).await;
    }
    crate::support::paths::compare(name, (&s.tested.recorder, &s.reference.recorder), first);
    assert!(s.tested.process.terminate().await.success());
    assert!(s.reference.process.terminate().await.success());
    assert_equal(
        &outcome(&s.tested.db, &s.fixture).await,
        &outcome(&s.reference.db, &s.fixture).await,
        name,
    );
    Some(hedges)
}

/// L9a. Expected: ACCEPTANCE.md 6 (with `live.fetch_hedge_ms = 2500`, the held step's block published while provider
/// 0's requests for it are held: provider 1's answer by a hedged ask on time,
/// `olobook_fetch_hedges_total{provider="1",trigger="time",outcome="used"}` 1 and no other; every block counted with
/// `reason` `fetched`; the reference's full hash at every block and its state and tables)
/// Spec: SYNC 10.4 (Hedged asks: `live.fetch_hedge_ms` after the read's last ask, a provider that has named the block
/// is asked too), 9 (`olobook_fetch_hedges_total`), CONFIG 3.4 (`live.fetch_hedge_ms`)
#[tokio::test]
async fn l9a_publishes_a_block_its_first_provider_holds_from_the_other() {
    if let Some(hedges) = run("l9a", 2_500, false).await {
        assert_eq!(hedges, BTreeMap::from([("1/time/used".to_owned(), 1)]));
    }
}

/// L9b. Expected: ACCEPTANCE.md 6 (the held step's block published while provider 0's later requests for it are held,
/// with `live.fetch_hedge_ms = 0`: provider 1's answer by a hedged ask on the lacking answer,
/// `olobook_fetch_hedges_total{provider="1",trigger="not_found",outcome="used"}` 1 and no other; the reference's full
/// hash at every block and its state and tables)
/// Spec: SYNC 2.5 (Not found: the first such answer also asks a provider that has named the block at once), 10.4
/// (Hedged asks; 0 turns the trigger by time off)
#[tokio::test]
async fn l9b_publishes_a_block_its_first_provider_lacks_from_the_other() {
    if let Some(hedges) = run("l9b", 0, true).await {
        assert_eq!(hedges, BTreeMap::from([("1/not_found/used".to_owned(), 1)]));
    }
}
