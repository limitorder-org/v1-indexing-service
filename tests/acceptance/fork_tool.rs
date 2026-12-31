//! The fork test's own check (VERIFICATION.md 6; tools/fork/README.md, "Checking the tool itself"): its run
//! (tools/fork/flow.rs) on a fork of the acceptance chain (ACCEPTANCE.md 1) with one token more that the book has not
//! registered, so that the gate, which reaches no mainnet, runs its scenario, its two syncs and its checks.

use alloy_primitives::Address;
use serde_json::{Value, json};
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use crate::support::actions::Abi;
use crate::support::anvil::{Anvil, Fixture};
use crate::support::rpc_proxy::RpcProxy;
use crate::support::service::{
    self, Options, Process, database_url, scratch, serve_files, store_and_key, wait_for_synced,
};
use crate::support::{actions, contracts, dump, metrics, pg, recorder};

#[path = "../../tools/fork/chain.rs"]
#[expect(
    dead_code,
    reason = "the fork tool's module: its deployments file and the provider's finalized block are the tool's alone"
)]
mod chain;
#[path = "../../tools/deployments.rs"]
#[expect(
    dead_code,
    reason = "the tools' deployments file, shared: the provider probe's deployments are tested with the probe"
)]
mod deployments;
#[path = "../../tools/fork/flow.rs"]
mod flow;
#[path = "../../tools/fork/runs.rs"]
#[expect(
    dead_code,
    reason = "the fork tool's module: the run's directory is the tool's alone"
)]
mod runs;
#[path = "../../tools/fork/scenario.rs"]
mod scenario;
#[path = "../../tools/fork/second.rs"]
mod second;

/// The run's blocks on a fork at `fork_block`: the scenario's twelve, the finality lag's four, and those mined while a
/// token was pending; compared, the scenario's ten with OLO logs, the lag's four, and the last final block, which the
/// reference publishes whatever it holds (SYNC.md 2.3, 6.1): the scenario's last, or an empty one mined after it. The
/// scenario's funding block has no OLO log, and neither has the second set's deployment.
fn assert_blocks(report: &flow::Report, fork_block: u64) {
    let [before, after] = report.waited;
    assert_eq!(
        (report.head, report.compared),
        (
            fork_block + before + 16 + after,
            14 + usize::from(after > 0)
        )
    );
}

/// Spec: VERIFICATION 6 (the fork test's scenario on the deployed contracts, every transaction succeeding; its follower
/// by the live mode's per-block fetch, every block with no handover, and its reference by catch-up rounds alone, SYNC
/// 9, 10.1, 10.4; the reference publishes the follower's full hash at every block it published, from the scenario's
/// ten blocks with OLO logs and the finality lag's four empty blocks, which are the reference's tail, SYNC 2.3, 6.1;
/// a second set listed before it is deployed by CREATE2 and used after; the same state and tables at the end; the follower's state equal to the fork's at
/// the last block, STATE 9.2); ACCEPTANCE 1
#[tokio::test]
async fn the_fork_test_passes_on_a_fork_of_the_acceptance_chain() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    if pg::TestDb::new().await.is_none() {
        return;
    }
    let token = new_token(&fixture, &anvil).await;
    let fork_block = anvil.head().await;
    let dir = scratch("fork-tool");
    let binary = Path::new(env!("CARGO_BIN_EXE_olobook-indexer"));
    let report = flow::run(
        &chain::acceptance(token),
        (&anvil.url, fork_block),
        &dir,
        binary,
    )
    .await;
    // no snapshot: every process replays from the book's start block
    let start = fixture.deployment["startBlocks"]["book"].as_u64().unwrap();
    assert_eq!((report.snapshot, report.history_from), (None, start));
    assert_blocks(&report, fork_block);
    // anvil's log holds no URL but the loopback ones: its banner's link to Foundry is redacted, as a provider's would be
    let anvil = std::fs::read_to_string(dir.join("anvil.log")).unwrap();
    assert!(
        anvil.contains("<redacted>") && !anvil.contains("https://"),
        "a URL in anvil.log"
    );
}

/// Spec: VERIFICATION 6 (the fork test's processes start from a snapshot of the deployment, as a run on a mainnet does
/// from a store's published one: each imports the same manifest, signed by the store's key, at its first start and
/// syncs on from its block, so a run replays a day of history at most, whatever the deployment's age; STATE 8.3, 8.6:
/// their history from the snapshot's block + 1; then the scenario, the two syncs and the checks of the run above);
/// ACCEPTANCE 1
#[tokio::test]
async fn the_fork_test_passes_from_a_snapshot() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    let Some(db) = pg::TestDb::new().await else {
        return;
    };
    let token = new_token(&fixture, &anvil).await;
    let binary = Path::new(env!("CARGO_BIN_EXE_olobook-indexer"));
    // the exporter: a writer of the deployment on the local store and key, whose snapshot is taken at once by the
    // command; its daily export's time is past the chain's blocks', so that only the command exports
    let store = scratch("fork-tool-store");
    let pubkey = store_and_key(&store, 7);
    let options = Options {
        export: Some((store.clone(), "23:59Z".to_owned())),
        ..Options::default()
    };
    let config = service::config(&fixture, (&anvil.url, &database_url(&db)), &options);
    let mut exporter = Process::start(&config, &[], &store.join("exporter.log")).await;
    wait_for_synced(&exporter.base, anvil.head().await).await;
    let chain_id = fixture.deployment["chainId"].as_u64().unwrap();
    let exported = Command::new(binary)
        .args(["export-snapshot", "--chain", &chain_id.to_string()])
        .env("OLOBOOK_CONFIG", &config.text)
        .env_remove("OLOBOOK_VERSION")
        .output()
        .unwrap();
    assert!(
        exported.status.success(),
        "export-snapshot: {}",
        String::from_utf8_lossy(&exported.stderr)
    );
    exporter.terminate().await;
    let book = fixture.deployment["book"].as_str().unwrap();
    let key = format!("{chain_id}/{book}/stacks/s1/latest.json");
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(store.join("store").join(&key)).unwrap()).unwrap();
    let at = manifest["block"].as_u64().unwrap();
    let mut dep = chain::acceptance(token);
    dep.snapshot = Some(chain::Snapshot {
        url: format!("{}/{key}", serve_files(store.join("store")).await),
        pubkey,
    });
    let fork_block = anvil.head().await;
    let dir = scratch("fork-tool-snapshot");
    let report = flow::run(&dep, (&anvil.url, fork_block), &dir, binary).await;
    assert_eq!((report.snapshot, report.history_from), (Some(at), at + 1));
    assert_blocks(&report, fork_block);
}

/// Spec: SYNC 5.3 (a token whose metadata is not read within its batch's second is committed pending, and what is read
/// later comes with a later block); VERIFICATION 6 (the fork test's first read of a token goes to the upstream, which
/// answers its texts here after more than that second: the run mines empty blocks until the follower has them, so that
/// its state and tables are those of the reference, which reads the token from what the fork has by then); ACCEPTANCE 1
#[tokio::test]
async fn the_fork_test_waits_for_a_token_whose_metadata_is_pending() {
    let fixture = Fixture::load();
    let Some(anvil) = Anvil::start(&fixture).await else {
        return;
    };
    if pg::TestDb::new().await.is_none() {
        return;
    }
    let token = new_token(&fixture, &anvil).await;
    let upstream = RpcProxy::start(&anvil.url).await;
    upstream.delay_texts(Duration::from_millis(1_500));
    let fork_block = anvil.head().await;
    let dir = scratch("fork-tool-pending");
    let binary = Path::new(env!("CARGO_BIN_EXE_olobook-indexer"));
    let dep = chain::acceptance(token);
    let report = flow::run(&dep, (&upstream.url, fork_block), &dir, binary).await;
    let log = std::fs::read_to_string(dir.join("follower.log")).unwrap();
    assert!(
        log.lines().any(|line| {
            line.contains("token metadata not read in time: pending")
                && line.to_lowercase().contains(&format!("{token:#x}"))
        }),
        "the new token's metadata came within the second"
    );
    assert_blocks(&report, fork_block);
}

/// The deployments file's example (tools/deployments.example.toml), its text and what it reads as.
fn example() -> (String, deployments::Deployments) {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tools/deployments.example.toml"
    );
    let text = std::fs::read_to_string(path).unwrap();
    let file = deployments::Deployments::read(Path::new(path)).unwrap();
    (text, file)
}

fn address(text: &str) -> Address {
    text.parse().unwrap()
}

/// Spec: tools/deployments.example.toml (its fork deployments: the example contracts at one address on every chain,
/// each from its own start blocks; Ethereum's from the store's published snapshot of it, at
/// `<url>/<chainId>/<book>/latest.json` and verified by the store's key, STATE 8.2, 8.5; the chains' wrapped native
/// tokens, new tokens and holder searches); VERIFICATION 6
#[test]
fn the_example_deployments_are_read_as_written() {
    let (_, file) = example();
    let (book, router, broker, flip) = (
        address("0x00000000000000000000000000000000000000b0"),
        address("0x00000000000000000000000000000000000000a0"),
        address("0x00000000000000000000000000000000000000bf"),
        address("0x00000000000000000000000000000000000000ff"),
    );
    let pubkey = "-----BEGIN PUBLIC KEY-----\n(the store's manifest signing key, PEM)\n-----END PUBLIC KEY-----\n";
    assert_eq!(
        file.fork("ethereum").unwrap(),
        chain::Deployment {
            chain_id: 1,
            name: "ethereum".to_owned(),
            book: (book, 24_000_000),
            router: (router, 24_000_010),
            broker_factory: (broker, 24_000_020),
            flip_factory: (flip, 24_000_030),
            wrapped_native: address("0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"),
            new_tokens: [
                "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48",
                "0x2260FAC5E5542a773Aa44fBCfeDf7C193bc2C599",
                "0x6B175474E89094C44Da98b954EedeAC495271d0F",
                "0x514910771AF9Ca656af840dff83E8264EcF986CA",
            ]
            .map(address)
            .to_vec(),
            price: (300_000, -2),
            holders: chain::Holders {
                windows: (10, 500),
                reach: 10_000
            },
            snapshot: Some(chain::Snapshot {
                url: "https://snapshots.example.org/1/0x00000000000000000000000000000000000000b0/latest.json"
                    .to_owned(),
                pubkey: pubkey.to_owned(),
            }),
        }
    );
    assert_eq!(
        file.store().map(|store| store.pubkey.as_str()),
        Some(pubkey)
    );
    assert_eq!(
        file.fork("bsc").unwrap_err(),
        "no fork deployment \"bsc\": base, ethereum, robinhood or acceptance"
    );
}

/// Spec: tools/deployments.example.toml (Robinhood Chain's and Base's fork deployments: the example contracts from
/// their own start blocks, replayed from them; the chains' wrapped native tokens, new tokens and holder searches);
/// VERIFICATION 6
#[test]
fn the_example_chains_are_read_with_their_tokens_and_holder_searches() {
    let (_, file) = example();
    let (book, router, broker, flip) = (
        address("0x00000000000000000000000000000000000000b0"),
        address("0x00000000000000000000000000000000000000a0"),
        address("0x00000000000000000000000000000000000000bf"),
        address("0x00000000000000000000000000000000000000ff"),
    );
    let robinhood = file.fork("robinhood").unwrap();
    assert_eq!(
        (
            robinhood.chain_id,
            [robinhood.book, robinhood.flip_factory],
            robinhood.wrapped_native,
            robinhood.new_tokens,
            robinhood.holders,
            robinhood.snapshot
        ),
        (
            4663,
            [(book, 130_000_000), (flip, 130_000_300)],
            address("0x0Bd7D308f8E1639FAb988df18A8011f41EAcAD73"),
            vec![address("0x5d3a1Ff2b6BAb83b63cd9AD0787074081a52ef34")],
            chain::Holders {
                windows: (100, 10_000),
                reach: 1_000_000
            },
            None
        )
    );
    let base = file.fork("base").unwrap();
    assert_eq!(
        (
            base.chain_id,
            base.router,
            base.broker_factory,
            base.wrapped_native,
            base.new_tokens.first().copied(),
            base.holders
        ),
        (
            8453,
            (router, 60_000_100),
            (broker, 60_000_200),
            address("0x4200000000000000000000000000000000000006"),
            Some(address("0xcbB7C0000aB88B473b1f5aFd9ef808440eed33Bf")),
            chain::Holders {
                windows: (20, 1_000),
                reach: 20_000
            }
        )
    );
}

/// Spec: tools/deployments.example.toml (every key required but `from_snapshot`, none other known; a deployment names
/// contracts the file holds; one from a snapshot needs `[snapshots]`; `acceptance` is the fork test's own deployment);
/// VERIFICATION 6
#[test]
fn the_deployments_file_refuses_what_it_does_not_hold() {
    let (text, _) = example();
    let refused = |from: &str, to: &str| {
        assert_eq!(text.matches(from).count(), 1, "{from}");
        deployments::Deployments::parse(&text.replacen(from, to, 1)).unwrap_err()
    };
    let unknown = refused("state_depth = 100\n", "state_depth = 100\nblocks = 1\n");
    assert!(unknown.contains("unknown field `blocks`"), "{unknown}");
    let missing = refused(
        "price = [300_000, -2]\nholders = { windows = [10, 500], reach = 10_000 }\nfrom_snapshot",
        "holders = { windows = [10, 500], reach = 10_000 }\nfrom_snapshot",
    );
    assert!(missing.contains("missing field `price`"), "{missing}");
    assert_eq!(
        refused(
            "[fork.robinhood]\nchain_id = 4663\ncontracts = \"example\"",
            "[fork.robinhood]\nchain_id = 4663\ncontracts = \"other\""
        ),
        "fork.robinhood names the contracts \"other\", which no [contracts.other] holds"
    );
    let store = text.find("[snapshots]").unwrap();
    let after = text[store..].find("\"\"\"\n\n").unwrap() + store + 5;
    let storeless = format!("{}{}", &text[..store], &text[after..]);
    assert_eq!(
        deployments::Deployments::parse(&storeless).unwrap_err(),
        "fork.ethereum starts from a snapshot, but the file has no [snapshots]"
    );
    let replayed = storeless.replacen("from_snapshot = true\n", "", 1);
    assert!(
        deployments::Deployments::parse(&replayed).is_ok_and(|file| file.store().is_none()),
        "no store without a deployment from a snapshot"
    );
    assert_eq!(
        refused("[fork.base]", "[fork.acceptance]"),
        "fork.acceptance is the fork test's own deployment, the acceptance chain's"
    );
}

/// The fee floor of [`new_token`]'s pair, in ppm, above the first market's fee: the acceptance chain's global floor, 50,
/// and the most one call moves a floor by, 10,000.
const FLOOR_PPM: u64 = 10_050;

/// One token more on `anvil`, which no listing registered, for the scenario's new market: BASE's code with a name and
/// a symbol of its own. Its pair with QUOTE has a fee floor above the first market's fee, so that a listing at that
/// fee reverts. Its address.
async fn new_token(fixture: &Fixture, anvil: &Anvil) -> Address {
    let base = fixture.deployment["base"].as_str().unwrap();
    let code: String = anvil.call("eth_getCode", json!([base, "latest"])).await;
    let deployer: Address = fixture.deployment["actors"]["D"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let runtime = alloy_primitives::hex::decode(code).unwrap();
    let creation = actions::create_token(deployer, &runtime, ("Fork Token", "FORK"));
    let hash: String = anvil
        .call("eth_sendTransaction", json!([creation.json()]))
        .await;
    let receipt: Value = anvil.receipt(&hash).await;
    let token = address(receipt["contractAddress"].as_str().unwrap());
    let quote = address(fixture.deployment["quote"].as_str().unwrap());
    let floor = actions::Tx {
        from: deployer,
        to: Some(address(fixture.deployment["book"].as_str().unwrap())),
        data: actions::abi_call(
            "setPairFeeFloor(address,address,uint32,bool)",
            vec![
                Abi::address(token),
                Abi::address(quote),
                Abi::uint(FLOOR_PPM),
                Abi::uint(1),
            ],
        ),
        what: "set the pair's fee floor",
    };
    let hash: String = anvil
        .call("eth_sendTransaction", json!([floor.json()]))
        .await;
    assert_eq!(anvil.receipt(&hash).await["status"], "0x1");
    token
}
