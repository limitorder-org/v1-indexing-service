//! The provider probe's checks (VERIFICATION.md 7; tools/probe/README.md, "Checking the tool itself"), run against
//! local providers (support/probe_provider.rs) that answer as a node does or misbehave as each test says, the unknown
//! block's in unknown_block.rs; no test reaches a provider of the internet (CONTRIBUTING.md R28).

use std::time::Duration;

use crate::support::probe_provider::{Behaviour, ProbeProvider, UnknownBlock};

mod canonical_heads;
#[path = "../../tools/probe/checks.rs"]
mod checks;
#[path = "../../tools/probe/code.rs"]
mod code;
mod code_by_hash;
#[path = "../../tools/deployments.rs"]
#[expect(
    dead_code,
    reason = "the tools' deployments file, shared: the fork test's deployments are tested with the fork test"
)]
mod deployments;
#[path = "../../tools/probe/finality.rs"]
mod finality;
#[path = "../../tools/probe/heads.rs"]
mod heads;
#[path = "../../tools/probe/http.rs"]
mod http;
#[path = "../../tools/probe/inputs.rs"]
#[expect(
    dead_code,
    reason = "its reading of the environment is the probe's own; the tests read the deployments file"
)]
mod inputs;
#[path = "../../tools/probe/mask.rs"]
mod mask;
mod pushed_headers;
#[path = "../../tools/probe/pushes.rs"]
mod pushes;
#[path = "../../tools/probe/report.rs"]
mod report;
#[path = "../../tools/probe/socket.rs"]
mod socket;
mod tags_and_state;
mod unknown_block;
#[path = "../../tools/probe/unknown_hash.rs"]
mod unknown_hash;

use checks::{Deployment, Endpoint};
use olobook_core::state::DeploymentConfig;
use report::{Finding, Report, Verdict};

const CHAIN: u64 = 56;
/// How far below a provider's head the tests' deployment reads the state.
const DEPTH: u64 = 600;

fn deployment() -> Deployment {
    Deployment {
        name: "test".to_owned(),
        config: DeploymentConfig {
            chain_id: CHAIN,
            book: alloy_primitives::address!("0x00000000000000000000000000000000000000b0"),
        },
        wait: Duration::from_secs(5),
        state_depth: DEPTH,
        watch: Duration::from_secs(3),
    }
}

fn good() -> Behaviour {
    Behaviour::good(CHAIN)
}

async fn run(behaviours: Vec<Behaviour>) -> (Report, Vec<ProbeProvider>) {
    drop(rustls::crypto::ring::default_provider().install_default());
    let mut providers = Vec::new();
    for (index, behaviour) in behaviours.into_iter().enumerate() {
        providers.push(ProbeProvider::start(behaviour, &format!("sekretkey{index}abcdef")).await);
    }
    let endpoints: Vec<Endpoint> = providers
        .iter()
        .map(|provider| Endpoint {
            http: provider.http.clone(),
            ws: Some(provider.ws.clone()),
        })
        .collect();
    let urls = endpoints.iter().flat_map(|endpoint| {
        [endpoint.http.as_str()]
            .into_iter()
            .chain(endpoint.ws.as_deref())
    });
    let mask = mask::Mask::new(urls).unwrap();
    let report = checks::probe(&deployment(), &endpoints, &mask).await;
    (report, providers)
}

fn of<'r>(report: &'r Report, provider: Option<usize>, check: &str) -> &'r Finding {
    report
        .findings
        .iter()
        .find(|f| f.provider == provider && f.check == check)
        .unwrap_or_else(|| panic!("no {check} of {provider:?} in {:#?}", report.findings))
}

/// Spec: VERIFICATION 7 (its WebSocket sends `newHeads`), SYNC 10.3
#[tokio::test]
async fn a_websocket_that_sends_heads_passes_and_a_silent_one_fails() {
    let silent = Behaviour {
        heads: false,
        ..good()
    };
    let (report, _providers) = run(vec![good(), silent]).await;
    let sending = of(&report, Some(0), "heads");
    assert_eq!(sending.verdict, Verdict::Pass, "{sending:?}");
    assert!(sending.evidence.starts_with("3 heads (#"), "{sending:?}");
    let silent = of(&report, Some(1), "heads");
    assert_eq!(silent.verdict, Verdict::Fail, "{silent:?}");
    assert!(silent.evidence.starts_with("0 heads in "), "{silent:?}");
}

/// Spec: SYNC 2.5 (Batches: an HTTP status 4xx other than 429 refuses a batch, and the provider's calls go as single
/// requests); SYNC 3.2 (a provider of another chain is quarantined)
#[tokio::test]
async fn a_refused_batch_needs_judgement_and_another_chain_fails() {
    let refusing = Behaviour {
        refuse_batches: Some(404),
        ..good()
    };
    let other = Behaviour {
        chain_id: 1,
        ..good()
    };
    let (report, _providers) = run(vec![good(), refusing, other]).await;
    assert_eq!(of(&report, Some(0), "batches").verdict, Verdict::Pass);
    let refused = of(&report, Some(1), "batches");
    assert_eq!(refused.verdict, Verdict::Judge, "{refused:?}");
    assert!(
        refused
            .evidence
            .starts_with("a batch refused: HTTP 404: batch requests are not supported"),
        "{refused:?}"
    );
    assert_eq!(of(&report, Some(2), "chain id").verdict, Verdict::Fail);
    assert_eq!(of(&report, Some(2), "ws chain id").verdict, Verdict::Fail);
    assert!(report.failed(), "a failed check fails the run");
}

/// Spec: CONFIG 3.4 (two resellers of one backend count as one: a person compares the fingerprints, the check needs
/// judgement); VERIFICATION 7 (the probe is read-only); CONFIG 1 (a provider's URL is a secret: no URL, key or
/// host is printed, even when a provider's answers quote them)
#[tokio::test]
async fn fingerprints_are_side_by_side_and_nothing_secret_is_printed() {
    let (report, providers) = run(vec![good(), good()]).await;
    assert_eq!(of(&report, None, "same backend").verdict, Verdict::Judge);
    let urls: Vec<&str> = providers
        .iter()
        .flat_map(|p| [p.http.as_str(), p.ws.as_str()])
        .collect();
    let leaky = Behaviour {
        version: "Geth/v1 https://node.example.io/v2/zzz key sekretkey0abcdef at node.example.io"
            .to_owned(),
        no_method: format!("upgrade your plan at {}", urls[1]),
        ..good()
    };
    let (leaked, leaky) = run(vec![leaky]).await;
    let mut all = urls.clone();
    all.extend([leaky[0].http.as_str(), leaky[0].ws.as_str()]);
    let mask = mask::Mask::new(all).unwrap();
    let rendered = report.render(&mask);
    let side_by_side = concat!(
        "  web3_clientVersion over HTTP\n",
        "    provider 0  Geth/v1.0.0-test/linux-amd64/go1.23\n",
        "    provider 1  Geth/v1.0.0-test/linux-amd64/go1.23   [same as provider 0]\n",
    );
    assert!(rendered.contains(side_by_side), "{rendered}");
    let leaked = leaked.render(&mask);
    assert!(
        leaked.contains("provider 0  Geth/v1 <url> key <redacted> at <host>"),
        "{leaked}"
    );
    assert!(
        leaked.contains("upgrade your plan at <redacted>"),
        "{leaked}"
    );
    for text in [&rendered, &leaked] {
        for secret in [
            "sekretkey",
            "127.0.0.1",
            "node.example.io",
            "http://",
            "ws://",
        ] {
            assert!(!text.contains(secret), "{secret} in {text}");
        }
    }
    let reads = [
        "eth_chainId",
        "eth_blockNumber",
        "eth_getBlockByNumber",
        "eth_getLogs",
        "eth_call",
        "eth_getCode",
        "web3_clientVersion",
        "eth_noSuchMethod",
        "eth_subscribe",
    ];
    for asked in providers
        .iter()
        .chain(&leaky)
        .flat_map(ProbeProvider::asked)
    {
        assert!(reads.contains(&asked.as_str()), "{asked} is not a read");
    }
}

/// Spec: SYNC 2.5 (Batches: an answer that is an array is no refusal, and each call's error is classified on its own,
/// so a provider that answers every call of a batch with an error keeps its batches and fails them)
#[tokio::test]
async fn an_array_of_errors_for_a_batch_needs_judgement() {
    let erring = Behaviour {
        batch_errors: true,
        ..good()
    };
    let (report, _providers) = run(vec![good(), erring]).await;
    let good = of(&report, Some(0), "batches");
    assert_eq!(
        (good.verdict, good.evidence.as_str()),
        (
            Verdict::Pass,
            "a batch of 2 calls answered as an array, each call with its result"
        )
    );
    let erring = of(&report, Some(1), "batches");
    assert_eq!(erring.verdict, Verdict::Judge, "{erring:?}");
    let errors = "a batch answered an array, 0 of 2 calls with a result, 0 without an answer, errors (-32600 \
                  batch requests are not allowed): an array is no refusal";
    assert!(erring.evidence.starts_with(errors), "{erring:?}");
}

/// Spec: CONFIG 1 (a provider's URL is a secret: its short password, its percent-encoded and decoded parts, its raw
/// query pieces, its host's labels and an IPv6 host without its brackets are masked too)
#[test]
fn the_mask_covers_encoded_short_and_host_forms() {
    let mask = mask::Mask::new([
        "wss://user1:abc12@[2001:db8::1]:8546/p%40thseg/k3yk3y?api_key=ab%2Bcd%3D&x=ab+cd/ef=",
        "https://k3ylabelxyz.example.io/v1",
    ])
    .unwrap();
    for (echo, masked) in [
        ("password abc12 refused", "password <redacted> refused"),
        ("no route p@thseg", "no route <redacted>"),
        ("host 2001:db8::1 down", "host <redacted> down"),
        ("bad x ab+cd/ef=", "bad x <redacted>"),
        (
            "bad key ab%2Bcd%3D or ab+cd=",
            "bad key <redacted> or <redacted>",
        ),
        (
            "tenant k3ylabelxyz suspended",
            "tenant <redacted> suspended",
        ),
    ] {
        assert_eq!(mask.text(echo), masked);
    }
}
