//! The probe's run (VERIFICATION.md 7): each provider's HTTP side probed as http.rs says (its chain id, its answer for
//! a block it does not have, a JSON-RPC batch), as unknown_hash.rs says (its answer for the logs of a hash no block
//! has) and as finality.rs says (its `safe` and `finalized` tags, the state of
//! a block the deployment's depth below its head, an `eth_call` naming a token metadata call's gas, its failures in
//! execution), its WebSocket as socket.rs and heads.rs say, then every provider's pushed headers side by side as
//! pushes.rs says; the fingerprints of every provider taken side by side for a
//! person to judge whether two resell one backend (CONFIG.md 3.4). Every request is a read: over HTTP `eth_chainId`,
//! `eth_blockNumber`, `eth_getBlockByNumber`, `eth_getLogs`, `eth_call`, `web3_clientVersion` and one method no node has, through the
//! service's own `Provider` and request shapes (src/rpc).

use futures_util::future::join_all;
use olobook_core::state::DeploymentConfig;
use olobook_indexer::rpc::{BlockTag, HttpTransport, Provider, RpcError};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::Instant;

use super::code;
use super::finality;
use super::heads;
use super::http;
use super::mask::Mask;
use super::pushes;
use super::report::{Finding, Fingerprint, Report, Verdict};
use super::socket;
use super::unknown_hash::unknown_hash;

/// A deployment the probe knows (CONFIG.md 5), and what its checks need.
pub(crate) struct Deployment {
    /// Its name in the report.
    pub(crate) name: String,
    /// Its chain and sources.
    pub(crate) config: DeploymentConfig,
    /// How long the WebSocket's heads are waited for: three blocks and more.
    pub(crate) wait: Duration,
    /// How far below a provider's head the state check reads: the depth of the state the verification reads (STATE.md
    /// 9.2), with room.
    pub(crate) state_depth: u64,
    /// How long the providers' pushed headers are watched side by side (pushes.rs).
    pub(crate) watch: Duration,
}

/// One provider's entries of `rpc_http` and `rpc_ws`, secrets both.
pub(crate) struct Endpoint {
    pub(crate) http: String,
    pub(crate) ws: Option<String>,
}

/// What the checks of one provider found, and its fingerprints by name.
struct Probed {
    findings: Vec<Finding>,
    prints: Vec<(&'static str, Option<String>)>,
}

/// The fingerprints' names, in the report's order.
const PRINTS: [&str; 6] = [
    "web3_clientVersion over HTTP",
    "web3_clientVersion over the WebSocket",
    "eth_getBlockByNumber of an unknown block",
    "eth_getBlockByNumber of a malformed number",
    "a method no node has (eth_noSuchMethod)",
    "the head at the same moment",
];

/// Probes every provider of `deployment`.
pub(crate) async fn probe(deployment: &Deployment, endpoints: &[Endpoint], mask: &Mask) -> Report {
    let chain_id = deployment.config.chain_id;
    let mut report = Report {
        title: format!(
            "provider probe of {} (chain {chain_id}), providers: {}",
            deployment.name,
            endpoints.len()
        ),
        ..Report::default()
    };
    let client = reqwest::Client::new();
    let (mut providers, mut transports) = (Vec::new(), Vec::new());
    for (index, endpoint) in endpoints.iter().enumerate() {
        match reqwest::Url::parse(&endpoint.http) {
            Ok(url) => {
                let transport = HttpTransport::new(client.clone(), url);
                providers.push(Provider::new(index, transport.clone()));
                transports.push(transport);
            }
            Err(_) => {
                report.findings.push(Finding::new(
                    Some(index),
                    "http url",
                    Verdict::Fail,
                    "its rpc_http entry is not a URL",
                ));
                return report;
            }
        }
    }
    let probed = join_all(providers.iter().zip(&transports).zip(endpoints).map(
        |((provider, transport), endpoint)| one((provider, transport), endpoint, deployment, mask),
    ))
    .await;
    let mut probed = probed;
    for (probed, head) in probed.iter_mut().zip(heads_at_once(&providers).await) {
        probed
            .prints
            .push(("the head at the same moment", Some(head)));
    }
    report.fingerprints = side_by_side(&probed);
    report
        .findings
        .extend(probed.into_iter().flat_map(|probed| probed.findings));
    // alone, once the other checks are over, so that no request of theirs holds one of these
    let watched = pushes::watch(&providers, endpoints, deployment.watch, mask).await;
    report.findings.extend(watched);
    let several = providers.len() > 1;
    report.findings.push(Finding::new(
        None,
        "same backend",
        if several { Verdict::Judge } else { Verdict::Pass },
        if several {
            "compare the fingerprints below: two providers that resell one backend lack the same blocks and \
             fail together, and count as one (CONFIG.md 3.4)"
        } else {
            "one provider"
        },
    ));
    report
}

/// The providers' fingerprints, each by its name in `PRINTS`'s order.
fn side_by_side(probed: &[Probed]) -> Vec<Fingerprint> {
    PRINTS
        .iter()
        .map(|name| Fingerprint {
            name,
            values: probed
                .iter()
                .map(|probed| {
                    probed
                        .prints
                        .iter()
                        .find(|(print, _)| print == name)
                        .and_then(|(_, value)| value.clone())
                })
                .collect(),
        })
        .collect()
}

/// Every check of one provider.
async fn one(
    (provider, transport): (&Provider<HttpTransport>, &HttpTransport),
    endpoint: &Endpoint,
    deployment: &Deployment,
    mask: &Mask,
) -> Probed {
    let index = provider.index();
    let chain_id = deployment.config.chain_id;
    let mut findings = vec![http::chain_id(provider, chain_id).await];
    let (lacking, unknown) = http::unknown_block(provider, mask).await;
    findings.push(lacking);
    findings.push(unknown_hash(provider, deployment.config.book, mask).await);
    findings.push(http::batches(index, transport).await);
    findings.push(finality::finality_tags(provider, mask).await);
    findings.push(
        finality::state_depth(
            provider,
            deployment.config.book,
            deployment.state_depth,
            mask,
        )
        .await,
    );
    findings.push(code::code_by_hash(provider, deployment.config.book, mask).await);
    findings.push(finality::metadata_gas(provider, deployment.config.book, mask).await);
    findings.push(finality::execution_failures(provider, mask).await);
    findings.push(finality::metadata_time(provider, mask).await);
    let mut prints = vec![
        (
            "web3_clientVersion over HTTP",
            Some(said(
                provider
                    .call::<Value>("web3_clientVersion", json!([]))
                    .await,
            )),
        ),
        ("eth_getBlockByNumber of an unknown block", unknown),
        (
            "eth_getBlockByNumber of a malformed number",
            Some(said(
                provider
                    .call::<Value>("eth_getBlockByNumber", json!(["0xnot-a-number", false]))
                    .await,
            )),
        ),
        (
            "a method no node has (eth_noSuchMethod)",
            Some(said(
                provider.call::<Value>("eth_noSuchMethod", json!([])).await,
            )),
        ),
    ];
    let Some(url) = endpoint.ws.as_deref() else {
        findings.push(Finding::new(
            Some(index),
            "websocket",
            Verdict::Judge,
            "no rpc_ws entry: the head trigger hears no head from it, so its hedged asks come only by time or after \
             another provider's (SYNC.md 10.3, 10.4)",
        ));
        return Probed { findings, prints };
    };
    let (identity, version) = socket::identity(index, url, chain_id).await;
    let up = identity.verdict == Verdict::Pass;
    findings.push(identity);
    prints.push(("web3_clientVersion over the WebSocket", version));
    if up {
        let (heads, heard) = heads::heads(index, url, deployment.wait).await;
        findings.push(heads);
        findings.extend(heads::canonical(provider, &heard, mask).await);
    }
    Probed { findings, prints }
}

/// An answer as a fingerprint shows it: the result, or `error <code> <message>`.
fn said(answer: Result<Value, RpcError>) -> String {
    match answer {
        Ok(Value::String(text)) => text,
        Ok(value) => value.to_string(),
        Err(error) => format!("error {error}"),
    }
}

/// Every provider's latest header, asked of all at once: its number, hash and answer time.
async fn heads_at_once(providers: &[Provider<HttpTransport>]) -> Vec<String> {
    join_all(providers.iter().map(|provider| async move {
        let start = Instant::now();
        let header = provider.header(BlockTag::Latest).await;
        let took = start.elapsed().as_millis();
        match header {
            Ok(Some(header)) => format!("#{} {} in {took} ms", header.number, header.hash),
            Ok(None) => format!("no latest block, in {took} ms"),
            Err(error) => format!("error {error}, in {took} ms"),
        }
    }))
    .await
}
