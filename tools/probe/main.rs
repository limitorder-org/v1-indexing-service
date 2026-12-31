//! The provider probe of VERIFICATION.md 7, run by hand by `tools/probe/run.sh` whenever a provider changes; never by
//! `scripts/check.sh`, as it reaches the providers (CONTRIBUTING.md R28). Each provider of the chain is asked,
//! read-only, with the key its deployment uses: its chain id over HTTP and over its WebSocket (SYNC.md 3.2); whether it
//! answers a block it does not have with `null` or an error read as not found, which sends a hedged ask to another
//! provider at once (SYNC.md 2.5, 10.4); whether it answers a JSON-RPC batch (SYNC.md 2.5); whether it answers the
//! `safe` and `finalized` tags, and how far behind its head each is (SYNC.md 3.4); whether it serves the state of a
//! block the chain's depth below its head (STATE.md 9.2); whether it takes an `eth_call` naming a token metadata call's
//! gas, and with how much such a call starts, whether its errors for calls that revert or halt read as failures in
//! execution, and how long a call that burns all of that gas takes (SYNC.md 5.3); whether its WebSocket sends
//! `newHeads`, and whether they are the blocks the chain keeps (SYNC.md 10.3); whether it answers the logs of a hash
//! no block has with an error; and, the providers watched side by side, whether each pushed header gives its hash and
//! has the fields of the block, and whether a provider has a block's logs once it pushed the block (10.4). Whether two providers resell one backend
//! (CONFIG.md 3.4) is a person's judgement: the probe prints the providers' fingerprints side by side.
//!
//! Its inputs come from the environment, never from the command line (inputs.rs), its deployment from the deployments
//! file (tools/deployments.rs). A URL, which may hold a key, is never printed, and every text a provider sent is masked
//! before it is (mask.rs). It exits 0 when no check failed, 1 when one did, 2 without its inputs; `probe --deployment`
//! checks the deployment alone. tools/probe/README.md says how to run it and read it.

#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a tool run by hand: its report is its output"
)]

mod checks;
mod code;
#[path = "../deployments.rs"]
#[expect(
    dead_code,
    reason = "the tools' deployments file, shared: the probe reads its probe deployments alone"
)]
mod deployments;
mod finality;
mod heads;
mod http;
mod inputs;
mod mask;
mod pushes;
mod report;
mod socket;
mod unknown_hash;

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    if rustls::crypto::ring::default_provider()
        .install_default()
        .is_err()
    {
        eprintln!("probe: a TLS provider was installed already");
        return ExitCode::from(2);
    }
    // `probe --deployment`: OLOBOOK_PROBE_CHAIN's deployment alone, which tools/probe/run.sh checks before it asks for
    // a URL
    if std::env::args().nth(1).as_deref() == Some("--deployment") {
        return match inputs::deployment() {
            Ok(_) => ExitCode::SUCCESS,
            Err(why) => {
                eprintln!("probe: {why} (tools/probe/README.md)");
                ExitCode::from(2)
            }
        };
    }
    let inputs = match inputs::from_env() {
        Ok(inputs) => inputs,
        Err(why) => {
            eprintln!("probe: {why} (tools/probe/README.md)");
            return ExitCode::from(2);
        }
    };
    let urls = inputs
        .endpoints
        .iter()
        .flat_map(|endpoint| std::iter::once(endpoint.http.as_str()).chain(endpoint.ws.as_deref()));
    let mask = match mask::Mask::new(urls) {
        Ok(mask) => mask,
        // the error's text may quote the pattern, which holds every URL: it is not printed
        Err(_) => {
            eprintln!("probe: the mask does not compile: nothing a provider sent can be printed");
            return ExitCode::from(2);
        }
    };
    eprintln!(
        "probe: {} (providers: {}); the heads are waited for up to {} s, then the pushes watched for {} s",
        inputs.deployment.name,
        inputs.endpoints.len(),
        inputs.deployment.wait.as_secs(),
        inputs.deployment.watch.as_secs()
    );
    let report = checks::probe(&inputs.deployment, &inputs.endpoints, &mask).await;
    print!("{}", report.render(&mask));
    if report.failed() {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}
