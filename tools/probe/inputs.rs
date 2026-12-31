//! The probe's inputs (VERIFICATION.md 7; README.md, "Running it"), all from the environment, never from the command
//! line, so that no URL reaches a shell's history or the process list (CONFIG.md 1: a provider's URL is a secret):
//!
//! - `OLOBOOK_PROBE_CHAIN`: a probe deployment of the deployments file (tools/deployments.rs: `tools/deployments.toml`,
//!   or the file `OLOBOOK_DEPLOYMENTS` names);
//! - `OLOBOOK_PROBE_HTTP_<i>` and `OLOBOOK_PROBE_WS_<i>`: provider `i`'s entries of `rpc_http` and `rpc_ws`, `i` from
//!   0 in the list's order (the service's provider index), up to the first `i` without an HTTP entry; an empty or
//!   unset WebSocket for a provider without one.

use super::checks::{Deployment, Endpoint};
use super::deployments::{Deployments, path};

/// CONFIG.md 3.4: `rpc_http` holds 1 to 16 providers.
const PROVIDERS: usize = 16;

/// What one run probes.
pub(crate) struct Inputs {
    pub(crate) deployment: Deployment,
    pub(crate) endpoints: Vec<Endpoint>,
}

/// The inputs, or why there are none (naming variables, never their values).
pub(crate) fn from_env() -> Result<Inputs, String> {
    let deployment = deployment()?;
    let mut endpoints = Vec::new();
    for index in 0..PROVIDERS {
        let http = std::env::var(format!("OLOBOOK_PROBE_HTTP_{index}")).unwrap_or_default();
        if http.trim().is_empty() {
            break;
        }
        let ws = std::env::var(format!("OLOBOOK_PROBE_WS_{index}")).unwrap_or_default();
        endpoints.push(Endpoint {
            http: http.trim().to_owned(),
            ws: (!ws.trim().is_empty()).then(|| ws.trim().to_owned()),
        });
    }
    if endpoints.is_empty() {
        return Err(
            "set OLOBOOK_PROBE_HTTP_0 (and OLOBOOK_PROBE_WS_0, ...) to the providers' URLs"
                .to_owned(),
        );
    }
    Ok(Inputs {
        deployment,
        endpoints,
    })
}

/// The deployment `OLOBOOK_PROBE_CHAIN` names in the deployments file: its chain id and its book, read (the book's
/// `owner()`, the state depth's check), its other sources, which name the deployment, how long the WebSocket's heads
/// are waited for, how far below a provider's head the state is read, and how long the pushes are watched; or why
/// there is none.
pub(crate) fn deployment() -> Result<Deployment, String> {
    let chain = std::env::var("OLOBOOK_PROBE_CHAIN").unwrap_or_default();
    let file = Deployments::read(&path())?;
    let probed = file
        .probe(&chain)
        .map_err(|error| format!("OLOBOOK_PROBE_CHAIN: {error}"))?;
    Ok(Deployment {
        name: chain,
        config: probed.config,
        wait: probed.wait,
        state_depth: probed.state_depth,
        watch: probed.watch,
    })
}
