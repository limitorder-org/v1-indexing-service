//! The base URL followers use to reach this process as the writer (CONFIG.md 3.1, `service.advertise`; SCHEMA.md
//! 2.4): a configured URL as it is; without one, `http://` and `listen`; `"ecs"`, `http://<the task's private IPv4>:
//! <listen port>`, the IPv4 read at start from the ECS task metadata endpoint (`$ECS_CONTAINER_METADATA_URI_V4/task`).

use serde_json::Value;
use std::net::SocketAddr;
use std::time::Duration;

use crate::config::Environment;

/// How long the metadata endpoint may take.
const METADATA_TIMEOUT: Duration = Duration::from_secs(5);

/// Why the address could not be resolved.
#[derive(Debug, thiserror::Error)]
pub enum AdvertiseError {
    /// `"ecs"` without the metadata endpoint's variable.
    #[error("advertise = \"ecs\" but ECS_CONTAINER_METADATA_URI_V4 is not set")]
    NoMetadata,
    /// The endpoint did not answer, or its answer has no IPv4 address.
    #[error("the ECS task metadata: {0}")]
    Metadata(String),
}

/// The task's first private IPv4 address in an ECS task metadata document.
pub fn task_ipv4(task: &Value) -> Option<String> {
    task.get("Containers")?
        .as_array()?
        .iter()
        .find_map(|c| c.pointer("/Networks/0/IPv4Addresses/0")?.as_str())
        .map(str::to_owned)
}

/// The advertised base URL.
pub async fn resolve(
    advertise: Option<&str>,
    listen: SocketAddr,
    env: &dyn Environment,
) -> Result<String, AdvertiseError> {
    match advertise {
        Some("ecs") => {
            let base = env
                .var("ECS_CONTAINER_METADATA_URI_V4")
                .ok_or(AdvertiseError::NoMetadata)?;
            let client = reqwest::Client::builder()
                .timeout(METADATA_TIMEOUT)
                .build()
                .map_err(|error| AdvertiseError::Metadata(error.to_string()))?;
            let body = client
                .get(format!("{base}/task"))
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|error| AdvertiseError::Metadata(error.to_string()))?
                .bytes()
                .await
                .map_err(|error| AdvertiseError::Metadata(error.to_string()))?;
            let task: Value = serde_json::from_slice(&body)
                .map_err(|error| AdvertiseError::Metadata(error.to_string()))?;
            let ip = task_ipv4(&task)
                .ok_or_else(|| AdvertiseError::Metadata("no IPv4 address".to_owned()))?;
            Ok(format!("http://{ip}:{}", listen.port()))
        }
        Some(url) => Ok(url.to_owned()),
        None => Ok(format!("http://{listen}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Spec: CONFIG 3.1 (`advertise`: a URL as it is; default `http://` + `listen`; `"ecs"` from the task metadata)
    #[tokio::test]
    async fn the_address_is_the_configured_one_or_the_listen_one() {
        let env = BTreeMap::<String, String>::new();
        let listen: SocketAddr = "10.1.2.3:8080".parse().unwrap();
        assert_eq!(
            resolve(None, listen, &env).await.unwrap(),
            "http://10.1.2.3:8080"
        );
        assert_eq!(
            resolve(Some("https://w.example"), listen, &env)
                .await
                .unwrap(),
            "https://w.example"
        );
        assert!(matches!(
            resolve(Some("ecs"), listen, &env).await,
            Err(AdvertiseError::NoMetadata)
        ));
        let task = serde_json::json!({ "Containers": [{ "Networks": [{ "IPv4Addresses": ["10.0.7.9"] }] }] });
        assert_eq!(task_ipv4(&task).as_deref(), Some("10.0.7.9"));
    }
}
