//! `/v1/openapi.json` over HTTP (API.md, opening section): every path the document names is a route of the server.

use crate::account_history::names;
use crate::api::{VERSION, get, server, tls};
use crate::orders::expected;
use crate::support::pg::TestDb;

/// Spec: API (opening section: the OpenAPI 3.1 document generated from the code, its version the process's), 1.7 (the
/// paths), 2.1, 6.7 (the pairs route)
#[tokio::test]
async fn every_documented_path_is_served() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    tls();
    let (base, _, cancel) = server(&db, None).await;
    let (_, d) = expected();
    let names = names(&d);
    let (status, document) = get(&format!("{base}/v1/openapi.json")).await;
    assert_eq!(status, 200);
    assert_eq!(document["openapi"], "3.1.0");
    assert_eq!(document["info"]["version"], VERSION);
    let paths = document["paths"].as_object().unwrap();
    assert_eq!(paths.len(), 17, "every route but this one");
    for path in paths.keys() {
        let url = path
            .replace("{chain}", "31337")
            .replace("{owner}", &names["O"])
            .replace("{clone}", &names["C"]);
        let response = reqwest::get(format!("{base}{url}")).await.unwrap();
        let status = response.status().as_u16();
        let body = response.text().await.unwrap_or_default();
        assert!(
            !(status == 404 && body.contains("no such path")),
            "{path} is no route"
        );
    }
    let (status, _) = get(&format!("{base}/v1/no-such-path")).await;
    assert_eq!(status, 404);
    cancel.cancel();
}
