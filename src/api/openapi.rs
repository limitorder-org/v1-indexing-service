//! `GET /v1/openapi.json` (API.md, opening section): the OpenAPI 3.1 document of the API, generated from the code.
//! Each endpoint's query parameters are the same list its handler accepts (`Params::new`), its path parameters its
//! route's; every endpoint also takes `minBlock` (1.4) and answers the errors of 1.5. The pages of API.md say what
//! each field means; this document names the routes and their parameters.

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use std::sync::Arc;
use utoipa::openapi::path::{OperationBuilder, ParameterBuilder, ParameterIn};
use utoipa::openapi::{
    HttpMethod, InfoBuilder, ObjectBuilder, OpenApi, OpenApiBuilder, PathItem, PathsBuilder,
    Required, ResponseBuilder, Type,
};

use super::server::json_response;
use super::state::ApiState;
use super::{
    account_history, accounts, calls, history, hostings, orders, pairs, rebates, snapshot, stream,
};

/// One endpoint: its route, its section of API.md, what it answers, its query parameters.
struct Endpoint {
    path: &'static str,
    section: &'static str,
    summary: &'static str,
    query: &'static [&'static str],
}

/// Every route of the router (`server::router`) but this one.
const ENDPOINTS: &[Endpoint] = &[
    Endpoint {
        path: "/v1/info",
        section: "2.1",
        summary: "The service and its deployments",
        query: &[],
    },
    Endpoint {
        path: "/v1/health",
        section: "2.2",
        summary: "The chains' health",
        query: &[],
    },
    Endpoint {
        path: "/v1/live",
        section: "2.2",
        summary: "The process's liveness",
        query: &[],
    },
    Endpoint {
        path: "/v1/{chain}/anomalies",
        section: "2.3",
        summary: "The periphery logs that failed a check",
        query: calls::ANOMALIES_PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/snapshot",
        section: "4.1",
        summary: "The state at the view's block (STATE.md 8.4, zstd)",
        query: snapshot::PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/events",
        section: "4.2",
        summary: "The blocks after a state",
        query: stream::EVENTS_PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/stream",
        section: "4.3",
        summary: "The block messages as they are published (WebSocket)",
        query: stream::STREAM_PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/takes",
        section: "5.1",
        summary: "Takes",
        query: history::TAKES_PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/fills",
        section: "5.2",
        summary: "Fills",
        query: history::FILLS_PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/batch-updates",
        section: "5.3",
        summary: "Batch calls with their sub-orders",
        query: calls::BATCH_UPDATES_PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/accounts/{owner}/balances",
        section: "6.1",
        summary: "An owner's balances",
        query: accounts::BALANCES_PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/accounts/{owner}/orders",
        section: "6.2",
        summary: "An owner's open or closed orders",
        query: orders::PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/accounts/{owner}/history",
        section: "6.3",
        summary: "An owner's History rows",
        query: account_history::PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/accounts/{owner}/rebates",
        section: "6.4",
        summary: "An owner's rebates over a scope",
        query: rebates::PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/accounts/{owner}/pairs",
        section: "6.7",
        summary: "An owner's live Flip to Make pairs",
        query: pairs::PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/accounts/{owner}/brokers",
        section: "6.5",
        summary: "An owner's Broker clones",
        query: accounts::BROKERS_PARAMS,
    },
    Endpoint {
        path: "/v1/{chain}/hostings/{clone}",
        section: "6.6",
        summary: "A Hosting",
        query: hostings::PARAMS,
    },
];

/// API.md 1.5: the refusals every endpoint may answer, with the error body.
const ERRORS: &[(&str, &str)] = &[
    ("400", "bad_request or bad_cursor"),
    ("401", "unauthorized"),
    ("404", "not_found"),
    ("409", "not_synced"),
    ("410", "gone, reload_snapshot or cursor_stale"),
    ("429", "rate_limited"),
    ("503", "syncing or busy"),
];

fn parameter(name: &str, place: ParameterIn) -> utoipa::openapi::path::Parameter {
    ParameterBuilder::new()
        .name(name)
        .parameter_in(place.clone())
        .required(if place == ParameterIn::Path {
            Required::True
        } else {
            Required::False
        })
        .schema(Some(ObjectBuilder::new().schema_type(Type::String)))
        .build()
}

/// The document (API.md, opening section) of the process whose version is `version` (API.md 2.1).
pub fn document(version: &str) -> OpenApi {
    let mut paths = PathsBuilder::new();
    for endpoint in ENDPOINTS {
        let mut operation = OperationBuilder::new()
            .summary(Some(endpoint.summary))
            .description(Some(format!("API.md {}", endpoint.section)));
        for segment in endpoint.path.split('/') {
            if let Some(name) = segment.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                operation = operation.parameter(parameter(name, ParameterIn::Path));
            }
        }
        let query = endpoint
            .query
            .iter()
            .copied()
            .chain(std::iter::once("minBlock"));
        for name in query.filter(|_| endpoint.path.starts_with("/v1/{chain}")) {
            operation = operation.parameter(parameter(name, ParameterIn::Query));
        }
        let content = if endpoint.section == "4.1" {
            "application/octet-stream"
        } else {
            "application/json"
        };
        operation = operation.response(
            "200",
            ResponseBuilder::new()
                .description(format!("API.md {}", endpoint.section))
                .content(content, utoipa::openapi::ContentBuilder::new().build()),
        );
        for (status, codes) in ERRORS {
            operation = operation.response(*status, ResponseBuilder::new().description(*codes));
        }
        paths = paths.path(endpoint.path, PathItem::new(HttpMethod::Get, operation));
    }
    OpenApiBuilder::new()
        .info(
            InfoBuilder::new()
                .title("OloBook indexing service")
                .version(version)
                .build(),
        )
        .paths(paths.build())
        .build()
}

/// `GET /v1/openapi.json`.
pub async fn openapi(State(state): State<Arc<ApiState>>) -> Response {
    match serde_json::to_value(document(&state.version)) {
        Ok(body) => json_response(StatusCode::OK, &body),
        Err(error) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &serde_json::json!({ "meta": null, "error": { "code": "internal", "message": error.to_string(), "details": null } }),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: API (opening section: an OpenAPI 3.1 document of the API), 1.4 (`minBlock` on every endpoint), 1.7 (the
    /// paths), 6.2 (the orders' parameters)
    #[test]
    fn the_document_names_every_route_and_its_parameters() {
        let document = serde_json::to_value(document("1.2.3")).unwrap();
        assert_eq!(document["openapi"], "3.1.0");
        assert_eq!(document["info"]["version"], "1.2.3");
        let paths = document["paths"].as_object().unwrap();
        assert_eq!(paths.len(), ENDPOINTS.len());
        let orders = &paths["/v1/{chain}/accounts/{owner}/orders"]["get"]["parameters"];
        let names: Vec<&str> = orders
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "chain", "owner", "status", "market", "base", "quote", "before", "limit",
                "minBlock"
            ]
        );
        assert_eq!(orders[0]["in"], "path");
        assert_eq!(orders[0]["required"], true);
    }
}
