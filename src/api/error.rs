//! The API's errors (API.md 1.5): an HTTP status, a code, a message and details, answered as `{ "meta": Meta | null,
//! "error": { "code", "message", "details" } }`.

use serde::Serialize;
use serde_json::Value;

use super::meta::Meta;

/// An error answer.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{status} {code}: {message}")]
pub struct ApiError {
    /// The HTTP status.
    pub status: u16,
    /// The code of API.md 1.5.
    pub code: &'static str,
    /// A message for people.
    pub message: String,
    /// Details for programs, `null` when none.
    pub details: Option<Value>,
    /// The meta of the view the error was found at, when there is one.
    pub meta: Option<Box<Meta>>,
    /// A read of the served state found it moved past the response's view (API.md 1.3).
    moved: bool,
}

impl ApiError {
    fn new(
        status: u16,
        code: &'static str,
        message: impl Into<String>,
        details: Option<Value>,
    ) -> Self {
        ApiError {
            status,
            code,
            message: message.into(),
            details,
            meta: None,
            moved: false,
        }
    }

    /// 400 `bad_request`: `param` is unknown, malformed or out of range.
    pub fn bad_request(param: &str, message: impl Into<String>) -> Self {
        Self::new(
            400,
            "bad_request",
            message,
            Some(serde_json::json!({ "param": param })),
        )
    }

    /// 400 `bad_cursor` (API.md 1.6).
    pub fn bad_cursor(message: impl Into<String>) -> Self {
        Self::new(400, "bad_cursor", message, None)
    }

    /// 401 `unauthorized`.
    pub fn unauthorized() -> Self {
        Self::new(401, "unauthorized", "a valid API key is required", None)
    }

    /// 404 `not_found`.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(404, "not_found", message, None)
    }

    /// 409 `not_synced` (API.md 1.4): `syncedBlock` is below the request's `minBlock`.
    pub fn not_synced(synced_block: u64) -> Self {
        Self::new(
            409,
            "not_synced",
            format!("synced to block {synced_block}"),
            Some(serde_json::json!({ "syncedBlock": synced_block })),
        )
    }

    /// 410 `gone`: a cursor before the history coverage.
    pub fn gone(message: impl Into<String>) -> Self {
        Self::new(410, "gone", message, None)
    }

    /// 410 `reload_snapshot` (API.md 4.2).
    pub fn reload_snapshot() -> Self {
        Self::new(410, "reload_snapshot", "load the snapshot again", None)
    }

    /// 410 `cursor_stale`: a list cursor from another generation (API.md 1.6).
    pub fn cursor_stale() -> Self {
        Self::new(
            410,
            "cursor_stale",
            "read the list again from its first page",
            None,
        )
    }

    /// 429 `rate_limited`.
    pub fn rate_limited() -> Self {
        Self::new(429, "rate_limited", "over the rate", None)
    }

    /// 503 `syncing`: resyncing, or not live yet in its current life; `progress` its progress when known.
    pub fn syncing(progress: Option<Value>) -> Self {
        Self::new(503, "syncing", "the chain is syncing", progress)
    }

    /// 503 `busy`: the consistent read's 20 attempts ran out (API.md 1.3).
    pub fn busy() -> Self {
        Self::new(503, "busy", "the view moved during every attempt", None)
    }

    /// A read of the served state found it moved past the response's view (API.md 1.3): the read starts again from the
    /// published view ([`super::meta::at_one_view`]). Its body is `busy`'s, so a read that is not started again
    /// answers `503 busy`.
    pub fn moved() -> Self {
        ApiError {
            moved: true,
            ..Self::busy()
        }
    }

    /// Whether a read of the served state found it moved ([`ApiError::moved`]).
    pub fn is_moved(&self) -> bool {
        self.moved
    }

    /// 503 `busy`: a stream refused, `max_stream_connections` open (API.md 7) or the writer stopping (API.md 4.3).
    pub fn stream_refused(stopping: bool) -> Self {
        let message = if stopping {
            "the writer is stopping: resume at another process"
        } else {
            "max_stream_connections streams are open"
        };
        Self::new(503, "busy", message, None)
    }

    /// 500 `internal`: a defect of the service, never the request's.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(500, "internal", message, None)
    }

    /// The error with the meta of its view.
    pub fn with_meta(mut self, meta: Meta) -> Self {
        self.meta = Some(Box::new(meta));
        self
    }

    /// The body (API.md 1.5).
    pub fn body(&self) -> Value {
        #[derive(Serialize)]
        struct Error<'a> {
            code: &'a str,
            message: &'a str,
            details: &'a Option<Value>,
        }
        serde_json::json!({
            "meta": self.meta,
            "error": Error { code: self.code, message: &self.message, details: &self.details },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: API 1.5 (the body, `meta` null when the error has no view; `details.param` of a bad request), 1.4
    #[test]
    fn errors_answer_their_status_code_and_details() {
        let error = ApiError::bad_request("limit", "1 to 1,000");
        assert_eq!(error.status, 400);
        assert_eq!(
            error.body(),
            serde_json::json!({ "meta": null, "error": { "code": "bad_request", "message": "1 to 1,000",
                                                          "details": { "param": "limit" } } })
        );
        let not_synced = ApiError::not_synced(41);
        assert_eq!(
            (not_synced.status, not_synced.details),
            (409, Some(serde_json::json!({ "syncedBlock": 41 })))
        );
        assert_eq!(ApiError::busy().status, 503);
    }
}
