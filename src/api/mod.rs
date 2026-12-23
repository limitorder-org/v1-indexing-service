//! The API (API.md 1 to 7): what every response shares, independent of the HTTP server: `error` (API.md 1.5) and
//! `meta` with the consistent read (API.md 1.3, 1.4), list cursors (API.md 1.6).

pub mod account_history;
pub mod accounts;
pub mod calls;
pub mod cursor;
pub mod error;
pub mod history;
pub mod hostings;
pub mod limit;
pub mod list;
pub mod meta;
pub mod openapi;
pub mod order_pairs;
pub mod orders;
pub mod pairs;
pub mod params;
pub mod rebates;
pub mod server;
pub mod service;
pub mod snapshot;
pub mod state;
pub mod stream;
