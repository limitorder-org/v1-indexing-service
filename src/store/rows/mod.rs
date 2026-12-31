//! The rows the core outputs, as SQL (SCHEMA.md 3, 4, 6): state rows (`state`, from the core's `RowWrite`s in the
//! encoding of STATE.md 6.2) and history rows (`history`, from the core's typed `HistoryRows`, by binary `COPY`); every state row read back
//! (`read`, STATE.md 7).

pub mod accounts;
pub mod batch;
pub mod book;
pub mod brokers;
pub mod history;
pub mod markets;
pub mod pairs;
pub mod periphery;
pub mod pool_orders;
pub mod read;
pub mod read_account;
pub mod read_closed;
pub mod read_events;
pub mod read_fills;
pub mod read_flips;
pub mod read_hosting;
pub mod read_lists;
mod read_markets;
mod read_orders;
pub mod read_pairs;
pub mod read_swaps;
pub mod read_takes;
pub mod seeds;
pub mod sources;
pub mod state;
