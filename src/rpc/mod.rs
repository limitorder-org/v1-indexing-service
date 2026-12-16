//! JSON-RPC (SYNC.md 2.5, 3): one provider's transport and calls. Agreement across providers (SYNC.md 3) builds on
//! them.

pub mod agree;
pub mod calls;
pub mod classify;
pub mod multicall;
pub mod normalize;
pub mod provider;
pub mod seal;
pub mod transport;
pub mod watched;
pub mod ws;

pub use calls::{BlockTag, Header, LogBlocks, LogFilter, Receipt, RpcLog, TxSender};
pub use provider::{Provider, RpcError};
pub use transport::{HttpTransport, REQUEST_TIMEOUT, RpcTransport, TransportError};
