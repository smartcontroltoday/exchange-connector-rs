//! WebSocket connections: opening, liveness, and waiting before the next attempt.

mod backoff;
mod connection;
pub(crate) mod market;
pub(crate) mod user;

pub(crate) use backoff::Backoff;
pub use backoff::BackoffPolicy;
pub(crate) use connection::{Connection, WsError};
