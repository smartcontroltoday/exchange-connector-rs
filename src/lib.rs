//! Async connector to the **Binance Spot Testnet**.
//!
//! * [`BinanceGateway`] implements the [`ExchangeGateway`](execution_gateway::ExchangeGateway)
//!   contract of the order-execution-engine project.
//! * [`RestClient`] has the signed and public requests, clock sync and rate limits.
//! * [`BookFeed`] maintains an order book from a snapshot and the diff stream.
//! * [`OrderTracker`] recovers missed orders and trades after a disconnect.
//!
//! No other venue address than the testnet and loopback is accepted, see [`Endpoints`].

mod auth;
mod book;
mod clock;
mod endpoints;
mod events;
mod filters;
mod gateway;
mod limits;
mod models;
mod reconcile;
mod rest;
mod tls;
mod ws;

pub use auth::{Credentials, CredentialsError, ENV_API_KEY, ENV_SECRET_KEY, KeyType};
pub use book::OrderBook;
pub use endpoints::{EndpointError, Endpoints};
pub use execution_gateway;
pub use filters::{FilterError, SymbolRules};
pub use gateway::{BinanceGateway, ConnectError, GatewayConfig};
pub use limits::LimitError;
pub use models::{Account, Balance, DepthSnapshot, DepthUpdate, Level};
pub use reconcile::{OrderTracker, Recovered};
pub use rest::{RestClient, RestError};
pub use ws::{
    BackoffPolicy,
    market::{BookConfig, BookFeed, BookState, BookView},
};
