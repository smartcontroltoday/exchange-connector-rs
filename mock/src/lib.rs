//! A local stand-in for the parts of the Binance Spot API that the connector uses.
//!
//! It checks signatures, `recvWindow` and symbol rules by itself, without code from the
//! connector, and can be told to fail in the ways a real venue fails. It is not a
//! matching engine: a marketable order fills completely at the top of the book, and a resting
//! order fills when a test says so.

mod http;
mod venue;
mod ws;

use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use rust_decimal::Decimal;
use serde_json::Value;
use tokio::{net::TcpListener, task::JoinHandle};

use venue::Venue;

/// The API key that the mock accepts.
pub const API_KEY: &str = "mock-api-key";
/// The matching HMAC secret.
pub const SECRET_KEY: &str = "mock-secret-key";

/// What happens to one HTTP request instead of a normal answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
    /// An error answer; the request is not processed.
    Refuse {
        /// HTTP status.
        status: u16,
        /// Body.
        body: String,
        /// Value of the `Retry-After` header.
        retry_after: Option<u32>,
    },
    /// The request is processed, but the answer is an error.
    ProcessThenStatus(u16),
    /// The connection is closed, before or after the request was processed.
    Close {
        /// Whether the request takes effect.
        processed: bool,
    },
    /// No answer ever comes.
    Hang {
        /// Whether the request takes effect.
        processed: bool,
    },
    /// The request is processed, but the answer is cut off.
    ProcessThenGarbage,
    /// The request arrives after this time and is then processed normally.
    Delay(Duration),
    /// A redirect to another address; the request is not processed.
    Redirect(String),
}

/// What happens to the next user data event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventFault {
    /// It is not sent, and nothing tells so.
    Lose,
    /// It is sent twice.
    Repeat,
    /// It is sent after the next one.
    Swap,
    /// It is sent as something that cannot be parsed.
    Garble,
}

/// How WebSocket connection attempts end.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Door {
    /// Accepted.
    #[default]
    Open,
    /// The TCP connection is closed at once.
    Shut,
    /// The handshake gets this HTTP status and header.
    Status(u16, Option<(&'static str, String)>),
}

/// A request that reached the mock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seen {
    /// HTTP method, or `WS`.
    pub method: String,
    /// Path, or the method of the WebSocket request.
    pub path: String,
    /// Decoded parameters in the order of arrival.
    pub params: Vec<(String, String)>,
}

impl Seen {
    /// The value of a parameter.
    #[must_use]
    pub fn param(&self, name: &str) -> Option<&str> {
        self.params.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }
}

#[derive(Debug, Default)]
struct Shared {
    venue: Venue,
    faults: VecDeque<(String, String, Fault)>,
    seen: Vec<Seen>,
    door: Door,
    /// Next answers to WebSocket subscriptions: status and error object.
    subscribe_errors: VecDeque<(u16, Value)>,
}

type State = Arc<Mutex<Shared>>;

fn lock(state: &State) -> MutexGuard<'_, Shared> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A running mock. Dropping it stops the servers.
#[derive(Debug)]
pub struct MockVenue {
    state: State,
    rest: SocketAddr,
    ws: SocketAddr,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for MockVenue {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        lock(&self.state).venue.sever();
    }
}

impl MockVenue {
    /// Starts an HTTP and a WebSocket server on free loopback ports. It knows `BTCUSDT`
    /// (bid 49 999, ask 50 001) and `ETHUSDT` (bid 1 999, ask 2 001).
    ///
    /// # Errors
    /// Fails if no port is available.
    pub async fn start() -> io::Result<Self> {
        let state = State::default();
        let rest = TcpListener::bind(("127.0.0.1", 0)).await?;
        let ws = TcpListener::bind(("127.0.0.1", 0)).await?;
        let (rest_address, ws_address) = (rest.local_addr()?, ws.local_addr()?);
        let tasks = vec![
            tokio::spawn(http::serve(rest, Arc::clone(&state))),
            tokio::spawn(ws::serve(ws, Arc::clone(&state))),
        ];
        Ok(Self { state, rest: rest_address, ws: ws_address, tasks })
    }

    /// Address of the HTTP server.
    #[must_use]
    pub fn rest(&self) -> SocketAddr {
        self.rest
    }

    /// Address of the WebSocket server, for the WebSocket API and for market streams.
    #[must_use]
    pub fn ws(&self) -> SocketAddr {
        self.ws
    }

    /// The next request with this method whose path ends like this fails. Faults for the
    /// same request queue up.
    pub fn fail_next(&self, method: &str, path: &str, fault: Fault) {
        lock(&self.state).faults.push_back((method.into(), path.into(), fault));
    }

    /// Requests so far whose path ends like this.
    #[must_use]
    pub fn seen(&self, method: &str, path: &str) -> Vec<Seen> {
        let shared = lock(&self.state);
        shared
            .seen
            .iter()
            .filter(|s| s.method == method && s.path.ends_with(path))
            .cloned()
            .collect()
    }

    /// Number of all requests so far, HTTP and WebSocket.
    #[must_use]
    pub fn request_count(&self) -> usize {
        lock(&self.state).seen.len()
    }

    /// Moves the venue clock away from the local clock.
    pub fn set_clock_offset(&self, milliseconds: i64) {
        lock(&self.state).venue.clock_offset = milliseconds;
    }

    /// Weight limit in `exchangeInfo`, and the used weight that every answer reports.
    pub fn set_weight(&self, limit: u32, used: u32) {
        let mut shared = lock(&self.state);
        shared.venue.weight_limit = limit;
        shared.venue.used_weight = used;
    }

    /// Changes the best prices. Resting orders do not react.
    pub fn set_prices(&self, symbol: &str, bid: Decimal, ask: Decimal) {
        lock(&self.state).venue.set_prices(symbol, bid, ask);
    }

    /// Executes part of a resting order at its own price.
    ///
    /// # Panics
    /// Panics if there is no such live order or not enough quantity left.
    pub fn fill(&self, client_order_id: &str, quantity: Decimal) {
        lock(&self.state).venue.fill(client_order_id, quantity);
    }

    /// The venue cancels an order by itself.
    ///
    /// # Panics
    /// Panics if there is no such live order.
    pub fn cancel(&self, client_order_id: &str) {
        lock(&self.state).venue.cancel_by_venue(client_order_id);
    }

    /// Status of an order, or `None` if it never arrived.
    #[must_use]
    pub fn order_status(&self, client_order_id: &str) -> Option<&'static str> {
        lock(&self.state).venue.status(client_order_id)
    }

    /// Number of orders ever accepted.
    #[must_use]
    pub fn order_count(&self) -> usize {
        lock(&self.state).venue.order_count()
    }

    /// The next `count` queries answer "no such order", as a lagging replica would.
    pub fn hide_orders(&self, count: u32) {
        lock(&self.state).venue.hidden_queries = count;
    }

    /// Adds old trades of one finished order, `step_ms` apart, ending `age_ms` ago.
    pub fn add_history(&self, symbol: &str, trades: u32, step_ms: i64, age_ms: i64) {
        lock(&self.state).venue.add_history(symbol, trades, step_ms, age_ms);
    }

    /// What happens to the next user data events, in this order.
    pub fn fail_next_event(&self, fault: EventFault) {
        lock(&self.state).venue.event_faults.push_back(fault);
    }

    /// Sends this text to every user data subscription.
    pub fn send_user_text(&self, text: &str) {
        lock(&self.state).venue.broadcast(None, text);
    }

    /// Breaks every WebSocket connection without a closing handshake.
    pub fn sever(&self) {
        lock(&self.state).venue.sever();
    }

    /// Decides about new WebSocket connections.
    pub fn set_door(&self, door: Door) {
        lock(&self.state).door = door;
    }

    /// The next subscription gets this status and error object.
    pub fn refuse_next_subscription(&self, status: u16, error: Value) {
        lock(&self.state).subscribe_errors.push_back((status, error));
    }

    /// Number of live user data subscriptions.
    #[must_use]
    pub fn subscriptions(&self) -> usize {
        lock(&self.state).venue.listeners(None)
    }

    /// Number of live depth streams of a symbol.
    #[must_use]
    pub fn depth_listeners(&self, symbol: &str) -> usize {
        lock(&self.state).venue.listeners(Some(symbol))
    }

    /// Changes one level of the book (quantity 0 removes it) and sends the update.
    pub fn change_level(&self, symbol: &str, is_bid: bool, price: Decimal, quantity: Decimal) {
        lock(&self.state).venue.change_level(symbol, is_bid, price, quantity, true);
    }

    /// Like [`change_level`](Self::change_level), but the update is lost on the way.
    pub fn change_level_silently(
        &self,
        symbol: &str,
        is_bid: bool,
        price: Decimal,
        quantity: Decimal,
    ) {
        lock(&self.state).venue.change_level(symbol, is_bid, price, quantity, false);
    }

    /// The next `count` snapshots are older than the stream.
    pub fn serve_old_snapshots(&self, count: u32) {
        lock(&self.state).venue.old_snapshots = count;
    }

    /// Update id and the best `levels` bids and asks of the venue's book.
    #[must_use]
    pub fn book(&self, symbol: &str, levels: usize) -> (u64, Levels, Levels) {
        lock(&self.state).venue.top(symbol, levels)
    }
}

/// Price and quantity, best first.
pub type Levels = Vec<(Decimal, Decimal)>;
