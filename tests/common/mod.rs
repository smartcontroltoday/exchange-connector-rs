#![allow(dead_code, reason = "each test file uses a part of this")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use exchange_connector::{
    BackoffPolicy, BinanceGateway, Credentials, Endpoints, GatewayConfig, RestClient,
    execution_gateway::{
        ClientOrderId, EventStream, GatewayEvent, NewOrder, OrderKind, Side, Symbol, TimeInForce,
    },
};
use mock_venue::{API_KEY, MockVenue, SECRET_KEY};
use rust_decimal::Decimal;
use tokio::time::timeout;

pub const FAST: BackoffPolicy = BackoffPolicy {
    base: Duration::from_millis(20),
    max: Duration::from_millis(100),
    stable_after: Duration::from_secs(60),
};

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

pub fn id(text: &str) -> ClientOrderId {
    ClientOrderId::new(text).unwrap()
}

pub fn symbol(text: &str) -> Symbol {
    Symbol::new(text).unwrap()
}

pub fn credentials() -> Credentials {
    Credentials::new(API_KEY, SECRET_KEY).unwrap()
}

pub fn endpoints(venue: &MockVenue) -> Endpoints {
    Endpoints::loopback(venue.rest(), venue.ws()).unwrap()
}

pub fn client(venue: &MockVenue) -> RestClient {
    RestClient::new(endpoints(venue), credentials(), Duration::from_secs(1))
}

pub fn config() -> GatewayConfig {
    let mut config = GatewayConfig::new(vec![symbol("BTCUSDT"), symbol("ETHUSDT")]);
    config.request_timeout = Duration::from_millis(500);
    config.backoff = FAST;
    config
}

pub async fn connect(venue: &MockVenue) -> BinanceGateway {
    BinanceGateway::connect(endpoints(venue), credentials(), config()).await.unwrap()
}

/// A buy limit order for 0.001 BTC; 49000 rests, 50001 executes.
pub fn buy(name: &str, price: &str) -> NewOrder {
    NewOrder {
        client_order_id: id(name),
        symbol: symbol("BTCUSDT"),
        side: Side::Buy,
        kind: OrderKind::Limit { price: d(price) },
        quantity: d("0.001"),
        time_in_force: TimeInForce::Gtc,
        accept_before: Utc::now() + TimeDelta::seconds(5),
    }
}

pub async fn next(stream: &mut EventStream) -> GatewayEvent {
    timeout(Duration::from_secs(5), stream.recv())
        .await
        .expect("an event in time")
        .expect("open stream")
}

/// Waits until `check` holds.
pub async fn eventually(what: &str, check: impl Fn() -> bool) {
    for _ in 0..500 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("did not happen: {what}");
}
