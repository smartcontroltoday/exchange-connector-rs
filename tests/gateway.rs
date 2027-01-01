//! The user data stream: what happens when events are lost, and how the state is recovered.

mod common;

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use common::{buy, connect, d, eventually, id, next};
use exchange_connector::{
    OrderTracker,
    execution_gateway::{EventStream, ExchangeGateway, GatewayEvent, VenueOrderStatus},
};
use mock_venue::{Door, EventFault, MockVenue};
use serde_json::json;
use tokio::time::timeout;

async fn link(stream: &mut EventStream, tracker: &mut OrderTracker) -> Vec<&'static str> {
    let mut seen = Vec::new();
    loop {
        let event = next(stream).await;
        let name = match &event {
            GatewayEvent::Disconnected { .. } => "disconnected",
            GatewayEvent::Reconnected { .. } => "reconnected",
            GatewayEvent::GapDetected { .. } => "gap",
            _ => "data",
        };
        tracker.apply(event);
        seen.push(name);
        if name == "reconnected" || name == "gap" {
            return seen;
        }
    }
}

#[tokio::test]
async fn orders_and_fills_arrive_as_events_and_equal_the_trade_list() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let mut stream = gateway.subscribe().await.unwrap();
    gateway.place(buy("a", "49000")).await.unwrap();
    venue.fill("a", d("0.0004"));
    gateway.cancel(&id("a")).await.unwrap();

    let GatewayEvent::Order(new) = next(&mut stream).await else { panic!() };
    assert_eq!((new.client_order_id, new.status), (id("a"), VenueOrderStatus::New));
    let GatewayEvent::Fill(fill) = next(&mut stream).await else { panic!() };
    assert_eq!((fill.quantity, fill.price), (d("0.0004"), d("49000")));
    let GatewayEvent::Order(partial) = next(&mut stream).await else { panic!() };
    assert_eq!(partial.status, VenueOrderStatus::PartiallyFilled);
    let GatewayEvent::Order(canceled) = next(&mut stream).await else { panic!() };
    assert_eq!((canceled.client_order_id, canceled.status), (id("a"), VenueOrderStatus::Canceled));
    assert_eq!(canceled.filled_quantity, d("0.0004"));

    // Same id must mean same content, or the engine would halt.
    let trades = gateway.trades_since(Utc::now() - TimeDelta::minutes(1)).await.unwrap();
    assert_eq!(trades, [fill]);
}

/// Acceptance criterion: a forced disconnect recovers, and missed orders and trades are found.
#[tokio::test]
async fn a_forced_disconnect_recovers_missed_orders_and_trades() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let mut stream = gateway.subscribe().await.unwrap();
    let mut tracker = OrderTracker::new(Utc::now() - TimeDelta::minutes(1));
    for name in ["filled", "partial", "canceled"] {
        gateway.place(buy(name, "49000")).await.unwrap();
        tracker.apply(next(&mut stream).await);
    }
    assert!(!tracker.is_stale());

    venue.set_door(Door::Shut);
    venue.sever();
    venue.fill("filled", d("0.0005"));
    venue.fill("filled", d("0.0005"));
    venue.fill("partial", d("0.0002"));
    venue.cancel("canceled");
    gateway.place(buy("placed-while-down", "48000")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    venue.set_door(Door::Open);

    assert_eq!(link(&mut stream, &mut tracker).await, ["disconnected", "reconnected"]);
    assert!(tracker.is_stale());
    // Without reconciliation the state is wrong: this is what the disconnect cost.
    assert_eq!(tracker.order(&id("filled")).unwrap().status, VenueOrderStatus::New);

    let recovered = tracker.reconcile(&gateway).await.unwrap();
    assert_eq!((recovered.orders.len(), recovered.fills.len()), (4, 3));
    assert!(recovered.missing.is_empty());
    for (name, status, quantity) in [
        ("filled", VenueOrderStatus::Filled, "0.001"),
        ("partial", VenueOrderStatus::PartiallyFilled, "0.0002"),
        ("canceled", VenueOrderStatus::Canceled, "0"),
        ("placed-while-down", VenueOrderStatus::New, "0"),
    ] {
        let order = tracker.order(&id(name)).unwrap();
        assert_eq!((order.status, order.filled_quantity), (status, d(quantity)), "{name}");
        assert_eq!(tracker.booked_quantity(&id(name)), d(quantity), "{name}");
    }

    // The stream works again, and nothing is booked twice.
    venue.fill("partial", d("0.0008"));
    tracker.apply(next(&mut stream).await);
    tracker.apply(next(&mut stream).await);
    assert_eq!(tracker.booked_quantity(&id("partial")), d("0.001"));
    assert_eq!(tracker.reconcile(&gateway).await.unwrap(), Default::default());
}

#[tokio::test]
async fn repeated_and_swapped_events_do_not_change_the_result() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let mut stream = gateway.subscribe().await.unwrap();
    let mut tracker = OrderTracker::new(Utc::now());
    gateway.place(buy("a", "49000")).await.unwrap();
    tracker.apply(next(&mut stream).await);
    venue.fail_next_event(EventFault::Swap);
    venue.fail_next_event(EventFault::Repeat);
    venue.fill("a", d("0.0003"));
    venue.fill("a", d("0.0007"));
    for _ in 0..6 {
        tracker.apply(next(&mut stream).await);
    }
    let order = tracker.order(&id("a")).unwrap();
    assert_eq!((order.status, order.filled_quantity), (VenueOrderStatus::Filled, d("0.001")));
    assert_eq!(tracker.booked_quantity(&id("a")), d("0.001"));
}

#[tokio::test]
async fn messages_that_cannot_be_read_are_reported_as_gaps() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let mut stream = gateway.subscribe().await.unwrap();
    venue.fail_next_event(EventFault::Garble);
    gateway.place(buy("a", "49000")).await.unwrap();
    assert!(matches!(next(&mut stream).await, GatewayEvent::GapDetected { .. }));
    for text in ["{\"cut off", r#"{"event":{"e":"somethingNew"}}"#, "{}"] {
        venue.send_user_text(text);
        assert!(matches!(next(&mut stream).await, GatewayEvent::GapDetected { .. }), "{text}");
    }
    // Known events that say nothing about orders are not gaps.
    let balances = json!({"event": {"e": "outboundAccountPosition", "B": []}});
    venue.send_user_text(&balances.to_string());
    gateway.cancel(&id("a")).await.unwrap();
    assert!(matches!(next(&mut stream).await, GatewayEvent::Order(_)));
}

/// The venue numbers its events in no usable way, so a silently lost one cannot be seen
/// in the stream. This test documents the limit; periodic reconciliation covers it.
#[tokio::test]
async fn a_silently_lost_event_is_found_only_by_reconciliation() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let mut stream = gateway.subscribe().await.unwrap();
    let mut tracker = OrderTracker::new(Utc::now() - TimeDelta::minutes(1));
    gateway.place(buy("a", "49000")).await.unwrap();
    tracker.apply(next(&mut stream).await);
    venue.fail_next_event(EventFault::Lose);
    venue.cancel("a");
    assert!(timeout(Duration::from_millis(200), stream.recv()).await.is_err());
    assert_eq!(tracker.reconcile(&gateway).await.unwrap().orders.len(), 1);
    assert_eq!(tracker.order(&id("a")).unwrap().status, VenueOrderStatus::Canceled);
}

#[tokio::test]
async fn the_venue_can_ask_to_reconnect() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let mut stream = gateway.subscribe().await.unwrap();
    let mut tracker = OrderTracker::new(Utc::now());
    for kind in ["serverShutdown", "eventStreamTerminated"] {
        venue.send_user_text(&json!({"event": {"e": kind, "E": 1}}).to_string());
        assert_eq!(link(&mut stream, &mut tracker).await, ["disconnected", "reconnected"]);
    }
    eventually("old connections are closed", || venue.subscriptions() == 1).await;
}

#[tokio::test]
async fn refused_reconnects_are_repeated_or_end_the_stream() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let mut stream = gateway.subscribe().await.unwrap();
    let mut tracker = OrderTracker::new(Utc::now());
    // A server error and a wrong clock can pass.
    venue.refuse_next_subscription(500, json!({"code": -1000, "msg": "x"}));
    venue.refuse_next_subscription(400, json!({"code": -1021, "msg": "x"}));
    venue.sever();
    assert_eq!(link(&mut stream, &mut tracker).await, ["disconnected", "reconnected"]);
    // A revoked key cannot.
    venue.refuse_next_subscription(401, json!({"code": -2015, "msg": "x"}));
    venue.sever();
    assert!(matches!(next(&mut stream).await, GatewayEvent::Disconnected { .. }));
    assert_eq!(timeout(Duration::from_secs(5), stream.recv()).await.unwrap(), None);
}

#[tokio::test]
async fn a_ban_on_the_websocket_api_halts_rest_too() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let data = json!({"serverTime": 1_000, "retryAfter": 121_000});
    venue.refuse_next_subscription(418, json!({"code": -1003, "msg": "banned", "data": data}));
    assert!(gateway.subscribe().await.is_err());
    assert!(gateway.client().is_halted());
    let left = gateway.client().resume_after_ban().unwrap_err();
    assert!((Duration::from_secs(118)..=Duration::from_secs(120)).contains(&left), "{left:?}");
}

#[tokio::test]
async fn a_slow_reader_gets_a_gap_instead_of_silence() {
    let venue = MockVenue::start().await.unwrap();
    let mut config = common::config();
    config.event_capacity = 4;
    let gateway = exchange_connector::BinanceGateway::connect(
        common::endpoints(&venue),
        common::credentials(),
        config,
    )
    .await
    .unwrap();
    let mut stream = gateway.subscribe().await.unwrap();
    for n in 0..10 {
        gateway.place(buy(&format!("o{n}"), "49000")).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    for _ in 0..4 {
        assert!(matches!(next(&mut stream).await, GatewayEvent::Order(_)));
    }
    assert!(matches!(next(&mut stream).await, GatewayEvent::GapDetected { .. }));
}

#[tokio::test]
async fn dropping_the_stream_closes_the_connection() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let stream = gateway.subscribe().await.unwrap();
    assert_eq!(venue.subscriptions(), 1);
    drop(stream);
    eventually("the connection is closed", || venue.subscriptions() == 0).await;
}
