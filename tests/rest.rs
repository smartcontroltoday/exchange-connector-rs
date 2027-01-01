//! Requests over HTTP: what reaches the venue, and what each kind of failure means.

mod common;

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use common::{buy, client, connect, credentials, d, endpoints, id, symbol};
use exchange_connector::{
    Credentials, LimitError, RestClient, RestError,
    execution_gateway::{
        CancelError, ExchangeGateway, OrderKind, PlaceError, QueryError, QueryOutcome,
        VenueOrderStatus,
    },
};
use mock_venue::{Fault, MockVenue};

const ORDER: &str = "/api/v3/order";

fn refuse(status: u16, code: i64, retry_after: Option<u32>) -> Fault {
    let body = format!("{{\"code\":{code},\"msg\":\"refused by a test\"}}");
    Fault::Refuse { status, body, retry_after }
}

#[tokio::test]
async fn place_query_cancel() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let placed = gateway.place(buy("a", "49000")).await.unwrap();
    assert_eq!(placed.status, VenueOrderStatus::New);
    assert_eq!(placed.client_order_id, id("a"));
    assert_eq!(gateway.open_orders().await.unwrap().len(), 1);

    let Ok(QueryOutcome::Found(found)) = gateway.query(&id("a")).await else { panic!("not found") };
    assert_eq!(found.venue_order_id, placed.venue_order_id);

    let canceled = gateway.cancel(&id("a")).await.unwrap();
    // The answer to a cancel carries another client id; ours must come back.
    assert_eq!((canceled.client_order_id, canceled.status), (id("a"), VenueOrderStatus::Canceled));
    assert!(gateway.open_orders().await.unwrap().is_empty());
    assert!(matches!(gateway.cancel(&id("a")).await, Err(CancelError::Rejected { .. })));
}

#[tokio::test]
async fn an_order_is_sent_with_its_deadline_and_exact_numbers() {
    let venue = MockVenue::start().await.unwrap();
    venue.set_clock_offset(-90_000); // the venue clock is 90 s behind ours
    let gateway = connect(&venue).await;
    let mut order = buy("a", "49000.10");
    order.accept_before = Utc::now() + TimeDelta::milliseconds(3_000 - 90_000);
    let deadline = order.accept_before.timestamp_millis();
    gateway.place(order).await.unwrap();
    let seen = venue.seen("POST", ORDER).remove(0);
    let number = |name| seen.param(name).unwrap().parse::<i64>().unwrap();
    assert_eq!(number("timestamp") + number("recvWindow"), deadline);
    assert!((1..=3_010).contains(&number("recvWindow")));
    assert_eq!(seen.param("price"), Some("49000.1"));
    assert_eq!(seen.param("quantity"), Some("0.001"));
}

#[tokio::test]
async fn the_venue_refuses_an_order_that_arrives_after_its_deadline() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    venue.fail_next("POST", ORDER, Fault::Delay(Duration::from_millis(300)));
    let mut order = buy("late", "49000");
    order.accept_before = Utc::now() + TimeDelta::milliseconds(150);
    let error = gateway.place(order).await.unwrap_err();
    assert!(
        matches!(&error, PlaceError::Rejected { reason } if reason.contains("-1021")),
        "{error}"
    );
    assert_eq!(venue.order_count(), 0);
}

#[tokio::test]
async fn nothing_is_sent_for_an_order_that_cannot_be_valid() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let mut late = buy("a", "49000");
    late.accept_before = Utc::now() - TimeDelta::seconds(1);
    let mut foreign = buy("b", "49000");
    foreign.symbol = symbol("BNBUSDT");
    let mut large = buy("c", "49000");
    large.kind = OrderKind::Market;
    large.quantity = d("101");
    for order in [late, foreign, large, buy("d", "49000.001"), buy("e", "1")] {
        let error = gateway.place(order).await.unwrap_err();
        assert!(matches!(error, PlaceError::NotSent { .. }), "{error}");
    }
    assert!(venue.seen("POST", ORDER).is_empty());
}

/// The central promise: each kind of failure has the right name, and there is no second request.
#[tokio::test]
async fn a_failed_order_is_sent_once_and_named_correctly() {
    for (fault, unknown, exists) in [
        (Fault::ProcessThenStatus(503), true, true),
        (Fault::ProcessThenStatus(504), true, true),
        (Fault::Close { processed: true }, true, true),
        (Fault::Close { processed: false }, true, false),
        (Fault::Hang { processed: true }, true, true),
        (Fault::Hang { processed: false }, true, false),
        (Fault::ProcessThenGarbage, true, true),
        (refuse(500, -1000, None), true, false),
        (refuse(400, -1006, None), true, false),
        (refuse(400, -1007, None), true, false),
        (refuse(400, -2010, None), false, false),
        (refuse(400, -1013, None), false, false),
        (refuse(429, -1003, Some(1)), false, false),
    ] {
        let venue = MockVenue::start().await.unwrap();
        let gateway = connect(&venue).await;
        venue.fail_next("POST", ORDER, fault.clone());
        let error = gateway.place(buy("a", "49000")).await.unwrap_err();
        assert_eq!(
            matches!(error, PlaceError::OutcomeUnknown { .. }),
            unknown,
            "{fault:?}: {error}"
        );
        assert_eq!(matches!(error, PlaceError::Rejected { .. }), !unknown, "{fault:?}: {error}");
        assert_eq!(venue.seen("POST", ORDER).len(), 1, "{fault:?}");
        assert_eq!(venue.order_count(), usize::from(exists), "{fault:?}");
    }
}

#[tokio::test]
async fn an_unreachable_venue_means_not_sent() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    drop(venue);
    tokio::time::sleep(Duration::from_millis(50)).await;
    // The first attempt may still meet the old pooled connection.
    let _ = gateway.place(buy("a", "49000")).await;
    let error = gateway.place(buy("b", "49000")).await.unwrap_err();
    assert!(matches!(error, PlaceError::NotSent { .. }), "{error}");
    assert!(matches!(gateway.open_orders().await, Err(QueryError::Unavailable { .. })));
}

#[tokio::test]
async fn a_duplicate_id_is_not_reported_as_a_refusal() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    gateway.place(buy("a", "49000")).await.unwrap();
    let error = gateway.place(buy("a", "49000")).await.unwrap_err();
    assert!(matches!(error, PlaceError::OutcomeUnknown { .. }), "{error}");
}

#[tokio::test]
async fn a_cancel_without_an_answer_is_unknown() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    gateway.place(buy("a", "49000")).await.unwrap();
    venue.fail_next("DELETE", ORDER, Fault::Hang { processed: true });
    let error = gateway.cancel(&id("a")).await.unwrap_err();
    assert!(matches!(error, CancelError::OutcomeUnknown { .. }), "{error}");
    assert_eq!(venue.seen("DELETE", ORDER).len(), 1);
    let Ok(QueryOutcome::Found(found)) = gateway.query(&id("a")).await else { panic!("not found") };
    assert_eq!(found.status, VenueOrderStatus::Canceled);
}

#[tokio::test]
async fn retry_after_of_a_429_is_respected() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    venue.fail_next("GET", "/openOrders", refuse(429, -1003, Some(1)));
    assert!(matches!(gateway.open_orders().await, Err(QueryError::Unavailable { .. })));
    let sent = venue.request_count();
    for name in ["a", "b", "c"] {
        let error = gateway.place(buy(name, "49000")).await.unwrap_err();
        assert!(matches!(error, PlaceError::NotSent { .. }), "{error}");
        assert!(matches!(gateway.open_orders().await, Err(QueryError::Unavailable { .. })));
    }
    assert_eq!(venue.request_count(), sent, "nothing may be sent during the wait");
    tokio::time::sleep(Duration::from_millis(1_050)).await;
    gateway.place(buy("d", "49000")).await.unwrap();
}

#[tokio::test]
async fn the_order_limit_blocks_orders_but_not_cancels_and_queries() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    gateway.place(buy("a", "49000")).await.unwrap();
    venue.fail_next("POST", ORDER, refuse(429, -1015, Some(60)));
    assert!(matches!(gateway.place(buy("b", "49000")).await, Err(PlaceError::Rejected { .. })));
    assert!(matches!(gateway.place(buy("c", "49000")).await, Err(PlaceError::NotSent { .. })));
    gateway.query(&id("a")).await.unwrap();
    gateway.cancel(&id("a")).await.unwrap();
}

#[tokio::test]
async fn a_418_halts_everything() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    venue.fail_next("GET", "/openOrders", refuse(418, -1003, Some(1)));
    assert!(matches!(gateway.open_orders().await, Err(QueryError::Refused { .. })));
    assert!(gateway.client().is_halted());
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let sent = venue.request_count();
    assert!(matches!(gateway.place(buy("a", "49000")).await, Err(PlaceError::NotSent { .. })));
    assert!(matches!(gateway.open_orders().await, Err(QueryError::Refused { .. })));
    assert!(gateway.subscribe().await.is_err());
    assert_eq!(venue.request_count(), sent, "a halt does not end by itself");
    gateway.client().resume_after_ban().unwrap();
    gateway.open_orders().await.unwrap();
}

#[tokio::test]
async fn the_used_weight_header_stops_requests_before_the_venue_does() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    venue.set_weight(6000, 5_350);
    gateway.client().average_price(&symbol("BTCUSDT")).await.unwrap();
    let sent = venue.request_count();
    // 5350 + 80 is above 90 % of 6000.
    let error = gateway.client().open_orders().await.unwrap_err();
    assert!(matches!(error, RestError::Limited(LimitError::Weight(_))), "{error}");
    assert_eq!(venue.request_count(), sent);
    gateway.place(buy("a", "49000")).await.unwrap(); // weight 1 still fits
}

#[tokio::test]
async fn a_wrong_clock_is_corrected_for_reads_but_an_order_is_not_repeated() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    venue.set_clock_offset(30_000);
    gateway.open_orders().await.unwrap();
    assert_eq!(venue.seen("GET", "/openOrders").len(), 2);

    venue.set_clock_offset(60_000); // the gateway still believes in 30 s
    let mut order = buy("a", "49000");
    order.accept_before = Utc::now() + TimeDelta::seconds(32);
    assert!(matches!(gateway.place(order).await, Err(PlaceError::Rejected { .. })));
    assert_eq!(venue.seen("POST", ORDER).len(), 1);
}

#[tokio::test]
async fn wrong_keys_are_refused_for_good() {
    let venue = MockVenue::start().await.unwrap();
    let wrong = Credentials::new(mock_venue::API_KEY, "another secret").unwrap();
    let client = RestClient::new(endpoints(&venue), wrong, Duration::from_secs(1));
    let error = client.account().await.unwrap_err();
    assert!(matches!(error, RestError::Refused { code: Some(-1022), .. }), "{error}");
}

#[tokio::test]
async fn after_a_restart_an_order_is_searched_on_every_symbol() {
    let venue = MockVenue::start().await.unwrap();
    let mut order = buy("eth", "1900");
    order.symbol = symbol("ETHUSDT");
    order.quantity = d("0.01");
    connect(&venue).await.place(order).await.unwrap();

    let gateway = connect(&venue).await; // knows nothing
    let before = venue.seen("GET", ORDER).len();
    let Ok(QueryOutcome::Found(found)) = gateway.query(&id("eth")).await else {
        panic!("not found")
    };
    assert_eq!(found.symbol, symbol("ETHUSDT"));
    assert_eq!(venue.seen("GET", ORDER).len(), before + 2); // BTCUSDT, then ETHUSDT
    gateway.query(&id("eth")).await.unwrap();
    assert_eq!(venue.seen("GET", ORDER).len(), before + 3); // now it is known

    let gateway = connect(&venue).await;
    assert_eq!(gateway.cancel(&id("eth")).await.unwrap().status, VenueOrderStatus::Canceled);
}

#[tokio::test]
async fn not_found_needs_an_answer_for_every_symbol() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    venue.fail_next("GET", ORDER, refuse(400, -2013, None)); // BTCUSDT: not there
    venue.fail_next("GET", ORDER, refuse(500, -1000, None)); // ETHUSDT: no answer
    assert!(matches!(gateway.query(&id("x")).await, Err(QueryError::Unavailable { .. })));
    // A cancel that cannot find the symbol was certainly not sent.
    venue.fail_next("GET", ORDER, refuse(500, -1000, None));
    assert!(matches!(gateway.cancel(&id("x")).await, Err(CancelError::NotSent { .. })));
    assert!(matches!(gateway.cancel(&id("x")).await, Err(CancelError::Rejected { .. })));
    assert!(venue.seen("DELETE", ORDER).is_empty());
}

/// Binance documents no bound for the delay of its replicas, so by default nothing is claimed.
#[tokio::test]
async fn not_found_is_not_conclusive_unless_the_owner_says_so() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    gateway.place(buy("a", "49000")).await.unwrap();
    venue.hide_orders(1);
    let answer = gateway.query(&id("a")).await.unwrap();
    assert_eq!(answer, QueryOutcome::NotFound { complete_up_to: None });

    let mut config = common::config();
    config.assumed_visibility_lag = Some(Duration::from_secs(30));
    let gateway =
        exchange_connector::BinanceGateway::connect(endpoints(&venue), credentials(), config)
            .await
            .unwrap();
    let before = Utc::now() - TimeDelta::seconds(30);
    let Ok(QueryOutcome::NotFound { complete_up_to: Some(time) }) = gateway.query(&id("x")).await
    else {
        panic!("no claim");
    };
    // Never later than the venue time of the question minus the assumed lag.
    assert!(time <= before + TimeDelta::milliseconds(5), "{time} {before}");
    assert!(time >= before - TimeDelta::seconds(2), "{time} {before}");
}

#[tokio::test]
async fn trades_are_read_page_by_page_and_inclusive() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let hour = 3_600_000;
    venue.add_history("BTCUSDT", 2_500, 1, 50 * hour); // in the third window
    venue.add_history("ETHUSDT", 3, 1_000, hour);
    let since = Utc::now() - TimeDelta::hours(72);
    let fills = gateway.trades_since(since).await.unwrap();
    assert_eq!(fills.len(), 2_503);
    assert!(fills.is_sorted_by_key(|f| f.at));
    // The client id comes from a query, because the trade list does not have it.
    assert!(fills.iter().all(|f| f.client_order_id.as_str().starts_with("history-")));

    let first = fills[0].at;
    assert_eq!(gateway.trades_since(first).await.unwrap().len(), 2_503);
    let later = first + TimeDelta::milliseconds(1);
    assert_eq!(gateway.trades_since(later).await.unwrap().len(), 2_502);
    // Very old: read by id from the beginning instead of in hundreds of windows.
    let before = venue.request_count();
    assert_eq!(gateway.trades_since(Utc::now() - TimeDelta::days(900)).await.unwrap().len(), 2_503);
    assert!(venue.request_count() - before < 10);
}

#[tokio::test]
async fn a_failed_page_fails_the_whole_list() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    venue.add_history("BTCUSDT", 1_500, 1, 1_000);
    venue.fail_next("GET", "/myTrades", Fault::Delay(Duration::ZERO));
    venue.fail_next("GET", "/myTrades", refuse(500, -1000, None));
    let result = gateway.trades_since(Utc::now() - TimeDelta::hours(1)).await;
    assert!(matches!(result, Err(QueryError::Unavailable { .. })));
}

#[tokio::test]
async fn dropping_a_request_does_not_harm_the_next_one() {
    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    venue.fail_next("POST", ORDER, Fault::Hang { processed: true });
    let wait = Duration::from_millis(50);
    assert!(tokio::time::timeout(wait, gateway.place(buy("a", "49000"))).await.is_err());
    assert!(matches!(gateway.query(&id("a")).await, Ok(QueryOutcome::Found(_))));
    gateway.cancel(&id("a")).await.unwrap();
}

#[tokio::test]
async fn account_and_clock() {
    let venue = MockVenue::start().await.unwrap();
    let client = client(&venue);
    assert!(client.account().await.unwrap().can_trade);
    assert_eq!(client.average_price(&symbol("BTCUSDT")).await.unwrap(), d("50000"));
}
