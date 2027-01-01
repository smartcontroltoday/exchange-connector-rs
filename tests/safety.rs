//! No redirect is followed, and no key reaches a log.

mod common;

use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use common::{buy, client, connect, endpoints, symbol};
use exchange_connector::{
    BookConfig, BookFeed, BookState, RestError, execution_gateway::ExchangeGateway,
};
use mock_venue::{API_KEY, Door, Fault, MockVenue, SECRET_KEY};
use tracing_subscriber::{fmt::MakeWriter, util::SubscriberInitExt};

#[tokio::test]
async fn http_redirects_are_not_followed() {
    let venue = MockVenue::start().await.unwrap();
    let other = MockVenue::start().await.unwrap();
    let client = client(&venue);
    for target in
        [format!("http://{}/api/v3/account", other.rest()), "https://api.binance.com/".into()]
    {
        venue.fail_next("GET", "/account", Fault::Redirect(target));
        let error = client.account().await.unwrap_err();
        assert!(matches!(&error, RestError::Unknown(text) if text.contains("307")), "{error}");
    }
    assert_eq!(other.request_count(), 0);
}

#[tokio::test]
async fn websocket_redirects_are_not_followed() {
    let venue = MockVenue::start().await.unwrap();
    let other = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    venue.set_door(Door::Status(302, Some(("location", format!("ws://{}/ws-api/v3", other.ws())))));
    let error = gateway.subscribe().await.unwrap_err();
    assert!(error.reason.contains("302"), "{error}");

    let feed = BookFeed::start(client(&venue), symbol("BTCUSDT"), BookConfig::default());
    let mut state = feed.watch();
    let refused = state.wait_for(|s| matches!(s, BookState::Syncing(why) if why.contains("302")));
    tokio::time::timeout(Duration::from_secs(5), refused).await.unwrap().unwrap();
    assert_eq!((other.subscriptions(), other.depth_listeners("BTCUSDT")), (0, 0));
    assert_eq!(other.request_count(), 0);
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Log {
    type Writer = Self;
    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

/// Everything at TRACE level, including the HTTP and WebSocket libraries.
#[tokio::test]
async fn keys_do_not_appear_in_any_log() {
    let log = Log::default();
    let subscriber = tracing_subscriber::fmt().with_max_level(tracing::Level::TRACE);
    subscriber.with_writer(log.clone()).finish().init();

    let venue = MockVenue::start().await.unwrap();
    let gateway = connect(&venue).await;
    let _events = gateway.subscribe().await.unwrap();
    gateway.place(buy("a", "49000")).await.unwrap();
    gateway.client().account().await.unwrap();
    venue.refuse_next_subscription(
        401,
        serde_json::json!({"code": -2015, "msg": "Invalid API-key"}),
    );
    let _ = gateway.subscribe().await;
    let signature = venue.seen("POST", "/order")[0].param("signature").unwrap().to_owned();
    tracing::info!("{gateway:?} {:?} {:?}", common::credentials(), endpoints(&venue));

    let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert!(text.contains("/api/v3/order"), "the log is captured");
    for secret in [API_KEY, SECRET_KEY, &signature] {
        let line = text.lines().find(|line| line.contains(secret));
        assert_eq!(line, None);
    }
}
