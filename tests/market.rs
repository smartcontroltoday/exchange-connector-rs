//! The order book feed against lost, old and refused data.

mod common;

use std::time::Duration;

use common::{FAST, client, d, eventually, symbol};
use exchange_connector::{BookConfig, BookFeed, BookState, BookView};
use mock_venue::{Door, Fault, Levels, MockVenue};
use tokio::{sync::watch, time::timeout};

const BTC: &str = "BTCUSDT";

fn start(venue: &MockVenue) -> (BookFeed, watch::Receiver<BookState>) {
    let config = BookConfig { view_levels: 10, backoff: FAST, ..BookConfig::default() };
    let feed = BookFeed::start(client(venue), symbol(BTC), config);
    let state = feed.watch();
    (feed, state)
}

fn same(view: &BookView, (id, bids, asks): &(u64, Levels, Levels)) -> bool {
    let pairs = |levels: &[exchange_connector::Level]| -> Levels {
        levels.iter().map(|l| (l.price, l.quantity)).collect()
    };
    view.last_update_id == *id && pairs(&view.bids) == *bids && pairs(&view.asks) == *asks
}

/// Waits until the local book is exactly the venue's book.
async fn equal(venue: &MockVenue, state: &mut watch::Receiver<BookState>) {
    let wanted = venue.book(BTC, 10);
    let check = state.wait_for(|s| matches!(s, BookState::Live(view) if same(view, &wanted)));
    timeout(Duration::from_secs(5), check).await.expect("the books become equal").unwrap();
}

async fn live(venue: &MockVenue) -> (BookFeed, watch::Receiver<BookState>) {
    let (feed, mut state) = start(venue);
    eventually("depth stream", || venue.depth_listeners(BTC) == 1).await;
    venue.change_level(BTC, true, d("49998.5"), d("3"));
    equal(venue, &mut state).await;
    (feed, state)
}

#[tokio::test]
async fn the_book_follows_the_venue() {
    let venue = MockVenue::start().await.unwrap();
    let (_feed, mut state) = live(&venue).await;
    for n in 1..50 {
        venue.change_level(
            BTC,
            n % 2 == 0,
            d(if n % 2 == 0 { "49999.5" } else { "50000.5" }),
            d("0.5") * d(&(n % 7).to_string()),
        );
    }
    equal(&venue, &mut state).await;
    assert_eq!(venue.seen("GET", "/depth").len(), 1, "one snapshot is enough");
}

#[tokio::test]
async fn a_lost_update_is_noticed_and_repaired() {
    let venue = MockVenue::start().await.unwrap();
    let (_feed, mut state) = live(&venue).await;
    venue.change_level_silently(BTC, true, d("49999.5"), d("7"));
    venue.change_level(BTC, false, d("50000.5"), d("1"));
    equal(&venue, &mut state).await;
    assert_eq!(venue.seen("GET", "/depth").len(), 2);
}

#[tokio::test]
async fn an_old_snapshot_is_not_used() {
    let venue = MockVenue::start().await.unwrap();
    venue.serve_old_snapshots(2);
    let (_feed, _state) = live(&venue).await;
    assert_eq!(venue.seen("GET", "/depth").len(), 3);
}

#[tokio::test]
async fn a_failed_snapshot_is_repeated() {
    let venue = MockVenue::start().await.unwrap();
    venue.fail_next("GET", "/depth", Fault::Close { processed: false });
    venue.fail_next("GET", "/depth", Fault::ProcessThenStatus(503));
    let (_feed, _state) = live(&venue).await;
    assert_eq!(venue.seen("GET", "/depth").len(), 3);
}

#[tokio::test]
async fn a_disconnect_hides_the_book_until_it_is_right_again() {
    let venue = MockVenue::start().await.unwrap();
    let (_feed, mut state) = live(&venue).await;
    venue.set_door(Door::Shut);
    venue.sever();
    let down = state.wait_for(|s| matches!(s, BookState::Syncing(_)));
    timeout(Duration::from_secs(5), down).await.unwrap().unwrap();
    venue.change_level(BTC, true, d("49999.5"), d("2")); // nobody hears this
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(matches!(*state.borrow(), BookState::Syncing(_)));
    venue.set_door(Door::Open);
    eventually("reconnect", || venue.depth_listeners(BTC) == 1).await;
    venue.change_level(BTC, false, d("50000.5"), d("1"));
    equal(&venue, &mut state).await;
}

#[tokio::test]
async fn a_ban_stops_the_feed() {
    let venue = MockVenue::start().await.unwrap();
    venue.set_door(Door::Status(418, Some(("retry-after", "120".into()))));
    let (_feed, mut state) = start(&venue);
    // The task ends, so the channel closes.
    let closed = async { while state.changed().await.is_ok() {} };
    timeout(Duration::from_secs(5), closed).await.unwrap();
}
