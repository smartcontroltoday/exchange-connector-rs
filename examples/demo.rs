//! The connector against the local mock venue: no keys, no network.
//!
//! Shows what a broken event stream costs and how the state is recovered.

use std::{error::Error, time::Duration};

use chrono::{TimeDelta, Utc};
use exchange_connector::{
    BackoffPolicy, BinanceGateway, BookConfig, BookFeed, BookState, Credentials, Endpoints,
    GatewayConfig, Level, OrderTracker,
    execution_gateway::{
        ClientOrderId, EventStream, ExchangeGateway, GatewayEvent, NewOrder, OrderKind, Side,
        Symbol, TimeInForce,
    },
};
use mock_venue::{API_KEY, Door, Fault, MockVenue, SECRET_KEY};
use rust_decimal::Decimal;
use tokio::time::sleep;

fn buy(name: &str) -> Result<NewOrder, Box<dyn Error>> {
    Ok(NewOrder {
        client_order_id: ClientOrderId::new(name)?,
        symbol: Symbol::new("BTCUSDT")?,
        side: Side::Buy,
        kind: OrderKind::Limit { price: Decimal::from(49_000) },
        quantity: Decimal::new(2, 3),
        time_in_force: TimeInForce::Gtc,
        accept_before: Utc::now() + TimeDelta::seconds(5),
    })
}

/// Applies events until `last` has been seen.
async fn follow(
    stream: &mut EventStream,
    tracker: &mut OrderTracker,
    last: impl Fn(&GatewayEvent) -> bool,
) -> Result<(), Box<dyn Error>> {
    loop {
        let event = stream.recv().await.ok_or("the event stream ended")?;
        match &event {
            GatewayEvent::Order(o) => {
                println!(
                    "  event: {} is {:?}, filled {}",
                    o.client_order_id,
                    o.status,
                    o.filled_quantity.normalize()
                );
            }
            GatewayEvent::Fill(f) => {
                println!("  event: fill {} of {}", f.quantity.normalize(), f.client_order_id)
            }
            GatewayEvent::Disconnected { reason, .. } => {
                println!("  event: Disconnected ({reason})")
            }
            GatewayEvent::Reconnected { .. } => println!("  event: Reconnected"),
            GatewayEvent::GapDetected { reason, .. } => println!("  event: GapDetected ({reason})"),
        }
        let done = last(&event);
        tracker.apply(event);
        if done {
            return Ok(());
        }
    }
}

fn show(tracker: &OrderTracker, names: &[&str]) -> Result<(), Box<dyn Error>> {
    for name in names {
        let id = ClientOrderId::new(*name)?;
        let status = tracker.order(&id).map(|o| o.status);
        println!("  {name}: {status:?}, booked {}", tracker.booked_quantity(&id).normalize());
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let venue = MockVenue::start().await?;
    let endpoints = Endpoints::loopback(venue.rest(), venue.ws())?;
    let backoff = BackoffPolicy {
        base: Duration::from_millis(50),
        max: Duration::from_millis(400),
        ..BackoffPolicy::default()
    };
    let symbol = Symbol::new("BTCUSDT")?;
    let mut config = GatewayConfig::new(vec![symbol.clone()]);
    config.backoff = backoff;
    config.request_timeout = Duration::from_millis(500);
    let credentials = Credentials::new(API_KEY, SECRET_KEY)?;
    let gateway = BinanceGateway::connect(endpoints, credentials, config).await?;
    let mut stream = gateway.subscribe().await?;
    let mut tracker = OrderTracker::new(Utc::now() - TimeDelta::minutes(1));
    let orders = ["one", "two"];

    println!("1. Two limit orders");
    for name in orders {
        gateway.place(buy(name)?).await?;
        follow(&mut stream, &mut tracker, |e| matches!(e, GatewayEvent::Order(_))).await?;
    }

    println!("2. The line breaks; meanwhile one order fills and the other is canceled");
    venue.set_door(Door::Shut);
    venue.sever();
    venue.fill("one", Decimal::new(1, 3));
    venue.fill("one", Decimal::new(1, 3));
    venue.cancel("two");
    follow(&mut stream, &mut tracker, |e| matches!(e, GatewayEvent::Disconnected { .. })).await?;
    sleep(Duration::from_millis(300)).await;
    venue.set_door(Door::Open);
    follow(&mut stream, &mut tracker, |e| matches!(e, GatewayEvent::Reconnected { .. })).await?;
    println!("  what the events told:");
    show(&tracker, &orders)?;
    let recovered = tracker.reconcile(&gateway).await?;
    println!(
        "  after reconciliation ({} orders, {} fills were missing):",
        recovered.orders.len(),
        recovered.fills.len()
    );
    show(&tracker, &orders)?;

    println!("3. The venue accepts an order, but its answer never arrives");
    venue.fail_next("POST", "/order", Fault::Hang { processed: true });
    if let Err(error) = gateway.place(buy("three")?).await {
        println!("  place: {error}");
    }
    println!("  requests sent: {}", venue.seen("POST", "/order").len() - orders.len());
    println!("  query: {:?}", gateway.query(&ClientOrderId::new("three")?).await?);

    println!("4. An order book update gets lost");
    let config = BookConfig { backoff, ..BookConfig::default() };
    let feed = BookFeed::start(gateway.client().clone(), symbol, config);
    let mut book = feed.watch();
    while venue.depth_listeners("BTCUSDT") == 0 {
        sleep(Duration::from_millis(5)).await;
    }
    let change = |silent: bool, price: i64| {
        let (price, quantity) = (Decimal::new(price, 1), Decimal::ONE);
        if silent {
            venue.change_level_silently("BTCUSDT", true, price, quantity);
        } else {
            venue.change_level("BTCUSDT", true, price, quantity);
        }
    };
    change(false, 499_991);
    println!("  {}", best(book.wait_for(|s| matches!(s, BookState::Live(_))).await?.clone()));
    change(true, 499_995);
    change(false, 499_992);
    println!("  {}", best(book.wait_for(|s| matches!(s, BookState::Syncing(_))).await?.clone()));
    println!("  {}", best(book.wait_for(|s| matches!(s, BookState::Live(_))).await?.clone()));

    println!("5. The venue bans this address (HTTP 418)");
    let body = r#"{"code":-1003,"msg":"Way too much request weight used; IP banned."}"#.to_owned();
    venue.fail_next(
        "GET",
        "/openOrders",
        Fault::Refuse { status: 418, body, retry_after: Some(120) },
    );
    for _ in 0..2 {
        if let Err(error) = gateway.open_orders().await {
            println!("  open_orders: {error}");
        }
    }
    println!("  open_orders requests sent: {}", venue.seen("GET", "/openOrders").len() - 1);
    Ok(())
}

fn best(state: BookState) -> String {
    match state {
        BookState::Syncing(why) => format!("no valid book: {why}"),
        BookState::Live(view) => {
            let price = |levels: &[Level]| {
                levels.first().map_or("none".to_owned(), |l| l.price.normalize().to_string())
            };
            let (bid, ask) = (price(&view.bids), price(&view.asks));
            format!("book {} is live, best bid {bid}, best ask {ask}", view.last_update_id)
        }
    }
}
