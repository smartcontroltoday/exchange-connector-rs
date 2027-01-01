//! A run against the real Binance Spot Testnet (no real money). Needs keys, see `.env.example`.
//!
//! It touches only orders that it created itself, cancels them at the end, and prints
//! neither balances nor keys. With `-- soak 300` it only listens for 300 seconds instead.

mod relay;

use std::{env, error::Error, time::Duration};

use chrono::{TimeDelta, Utc};
use exchange_connector::{
    BinanceGateway, BookConfig, BookFeed, BookState, Credentials, CredentialsError, Endpoints,
    GatewayConfig, OrderTracker, RestClient,
    execution_gateway::{
        ClientOrderId, EventStream, ExchangeGateway, GatewayEvent, NewOrder, OrderKind,
        QueryOutcome, Side, Symbol, TimeInForce, VenueOrderStatus,
    },
};
use relay::Relay;
use rust_decimal::{Decimal, RoundingStrategy};
use tokio::time::{sleep, timeout};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const SYMBOL: &str = "BTCUSDT";

/// The documented names, or the names that the Binance page suggests to some users.
fn credentials() -> std::result::Result<Credentials, CredentialsError> {
    match Credentials::from_env() {
        Err(CredentialsError::Missing(_)) if env::var_os("APIKey").is_some() => {
            Credentials::from_env_names("APIKey", "SecretKey")
        }
        other => other,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    if env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt().with_max_level(tracing::Level::INFO).init();
    }
    let credentials = credentials()?;
    println!("key type: {:?}", credentials.key_type());

    let relay = Relay::start().await?;
    let endpoints = Endpoints::custom(
        "https://testnet.binance.vision",
        &format!("ws://{}", relay.address),
        "wss://stream.testnet.binance.vision",
    )?;
    let symbol = Symbol::new(SYMBOL)?;
    let config = GatewayConfig::new(vec![symbol.clone()]);
    let gateway = BinanceGateway::connect(endpoints, credentials, config).await?;
    let mut run = Run {
        gateway: gateway.clone(),
        symbol,
        prefix: format!("ecrs-{:08x}", fastrand::u32(..)),
        ids: Vec::new(),
    };
    let soak = env::args().skip_while(|arg| arg != "soak").nth(1).map(|s| s.parse()).transpose()?;
    let work = async {
        match soak {
            Some(seconds) => run.soak(Duration::from_secs(seconds)).await,
            None => run.all(&relay).await,
        }
    };
    let result = tokio::select! {
        result = work => result,
        _ = tokio::signal::ctrl_c() => Err("interrupted".into()),
    };
    // Always, also after an error.
    let left = run.cancel_everything().await;
    println!("own orders still open: {left:?}");
    result?;
    left?;
    println!("done");
    Ok(())
}

struct Run {
    gateway: BinanceGateway,
    symbol: Symbol,
    prefix: String,
    ids: Vec<ClientOrderId>,
}

impl Run {
    async fn all(&mut self, relay: &Relay) -> Result<()> {
        let account = self.gateway.client().account().await?;
        println!("account: type {}, can trade: {}", account.account_type, account.can_trade);
        println!("foreign open orders: {}", self.gateway.open_orders().await?.len());
        if !account.can_trade {
            return Err("this key may not trade".into());
        }
        println!("\n--- order book");
        compare_book(self.gateway.client(), &self.symbol).await?;

        let started = self.gateway.client().sync_clock().await?;
        let mut events = self.gateway.subscribe().await?;
        let mut tracker = OrderTracker::new(started);
        println!("\n--- a limit order far from the market");
        let id = self.far_order().await?;
        wait_for(&mut events, &mut tracker, &id, VenueOrderStatus::New).await?;
        match self.gateway.query(&id).await? {
            QueryOutcome::Found(report) => println!("query: {:?}", report.status),
            QueryOutcome::NotFound { .. } => println!("query: not found yet"),
        }
        println!("cancel: {:?}", self.gateway.cancel(&id).await?.status);
        wait_for(&mut events, &mut tracker, &id, VenueOrderStatus::Canceled).await?;

        println!("\n--- a marketable order");
        let id = self.marketable_order().await?;
        wait_for(&mut events, &mut tracker, &id, VenueOrderStatus::Filled).await?;
        let recovered = tracker.reconcile(&self.gateway).await?;
        println!("trade list adds {} fills to the events", recovered.fills.len());
        self.compare_fills(&tracker, &id, started).await?;

        println!("\n--- changes while the event stream is down");
        let canceled = self.far_order().await?;
        wait_for(&mut events, &mut tracker, &canceled, VenueOrderStatus::New).await?;
        relay.set_up(false);
        loop {
            let event = next(&mut events).await?;
            let down = matches!(event, GatewayEvent::Disconnected { .. });
            tracker.apply(event);
            if down {
                break;
            }
        }
        println!("event: Disconnected");
        self.gateway.cancel(&canceled).await?;
        let filled = self.marketable_order().await?;
        sleep(Duration::from_secs(2)).await;
        println!("known without reconciliation: {:?}", tracker.order(&canceled).map(|o| o.status));
        relay.set_up(true);
        loop {
            let event = next(&mut events).await?;
            let up = matches!(event, GatewayEvent::Reconnected { .. });
            tracker.apply(event);
            if up {
                break;
            }
        }
        println!("event: Reconnected");
        let recovered = tracker.reconcile(&self.gateway).await?;
        println!(
            "recovered: {} order changes, {} fills",
            recovered.orders.len(),
            recovered.fills.len()
        );
        if tracker.order(&canceled).map(|o| o.status) != Some(VenueOrderStatus::Canceled) {
            return Err("the missed cancel was not recovered".into());
        }
        println!("missed cancel: found");
        self.compare_fills(&tracker, &filled, started).await?;
        println!("missed fill: found");
        Ok(())
    }

    /// Listens without doing anything: do both connections survive the venue's pings?
    async fn soak(&self, time: Duration) -> Result<()> {
        let mut events = self.gateway.subscribe().await?;
        let client = self.gateway.client().clone();
        let feed = BookFeed::start(client, self.symbol.clone(), BookConfig::default());
        let mut state = feed.watch();
        let (mut updates, mut syncing, mut link) = (0_u64, 0_u64, 0_u64);
        let end = sleep(time);
        tokio::pin!(end);
        loop {
            tokio::select! {
                () = &mut end => break,
                changed = state.changed() => {
                    changed?;
                    match &*state.borrow_and_update() {
                        BookState::Live(_) => updates += 1,
                        BookState::Syncing(why) => {
                            syncing += 1;
                            println!("book: syncing, {why}");
                        }
                    }
                }
                event = events.recv() => match event.ok_or("the event stream ended")? {
                    GatewayEvent::Order(_) | GatewayEvent::Fill(_) => {}
                    other => {
                        link += 1;
                        println!("event: {other:?}");
                    }
                },
            }
        }
        println!(
            "{time:?}: {updates} book updates, {syncing} times without a book, {link} link events"
        );
        Ok(())
    }

    /// Books from the tracker against the order state at the venue.
    async fn compare_fills(
        &self,
        tracker: &OrderTracker,
        id: &ClientOrderId,
        since: chrono::DateTime<Utc>,
    ) -> Result<()> {
        let QueryOutcome::Found(report) = self.gateway.query(id).await? else {
            return Err("order not found".into());
        };
        let listed = self.gateway.trades_since(since).await?;
        let listed: Vec<_> = listed.iter().filter(|f| f.client_order_id == *id).collect();
        let booked = tracker.booked_quantity(id);
        println!("filled: {} (order), {booked} (booked)", report.filled_quantity);
        // Price, fee and time must be the same too, whether a fill came as event or by request.
        let equal = listed.len() == tracker.fills(id).count()
            && tracker.fills(id).all(|fill| listed.contains(&fill));
        println!("booked fills equal the trade list: {equal}");
        if report.filled_quantity != booked || booked.is_zero() || !equal {
            return Err("the fills differ".into());
        }
        Ok(())
    }

    async fn place(
        &mut self,
        kind: OrderKind,
        quantity: Decimal,
        tif: TimeInForce,
    ) -> Result<ClientOrderId> {
        let id = ClientOrderId::new(format!("{}-{}", self.prefix, self.ids.len() + 1))?;
        self.ids.push(id.clone());
        let order = NewOrder {
            client_order_id: id.clone(),
            symbol: self.symbol.clone(),
            side: Side::Buy,
            kind,
            quantity,
            time_in_force: tif,
            accept_before: Utc::now() + TimeDelta::seconds(5),
        };
        println!("place {id}: buy {quantity} {}, {kind:?}", self.symbol);
        println!("answer: {:?}", self.gateway.place(order).await?.status);
        Ok(id)
    }

    /// 40 % below the average price, inside the venue's price band.
    async fn far_order(&mut self) -> Result<ClientOrderId> {
        let average = self.gateway.client().average_price(&self.symbol).await?;
        let price = average * Decimal::new(6, 1);
        let rules = self.gateway.rules(&self.symbol).ok_or("no rules")?;
        let (low, _) = rules.price_band(Side::Buy, average).ok_or("no price band")?;
        if price <= low {
            return Err("the price band is narrower than expected".into());
        }
        self.limit(price, TimeInForce::Gtc).await
    }

    /// 1 % above the best ask, immediate or cancel.
    async fn marketable_order(&mut self) -> Result<ClientOrderId> {
        let book = self.gateway.client().depth(&self.symbol, 5).await?;
        let ask = book.asks.first().ok_or("empty book")?.price;
        self.limit(ask * Decimal::new(101, 2), TimeInForce::Ioc).await
    }

    /// The smallest quantity that the rules allow, plus a margin. Rounding is the caller's
    /// decision, so it happens here and not in the connector.
    async fn limit(&mut self, price: Decimal, tif: TimeInForce) -> Result<ClientOrderId> {
        let rules = self.gateway.rules(&self.symbol).ok_or("no rules")?;
        let (tick, step) =
            (rules.tick_size().ok_or("no tick")?, rules.step_size().ok_or("no step")?);
        let notional = rules.min_notional().unwrap_or(Decimal::TEN) * Decimal::new(15, 1);
        let price = (price / tick).round() * tick;
        let steps = notional / price / step;
        let quantity = steps.round_dp_with_strategy(0, RoundingStrategy::AwayFromZero) * step;
        self.place(OrderKind::Limit { price: price.normalize() }, quantity.normalize(), tif).await
    }

    /// Returns how many of this run's orders are open afterwards.
    async fn cancel_everything(&self) -> std::result::Result<usize, String> {
        let open = self.gateway.open_orders().await.map_err(|e| e.to_string())?;
        for order in open.iter().filter(|o| self.ids.contains(&o.client_order_id)) {
            println!(
                "clean up {}: {:?}",
                order.client_order_id,
                self.gateway.cancel(&order.client_order_id).await.map(|o| o.status)
            );
        }
        let open = self.gateway.open_orders().await.map_err(|e| e.to_string())?;
        Ok(open.iter().filter(|o| self.ids.contains(&o.client_order_id)).count())
    }
}

async fn next(events: &mut EventStream) -> Result<GatewayEvent> {
    Ok(timeout(Duration::from_secs(60), events.recv()).await?.ok_or("the event stream ended")?)
}

async fn wait_for(
    events: &mut EventStream,
    tracker: &mut OrderTracker,
    id: &ClientOrderId,
    status: VenueOrderStatus,
) -> Result<()> {
    loop {
        let event = next(events).await?;
        let reached = match &event {
            GatewayEvent::Order(report) if report.client_order_id == *id => {
                println!("event: order {:?}, filled {}", report.status, report.filled_quantity);
                if !report.status.is_live() && report.status != status {
                    return Err(format!("the order ended as {:?}", report.status).into());
                }
                report.status == status
            }
            GatewayEvent::Fill(fill) if fill.client_order_id == *id => {
                println!("event: fill {} at {}", fill.quantity, fill.price);
                false
            }
            _ => false,
        };
        tracker.apply(event);
        if reached {
            return Ok(());
        }
    }
}

/// Compares the local book with REST snapshots until both show the same update id.
async fn compare_book(client: &RestClient, symbol: &Symbol) -> Result<()> {
    let config = BookConfig { view_levels: 20, ..BookConfig::default() };
    let feed = BookFeed::start(client.clone(), symbol.clone(), config);
    let mut state = feed.watch();
    timeout(Duration::from_secs(30), state.wait_for(|s| matches!(s, BookState::Live(_)))).await??;
    println!("live");
    for attempt in 1..=60 {
        let snapshot = client.depth(symbol, 20).await?;
        let id = snapshot.last_update_id;
        let reached = state.wait_for(|s| matches!(s, BookState::Live(v) if v.last_update_id >= id));
        let BookState::Live(view) = timeout(Duration::from_secs(10), reached).await??.clone()
        else {
            continue;
        };
        if view.last_update_id == id {
            let equal = view.bids == snapshot.bids && view.asks == snapshot.asks;
            println!(
                "update {id}: 20 levels per side equal to a REST snapshot: {equal} (attempt {attempt})"
            );
            return if equal { Ok(()) } else { Err("the books differ".into()) };
        }
        sleep(Duration::from_millis(200)).await;
    }
    println!("no snapshot with the same update id, nothing compared");
    Ok(())
}
