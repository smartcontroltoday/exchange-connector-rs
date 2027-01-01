//! [`ExchangeGateway`] for the Binance Spot Testnet.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    hash::Hash,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use chrono::{DateTime, Utc};
use execution_gateway::{
    CancelError, ClientOrderId, EventStream, ExchangeGateway, Fill, GatewayEvent, NewOrder,
    OrderReport, PlaceError, QueryError, QueryOutcome, SubscribeError, Symbol, event_channel,
};
use thiserror::Error;
use tokio::time::sleep;
use tracing::{debug, info, warn};

use crate::{
    auth::Credentials,
    endpoints::Endpoints,
    events::{EventSink, ReaderGone},
    filters::SymbolRules,
    limits::LimitError,
    models::{RestTrade, time},
    rest::{OrderRef, RestClient, RestError, TradePage},
    ws::{
        Backoff, BackoffPolicy, WsError,
        user::{UserEvent, UserStream},
    },
};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
/// Up to this age, trades are searched in windows of 24 hours; each costs a request.
const MAX_WINDOWS: i64 = 7;
const PAGE: usize = 1000;
/// Orders remembered for the translation between ids. Older ones are looked up again.
const REMEMBERED: usize = 100_000;

/// Settings of a [`BinanceGateway`].
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    /// The symbols this gateway trades. After a restart an order is searched on all of them,
    /// and `trades_since` covers exactly these.
    pub symbols: Vec<Symbol>,
    /// Time for one REST request. The venue itself gives up after 10 seconds.
    pub request_timeout: Duration,
    /// Capacity of the event stream.
    pub event_capacity: usize,
    /// Waits between attempts to restore the event stream.
    pub backoff: BackoffPolicy,
    /// **An assumption, not a documented guarantee.** How long after the venue accepted an order
    /// a query may still answer "no such order".
    ///
    /// With `None`, the default, `query` never claims that "not found" is conclusive, and
    /// the engine stops such an order until a human has looked at it. With a value, orders
    /// accepted earlier than that before the query are claimed to be visible.
    pub assumed_visibility_lag: Option<Duration>,
}

impl GatewayConfig {
    /// Defaults for the given symbols.
    #[must_use]
    pub fn new(symbols: Vec<Symbol>) -> Self {
        Self {
            symbols,
            request_timeout: Duration::from_secs(11),
            event_capacity: 1024,
            backoff: BackoffPolicy::default(),
            assumed_visibility_lag: None,
        }
    }
}

/// The gateway could not start.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConnectError {
    /// No symbols, or one that the venue did not describe.
    #[error("configuration: {0}")]
    Config(String),
    /// A request failed.
    #[error(transparent)]
    Rest(#[from] RestError),
}

/// A map that forgets its oldest entries.
#[derive(Debug)]
struct Recent<K, V> {
    map: HashMap<K, V>,
    order: VecDeque<K>,
}

impl<K: Clone + Eq + Hash, V> Recent<K, V> {
    fn new() -> Self {
        Self { map: HashMap::new(), order: VecDeque::new() }
    }

    fn insert(&mut self, key: K, value: V) {
        if self.map.insert(key.clone(), value).is_none() {
            self.order.push_back(key);
            if self.order.len() > REMEMBERED
                && let Some(oldest) = self.order.pop_front()
            {
                self.map.remove(&oldest);
            }
        }
    }
}

/// What the gateway knows about ids. The trait names orders by client id only, the venue
/// needs the symbol as well, and its trade list names orders by venue id only.
#[derive(Debug)]
struct Ids {
    symbols: Recent<ClientOrderId, Symbol>,
    clients: Recent<(Symbol, String), ClientOrderId>,
}

#[derive(Debug)]
struct Inner {
    client: RestClient,
    config: GatewayConfig,
    rules: Mutex<BTreeMap<Symbol, SymbolRules>>,
    ids: Mutex<Ids>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Connection to one Spot Testnet account. Cheap to clone.
#[derive(Debug, Clone)]
pub struct BinanceGateway {
    inner: Arc<Inner>,
}

impl BinanceGateway {
    /// Reads the venue clock and the trading rules.
    ///
    /// # Errors
    /// Fails if the venue cannot be reached or does not know a symbol.
    pub async fn connect(
        endpoints: Endpoints,
        credentials: Credentials,
        config: GatewayConfig,
    ) -> Result<Self, ConnectError> {
        if config.symbols.is_empty() {
            return Err(ConnectError::Config("at least one symbol is needed".into()));
        }
        if config.event_capacity == 0 {
            return Err(ConnectError::Config("event_capacity must be positive".into()));
        }
        let client = RestClient::new(endpoints, credentials, config.request_timeout);
        client.sync_clock().await?;
        let ids = Ids { symbols: Recent::new(), clients: Recent::new() };
        let gateway = Self {
            inner: Arc::new(Inner {
                client,
                config,
                rules: Mutex::new(BTreeMap::new()),
                ids: Mutex::new(ids),
            }),
        };
        gateway.refresh_rules().await?;
        Ok(gateway)
    }

    /// Reads the trading rules again. The venue can change them at any time.
    ///
    /// # Errors
    /// Fails if the venue cannot be reached or does not describe every symbol.
    pub async fn refresh_rules(&self) -> Result<(), ConnectError> {
        let symbols = &self.inner.config.symbols;
        let found = self.inner.client.symbol_rules(symbols).await?;
        let mut rules = BTreeMap::new();
        for symbol in symbols {
            let rule = found.iter().find(|r| r.symbol == symbol.as_str()).ok_or_else(|| {
                ConnectError::Config(format!("the venue did not describe {symbol}"))
            })?;
            rules.insert(symbol.clone(), rule.clone());
        }
        *lock(&self.inner.rules) = rules;
        Ok(())
    }

    /// The REST client with the same clock and rate limits.
    #[must_use]
    pub fn client(&self) -> &RestClient {
        &self.inner.client
    }

    /// The trading rules of a configured symbol.
    #[must_use]
    pub fn rules(&self, symbol: &Symbol) -> Option<SymbolRules> {
        lock(&self.inner.rules).get(symbol).cloned()
    }
}

impl Inner {
    fn remember(&self, report: &OrderReport) {
        let mut ids = lock(&self.ids);
        ids.symbols.insert(report.client_order_id.clone(), report.symbol.clone());
        let key = (report.symbol.clone(), report.venue_order_id.to_string());
        ids.clients.insert(key, report.client_order_id.clone());
    }

    fn symbol_of(&self, id: &ClientOrderId) -> Option<Symbol> {
        lock(&self.ids).symbols.map.get(id).cloned()
    }

    /// Looks for an order on its symbol, or on every configured symbol if that is not
    /// known. `None` only if all of them answered "no such order".
    async fn find(&self, id: &ClientOrderId) -> Result<Option<OrderReport>, RestError> {
        let symbols = match self.symbol_of(id) {
            Some(symbol) => vec![symbol],
            None => self.config.symbols.clone(),
        };
        for symbol in &symbols {
            match self.client.query_order(symbol, OrderRef::Client(id)).await {
                Ok(report) if report.client_order_id == *id => {
                    self.remember(&report);
                    return Ok(Some(report));
                }
                Ok(report) => {
                    return Err(RestError::Unknown(format!(
                        "query for {id} returned {}",
                        report.client_order_id
                    )));
                }
                Err(error) if error.is_no_such_order() => {}
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    /// Everything since `since_ms`, oldest first. Any failure fails the whole call.
    async fn trades(&self, symbol: &Symbol, since_ms: i64) -> Result<Vec<RestTrade>, RestError> {
        let now = self.client.shared.clock.now_ms().unwrap_or(since_ms);
        // The venue accepts a start time only together with a window of 24 hours, but
        // an id without limits. So: find the first page by time, continue by id.
        let mut page = Vec::new();
        if now - since_ms > MAX_WINDOWS * DAY_MS {
            page = self.client.my_trades(symbol, TradePage::FromId(0), PAGE).await?;
        } else {
            let mut start_ms = since_ms;
            while page.is_empty() && start_ms <= now {
                let window = TradePage::Window { start_ms, end_ms: start_ms + DAY_MS - 1 };
                page = self.client.my_trades(symbol, window, PAGE).await?;
                start_ms += DAY_MS;
            }
        }
        let mut trades: Vec<RestTrade> = Vec::new();
        while let Some(last) = page.iter().map(|t| t.id).max() {
            if trades.last().is_some_and(|t| t.id >= last) {
                return Err(RestError::Unknown("trade pages do not advance".into()));
            }
            trades.append(&mut page);
            page = self.client.my_trades(symbol, TradePage::FromId(last + 1), PAGE).await?;
        }
        trades.retain(|trade| trade.time >= since_ms);
        Ok(trades)
    }

    async fn client_id(&self, symbol: &Symbol, order: i64) -> Result<ClientOrderId, RestError> {
        let known = lock(&self.ids).clients.map.get(&(symbol.clone(), order.to_string())).cloned();
        if let Some(id) = known {
            return Ok(id);
        }
        let report = self.client.query_order(symbol, OrderRef::Venue(order)).await?;
        self.remember(&report);
        Ok(report.client_order_id)
    }

    /// Passes events on until the connection or the reader is gone.
    async fn forward(
        &self,
        stream: &mut UserStream,
        sink: &mut EventSink,
    ) -> Result<WsError, ReaderGone> {
        loop {
            let event = tokio::select! {
                event = stream.next() => event,
                () = sink.room(), if sink.has_waiting() => {
                    sink.flush()?;
                    continue;
                }
                () = sink.reader_gone() => return Err(ReaderGone),
            };
            match event {
                Ok(UserEvent::Execution(report)) => match report.translate() {
                    Ok((report, fill)) => {
                        self.remember(&report);
                        if let Some(fill) = fill {
                            sink.push(GatewayEvent::Fill(fill))?;
                        }
                        sink.push(GatewayEvent::Order(report))?;
                    }
                    Err(error) => sink.push(gap(error.to_string()))?,
                },
                Ok(UserEvent::Unreadable(reason)) => sink.push(gap(reason))?,
                // The gateway contract has no balances. Not logged with amounts.
                Ok(UserEvent::Account(balances)) => {
                    debug!(assets = balances.len(), "balances changed")
                }
                Err(error) => return Ok(error),
            }
        }
    }

    /// Keeps the event stream alive. Ends when the reader is gone or when trying again
    /// is pointless; the reader then sees the end of the stream.
    async fn run_events(
        self: Arc<Self>,
        stream: UserStream,
        mut sink: EventSink,
    ) -> Result<(), ReaderGone> {
        let mut stream = stream;
        let mut backoff = Backoff::new(self.config.backoff);
        loop {
            backoff.works();
            let error = self.forward(&mut stream, &mut sink).await?;
            warn!(%error, "user data stream lost");
            sink.push(GatewayEvent::Disconnected { at: Utc::now(), reason: error.to_string() })?;
            stream = loop {
                let wait = backoff.next();
                tokio::select! {
                    () = sleep(wait) => {}
                    () = sink.reader_gone() => return Err(ReaderGone),
                }
                sink.flush()?;
                match UserStream::open(&self.client).await {
                    Ok(stream) => break stream,
                    Err(error) if error.is_final() => {
                        warn!(%error, "user data stream stopped");
                        return Ok(());
                    }
                    Err(error) => warn!(%error, "reconnecting failed"),
                }
            };
            info!("user data stream is live again");
            sink.push(GatewayEvent::Reconnected { at: Utc::now() })?;
        }
    }
}

fn gap(reason: String) -> GatewayEvent {
    warn!(reason, "gap in the user data stream");
    GatewayEvent::GapDetected { at: Utc::now(), reason }
}

fn query_error(error: &RestError) -> QueryError {
    let reason = error.reason();
    match error {
        RestError::Refused { status: 403 | 429, .. } => QueryError::Unavailable { reason },
        RestError::Refused { .. } | RestError::Limited(LimitError::Halted) => {
            QueryError::Refused { reason }
        }
        _ => QueryError::Unavailable { reason },
    }
}

impl ExchangeGateway for BinanceGateway {
    async fn place(&self, order: NewOrder) -> Result<OrderReport, PlaceError> {
        let inner = &self.inner;
        let not_sent = |reason: String| PlaceError::NotSent { reason };
        let checked = match lock(&inner.rules).get(&order.symbol) {
            Some(rules) => rules.check(&order).map_err(|e| e.to_string()),
            None => Err(format!("{} is not a configured symbol", order.symbol)),
        };
        checked.map_err(not_sent)?;
        // Before sending: a cancel or query may come while the answer is still on its way.
        lock(&inner.ids).symbols.insert(order.client_order_id.clone(), order.symbol.clone());
        match inner.client.place_order(&order).await {
            Ok(report) => {
                inner.remember(&report);
                Ok(report)
            }
            Err(error) => {
                let reason = error.reason();
                Err(match error {
                    RestError::NotSent(_) | RestError::Limited(_) => PlaceError::NotSent { reason },
                    RestError::Refused { .. } => PlaceError::Rejected { reason },
                    RestError::Unknown(_) => PlaceError::OutcomeUnknown { reason },
                })
            }
        }
    }

    async fn cancel(&self, client_order_id: &ClientOrderId) -> Result<OrderReport, CancelError> {
        let inner = &self.inner;
        let symbol = match inner.symbol_of(client_order_id) {
            Some(symbol) => symbol,
            None => match inner.find(client_order_id).await {
                Ok(Some(report)) => report.symbol,
                Ok(None) => {
                    let reason = "no configured symbol has this order".to_owned();
                    return Err(CancelError::Rejected { reason });
                }
                Err(error) => {
                    let reason = format!("looking for the symbol: {}", error.reason());
                    return Err(CancelError::NotSent { reason });
                }
            },
        };
        match inner.client.cancel_order(&symbol, client_order_id).await {
            Ok(report) => {
                inner.remember(&report);
                Ok(report)
            }
            Err(error) => {
                let reason = error.reason();
                Err(match error {
                    RestError::NotSent(_) | RestError::Limited(_) => {
                        CancelError::NotSent { reason }
                    }
                    RestError::Refused { .. } => CancelError::Rejected { reason },
                    RestError::Unknown(_) => CancelError::OutcomeUnknown { reason },
                })
            }
        }
    }

    async fn query(&self, client_order_id: &ClientOrderId) -> Result<QueryOutcome, QueryError> {
        let inner = &self.inner;
        // Before the request, and the lowest possible value: the claim must hold for the
        // moment at which the venue looked.
        inner.client.ensure_clock().await.map_err(|e| query_error(&e))?;
        let asked_at = inner.client.shared.clock.lowest_now_ms();
        match inner.find(client_order_id).await {
            Ok(Some(report)) => Ok(QueryOutcome::Found(report)),
            Ok(None) => {
                let lag = inner.config.assumed_visibility_lag;
                let complete_up_to = asked_at
                    .zip(lag.and_then(|lag| i64::try_from(lag.as_millis()).ok()))
                    .and_then(|(now, lag)| time(now - lag).ok());
                Ok(QueryOutcome::NotFound { complete_up_to })
            }
            Err(error) => Err(query_error(&error)),
        }
    }

    async fn open_orders(&self) -> Result<Vec<OrderReport>, QueryError> {
        let orders = self.inner.client.open_orders().await.map_err(|e| query_error(&e))?;
        for report in &orders {
            self.inner.remember(report);
        }
        Ok(orders)
    }

    async fn trades_since(&self, since: DateTime<Utc>) -> Result<Vec<Fill>, QueryError> {
        let inner = &self.inner;
        let since_ms = since.timestamp_millis().max(0);
        inner.client.ensure_clock().await.map_err(|e| query_error(&e))?;
        let mut fills = Vec::new();
        for symbol in &inner.config.symbols {
            let trades = inner.trades(symbol, since_ms).await.map_err(|e| query_error(&e))?;
            for trade in trades {
                let id = inner.client_id(symbol, trade.order_id).await;
                let id = id.map_err(|e| query_error(&e))?;
                fills.push(trade.fill(id).map_err(|e| query_error(&e.into()))?);
            }
        }
        fills.sort_by_key(|fill| fill.at);
        Ok(fills)
    }

    async fn subscribe(&self) -> Result<EventStream, SubscribeError> {
        let stream = UserStream::open(&self.inner.client)
            .await
            .map_err(|error| SubscribeError { reason: error.to_string() })?;
        let (sender, events) = event_channel(self.inner.config.event_capacity);
        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            if inner.run_events(stream, EventSink::new(sender)).await.is_err() {
                debug!("event reader is gone, closing the user data stream");
            }
        });
        Ok(events)
    }
}
