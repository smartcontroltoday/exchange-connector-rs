use std::{
    collections::{BTreeMap, VecDeque},
    time::{SystemTime, UNIX_EPOCH},
};

use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;

use crate::{EventFault, Levels};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Debug)]
pub(crate) struct Listener {
    /// The symbol of a depth stream; `None` for user data.
    pub(crate) symbol: Option<String>,
    /// Dropping the sender breaks the connection.
    pub(crate) sender: UnboundedSender<String>,
}

#[derive(Debug, Clone)]
struct Order {
    id: i64,
    client_id: String,
    symbol: String,
    side: String,
    kind: String,
    time_in_force: String,
    price: Decimal,
    quantity: Decimal,
    filled: Decimal,
    quote: Decimal,
    status: &'static str,
    time: i64,
}

impl Order {
    fn is_live(&self) -> bool {
        matches!(self.status, "NEW" | "PARTIALLY_FILLED")
    }

    fn json(&self) -> Value {
        json!({
            "symbol": self.symbol, "orderId": self.id, "orderListId": -1,
            "clientOrderId": self.client_id, "price": text(self.price),
            "origQty": text(self.quantity), "executedQty": text(self.filled),
            "cummulativeQuoteQty": text(self.quote), "status": self.status,
            "timeInForce": self.time_in_force, "type": self.kind, "side": self.side,
        })
    }

    fn with_time(&self, names: &[&str]) -> Value {
        let mut value = self.json();
        for name in names {
            value[*name] = self.time.into();
        }
        value
    }
}

#[derive(Debug, Clone)]
struct Trade {
    id: i64,
    order: i64,
    symbol: String,
    price: Decimal,
    quantity: Decimal,
    commission: Decimal,
    commission_asset: String,
    is_buyer: bool,
    time: i64,
}

#[derive(Debug, Default)]
struct Book {
    id: u64,
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

/// An error answer: HTTP status, code, message.
pub(crate) type Refusal = (u16, i64, String);
type Params = [(String, String)];

#[derive(Debug)]
pub(crate) struct Venue {
    pub(crate) clock_offset: i64,
    pub(crate) weight_limit: u32,
    pub(crate) used_weight: u32,
    pub(crate) hidden_queries: u32,
    pub(crate) old_snapshots: u32,
    pub(crate) event_faults: VecDeque<EventFault>,
    held_event: Option<String>,
    orders: Vec<Order>,
    trades: Vec<Trade>,
    books: BTreeMap<String, Book>,
    pub(crate) listeners: Vec<Listener>,
}

impl Default for Venue {
    fn default() -> Self {
        let mut venue = Self {
            clock_offset: 0,
            weight_limit: 6000,
            used_weight: 1,
            hidden_queries: 0,
            old_snapshots: 0,
            event_faults: VecDeque::new(),
            held_event: None,
            orders: Vec::new(),
            trades: Vec::new(),
            books: BTreeMap::new(),
            listeners: Vec::new(),
        };
        for (symbol, middle) in [("BTCUSDT", 50_000), ("ETHUSDT", 2_000)] {
            let mut book = Book { id: 1000, ..Book::default() };
            for step in 1..=50 {
                book.bids.insert((middle - step).into(), Decimal::from(step));
                book.asks.insert((middle + step).into(), Decimal::from(step));
            }
            venue.books.insert(symbol.into(), book);
        }
        venue
    }
}

fn text(value: Decimal) -> String {
    format!("{value:.8}")
}

fn refuse<T>(code: i64, message: impl Into<String>) -> Result<T, Refusal> {
    Err((400, code, message.into()))
}

fn param<'a>(params: &'a Params, name: &str) -> Option<&'a str> {
    params.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
}

fn need<'a>(params: &'a Params, name: &str) -> Result<&'a str, Refusal> {
    match param(params, name) {
        Some(value) if !value.is_empty() => Ok(value),
        _ => refuse(
            -1102,
            format!("Mandatory parameter '{name}' was not sent, was empty/null, or malformed."),
        ),
    }
}

fn number<T: std::str::FromStr>(params: &Params, name: &str) -> Result<Option<T>, Refusal> {
    match param(params, name).map(str::parse) {
        None => Ok(None),
        Some(Ok(value)) => Ok(Some(value)),
        Some(Err(_)) => refuse(-1100, format!("Illegal characters found in parameter '{name}'.")),
    }
}

impl Venue {
    pub(crate) fn now(&self) -> i64 {
        let local = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        i64::try_from(local.as_millis()).unwrap_or(i64::MAX) + self.clock_offset
    }

    fn book_of(&self, symbol: &str) -> Result<&Book, Refusal> {
        self.books.get(symbol).map_or_else(|| refuse(-1121, "Invalid symbol."), Ok)
    }

    pub(crate) fn exchange_info(&self, params: &Params) -> Result<Value, Refusal> {
        let wanted: Vec<String> =
            serde_json::from_str(need(params, "symbols")?).or_else(|_| refuse(-1100, "symbols"))?;
        let mut symbols = Vec::new();
        for name in wanted {
            self.book_of(&name)?;
            symbols.push(json!({
                "symbol": name, "status": "TRADING",
                "filters": [
                    {"filterType": "PRICE_FILTER", "minPrice": "0.01000000",
                     "maxPrice": "1000000.00000000", "tickSize": "0.01000000"},
                    {"filterType": "LOT_SIZE", "minQty": "0.00001000",
                     "maxQty": "9000.00000000", "stepSize": "0.00001000"},
                    {"filterType": "MARKET_LOT_SIZE", "minQty": "0.00000000",
                     "maxQty": "100.00000000", "stepSize": "0.00000000"},
                    {"filterType": "PERCENT_PRICE_BY_SIDE", "bidMultiplierUp": "1.2",
                     "bidMultiplierDown": "0.5", "askMultiplierUp": "2",
                     "askMultiplierDown": "0.8", "avgPriceMins": 5},
                    {"filterType": "NOTIONAL", "minNotional": "5.00000000",
                     "applyMinToMarket": true, "maxNotional": "9000000.00000000",
                     "applyMaxToMarket": false, "avgPriceMins": 5},
                    {"filterType": "MAX_NUM_ORDERS", "maxNumOrders": 200}
                ]
            }));
        }
        Ok(json!({
            "timezone": "UTC", "serverTime": self.now(),
            "rateLimits": [
                {"rateLimitType": "REQUEST_WEIGHT", "interval": "MINUTE", "intervalNum": 1,
                 "limit": self.weight_limit},
                {"rateLimitType": "ORDERS", "interval": "SECOND", "intervalNum": 10, "limit": 50}
            ],
            "exchangeFilters": [], "symbols": symbols
        }))
    }

    pub(crate) fn average_price(&self, params: &Params) -> Result<Value, Refusal> {
        let (bid, ask) = self.best(need(params, "symbol")?)?;
        Ok(json!({"mins": 5, "price": text((bid + ask) / Decimal::TWO), "closeTime": self.now()}))
    }

    fn best(&self, symbol: &str) -> Result<(Decimal, Decimal), Refusal> {
        let book = self.book_of(symbol)?;
        match (book.bids.keys().next_back(), book.asks.keys().next()) {
            (Some(bid), Some(ask)) => Ok((*bid, *ask)),
            _ => refuse(-1112, "No orders on book for symbol."),
        }
    }

    pub(crate) fn account(&self) -> Value {
        json!({
            "canTrade": true, "accountType": "SPOT", "updateTime": self.now(),
            "balances": [{"asset": "USDT", "free": "100000.00000000", "locked": "0.00000000"}]
        })
    }

    pub(crate) fn place(&mut self, params: &Params) -> Result<Value, Refusal> {
        let symbol = need(params, "symbol")?.to_owned();
        let (bid, ask) = self.best(&symbol)?;
        let side = need(params, "side")?.to_owned();
        let kind = need(params, "type")?.to_owned();
        let client_id = need(params, "newClientOrderId")?.to_owned();
        let quantity: Decimal = number(params, "quantity")?.unwrap_or_default();
        let limit: Option<Decimal> = number(params, "price")?;
        let is_buyer = side == "BUY";
        let touch = if is_buyer { ask } else { bid };
        let (price, time_in_force) = match kind.as_str() {
            "MARKET" => (touch, "GTC".to_owned()),
            "LIMIT" => {
                let price = limit.ok_or((400, -1102, "price".to_owned()))?;
                (price, need(params, "timeInForce")?.to_owned())
            }
            _ => return refuse(-1116, "Invalid orderType."),
        };
        if !(price * Decimal::ONE_HUNDRED).is_integer() {
            return refuse(-1013, "Filter failure: PRICE_FILTER");
        }
        if quantity <= Decimal::ZERO || !(quantity * Decimal::from(100_000)).is_integer() {
            return refuse(-1013, "Filter failure: LOT_SIZE");
        }
        if price * quantity < Decimal::from(5) {
            return refuse(-1013, "Filter failure: NOTIONAL");
        }
        if price * quantity > Decimal::from(100_000) {
            return refuse(-2010, "Account has insufficient balance for requested action.");
        }
        if self.orders.iter().any(|o| o.is_live() && o.client_id == client_id) {
            return refuse(-2010, "Duplicate order sent.");
        }
        let marketable = if is_buyer { price >= ask } else { price <= bid };
        let index = self.orders.len();
        let now = self.now();
        self.orders.push(Order {
            id: i64::try_from(index).unwrap_or(i64::MAX) + 1,
            client_id,
            symbol,
            side,
            kind,
            time_in_force: time_in_force.clone(),
            price: limit.unwrap_or_default(),
            quantity,
            filled: Decimal::ZERO,
            quote: Decimal::ZERO,
            status: "NEW",
            time: now,
        });
        self.report(index, "NEW", None, "");
        if marketable {
            self.execute(index, quantity, touch);
        } else if time_in_force != "GTC" {
            self.orders[index].status = "EXPIRED";
            self.report(index, "EXPIRED", None, "");
        }
        Ok(self.orders[index].with_time(&["transactTime", "workingTime"]))
    }

    fn execute(&mut self, index: usize, quantity: Decimal, price: Decimal) {
        let now = self.now();
        let order = &mut self.orders[index];
        order.filled += quantity;
        order.quote += quantity * price;
        order.time = now;
        order.status = if order.filled == order.quantity { "FILLED" } else { "PARTIALLY_FILLED" };
        let is_buyer = order.side == "BUY";
        let rate = Decimal::new(1, 3);
        let (commission, asset) = if is_buyer {
            (quantity * rate, order.symbol.trim_end_matches("USDT").to_owned())
        } else {
            (quantity * price * rate, "USDT".to_owned())
        };
        let trade = Trade {
            id: self.trades.last().map_or(1, |t| t.id + 1),
            order: order.id,
            symbol: order.symbol.clone(),
            price,
            quantity,
            commission: commission.round_dp(8),
            commission_asset: asset,
            is_buyer,
            time: now,
        };
        self.trades.push(trade.clone());
        self.report(index, "TRADE", Some(&trade), "");
    }

    fn live(&self, client_id: &str) -> Option<usize> {
        self.orders.iter().rposition(|o| o.is_live() && o.client_id == client_id)
    }

    pub(crate) fn fill(&mut self, client_id: &str, quantity: Decimal) {
        let index = self.live(client_id).expect("a live order");
        let order = &self.orders[index];
        assert!(order.filled + quantity <= order.quantity, "not enough quantity left");
        self.execute(index, quantity, order.price);
    }

    pub(crate) fn cancel_by_venue(&mut self, client_id: &str) {
        let index = self.live(client_id).expect("a live order");
        self.finish_cancel(index, "");
    }

    /// `C` carries the original id only if a request canceled the order.
    fn finish_cancel(&mut self, index: usize, cancel_id: &str) {
        let now = self.now();
        self.orders[index].status = "CANCELED";
        self.orders[index].time = now;
        self.report(index, "CANCELED", None, cancel_id);
    }

    pub(crate) fn cancel(&mut self, params: &Params) -> Result<Value, Refusal> {
        let symbol = need(params, "symbol")?;
        let id = need(params, "origClientOrderId")?;
        self.book_of(symbol)?;
        let Some(index) = self.live(id).filter(|&i| self.orders[i].symbol == symbol) else {
            return refuse(-2011, "Unknown order sent.");
        };
        let cancel_id = format!("cancel-{}", self.orders[index].id);
        self.finish_cancel(index, &cancel_id);
        let order = &self.orders[index];
        let mut value = order.with_time(&["transactTime"]);
        value["origClientOrderId"] = order.client_id.clone().into();
        value["clientOrderId"] = cancel_id.into();
        Ok(value)
    }

    pub(crate) fn query(&mut self, params: &Params) -> Result<Value, Refusal> {
        let symbol = need(params, "symbol")?;
        self.book_of(symbol)?;
        let id: Option<i64> = number(params, "orderId")?;
        let client_id = param(params, "origClientOrderId");
        if self.hidden_queries > 0 {
            self.hidden_queries -= 1;
            return refuse(-2013, "Order does not exist.");
        }
        let found = self.orders.iter().rev().find(|o| {
            o.symbol == symbol && (Some(o.id) == id || Some(o.client_id.as_str()) == client_id)
        });
        match found {
            Some(order) => Ok(order.with_time(&["time", "updateTime"])),
            None => refuse(-2013, "Order does not exist."),
        }
    }

    pub(crate) fn open_orders(&self) -> Value {
        let live = self.orders.iter().filter(|o| o.is_live());
        live.map(|o| o.with_time(&["time", "updateTime"])).collect()
    }

    /// Enforces the documented combinations and the 24 hour limit.
    pub(crate) fn trades(&self, params: &Params) -> Result<Value, Refusal> {
        let symbol = need(params, "symbol")?;
        self.book_of(symbol)?;
        let start: Option<i64> = number(params, "startTime")?;
        let end: Option<i64> = number(params, "endTime")?;
        let from: Option<i64> = number(params, "fromId")?;
        let limit: usize = number(params, "limit")?.unwrap_or(500);
        if from.is_some() && (start.is_some() || end.is_some()) {
            return refuse(-1128, "Combination of optional parameters invalid.");
        }
        if let (Some(start), Some(end)) = (start, end)
            && end - start > DAY_MS
        {
            return refuse(-1127, "More than 24 hours between startTime and endTime.");
        }
        let all: Vec<&Trade> = self
            .trades
            .iter()
            .filter(|t| t.symbol == symbol && from.is_none_or(|from| t.id >= from))
            .filter(|t| start.is_none_or(|s| t.time >= s) && end.is_none_or(|e| t.time <= e))
            .collect();
        let limit = limit.min(1000);
        let skip =
            if start.is_none() && from.is_none() { all.len().saturating_sub(limit) } else { 0 };
        let page = all.into_iter().skip(skip).take(limit);
        Ok(page
            .map(|t| {
                json!({
                    "symbol": t.symbol, "id": t.id, "orderId": t.order, "orderListId": -1,
                    "price": text(t.price), "qty": text(t.quantity),
                    "quoteQty": text(t.price * t.quantity), "commission": text(t.commission),
                    "commissionAsset": t.commission_asset, "time": t.time,
                    "isBuyer": t.is_buyer, "isMaker": false, "isBestMatch": true
                })
            })
            .collect())
    }

    pub(crate) fn add_history(&mut self, symbol: &str, count: u32, step_ms: i64, age_ms: i64) {
        let end = self.now() - age_ms;
        let id = i64::try_from(self.orders.len()).unwrap_or(i64::MAX) + 1;
        let quantity = Decimal::new(1, 5) * Decimal::from(count);
        self.orders.push(Order {
            id,
            client_id: format!("history-{id}"),
            symbol: symbol.into(),
            side: "BUY".into(),
            kind: "LIMIT".into(),
            time_in_force: "GTC".into(),
            price: Decimal::from(100),
            quantity,
            filled: quantity,
            quote: quantity * Decimal::from(100),
            status: "FILLED",
            time: end,
        });
        for n in 1..=count {
            self.trades.push(Trade {
                id: self.trades.last().map_or(1, |t| t.id + 1),
                order: id,
                symbol: symbol.into(),
                price: Decimal::from(100),
                quantity: Decimal::new(1, 5),
                commission: Decimal::ZERO,
                commission_asset: "USDT".into(),
                is_buyer: true,
                time: end - step_ms * i64::from(count - n),
            });
        }
    }

    pub(crate) fn status(&self, client_id: &str) -> Option<&'static str> {
        self.orders.iter().rev().find(|o| o.client_id == client_id).map(|o| o.status)
    }

    pub(crate) fn order_count(&self) -> usize {
        self.orders.len()
    }

    /// Sends an `executionReport`.
    fn report(&mut self, index: usize, execution: &str, trade: Option<&Trade>, cancel_id: &str) {
        let order = &self.orders[index];
        let (id, original) = if cancel_id.is_empty() {
            (order.client_id.as_str(), "")
        } else {
            (cancel_id, order.client_id.as_str())
        };
        let event = json!({"subscriptionId": 0, "event": {
            "e": "executionReport", "E": self.now(), "s": order.symbol, "c": id, "S": order.side,
            "o": order.kind, "f": order.time_in_force, "q": text(order.quantity),
            "p": text(order.price), "C": original, "x": execution, "X": order.status,
            "r": "NONE", "i": order.id, "z": text(order.filled), "T": order.time,
            "l": text(trade.map_or(Decimal::ZERO, |t| t.quantity)),
            "L": text(trade.map_or(Decimal::ZERO, |t| t.price)),
            "n": trade.map_or("0".to_owned(), |t| text(t.commission)),
            "N": trade.map(|t| t.commission_asset.clone()),
            "t": trade.map_or(-1, |t| t.id)
        }})
        .to_string();
        let mut send = Vec::new();
        match self.event_faults.pop_front() {
            None => send.push(event),
            Some(EventFault::Lose) => {}
            Some(EventFault::Repeat) => send.extend([event.clone(), event]),
            Some(EventFault::Garble) => send.push(event.replace("\"z\"", "\"zz\"")),
            Some(EventFault::Swap) => {
                self.held_event = Some(event);
                return;
            }
        }
        send.extend(self.held_event.take());
        for text in send {
            self.broadcast(None, &text);
        }
    }

    pub(crate) fn broadcast(&mut self, symbol: Option<&str>, text: &str) {
        self.listeners.retain(|listener| {
            listener.symbol.as_deref() != symbol || listener.sender.send(text.to_owned()).is_ok()
        });
    }

    pub(crate) fn listeners(&self, symbol: Option<&str>) -> usize {
        let live = self.listeners.iter().filter(|l| !l.sender.is_closed());
        live.filter(|l| l.symbol.as_deref() == symbol).count()
    }

    pub(crate) fn sever(&mut self) {
        self.listeners.clear();
    }

    pub(crate) fn set_prices(&mut self, symbol: &str, bid: Decimal, ask: Decimal) {
        let book = self.books.get_mut(symbol).expect("a known symbol");
        book.id += 1;
        book.bids = BTreeMap::from([(bid, Decimal::TEN)]);
        book.asks = BTreeMap::from([(ask, Decimal::TEN)]);
    }

    pub(crate) fn change_level(
        &mut self,
        symbol: &str,
        is_bid: bool,
        price: Decimal,
        quantity: Decimal,
        send: bool,
    ) {
        let book = self.books.get_mut(symbol).expect("a known symbol");
        book.id += 1;
        let side = if is_bid { &mut book.bids } else { &mut book.asks };
        if quantity.is_zero() {
            side.remove(&price);
        } else {
            side.insert(price, quantity);
        }
        let level = json!([[text(price), text(quantity)]]);
        let (bids, asks) = if is_bid { (level, json!([])) } else { (json!([]), level) };
        let event = json!({
            "e": "depthUpdate", "E": 0, "s": symbol, "U": book.id, "u": book.id, "b": bids, "a": asks
        });
        if send {
            self.broadcast(Some(symbol), &event.to_string());
        }
    }

    pub(crate) fn top(&self, symbol: &str, levels: usize) -> (u64, Levels, Levels) {
        let book = &self.books[symbol];
        let pair = |(price, quantity): (&Decimal, &Decimal)| (*price, *quantity);
        (
            book.id,
            book.bids.iter().rev().take(levels).map(pair).collect(),
            book.asks.iter().take(levels).map(pair).collect(),
        )
    }

    pub(crate) fn depth(&mut self, params: &Params) -> Result<Value, Refusal> {
        let symbol = need(params, "symbol")?;
        self.book_of(symbol)?;
        let (mut id, bids, asks) = self.top(symbol, number(params, "limit")?.unwrap_or(100));
        if self.old_snapshots > 0 {
            self.old_snapshots -= 1;
            id -= 100;
        }
        let side = |levels: Levels| -> Vec<Value> {
            levels.into_iter().map(|(p, q)| json!([text(p), text(q)])).collect()
        };
        Ok(json!({"lastUpdateId": id, "bids": side(bids), "asks": side(asks)}))
    }
}
