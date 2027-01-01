//! Signed and public REST requests.
//!
//! One function sends every request and one function decides what an answer
//! means. The HTTP client does not retry, does not follow redirects and does not read
//! proxy settings from the environment.

use std::{fmt, sync::Arc, time::Duration};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use execution_gateway::{
    ClientOrderId, NewOrder, OrderKind, OrderReport, Side, Symbol, TimeInForce,
};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{HeaderMap, Method, Request, StatusCode, header::HeaderValue};
use hyper_rustls::HttpsConnector;
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioTimer},
};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use thiserror::Error;
use tokio::time::{Instant, timeout};
use tracing::debug;

use crate::{
    auth::{Credentials, query_string},
    clock::VenueClock,
    endpoints::Endpoints,
    filters::{ExchangeInfo, SymbolRules},
    limits::{LimitError, RateLimiter},
    models::{
        Account, AveragePrice, BadMessage, DepthSnapshot, RestOrder, RestTrade, ServerTime,
        VenueError, time,
    },
    tls,
};

/// The venue allows at most this much time between signing and processing.
const MAX_RECV_WINDOW_MS: i64 = 60_000;
/// The venue's default and recommended maximum.
const READ_RECV_WINDOW_MS: i64 = 5_000;
const MAX_BODY: usize = 32 * 1024 * 1024;

/// Why a request did not give a result.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RestError {
    /// Nothing was sent.
    #[error("not sent: {0}")]
    NotSent(String),
    /// Nothing was sent because of a rate limit.
    #[error("not sent: {0}")]
    Limited(#[from] LimitError),
    /// The venue refused the request and did not execute it.
    #[error("refused: {}", self.reason())]
    Refused {
        /// HTTP status.
        status: u16,
        /// The venue's error code, if the answer had one.
        code: Option<i64>,
        /// The venue's error text.
        message: String,
    },
    /// The request may or may not have been executed.
    #[error("outcome unknown: {0}")]
    Unknown(String),
}

impl RestError {
    fn code(&self) -> Option<i64> {
        match self {
            RestError::Refused { code, .. } => *code,
            _ => None,
        }
    }

    /// The text without the part that the gateway's own error types repeat.
    pub(crate) fn reason(&self) -> String {
        match self {
            RestError::NotSent(reason) | RestError::Unknown(reason) => reason.clone(),
            RestError::Limited(error) => error.to_string(),
            RestError::Refused { status, code: Some(code), message } => {
                format!("HTTP {status}, code {code}: {message}")
            }
            RestError::Refused { status, code: None, message } => {
                format!("HTTP {status}: {message}")
            }
        }
    }

    /// `-2013`: the venue has no such order.
    pub(crate) fn is_no_such_order(&self) -> bool {
        self.code() == Some(-2013)
    }
}

impl From<BadMessage> for RestError {
    fn from(error: BadMessage) -> Self {
        RestError::Unknown(error.to_string())
    }
}

/// How to name an order of a symbol.
#[derive(Debug, Clone)]
pub(crate) enum OrderRef<'a> {
    Client(&'a ClientOrderId),
    Venue(i64),
}

impl OrderRef<'_> {
    fn param(&self) -> (&'static str, String) {
        match self {
            OrderRef::Client(id) => ("origClientOrderId", id.to_string()),
            OrderRef::Venue(id) => ("orderId", id.to_string()),
        }
    }
}

/// Which trades of a symbol to fetch, oldest first.
#[derive(Debug, Clone, Copy)]
pub(crate) enum TradePage {
    /// Both inclusive, at most 24 hours apart.
    Window {
        start_ms: i64,
        end_ms: i64,
    },
    FromId(i64),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Security {
    Public,
    /// Signed; the venue must refuse it after this venue time.
    SignedUntil(i64),
    Signed,
}

struct Call<'a> {
    method: Method,
    path: &'a str,
    weight: u32,
    security: Security,
    params: Vec<(&'static str, String)>,
}

/// Client of the REST API. Cheap to clone; clones share clock and rate limits.
#[derive(Clone)]
pub struct RestClient {
    pub(crate) shared: Arc<Shared>,
}

pub(crate) struct Shared {
    pub(crate) endpoints: Endpoints,
    pub(crate) credentials: Credentials,
    pub(crate) clock: VenueClock,
    pub(crate) limiter: RateLimiter,
    http: Client<HttpsConnector<HttpConnector>, Empty<Bytes>>,
    timeout: Duration,
}

impl fmt::Debug for RestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestClient")
            .field("endpoints", &self.shared.endpoints)
            .field("credentials", &self.shared.credentials)
            .finish_non_exhaustive()
    }
}

impl RestClient {
    /// Creates a client. `timeout` covers a whole request; the venue itself gives
    /// up after 10 seconds.
    #[must_use]
    pub fn new(endpoints: Endpoints, credentials: Credentials, timeout: Duration) -> Self {
        let mut tcp = HttpConnector::new();
        tcp.enforce_http(false); // TLS runs on top
        tcp.set_nodelay(true);
        tcp.set_connect_timeout(Some(timeout / 2));
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls::config())
            .https_or_http() // plain HTTP is possible only for loopback, see `Endpoints`
            .enable_http1()
            .wrap_connector(tcp);
        let http = Client::builder(TokioExecutor::new())
            // An order must be sent at most once, so the client may not repeat anything.
            .retry_canceled_requests(false)
            // Shorter than the venue's keep-alive, to avoid writing into a dying connection.
            .pool_idle_timeout(Duration::from_secs(15))
            .pool_timer(TokioTimer::new())
            .build(connector);
        let shared = Shared {
            endpoints,
            credentials,
            clock: VenueClock::default(),
            limiter: RateLimiter::default(),
            http,
            timeout,
        };
        Self { shared: Arc::new(shared) }
    }

    /// Lifts the halt after HTTP 418, if the announced ban time is over.
    ///
    /// # Errors
    /// Returns the time that is left.
    pub fn resume_after_ban(&self) -> Result<(), Duration> {
        self.shared.limiter.resume_after_ban()
    }

    /// Whether the venue answered 418 and nothing is sent any more.
    #[must_use]
    pub fn is_halted(&self) -> bool {
        self.shared.limiter.is_halted()
    }

    /// Reads the venue clock and uses it for all later signatures.
    ///
    /// # Errors
    /// Fails if the venue cannot be reached or refuses.
    pub async fn sync_clock(&self) -> Result<DateTime<Utc>, RestError> {
        let sent = Instant::now();
        let answer: ServerTime = self.send(Call::public("/api/v3/time", 1, Vec::new())).await?;
        self.shared.clock.record(sent, Instant::now(), answer.server_time);
        Ok(time(answer.server_time)?)
    }

    pub(crate) async fn ensure_clock(&self) -> Result<(), RestError> {
        if self.shared.clock.needs_sync() {
            self.sync_clock().await?;
        }
        Ok(())
    }

    /// Trading rules of the symbols. Also adopts the venue's current weight limit.
    ///
    /// # Errors
    /// Fails if the venue refuses, for example because a symbol does not exist.
    pub async fn symbol_rules(&self, symbols: &[Symbol]) -> Result<Vec<SymbolRules>, RestError> {
        let names: Vec<&str> = symbols.iter().map(Symbol::as_str).collect();
        let list = serde_json::to_string(&names).map_err(|e| RestError::NotSent(e.to_string()))?;
        let info: ExchangeInfo =
            self.send(Call::public("/api/v3/exchangeInfo", 20, vec![("symbols", list)])).await?;
        let weight = info.rate_limits.iter().find(|l| {
            l.rate_limit_type == "REQUEST_WEIGHT" && l.interval == "MINUTE" && l.interval_num == 1
        });
        if let Some(weight) = weight {
            self.shared.limiter.set_weight_limit(weight.limit);
        }
        Ok(info.symbols)
    }

    /// Order book snapshot with up to `limit` levels per side (at most 5000 here).
    ///
    /// # Errors
    /// Fails if the venue cannot be reached or refuses.
    pub async fn depth(&self, symbol: &Symbol, limit: u16) -> Result<DepthSnapshot, RestError> {
        let limit = limit.clamp(1, 5000);
        let weight = match limit {
            1..=100 => 5,
            101..=500 => 25,
            501..=1000 => 50,
            _ => 250,
        };
        let params = vec![("symbol", symbol.to_string()), ("limit", limit.to_string())];
        self.send(Call::public("/api/v3/depth", weight, params)).await
    }

    /// The average price that the venue's percentage and notional filters use.
    ///
    /// # Errors
    /// Fails if the venue cannot be reached or refuses.
    pub async fn average_price(&self, symbol: &Symbol) -> Result<Decimal, RestError> {
        let params = vec![("symbol", symbol.to_string())];
        let answer: AveragePrice = self.send(Call::public("/api/v3/avgPrice", 2, params)).await?;
        Ok(answer.price)
    }

    /// Account state with the assets that have a balance.
    ///
    /// # Errors
    /// Fails if the venue cannot be reached or refuses the key.
    pub async fn account(&self) -> Result<Account, RestError> {
        let params = vec![("omitZeroBalances", "true".to_owned())];
        self.read(&Method::GET, "/api/v3/account", 20, params).await
    }

    /// Places an order, at most once. `accept_before` becomes the venue's own deadline:
    /// `timestamp` is now and `recvWindow` is the rest.
    ///
    /// # Errors
    /// See [`RestError`]; only `Unknown` leaves it open whether the order exists.
    pub async fn place_order(&self, order: &NewOrder) -> Result<OrderReport, RestError> {
        self.ensure_clock().await.map_err(|e| RestError::NotSent(e.reason()))?;
        let side = match order.side {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        };
        let mut params = vec![
            ("symbol", order.symbol.to_string()),
            ("side", side.to_owned()),
            ("quantity", plain(order.quantity)),
            ("newClientOrderId", order.client_order_id.to_string()),
            ("newOrderRespType", "RESULT".to_owned()),
        ];
        match order.kind {
            OrderKind::Market => params.push(("type", "MARKET".to_owned())),
            OrderKind::Limit { price } => {
                let time_in_force = match order.time_in_force {
                    TimeInForce::Gtc => "GTC",
                    TimeInForce::Ioc => "IOC",
                    TimeInForce::Fok => "FOK",
                };
                params.push(("type", "LIMIT".to_owned()));
                params.push(("timeInForce", time_in_force.to_owned()));
                params.push(("price", plain(price)));
            }
        }
        let call = Call {
            method: Method::POST,
            path: "/api/v3/order",
            weight: 1,
            security: Security::SignedUntil(order.accept_before.timestamp_millis()),
            params,
        };
        let report = self.send::<RestOrder>(call).await?.report()?;
        if report.client_order_id != order.client_order_id || report.symbol != order.symbol {
            return Err(RestError::Unknown(format!(
                "the answer is about order {} of {}",
                report.client_order_id, report.symbol
            )));
        }
        Ok(report)
    }

    /// Cancels an order.
    ///
    /// # Errors
    /// See [`RestError`]; `Refused` says nothing certain about the order itself.
    pub async fn cancel_order(
        &self,
        symbol: &Symbol,
        id: &ClientOrderId,
    ) -> Result<OrderReport, RestError> {
        self.ensure_clock().await.map_err(|e| RestError::NotSent(e.reason()))?;
        let params = vec![("symbol", symbol.to_string()), OrderRef::Client(id).param()];
        let call = Call {
            method: Method::DELETE,
            path: "/api/v3/order",
            weight: 1,
            security: Security::Signed,
            params,
        };
        Ok(self.send::<RestOrder>(call).await?.report()?)
    }

    pub(crate) async fn query_order(
        &self,
        symbol: &Symbol,
        order: OrderRef<'_>,
    ) -> Result<OrderReport, RestError> {
        let params = vec![("symbol", symbol.to_string()), order.param()];
        let found: RestOrder = self.read(&Method::GET, "/api/v3/order", 4, params).await?;
        Ok(found.report()?)
    }

    /// All open orders of the account, on every symbol.
    ///
    /// # Errors
    /// Fails if the venue cannot be reached or refuses, or if one order cannot be read.
    pub async fn open_orders(&self) -> Result<Vec<OrderReport>, RestError> {
        let orders: Vec<RestOrder> =
            self.read(&Method::GET, "/api/v3/openOrders", 80, Vec::new()).await?;
        orders.into_iter().map(|order| Ok(order.report()?)).collect()
    }

    pub(crate) async fn my_trades(
        &self,
        symbol: &Symbol,
        page: TradePage,
        limit: usize,
    ) -> Result<Vec<RestTrade>, RestError> {
        let mut params = vec![("symbol", symbol.to_string()), ("limit", limit.to_string())];
        match page {
            TradePage::Window { start_ms, end_ms } => {
                params.push(("startTime", start_ms.to_string()));
                params.push(("endTime", end_ms.to_string()));
            }
            TradePage::FromId(id) => params.push(("fromId", id.to_string())),
        }
        self.read(&Method::GET, "/api/v3/myTrades", 20, params).await
    }

    /// A signed request that changes nothing. Repeated once if the venue disliked our clock.
    async fn read<T: DeserializeOwned>(
        &self,
        method: &Method,
        path: &str,
        weight: u32,
        params: Vec<(&'static str, String)>,
    ) -> Result<T, RestError> {
        let call = |params| Call {
            method: method.clone(),
            path,
            weight,
            security: Security::Signed,
            params,
        };
        self.ensure_clock().await?;
        match self.send(call(params.clone())).await {
            Err(error) if error.code() == Some(-1021) => {
                self.sync_clock().await?;
                self.send(call(params)).await
            }
            result => result,
        }
    }

    /// Sends one request exactly once.
    async fn send<T: DeserializeOwned>(&self, call: Call<'_>) -> Result<T, RestError> {
        let shared = &self.shared;
        let is_order = call.method == Method::POST;
        let permit = shared.limiter.acquire(call.weight, is_order)?;
        let request = self.request(&call)?;
        let started = Instant::now();
        let answer = timeout(shared.timeout, async {
            let response = shared.http.request(request).await.map_err(|e| {
                if e.is_connect() {
                    // No connection, so not a single byte of the request was written.
                    RestError::NotSent(format!("cannot connect: {}", chain(&e)))
                } else {
                    RestError::Unknown(format!("connection failed: {}", chain(&e)))
                }
            })?;
            let (head, body) = response.into_parts();
            let body = Limited::new(body, MAX_BODY).collect().await;
            Ok((head.status, head.headers, body.map(http_body_util::Collected::to_bytes)))
        })
        .await
        .unwrap_or_else(|_| Err(RestError::Unknown(format!("no answer in {:?}", shared.timeout))));
        let (status, headers, body) = answer?;
        permit.answered(number(&headers, "x-mbx-used-weight-1m"));
        debug!(method = %call.method, path = call.path, %status, elapsed = ?started.elapsed(), "answer");
        let body = body.map_err(|e| e.to_string());
        let result = self.judge(status, &headers, body.as_deref().map_err(String::as_str));
        if let Err(error) = &result {
            debug!(method = %call.method, path = call.path, %error, "request failed");
            if error.code() == Some(-1021) {
                shared.clock.invalidate();
            }
        }
        result
    }

    fn request(&self, call: &Call<'_>) -> Result<Request<Empty<Bytes>>, RestError> {
        let shared = &self.shared;
        let not_sent = |e: &dyn fmt::Display| RestError::NotSent(e.to_string());
        let mut request = Request::builder().method(call.method.clone());
        let query = if call.security == Security::Public {
            query_string(&call.params)
        } else {
            let now = shared.clock.now_ms().ok_or_else(|| not_sent(&"venue clock unknown"))?;
            let window = match call.security {
                Security::SignedUntil(deadline) => (deadline - now).min(MAX_RECV_WINDOW_MS),
                _ => READ_RECV_WINDOW_MS,
            };
            if window <= 0 {
                return Err(RestError::NotSent("the accept_before time has passed".into()));
            }
            let mut params = call.params.clone();
            params.push(("recvWindow", window.to_string()));
            params.push(("timestamp", now.to_string()));
            let mut key = HeaderValue::from_str(shared.credentials.api_key())
                .map_err(|_| not_sent(&"the API key does not fit into a header"))?;
            key.set_sensitive(true);
            request = request.header("X-MBX-APIKEY", key);
            shared.credentials.signed_query(&params)
        };
        request
            .uri(format!("{}{}?{query}", shared.endpoints.rest, call.path))
            .body(Empty::new())
            .map_err(|e| not_sent(&e))
    }

    /// Decides what an answer means. In doubt it is `Unknown`.
    fn judge<T: DeserializeOwned>(
        &self,
        status: StatusCode,
        headers: &HeaderMap,
        body: Result<&[u8], &str>,
    ) -> Result<T, RestError> {
        let venue: Option<VenueError> =
            body.ok().filter(|_| !status.is_success()).and_then(|b| serde_json::from_slice(b).ok());
        let code = venue.as_ref().map(|v| v.code);
        let message = venue.map_or_else(
            || status.canonical_reason().unwrap_or("no reason").to_owned(),
            |v| v.msg.chars().take(300).collect(),
        );
        let refused =
            Err(RestError::Refused { status: status.as_u16(), code, message: message.clone() });
        let retry_after = number(headers, "retry-after").map(|s| Duration::from_secs(s.into()));
        let limiter = &self.shared.limiter;
        match status.as_u16() {
            200 => {
                let body =
                    body.map_err(|e| RestError::Unknown(format!("answer incomplete: {e}")))?;
                serde_json::from_slice(body)
                    .map_err(|e| RestError::Unknown(format!("answer not understood: {e}")))
            }
            418 => {
                limiter.banned(retry_after);
                refused
            }
            429 => {
                limiter.too_many_requests(retry_after, code == Some(-1015));
                refused
            }
            // Web application firewall: the request did not get past it.
            403 => refused,
            400..=499 if code.is_some_and(|code| !may_have_executed(code, &message)) => refused,
            number => Err(RestError::Unknown(format!(
                "HTTP {number}, code {}: {message}",
                code.unwrap_or(0)
            ))),
        }
    }
}

impl Call<'_> {
    fn public<'a>(path: &'a str, weight: u32, params: Vec<(&'static str, String)>) -> Call<'a> {
        Call { method: Method::GET, path, weight, security: Security::Public, params }
    }
}

/// Error codes after which the order may exist although the status is 4xx.
fn may_have_executed(code: i64, message: &str) -> bool {
    match code {
        // UNKNOWN, DISCONNECTED, UNEXPECTED_RESP, TIMEOUT, SERVER_BUSY, SERVICE_SHUTTING_DOWN.
        // Binance documents "execution status unknown" for -1006 and -1007; the texts of
        // the others do not rule it out.
        -1000 | -1001 | -1006 | -1007 | -1008 | -1016 => true,
        // An open order has this id already. The caller never reuses ids, so it may be its own.
        -2010 => message.contains("Duplicate order"),
        _ => false,
    }
}

/// Without exponent and without trailing zeros.
fn plain(value: Decimal) -> String {
    value.normalize().to_string()
}

fn number(headers: &HeaderMap, name: &str) -> Option<u32> {
    headers.get(name)?.to_str().ok()?.trim().parse().ok()
}

/// An error with its causes. Neither hyper nor rustls puts the request into them.
pub(crate) fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.ends_with(&cause_text) {
            text = format!("{text}: {cause_text}");
        }
        source = cause.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn judge(status: u16, body: &str) -> Result<serde_json::Value, RestError> {
        let credentials = Credentials::new("key", "secret").unwrap();
        let client = RestClient::new(Endpoints::testnet(), credentials, Duration::from_secs(1));
        client.judge(StatusCode::from_u16(status).unwrap(), &HeaderMap::new(), Ok(body.as_bytes()))
    }

    #[tokio::test]
    async fn only_a_clear_refusal_is_a_refusal() {
        let error = |code: i64, msg: &str| format!("{{\"code\":{code},\"msg\":\"{msg}\"}}");
        let refused = [
            (400, error(-1013, "Filter failure: LOT_SIZE")),
            (400, error(-2010, "Account has insufficient balance for requested action.")),
            (400, error(-1021, "Timestamp for this request is outside of the recvWindow.")),
            (401, error(-2015, "Invalid API-key, IP, or permissions for action.")),
            (429, error(-1003, "Too much request weight used")),
            (418, String::new()),
            (403, "<html>blocked</html>".into()),
        ];
        for (status, body) in refused {
            assert!(
                matches!(judge(status, &body), Err(RestError::Refused { .. })),
                "{status} {body}"
            );
        }
        let unknown = [
            (400, error(-1006, "An unexpected response was received from the message bus.")),
            (400, error(-1007, "Timeout waiting for response from backend server.")),
            (400, error(-1000, "An unknown error occurred while processing the request.")),
            (400, error(-2010, "Duplicate order sent.")),
            (400, "not json".into()),
            (500, error(-1013, "even with a code that would be a refusal")),
            (502, "<html>".into()),
            (503, error(-1008, "Server is currently overloaded")),
            (504, String::new()),
            (302, String::new()),
            (307, String::new()),
            (200, "{\"cut off".into()),
        ];
        for (status, body) in unknown {
            assert!(matches!(judge(status, &body), Err(RestError::Unknown(_))), "{status} {body}");
        }
    }

    #[test]
    fn decimals_are_sent_without_exponent() {
        assert_eq!(plain("0.00001000".parse().unwrap()), "0.00001");
        assert_eq!(plain("50000.00".parse().unwrap()), "50000");
        assert_eq!(plain(Decimal::new(1, 8)), "0.00000001");
    }
}
