//! Order and account events.
//!
//! The listen keys of the old user data stream no longer exist. The subscription is a
//! request on the WebSocket API. `userDataStream.subscribe` needs a session
//! logon, which works only with Ed25519 keys; `userDataStream.subscribe.signature`
//! works with every key type, so this is the one used.

use std::{collections::VecDeque, time::Duration};

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::timeout;
use tracing::{debug, warn};

use super::{Connection, WsError};
use crate::{
    models::{ExecutionReport, exact},
    rest::RestClient,
};

const PATH: &str = "/ws-api/v3";
const SUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(10);
/// 2 for the connection and 2 for the subscription.
const WEIGHT: u32 = 4;

/// Changed balance of one asset.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct BalanceUpdate {
    /// Asset name.
    #[serde(rename = "a")]
    pub asset: String,
    /// Available amount.
    #[serde(rename = "f", deserialize_with = "exact")]
    pub free: Decimal,
    /// Amount reserved by open orders.
    #[serde(rename = "l", deserialize_with = "exact")]
    pub locked: Decimal,
}

/// One message of the user data stream.
#[derive(Debug)]
pub(crate) enum UserEvent {
    Execution(Box<ExecutionReport>),
    Account(Vec<BalanceUpdate>),
    /// An event about orders that could not be read.
    Unreadable(String),
}

#[derive(Debug, Deserialize)]
struct Answer {
    status: u16,
    error: Option<AnswerError>,
    #[serde(rename = "rateLimits", default)]
    rate_limits: Vec<Used>,
}

#[derive(Debug, Deserialize)]
struct AnswerError {
    code: i64,
    msg: String,
    data: Option<RetryData>,
}

/// The WebSocket API gives the end of a ban or limit as a venue time, not as a number of seconds.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetryData {
    server_time: Option<u64>,
    retry_after: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Used {
    rate_limit_type: String,
    interval: String,
    count: u32,
}

/// A live subscription on its own connection.
#[derive(Debug)]
pub(crate) struct UserStream {
    connection: Connection,
    /// Events that arrived together with the answer to the subscription.
    early: VecDeque<String>,
}

impl UserStream {
    /// Connects and subscribes. Returns when the venue has confirmed the subscription.
    pub(crate) async fn open(client: &RestClient) -> Result<Self, WsError> {
        client.ensure_clock().await?;
        let shared = &client.shared;
        let permit = shared.limiter.acquire(WEIGHT, false)?;
        let mut connection =
            Connection::open(&shared.endpoints.ws_api, PATH, &shared.limiter).await?;
        let now = shared.clock.now_ms().unwrap_or_default();
        let params = shared
            .credentials
            .signed_ws_params(vec![("timestamp", now.into()), ("recvWindow", 5000.into())]);
        let id = format!("{:016x}", fastrand::u64(..));
        let request =
            json!({"id": id, "method": "userDataStream.subscribe.signature", "params": params});
        connection.send(request.to_string()).await?;

        let mut early = VecDeque::new();
        let answer = timeout(SUBSCRIBE_TIMEOUT, async {
            loop {
                let text = connection.next().await?;
                let value: Value = serde_json::from_str(&text)
                    .map_err(|e| WsError::Lost(format!("answer not understood: {e}")))?;
                if value.get("event").is_some() {
                    early.push_back(text);
                } else {
                    // The only request on this connection; the id is null for malformed requests.
                    return serde_json::from_value::<Answer>(value)
                        .map_err(|e| WsError::Lost(format!("answer not understood: {e}")));
                }
            }
        })
        .await
        .map_err(|_| WsError::Lost("the subscription was not confirmed".into()))??;

        let used = answer
            .rate_limits
            .iter()
            .find(|l| l.rate_limit_type == "REQUEST_WEIGHT" && l.interval == "MINUTE");
        permit.answered(used.map(|l| l.count));
        if answer.status == 200 {
            return Ok(Self { connection, early });
        }
        let error = answer.error.unwrap_or(AnswerError { code: 0, msg: String::new(), data: None });
        let wait = error.data.and_then(|d| {
            Some(Duration::from_millis(d.retry_after?.saturating_sub(d.server_time?)))
        });
        match answer.status {
            418 => shared.limiter.banned(wait),
            429 => shared.limiter.too_many_requests(wait, false),
            _ => {}
        }
        if error.code == -1021 {
            shared.clock.invalidate();
        }
        Err(WsError::Refused { status: answer.status, code: error.code, message: error.msg })
    }

    /// The next event that matters. An error means that the connection is over.
    /// Cancel safe.
    pub(crate) async fn next(&mut self) -> Result<UserEvent, WsError> {
        loop {
            let text = match self.early.pop_front() {
                Some(text) => text,
                None => self.connection.next().await?,
            };
            if let Some(event) = read(&text)? {
                return Ok(event);
            }
        }
    }
}

fn read(text: &str) -> Result<Option<UserEvent>, WsError> {
    #[derive(Deserialize)]
    struct Envelope {
        event: Value,
    }
    let Ok(Envelope { event }) = serde_json::from_str(text) else {
        // It may have been an order event, so it must be reported as a gap.
        return Ok(Some(UserEvent::Unreadable("message without an event".into())));
    };
    let kind = event.get("e").and_then(Value::as_str).unwrap_or_default().to_owned();
    match kind.as_str() {
        "executionReport" => Ok(Some(match serde_json::from_value(event) {
            Ok(report) => UserEvent::Execution(Box::new(report)),
            Err(error) => UserEvent::Unreadable(format!("executionReport: {error}")),
        })),
        "outboundAccountPosition" => {
            #[derive(Deserialize)]
            struct Position {
                #[serde(rename = "B")]
                balances: Vec<BalanceUpdate>,
            }
            match serde_json::from_value::<Position>(event) {
                Ok(position) => Ok(Some(UserEvent::Account(position.balances))),
                Err(error) => {
                    warn!(%error, "account event not understood");
                    Ok(None)
                }
            }
        }
        // The venue asks to reconnect, or has ended the subscription.
        "serverShutdown" | "eventStreamTerminated" => Err(WsError::Lost(kind)),
        // listStatus repeats what executionReport says; the others are transfers.
        "listStatus" | "balanceUpdate" | "externalLockUpdate" => {
            debug!(kind, "event not used");
            Ok(None)
        }
        _ => Ok(Some(UserEvent::Unreadable(format!("event type {kind:?}")))),
    }
}
