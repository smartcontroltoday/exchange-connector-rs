//! Messages of the venue and their translation into the gateway's types.

use chrono::{DateTime, Utc};
use execution_gateway::{
    ClientOrderId, Fill, OrderReport, Side, Symbol, TradeId, VenueOrderId, VenueOrderStatus,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, de::Error as _};

/// Reads a decimal from a JSON string. JSON numbers are refused, because they
/// would pass through binary floating point; so are values that need rounding.
pub(crate) fn exact<'de, D: Deserializer<'de>>(input: D) -> Result<Decimal, D::Error> {
    let text = String::deserialize(input)?;
    Decimal::from_str_exact(&text).map_err(|e| D::Error::custom(format!("{text:?}: {e}")))
}

/// A price level: price and quantity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Level {
    /// Price.
    pub price: Decimal,
    /// Quantity at this price; zero in an update removes the level.
    pub quantity: Decimal,
}

impl<'de> Deserialize<'de> for Level {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Exact(#[serde(deserialize_with = "exact")] Decimal);
        let (Exact(price), Exact(quantity)) = Deserialize::deserialize(input)?;
        if price <= Decimal::ZERO || quantity < Decimal::ZERO {
            return Err(D::Error::custom("price level out of range"));
        }
        Ok(Self { price, quantity })
    }
}

/// Answer of `GET /api/v3/depth`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DepthSnapshot {
    /// The book contains all updates up to this id.
    pub last_update_id: u64,
    /// Best bid first.
    pub bids: Vec<Level>,
    /// Best ask first.
    pub asks: Vec<Level>,
}

/// `depthUpdate` event of the diff depth stream.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DepthUpdate {
    /// Symbol.
    #[serde(rename = "s")]
    pub symbol: String,
    /// First update id in this event.
    #[serde(rename = "U")]
    pub first_id: u64,
    /// Last update id in this event.
    #[serde(rename = "u")]
    pub last_id: u64,
    /// Changed bids with their new quantity.
    #[serde(rename = "b")]
    pub bids: Vec<Level>,
    /// Changed asks with their new quantity.
    #[serde(rename = "a")]
    pub asks: Vec<Level>,
}

/// Free and locked amount of one asset.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Balance {
    /// Asset name.
    pub asset: String,
    /// Available amount.
    #[serde(deserialize_with = "exact")]
    pub free: Decimal,
    /// Amount reserved by open orders.
    #[serde(deserialize_with = "exact")]
    pub locked: Decimal,
}

/// Answer of `GET /api/v3/account`, without the fields nobody uses here.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    /// Whether the key may trade.
    pub can_trade: bool,
    /// Account type, for example `SPOT`.
    pub account_type: String,
    /// Assets with a balance.
    pub balances: Vec<Balance>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServerTime {
    pub(crate) server_time: i64,
}

#[derive(Debug, Deserialize)]
pub(crate) struct AveragePrice {
    #[serde(deserialize_with = "exact")]
    pub(crate) price: Decimal,
}

#[derive(Debug, Deserialize)]
pub(crate) struct VenueError {
    pub(crate) code: i64,
    pub(crate) msg: String,
}

/// A message cannot be translated.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unexpected venue message: {0}")]
pub(crate) struct BadMessage(pub(crate) String);

fn bad(what: impl std::fmt::Display) -> BadMessage {
    BadMessage(what.to_string())
}

pub(crate) fn time(ms: i64) -> Result<DateTime<Utc>, BadMessage> {
    DateTime::from_timestamp_millis(ms).ok_or_else(|| bad(format!("time {ms}")))
}

/// Translates an order status. A pending cancel is a live order.
fn status(text: &str, filled: Decimal) -> Result<VenueOrderStatus, BadMessage> {
    Ok(match text {
        "NEW" | "PENDING_NEW" => VenueOrderStatus::New,
        "PARTIALLY_FILLED" => VenueOrderStatus::PartiallyFilled,
        "PENDING_CANCEL" if filled.is_zero() => VenueOrderStatus::New,
        "PENDING_CANCEL" => VenueOrderStatus::PartiallyFilled,
        "FILLED" => VenueOrderStatus::Filled,
        "CANCELED" => VenueOrderStatus::Canceled,
        "REJECTED" => VenueOrderStatus::Rejected,
        "EXPIRED" | "EXPIRED_IN_MATCH" => VenueOrderStatus::Expired,
        other => return Err(bad(format!("order status {other:?}"))),
    })
}

fn side(text: &str) -> Result<Side, BadMessage> {
    match text {
        "BUY" => Ok(Side::Buy),
        "SELL" => Ok(Side::Sell),
        other => Err(bad(format!("side {other:?}"))),
    }
}

/// An order as the REST API returns it after placing, canceling or querying.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RestOrder {
    symbol: String,
    pub(crate) order_id: i64,
    client_order_id: String,
    /// Only in the answer to a cancel; `client_order_id` is then the id of the cancel.
    orig_client_order_id: Option<String>,
    status: String,
    #[serde(deserialize_with = "exact")]
    executed_qty: Decimal,
    transact_time: Option<i64>,
    update_time: Option<i64>,
    expiry_reason: Option<String>,
}

impl RestOrder {
    pub(crate) fn report(self) -> Result<OrderReport, BadMessage> {
        let at =
            self.transact_time.or(self.update_time).ok_or_else(|| bad("order without time"))?;
        Ok(OrderReport {
            client_order_id: ClientOrderId::new(
                self.orig_client_order_id.unwrap_or(self.client_order_id),
            )
            .map_err(bad)?,
            venue_order_id: VenueOrderId::new(self.order_id.to_string()).map_err(bad)?,
            symbol: Symbol::new(self.symbol).map_err(bad)?,
            status: status(&self.status, self.executed_qty)?,
            filled_quantity: self.executed_qty,
            at: time(at)?,
            reason: self.expiry_reason,
        })
    }
}

/// An entry of `GET /api/v3/myTrades`. It names the order only by the venue's id.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RestTrade {
    symbol: String,
    pub(crate) id: i64,
    pub(crate) order_id: i64,
    #[serde(deserialize_with = "exact")]
    price: Decimal,
    #[serde(deserialize_with = "exact")]
    qty: Decimal,
    #[serde(deserialize_with = "exact")]
    commission: Decimal,
    commission_asset: String,
    pub(crate) time: i64,
    is_buyer: bool,
}

impl RestTrade {
    pub(crate) fn fill(self, client_order_id: ClientOrderId) -> Result<Fill, BadMessage> {
        Ok(Fill {
            trade_id: TradeId::new(self.id.to_string()).map_err(bad)?,
            client_order_id,
            symbol: Symbol::new(self.symbol).map_err(bad)?,
            side: if self.is_buyer { Side::Buy } else { Side::Sell },
            quantity: self.qty,
            price: self.price,
            commission: self.commission,
            commission_asset: self.commission_asset,
            at: time(self.time)?,
        })
    }
}

/// `executionReport` event, the fields that are needed.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ExecutionReport {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "c")]
    client_order_id: String,
    /// Original id if this reports a cancel, otherwise empty.
    #[serde(rename = "C", default)]
    original_client_order_id: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "x")]
    execution: String,
    #[serde(rename = "X")]
    status: String,
    #[serde(rename = "r")]
    reject_reason: String,
    #[serde(rename = "eR")]
    expiry_reason: Option<String>,
    #[serde(rename = "i")]
    order_id: i64,
    #[serde(rename = "l", deserialize_with = "exact")]
    last_quantity: Decimal,
    #[serde(rename = "z", deserialize_with = "exact")]
    filled: Decimal,
    #[serde(rename = "L", deserialize_with = "exact")]
    last_price: Decimal,
    #[serde(rename = "n", deserialize_with = "exact")]
    commission: Decimal,
    #[serde(rename = "N")]
    commission_asset: Option<String>,
    #[serde(rename = "T")]
    time: i64,
    #[serde(rename = "t")]
    trade_id: i64,
}

impl ExecutionReport {
    /// The order state and, if this was an execution, the fill.
    pub(crate) fn translate(self) -> Result<(OrderReport, Option<Fill>), BadMessage> {
        let id = if self.original_client_order_id.is_empty() {
            self.client_order_id
        } else {
            self.original_client_order_id
        };
        let client_order_id = ClientOrderId::new(id).map_err(bad)?;
        let symbol = Symbol::new(self.symbol).map_err(bad)?;
        let at = time(self.time)?;
        let fill = if self.execution == "TRADE" {
            let commission_asset = self.commission_asset.unwrap_or_default();
            if self.trade_id < 0 || self.last_quantity <= Decimal::ZERO {
                return Err(bad("execution without trade id or quantity"));
            }
            if commission_asset.is_empty() && !self.commission.is_zero() {
                return Err(bad("commission without asset"));
            }
            Some(Fill {
                trade_id: TradeId::new(self.trade_id.to_string()).map_err(bad)?,
                client_order_id: client_order_id.clone(),
                symbol: symbol.clone(),
                side: side(&self.side)?,
                quantity: self.last_quantity,
                price: self.last_price,
                commission: self.commission,
                commission_asset,
                at,
            })
        } else {
            None
        };
        let reason = Some(self.reject_reason)
            .filter(|reason| !reason.is_empty() && reason != "NONE")
            .or(self.expiry_reason);
        let report = OrderReport {
            client_order_id,
            venue_order_id: VenueOrderId::new(self.order_id.to_string()).map_err(bad)?,
            symbol,
            status: status(&self.status, self.filled)?,
            filled_quantity: self.filled,
            at,
            reason,
        };
        Ok((report, fill))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn execution(
        changes: &[(&str, serde_json::Value)],
    ) -> Result<(OrderReport, Option<Fill>), String> {
        // From the documentation (user-data-stream.md), without the optional fields.
        let mut event = serde_json::json!({
            "e": "executionReport", "E": 1_499_405_658_658_i64, "s": "ETHBTC",
            "c": "mUvoqJxFIILMdfAW5iGSOW", "S": "BUY", "o": "LIMIT", "f": "GTC",
            "q": "1.00000000", "p": "0.10264410", "P": "0.00000000", "F": "0.00000000",
            "g": -1, "C": "", "x": "NEW", "X": "NEW", "r": "NONE", "i": 4_293_153,
            "l": "0.00000000", "z": "0.00000000", "L": "0.00000000", "n": "0", "N": null,
            "T": 1_499_405_658_657_i64, "t": -1, "I": 8_641_984, "w": true, "m": false,
            "O": 1_499_405_658_657_i64, "Z": "0.00000000", "Y": "0.00000000", "Q": "0.00000000",
            "W": 1_499_405_658_657_i64, "V": "NONE"
        });
        for (name, value) in changes {
            event[*name] = value.clone();
        }
        serde_json::from_value::<ExecutionReport>(event)
            .map_err(|e| e.to_string())?
            .translate()
            .map_err(|e| e.to_string())
    }

    #[test]
    fn a_cancel_is_reported_under_the_original_id() {
        let (report, fill) = execution(&[
            ("x", "CANCELED".into()),
            ("X", "CANCELED".into()),
            ("c", "id-of-the-cancel".into()),
            ("C", "original".into()),
        ])
        .unwrap();
        assert_eq!(report.client_order_id.as_str(), "original");
        assert_eq!(report.status, VenueOrderStatus::Canceled);
        assert_eq!(fill, None);
    }

    #[test]
    fn an_execution_gives_a_fill_with_the_last_not_the_cumulative_quantity() {
        let (report, fill) = execution(&[
            ("x", "TRADE".into()),
            ("X", "PARTIALLY_FILLED".into()),
            ("l", "0.10000000".into()),
            ("z", "0.30000000".into()),
            ("L", "0.10264410".into()),
            ("n", "0.0001".into()),
            ("N", "ETH".into()),
            ("t", 77.into()),
        ])
        .unwrap();
        let fill = fill.unwrap();
        assert_eq!(fill.quantity, Decimal::new(1, 1));
        assert_eq!(report.filled_quantity, Decimal::new(3, 1));
        assert_eq!((fill.trade_id.as_str(), fill.commission_asset.as_str()), ("77", "ETH"));
        assert_eq!(fill.at.timestamp_millis(), 1_499_405_658_657);
    }

    #[test]
    fn doubtful_messages_are_errors_not_guesses() {
        assert!(execution(&[("X", "SOMETHING_NEW".into())]).is_err());
        assert!(execution(&[("x", "TRADE".into())]).is_err()); // no trade id
        assert!(execution(&[("z", serde_json::json!(0.1))]).is_err()); // a float
        assert!(execution(&[("z", "0.00000000000000000000000000001".into())]).is_err());
        assert!(execution(&[("T", i64::MAX.into())]).is_err());
    }

    #[test]
    fn a_pending_cancel_is_still_live() {
        for filled in [Decimal::ZERO, Decimal::ONE] {
            assert!(status("PENDING_CANCEL", filled).unwrap().is_live());
        }
        assert_eq!(status("EXPIRED_IN_MATCH", Decimal::ZERO), Ok(VenueOrderStatus::Expired));
    }
}
