//! Trading rules of a symbol from `GET /api/v3/exchangeInfo`.
//!
//! An order that breaks a rule is refused, never rounded: a silently changed
//! price or quantity is a different order than the caller's risk check approved.

use execution_gateway::{NewOrder, OrderKind, Side};
use rust_decimal::Decimal;
use serde::Deserialize;
use thiserror::Error;

use crate::models::exact;

/// An order breaks a trading rule of the venue.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{filter}: {value} {problem} {limit}")]
pub struct FilterError {
    /// Name of the venue's filter.
    pub filter: &'static str,
    /// The offending value.
    pub value: Decimal,
    /// How it breaks the rule.
    pub problem: &'static str,
    /// The limit from the filter.
    pub limit: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "filterType")]
enum Filter {
    #[serde(rename = "PRICE_FILTER", rename_all = "camelCase")]
    Price {
        #[serde(deserialize_with = "exact")]
        min_price: Decimal,
        #[serde(deserialize_with = "exact")]
        max_price: Decimal,
        #[serde(deserialize_with = "exact")]
        tick_size: Decimal,
    },
    #[serde(rename = "LOT_SIZE", rename_all = "camelCase")]
    LotSize {
        #[serde(deserialize_with = "exact")]
        min_qty: Decimal,
        #[serde(deserialize_with = "exact")]
        max_qty: Decimal,
        #[serde(deserialize_with = "exact")]
        step_size: Decimal,
    },
    #[serde(rename = "MARKET_LOT_SIZE", rename_all = "camelCase")]
    MarketLotSize {
        #[serde(deserialize_with = "exact")]
        min_qty: Decimal,
        #[serde(deserialize_with = "exact")]
        max_qty: Decimal,
        #[serde(deserialize_with = "exact")]
        step_size: Decimal,
    },
    #[serde(rename = "MIN_NOTIONAL", rename_all = "camelCase")]
    MinNotional {
        #[serde(deserialize_with = "exact")]
        min_notional: Decimal,
    },
    #[serde(rename = "NOTIONAL", rename_all = "camelCase")]
    Notional {
        #[serde(deserialize_with = "exact")]
        min_notional: Decimal,
        #[serde(deserialize_with = "exact")]
        max_notional: Decimal,
    },
    #[serde(rename = "PERCENT_PRICE", rename_all = "camelCase")]
    PercentPrice {
        #[serde(deserialize_with = "exact")]
        multiplier_up: Decimal,
        #[serde(deserialize_with = "exact")]
        multiplier_down: Decimal,
    },
    #[serde(rename = "PERCENT_PRICE_BY_SIDE", rename_all = "camelCase")]
    PercentPriceBySide {
        #[serde(deserialize_with = "exact")]
        bid_multiplier_up: Decimal,
        #[serde(deserialize_with = "exact")]
        bid_multiplier_down: Decimal,
        #[serde(deserialize_with = "exact")]
        ask_multiplier_up: Decimal,
        #[serde(deserialize_with = "exact")]
        ask_multiplier_down: Decimal,
    },
    /// Counts of open orders, icebergs and trailing stops: the venue checks them.
    #[serde(other)]
    Other,
}

/// Trading rules of one symbol.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SymbolRules {
    /// Symbol name.
    pub symbol: String,
    /// For example `TRADING` or `HALT`, at the time of the request.
    pub status: String,
    filters: Vec<Filter>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RateLimit {
    pub(crate) rate_limit_type: String,
    pub(crate) interval: String,
    pub(crate) interval_num: u32,
    pub(crate) limit: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExchangeInfo {
    pub(crate) rate_limits: Vec<RateLimit>,
    pub(crate) symbols: Vec<SymbolRules>,
}

/// Minimum, maximum and step; zero switches a part off.
fn in_grid(
    filter: &'static str,
    value: Decimal,
    min: Decimal,
    max: Decimal,
    step: Decimal,
) -> Result<(), FilterError> {
    let fail = |problem, limit| Err(FilterError { filter, value, problem, limit });
    if value < min {
        return fail("is below", min);
    }
    if !max.is_zero() && value > max {
        return fail("is above", max);
    }
    if !step.is_zero() && !(value % step).is_zero() {
        return fail("is not a multiple of", step);
    }
    Ok(())
}

impl SymbolRules {
    /// Checks price, quantity and, for limit orders, notional value.
    ///
    /// Rules that depend on the venue's current average price (`PERCENT_PRICE*`
    /// and the notional value of market orders) are left to the venue.
    ///
    /// # Errors
    /// Returns the first rule that is broken.
    pub fn check(&self, order: &NewOrder) -> Result<(), FilterError> {
        let quantity = order.quantity;
        if quantity <= Decimal::ZERO {
            let filter = "quantity";
            return Err(FilterError {
                filter,
                value: quantity,
                problem: "is not above",
                limit: Decimal::ZERO,
            });
        }
        let price = match order.kind {
            OrderKind::Limit { price } if price <= Decimal::ZERO => {
                let filter = "price";
                return Err(FilterError {
                    filter,
                    value: price,
                    problem: "is not above",
                    limit: Decimal::ZERO,
                });
            }
            OrderKind::Limit { price } => Some(price),
            OrderKind::Market => None,
        };
        // Saturates instead of panicking; the result is then above every maximum.
        let notional = price.map(|p| p.checked_mul(quantity).unwrap_or(Decimal::MAX));
        for filter in &self.filters {
            match *filter {
                Filter::Price { min_price, max_price, tick_size } => {
                    if let Some(price) = price {
                        in_grid("PRICE_FILTER", price, min_price, max_price, tick_size)?;
                    }
                }
                Filter::LotSize { min_qty, max_qty, step_size } => {
                    in_grid("LOT_SIZE", quantity, min_qty, max_qty, step_size)?;
                }
                Filter::MarketLotSize { min_qty, max_qty, step_size } => {
                    if price.is_none() {
                        in_grid("MARKET_LOT_SIZE", quantity, min_qty, max_qty, step_size)?;
                    }
                }
                Filter::MinNotional { min_notional } => {
                    if let Some(value) = notional {
                        in_grid("MIN_NOTIONAL", value, min_notional, Decimal::ZERO, Decimal::ZERO)?;
                    }
                }
                Filter::Notional { min_notional, max_notional } => {
                    if let Some(value) = notional {
                        in_grid("NOTIONAL", value, min_notional, max_notional, Decimal::ZERO)?;
                    }
                }
                Filter::PercentPrice { .. } | Filter::PercentPriceBySide { .. } | Filter::Other => {
                }
            }
        }
        Ok(())
    }

    /// The price step, if the symbol has one.
    #[must_use]
    pub fn tick_size(&self) -> Option<Decimal> {
        self.filters.iter().find_map(|f| match f {
            Filter::Price { tick_size, .. } if !tick_size.is_zero() => Some(*tick_size),
            _ => None,
        })
    }

    /// The quantity step, if the symbol has one.
    #[must_use]
    pub fn step_size(&self) -> Option<Decimal> {
        self.filters.iter().find_map(|f| match f {
            Filter::LotSize { step_size, .. } if !step_size.is_zero() => Some(*step_size),
            _ => None,
        })
    }

    /// The smallest notional value of an order, if the symbol has one.
    #[must_use]
    pub fn min_notional(&self) -> Option<Decimal> {
        self.filters.iter().find_map(|f| match f {
            Filter::Notional { min_notional, .. } | Filter::MinNotional { min_notional } => {
                Some(*min_notional)
            }
            _ => None,
        })
    }

    /// The prices that the `PERCENT_PRICE*` filters allow around `average`.
    #[must_use]
    pub fn price_band(&self, side: Side, average: Decimal) -> Option<(Decimal, Decimal)> {
        let (down, up) = self.filters.iter().find_map(|f| match (f, side) {
            (Filter::PercentPrice { multiplier_up, multiplier_down }, _) => {
                Some((*multiplier_down, *multiplier_up))
            }
            (
                Filter::PercentPriceBySide { bid_multiplier_up, bid_multiplier_down, .. },
                Side::Buy,
            ) => Some((*bid_multiplier_down, *bid_multiplier_up)),
            (
                Filter::PercentPriceBySide { ask_multiplier_up, ask_multiplier_down, .. },
                Side::Sell,
            ) => Some((*ask_multiplier_down, *ask_multiplier_up)),
            _ => None,
        })?;
        Some((average.checked_mul(down)?, average.checked_mul(up)?))
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use execution_gateway::{ClientOrderId, Symbol, TimeInForce};
    use proptest::prelude::*;

    use super::*;

    /// BTCUSDT as the Spot Testnet returned it on 2027-01-01, shortened.
    fn rules() -> SymbolRules {
        serde_json::from_value(serde_json::json!({
            "symbol": "BTCUSDT", "status": "TRADING", "filters": [
                {"filterType": "PRICE_FILTER", "minPrice": "0.01000000",
                 "maxPrice": "1000000.00000000", "tickSize": "0.01000000"},
                {"filterType": "LOT_SIZE", "minQty": "0.00001000", "maxQty": "9000.00000000",
                 "stepSize": "0.00001000"},
                {"filterType": "ICEBERG_PARTS", "limit": 100},
                {"filterType": "MARKET_LOT_SIZE", "minQty": "0.00000000",
                 "maxQty": "148.72527686", "stepSize": "0.00000000"},
                {"filterType": "PERCENT_PRICE_BY_SIDE", "bidMultiplierUp": "1.2",
                 "bidMultiplierDown": "0.5", "askMultiplierUp": "2", "askMultiplierDown": "0.8",
                 "avgPriceMins": 5},
                {"filterType": "NOTIONAL", "minNotional": "5.00000000", "applyMinToMarket": true,
                 "maxNotional": "9000000.00000000", "applyMaxToMarket": false, "avgPriceMins": 5}
            ]
        }))
        .unwrap()
    }

    fn d(text: &str) -> Decimal {
        text.parse().unwrap()
    }

    fn order(kind: OrderKind, quantity: Decimal) -> NewOrder {
        NewOrder {
            client_order_id: ClientOrderId::new("a").unwrap(),
            symbol: Symbol::new("BTCUSDT").unwrap(),
            side: Side::Buy,
            kind,
            quantity,
            time_in_force: TimeInForce::Gtc,
            accept_before: Utc::now(),
        }
    }

    fn broken(price: Option<&str>, quantity: &str) -> Option<&'static str> {
        let kind = price.map_or(OrderKind::Market, |p| OrderKind::Limit { price: d(p) });
        rules().check(&order(kind, d(quantity))).err().map(|e| e.filter)
    }

    #[test]
    fn each_rule_refuses_and_names_itself() {
        assert_eq!(broken(Some("50000.01"), "0.00010"), None);
        assert_eq!(broken(Some("50000.001"), "0.00010"), Some("PRICE_FILTER"));
        assert_eq!(broken(Some("1000000.01"), "0.00010"), Some("PRICE_FILTER"));
        assert_eq!(broken(Some("50000"), "0.000105"), Some("LOT_SIZE"));
        assert_eq!(broken(Some("50000"), "0.000001"), Some("LOT_SIZE"));
        assert_eq!(broken(Some("50000"), "0.00009"), Some("NOTIONAL")); // 4.50
        assert_eq!(broken(Some("50000"), "0.00010"), None); // exactly 5
        assert_eq!(broken(Some("50000"), "181"), Some("NOTIONAL"));
        assert_eq!(broken(Some("0"), "1"), Some("price"));
        assert_eq!(broken(Some("50000"), "-1"), Some("quantity"));
    }

    #[test]
    fn market_orders_have_their_own_quantity_limit() {
        assert_eq!(broken(None, "0.00001"), None);
        assert_eq!(broken(None, "149"), Some("MARKET_LOT_SIZE"));
        assert_eq!(broken(Some("10"), "149"), None);
    }

    #[test]
    fn the_price_band_depends_on_the_side() {
        assert_eq!(rules().price_band(Side::Buy, d("100")), Some((d("50"), d("120"))));
        assert_eq!(rules().price_band(Side::Sell, d("100")), Some((d("80"), d("200"))));
    }

    proptest! {
        /// Whatever is accepted lies on the grid, and nothing panics.
        #[test]
        fn accepted_orders_are_on_the_grid(
            price in (any::<i64>(), 0_u32..12), quantity in (any::<i64>(), 0_u32..12),
        ) {
            let price = Decimal::new(price.0, price.1);
            let quantity = Decimal::new(quantity.0, quantity.1);
            if rules().check(&order(OrderKind::Limit { price }, quantity)).is_ok() {
                prop_assert!((price * Decimal::ONE_HUNDRED).is_integer());
                prop_assert!((quantity * Decimal::from(100_000)).is_integer());
                prop_assert!(price * quantity >= d("5"));
            }
        }
    }
}
