//! Order state that survives a broken event stream.
//!
//! [`OrderTracker`] is for programs without an order engine, such as the examples: it applies
//! events, and after a disconnect or gap it asks the venue what was missed. The
//! order-execution-engine project has its own, persistent version of this.

use std::collections::HashMap;

use chrono::{DateTime, TimeDelta, Utc};
use execution_gateway::{
    ClientOrderId, ExchangeGateway, Fill, GatewayEvent, OrderReport, QueryError, QueryOutcome,
    Symbol, TradeId,
};
use rust_decimal::Decimal;

/// Trades are read again this far back, in case the venue listed one late.
const OVERLAP: TimeDelta = TimeDelta::minutes(1);

/// What a reconciliation found that no event had told.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Recovered {
    /// Orders whose state is different from what was known.
    pub orders: Vec<OrderReport>,
    /// Executions that were not known.
    pub fills: Vec<Fill>,
    /// Orders that were thought to be live and that the venue does not know.
    pub missing: Vec<ClientOrderId>,
}

/// The last known state of orders and all their fills.
#[derive(Debug)]
pub struct OrderTracker {
    orders: HashMap<ClientOrderId, OrderReport>,
    fills: HashMap<(Symbol, TradeId), Fill>,
    trades_from: DateTime<Utc>,
    stale: bool,
}

impl OrderTracker {
    /// `since` is the venue time from which trades matter.
    #[must_use]
    pub fn new(since: DateTime<Utc>) -> Self {
        Self { orders: HashMap::new(), fills: HashMap::new(), trades_from: since, stale: false }
    }

    /// Applies one event. Repeated and outdated events change nothing.
    pub fn apply(&mut self, event: GatewayEvent) {
        match event {
            GatewayEvent::Order(report) => {
                self.apply_report(report);
            }
            GatewayEvent::Fill(fill) => {
                self.apply_fill(fill);
            }
            GatewayEvent::Disconnected { .. }
            | GatewayEvent::Reconnected { .. }
            | GatewayEvent::GapDetected { .. } => self.stale = true,
        }
    }

    /// Applies a report from a request, for example the answer to `place`. Returns whether it
    /// says something new.
    pub fn apply_report(&mut self, report: OrderReport) -> bool {
        if let Some(known) = self.orders.get(&report.client_order_id) {
            // A final state and a filled quantity never go back, whatever arrives late.
            let older = !known.status.is_live() || report.filled_quantity < known.filled_quantity;
            let same =
                known.status == report.status && known.filled_quantity == report.filled_quantity;
            if older || same {
                return false;
            }
        }
        self.orders.insert(report.client_order_id.clone(), report);
        true
    }

    fn apply_fill(&mut self, fill: Fill) -> bool {
        self.fills.insert((fill.symbol.clone(), fill.trade_id.clone()), fill).is_none()
    }

    /// Whether events may have been lost since the last successful [`reconcile`](Self::reconcile).
    #[must_use]
    pub fn is_stale(&self) -> bool {
        self.stale
    }

    /// The last known state of an order.
    #[must_use]
    pub fn order(&self, id: &ClientOrderId) -> Option<&OrderReport> {
        self.orders.get(id)
    }

    /// The known fills of an order, in no particular order.
    pub fn fills<'a>(&'a self, id: &'a ClientOrderId) -> impl Iterator<Item = &'a Fill> + 'a {
        self.fills.values().filter(move |fill| fill.client_order_id == *id)
    }

    /// Sum of the known fills of an order.
    #[must_use]
    pub fn booked_quantity(&self, id: &ClientOrderId) -> Decimal {
        self.fills(id).map(|fill| fill.quantity).sum()
    }

    /// Asks the venue for every order that was live, for all open orders and for the trades.
    ///
    /// An order that was placed and finished while no events arrived shows up only through its
    /// fills, unless the answer to `place` was given to [`apply_report`](Self::apply_report).
    ///
    /// # Errors
    /// Fails if a request fails; the tracker then stays stale and the call can be repeated.
    pub async fn reconcile<G: ExchangeGateway>(
        &mut self,
        gateway: &G,
    ) -> Result<Recovered, QueryError> {
        let mut recovered = Recovered::default();
        let live: Vec<ClientOrderId> = self
            .orders
            .values()
            .filter(|order| order.status.is_live())
            .map(|order| order.client_order_id.clone())
            .collect();
        let mut reports = gateway.open_orders().await?;
        for id in live {
            match gateway.query(&id).await? {
                QueryOutcome::Found(report) => reports.push(report),
                QueryOutcome::NotFound { .. } => recovered.missing.push(id),
            }
        }
        // After the orders, so that the trades are at least as recent.
        let trades = gateway.trades_since(self.trades_from).await?;
        // Venue times only: the local clock may be wrong.
        let latest = reports.iter().map(|r| r.at).chain(trades.iter().map(|t| t.at)).max();
        for report in reports {
            if self.apply_report(report.clone()) {
                recovered.orders.push(report);
            }
        }
        for fill in trades {
            if self.apply_fill(fill.clone()) {
                recovered.fills.push(fill);
            }
        }
        if let Some(latest) = latest {
            self.trades_from = self.trades_from.max(latest - OVERLAP);
        }
        self.stale = false;
        Ok(recovered)
    }
}
