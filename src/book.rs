//! A local order book and the rules that keep it equal to the venue's.
//!
//! Pure state, no input or output. Follows "How to manage a local order book
//! correctly" in the Binance documentation (web-socket-streams.md).

use std::collections::{BTreeMap, VecDeque};

use rust_decimal::Decimal;

use crate::models::{DepthSnapshot, DepthUpdate, Level};

/// More waiting updates than this means that no snapshot arrives.
const MAX_BUFFERED: usize = 10_000;

/// Order book of one symbol.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrderBook {
    last_update_id: u64,
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl OrderBook {
    fn from_snapshot(snapshot: DepthSnapshot) -> Self {
        let mut book = Self { last_update_id: snapshot.last_update_id, ..Self::default() };
        set(&mut book.bids, &snapshot.bids);
        set(&mut book.asks, &snapshot.asks);
        book
    }

    fn apply(&mut self, update: &DepthUpdate) {
        set(&mut self.bids, &update.bids);
        set(&mut self.asks, &update.asks);
        self.last_update_id = update.last_id;
    }

    /// Id of the last update in the book.
    #[must_use]
    pub fn last_update_id(&self) -> u64 {
        self.last_update_id
    }

    /// Bids from the best price downwards.
    pub fn bids(&self) -> impl Iterator<Item = Level> + '_ {
        self.bids.iter().rev().map(|(&price, &quantity)| Level { price, quantity })
    }

    /// Asks from the best price upwards.
    pub fn asks(&self) -> impl Iterator<Item = Level> + '_ {
        self.asks.iter().map(|(&price, &quantity)| Level { price, quantity })
    }

    fn is_crossed(&self) -> bool {
        match (self.bids().next(), self.asks().next()) {
            (Some(bid), Some(ask)) => bid.price >= ask.price,
            _ => false,
        }
    }
}

fn set(side: &mut BTreeMap<Decimal, Decimal>, levels: &[Level]) {
    for level in levels {
        if level.quantity.is_zero() {
            side.remove(&level.price);
        } else {
            side.insert(level.price, level.quantity);
        }
    }
}

/// What to do after a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Step {
    /// Nothing changed for the reader.
    Nothing,
    /// The book is valid and has changed.
    Changed,
    /// There is no valid book. Fetch a snapshot; updates are buffered meanwhile.
    NeedSnapshot(String),
}

/// Joins snapshots and updates.
#[derive(Debug, Default)]
pub(crate) struct BookSync {
    book: Option<OrderBook>,
    buffer: VecDeque<DepthUpdate>,
}

impl BookSync {
    pub(crate) fn book(&self) -> Option<&OrderBook> {
        self.book.as_ref()
    }

    pub(crate) fn on_update(&mut self, update: DepthUpdate) -> Step {
        if update.first_id > update.last_id {
            return self
                .restart(None, format!("update ids {} to {}", update.first_id, update.last_id));
        }
        let Some(book) = &mut self.book else {
            let first = self.buffer.is_empty();
            if self.buffer.len() >= MAX_BUFFERED {
                return self.restart(Some(update), "too many buffered updates".into());
            }
            self.buffer.push_back(update);
            return if first { Step::NeedSnapshot("first update".into()) } else { Step::Nothing };
        };
        if update.last_id <= book.last_update_id {
            return Step::Nothing; // old or repeated
        }
        if update.first_id > book.last_update_id + 1 {
            let why = format!(
                "updates {} to {} are missing",
                book.last_update_id + 1,
                update.first_id - 1
            );
            return self.restart(Some(update), why);
        }
        book.apply(&update);
        if book.is_crossed() {
            return self.restart(None, "best bid is not below best ask".into());
        }
        Step::Changed
    }

    pub(crate) fn on_snapshot(&mut self, snapshot: DepthSnapshot) -> Step {
        if self.book.is_some() {
            return Step::Nothing;
        }
        let id = snapshot.last_update_id;
        if self.buffer.front().is_none_or(|first| id < first.first_id) {
            return Step::NeedSnapshot(format!("snapshot {id} is older than the first update"));
        }
        self.book = Some(OrderBook::from_snapshot(snapshot));
        for update in std::mem::take(&mut self.buffer) {
            if let Step::NeedSnapshot(why) = self.on_update(update) {
                return Step::NeedSnapshot(why);
            }
        }
        Step::Changed
    }

    /// Drops the book. `update` is the first one of the new buffer.
    fn restart(&mut self, update: Option<DepthUpdate>, why: String) -> Step {
        self.book = None;
        self.buffer.clear();
        self.buffer.extend(update);
        Step::NeedSnapshot(why)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn level(price: i64, quantity: i64) -> Level {
        Level { price: price.into(), quantity: quantity.into() }
    }

    fn update(first_id: u64, last_id: u64, bids: &[(i64, i64)]) -> DepthUpdate {
        DepthUpdate {
            symbol: "X".into(),
            first_id,
            last_id,
            bids: bids.iter().map(|&(p, q)| level(p, q)).collect(),
            asks: Vec::new(),
        }
    }

    fn snapshot(last_update_id: u64, bids: &[(i64, i64)]) -> DepthSnapshot {
        DepthSnapshot {
            last_update_id,
            bids: bids.iter().map(|&(p, q)| level(p, q)).collect(),
            asks: vec![level(1000, 1)],
        }
    }

    fn bids(sync: &BookSync) -> Vec<Level> {
        sync.book().unwrap().bids().collect()
    }

    fn live(id: u64) -> BookSync {
        let mut sync = BookSync::default();
        sync.on_update(update(id, id, &[]));
        assert_eq!(sync.on_snapshot(snapshot(id, &[(10, 1)])), Step::Changed);
        sync
    }

    #[test]
    fn buffered_updates_are_applied_on_top_of_the_snapshot() {
        let mut sync = BookSync::default();
        assert!(matches!(sync.on_update(update(100, 102, &[(10, 99)])), Step::NeedSnapshot(_)));
        assert_eq!(sync.on_update(update(103, 105, &[(11, 5)])), Step::Nothing);
        assert_eq!(sync.on_update(update(106, 106, &[(10, 0)])), Step::Nothing);
        // Contains 100 to 103. The first update is dropped, the second overlaps.
        assert_eq!(sync.on_snapshot(snapshot(103, &[(10, 1), (9, 2)])), Step::Changed);
        assert_eq!(bids(&sync), [level(11, 5), level(9, 2)]);
        assert_eq!(sync.book().unwrap().last_update_id(), 106);
    }

    #[test]
    fn a_snapshot_older_than_the_first_update_is_refused() {
        let mut sync = BookSync::default();
        sync.on_update(update(100, 102, &[]));
        assert!(matches!(sync.on_snapshot(snapshot(99, &[])), Step::NeedSnapshot(_)));
        assert!(sync.book().is_none());
        assert_eq!(sync.on_snapshot(snapshot(100, &[])), Step::Changed);
    }

    #[test]
    fn a_missing_update_drops_the_book() {
        let mut sync = live(100);
        assert_eq!(sync.on_update(update(101, 103, &[(11, 1)])), Step::Changed);
        let step = sync.on_update(update(105, 106, &[(12, 1)]));
        assert_eq!(step, Step::NeedSnapshot("updates 104 to 104 are missing".into()));
        assert!(sync.book().is_none());
        // The update that showed the gap is kept for the next snapshot.
        assert_eq!(sync.on_snapshot(snapshot(105, &[])), Step::Changed);
        assert_eq!(bids(&sync), [level(12, 1)]);
    }

    #[test]
    fn repeated_and_old_updates_change_nothing() {
        let mut sync = live(100);
        sync.on_update(update(101, 101, &[(11, 1)]));
        sync.on_update(update(102, 102, &[(11, 0)]));
        assert_eq!(sync.on_update(update(101, 101, &[(11, 1)])), Step::Nothing);
        assert_eq!(bids(&sync), [level(10, 1)]);
    }

    #[test]
    fn a_gap_inside_the_buffer_needs_another_snapshot() {
        let mut sync = BookSync::default();
        sync.on_update(update(100, 100, &[]));
        sync.on_update(update(102, 102, &[]));
        assert!(matches!(sync.on_snapshot(snapshot(100, &[])), Step::NeedSnapshot(_)));
        assert!(sync.book().is_none());
    }

    #[test]
    fn a_crossed_book_is_not_shown() {
        let mut sync = live(100);
        assert!(matches!(sync.on_update(update(101, 101, &[(1000, 1)])), Step::NeedSnapshot(_)));
        assert!(sync.book().is_none());
    }

    proptest! {
        /// Updates that are lost, repeated or swapped never give a wrong book:
        /// it is either absent or equal to the venue's book with the same id.
        #[test]
        fn a_shown_book_always_equals_the_venue_book(
            changes in prop::collection::vec((1_i64..20, 0_i64..5, 1_u64..4), 1..60),
            faults in prop::collection::vec(0_u8..8, 60),
            lag in 0_usize..4,
        ) {
            let mut venue = OrderBook::from_snapshot(snapshot(100, &[(10, 1)]));
            let mut history = vec![venue.clone()];
            let mut sync = BookSync::default();
            let mut sent: Vec<DepthUpdate> = Vec::new();
            for (i, &(price, quantity, ids)) in changes.iter().enumerate() {
                let first = venue.last_update_id + 1;
                let message = update(first, first + ids - 1, &[(price, quantity)]);
                venue.apply(&message);
                history.push(venue.clone());
                sent.push(message);
                let mut delivered = match faults[i] {
                    0 => vec![],                                        // lost
                    1 => vec![i, i],                                    // repeated
                    2 if i > 0 => vec![i, i - 1],                       // an old one again
                    _ => vec![i],
                };
                while let Some(n) = delivered.pop() {
                    let mut step = sync.on_update(sent[n].clone());
                    // A snapshot that may be a few updates old.
                    let mut old = lag;
                    while let Step::NeedSnapshot(_) = step {
                        let source = &history[history.len().saturating_sub(1 + old)];
                        step = sync.on_snapshot(DepthSnapshot {
                            last_update_id: source.last_update_id,
                            bids: source.bids().collect(),
                            asks: source.asks().collect(),
                        });
                        if old == 0 { break; }
                        old -= 1;
                    }
                    if let Some(book) = sync.book() {
                        let same = history.iter().find(|b| b.last_update_id == book.last_update_id);
                        prop_assert_eq!(Some(book), same);
                    }
                }
            }
        }
    }
}
