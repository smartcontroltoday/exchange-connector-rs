//! The venue's clock, estimated from `GET /api/v3/time`.

use std::{
    sync::{Mutex, PoisonError},
    time::Duration,
};

use tokio::time::Instant;

/// A synchronisation older than this is repeated before the next signed request.
const MAX_AGE: Duration = Duration::from_secs(10 * 60);

/// One reading of the venue clock. Uses the monotonic clock, so that changes
/// of the local system time do not matter.
#[derive(Debug, Clone, Copy)]
struct Reading {
    received: Instant,
    /// The venue clock showed at least this at `received`.
    lowest_ms: i64,
    /// Best estimate at `received`: the answer travelled for half the round trip.
    likely_ms: i64,
}

/// Estimates the venue time in milliseconds since 1970.
#[derive(Debug, Default)]
pub(crate) struct VenueClock {
    reading: Mutex<Option<Reading>>,
}

fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

impl VenueClock {
    pub(crate) fn record(&self, sent: Instant, received: Instant, server_ms: i64) {
        let trip = received.saturating_duration_since(sent);
        let reading = Reading {
            received,
            lowest_ms: server_ms,
            likely_ms: server_ms.saturating_add(millis(trip / 2)),
        };
        *self.lock() = Some(reading);
    }

    /// Forces a new synchronisation.
    pub(crate) fn invalidate(&self) {
        *self.lock() = None;
    }

    pub(crate) fn needs_sync(&self) -> bool {
        self.lock().is_none_or(|r| r.received.elapsed() > MAX_AGE)
    }

    /// Best estimate; the error is at most half a round trip plus clock drift.
    pub(crate) fn now_ms(&self) -> Option<i64> {
        self.lock().map(|r| r.likely_ms.saturating_add(millis(r.received.elapsed())))
    }

    /// The venue clock shows at least this.
    pub(crate) fn lowest_now_ms(&self) -> Option<i64> {
        self.lock().map(|r| r.lowest_ms.saturating_add(millis(r.received.elapsed())))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Reading>> {
        self.reading.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_estimate_uses_half_the_round_trip_and_the_bound_none_of_it() {
        let clock = VenueClock::default();
        assert!(clock.needs_sync());
        assert_eq!(clock.now_ms(), None);
        let sent = Instant::now();
        tokio::time::advance(Duration::from_millis(100)).await;
        clock.record(sent, Instant::now(), 5_000);
        tokio::time::advance(Duration::from_millis(7)).await;
        assert_eq!(clock.now_ms(), Some(5_057));
        assert_eq!(clock.lowest_now_ms(), Some(5_007));
        assert!(!clock.needs_sync());
        tokio::time::advance(MAX_AGE).await;
        assert!(clock.needs_sync());
    }
}
