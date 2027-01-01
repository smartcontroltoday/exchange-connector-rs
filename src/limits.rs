//! Client-side rate limits.
//!
//! Nothing here sleeps. A request that would break a limit is refused before
//! it is sent, together with the time after which it makes sense to try again.

use std::{
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use thiserror::Error;
use tokio::time::Instant;
use tracing::{error, warn};

/// Used when the venue sends 429 without a usable `Retry-After`.
const DEFAULT_BACKOFF: Duration = Duration::from_secs(60);
/// Share of the venue's limit that this client uses, in percent. The rest is
/// for other programs behind the same IP address and for counting errors.
const USABLE_PERCENT: u32 = 90;

/// A request was refused locally and not sent.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LimitError {
    /// The venue answered 418: this IP address is banned. Nothing is sent
    /// until [`RestClient::resume_after_ban`](crate::RestClient::resume_after_ban).
    #[error("halted: the venue banned this IP address (HTTP 418)")]
    Halted,
    /// The venue answered 429, or the order limit is exhausted.
    #[error("rate limited by the venue, retry in {} s", whole_seconds(*.0))]
    Backoff(Duration),
    /// The request would exceed the request weight of the current window.
    #[error("request weight of this window is used up, retry in {} s", whole_seconds(*.0))]
    Weight(Duration),
}

/// Rounded up, so that the text never promises too much.
fn whole_seconds(duration: Duration) -> u64 {
    duration.as_secs() + u64::from(duration.subsec_nanos() > 0)
}

#[derive(Debug)]
struct State {
    limit: u32,
    window: Duration,
    /// Used weight as the venue last reported it, and when.
    used: u32,
    used_at: Instant,
    /// Weight of requests that were sent and not answered yet.
    in_flight: u32,
    blocked_until: Option<Instant>,
    orders_blocked_until: Option<Instant>,
    /// Set by 418: the end of the ban.
    banned_until: Option<Instant>,
}

/// Tracks the request weight and the venue's refusals. Shared by REST and WebSocket,
/// because the venue counts per IP address.
#[derive(Debug)]
pub(crate) struct RateLimiter {
    state: Mutex<State>,
}

/// Weight reserved for one request. Dropping it without an answer counts the weight as used.
#[derive(Debug)]
pub(crate) struct Permit<'a> {
    limiter: &'a RateLimiter,
    weight: u32,
    answered: bool,
}

impl Default for RateLimiter {
    fn default() -> Self {
        // The documented limit; replaced by the value from exchangeInfo.
        let state = State {
            limit: 6000,
            window: Duration::from_secs(60),
            used: 0,
            used_at: Instant::now(),
            in_flight: 0,
            blocked_until: None,
            orders_blocked_until: None,
            banned_until: None,
        };
        Self { state: Mutex::new(state) }
    }
}

impl RateLimiter {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn set_weight_limit(&self, limit: u32) {
        self.lock().limit = limit;
    }

    pub(crate) fn acquire(&self, weight: u32, is_order: bool) -> Result<Permit<'_>, LimitError> {
        let now = Instant::now();
        let mut state = self.lock();
        if state.banned_until.is_some() {
            return Err(LimitError::Halted);
        }
        let orders = if is_order { state.orders_blocked_until } else { None };
        if let Some(until) = state.blocked_until.max(orders).filter(|until| *until > now) {
            return Err(LimitError::Backoff(until - now));
        }
        let age = now.saturating_duration_since(state.used_at);
        if age >= state.window {
            state.used = 0;
            state.used_at = now;
        }
        let planned = state.used.saturating_add(state.in_flight).saturating_add(weight);
        if planned > state.limit / 100 * USABLE_PERCENT {
            return Err(LimitError::Weight(state.window.saturating_sub(age)));
        }
        state.in_flight += weight;
        drop(state);
        Ok(Permit { limiter: self, weight, answered: false })
    }

    /// The venue answered 429.
    pub(crate) fn too_many_requests(&self, retry_after: Option<Duration>, only_orders: bool) {
        let wait = retry_after.unwrap_or(DEFAULT_BACKOFF);
        warn!(?wait, only_orders, "rate limited by the venue");
        let until = Some(Instant::now() + wait);
        let mut state = self.lock();
        if only_orders {
            state.orders_blocked_until = state.orders_blocked_until.max(until);
        } else {
            state.blocked_until = state.blocked_until.max(until);
        }
    }

    /// The venue answered 418.
    pub(crate) fn banned(&self, retry_after: Option<Duration>) {
        // Documented bans last from 2 minutes to 3 days; assume the worst if unknown.
        let wait = retry_after.unwrap_or(Duration::from_secs(3 * 24 * 60 * 60));
        error!(?wait, "HTTP 418: this IP address is banned, all requests are halted");
        let mut state = self.lock();
        state.banned_until = state.banned_until.max(Some(Instant::now() + wait));
    }

    /// Lifts the halt if the ban is over; otherwise returns the remaining time.
    pub(crate) fn resume_after_ban(&self) -> Result<(), Duration> {
        let mut state = self.lock();
        let now = Instant::now();
        match state.banned_until {
            Some(until) if until > now => Err(until - now),
            _ => {
                state.banned_until = None;
                Ok(())
            }
        }
    }

    pub(crate) fn is_halted(&self) -> bool {
        self.lock().banned_until.is_some()
    }
}

impl Permit<'_> {
    /// Records the answer with the venue's own count, if it sent one.
    pub(crate) fn answered(mut self, used: Option<u32>) {
        if let Some(used) = used {
            let mut state = self.limiter.lock();
            state.used = used;
            state.used_at = Instant::now();
            self.answered = true;
        }
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut state = self.limiter.lock();
        state.in_flight = state.in_flight.saturating_sub(self.weight);
        if !self.answered {
            state.used = state.used.saturating_add(self.weight);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    #[tokio::test(start_paused = true)]
    async fn stops_before_the_venue_limit_and_recovers_with_the_window() {
        let limiter = RateLimiter::default();
        limiter.set_weight_limit(1000);
        limiter.acquire(10, false).unwrap().answered(Some(880));
        let twenty = limiter.acquire(20, false).unwrap();
        // 880 reported plus 20 in flight is the whole usable 900.
        assert!(matches!(limiter.acquire(1, false), Err(LimitError::Weight(_))));
        twenty.answered(Some(900));
        assert_eq!(limiter.acquire(1, false).unwrap_err(), LimitError::Weight(60 * SECOND));
        tokio::time::advance(60 * SECOND).await;
        assert!(limiter.acquire(1, false).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_request_counts_as_used() {
        let limiter = RateLimiter::default();
        limiter.set_weight_limit(100);
        drop(limiter.acquire(90, false).unwrap());
        assert!(matches!(limiter.acquire(1, false), Err(LimitError::Weight(_))));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_after_blocks_until_it_has_passed() {
        let limiter = RateLimiter::default();
        limiter.too_many_requests(Some(5 * SECOND), false);
        limiter.too_many_requests(Some(SECOND), false); // does not shorten the wait
        tokio::time::advance(3 * SECOND).await;
        assert_eq!(limiter.acquire(1, false).unwrap_err(), LimitError::Backoff(2 * SECOND));
        tokio::time::advance(2 * SECOND).await;
        assert!(limiter.acquire(1, false).is_ok());
        limiter.too_many_requests(None, false);
        assert_eq!(limiter.acquire(1, false).unwrap_err(), LimitError::Backoff(DEFAULT_BACKOFF));
    }

    #[tokio::test(start_paused = true)]
    async fn an_order_limit_does_not_block_reads() {
        let limiter = RateLimiter::default();
        limiter.too_many_requests(Some(5 * SECOND), true);
        assert!(limiter.acquire(1, false).is_ok());
        assert_eq!(limiter.acquire(1, true).unwrap_err(), LimitError::Backoff(5 * SECOND));
    }

    #[tokio::test(start_paused = true)]
    async fn a_ban_halts_until_it_is_lifted_by_hand() {
        let limiter = RateLimiter::default();
        limiter.banned(Some(120 * SECOND));
        assert_eq!(limiter.acquire(1, false).unwrap_err(), LimitError::Halted);
        assert_eq!(limiter.resume_after_ban(), Err(120 * SECOND));
        tokio::time::advance(200 * SECOND).await;
        // Time alone does not lift the halt.
        assert_eq!(limiter.acquire(1, false).unwrap_err(), LimitError::Halted);
        assert_eq!(limiter.resume_after_ban(), Ok(()));
        assert!(limiter.acquire(1, false).is_ok());
    }
}
