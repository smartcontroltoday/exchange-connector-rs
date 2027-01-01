use std::time::Duration;

use tokio::time::Instant;

/// Waiting times between connection attempts: doubling, with random jitter, up to a maximum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffPolicy {
    /// Longest wait before the first repetition.
    pub base: Duration,
    /// Longest wait at all.
    pub max: Duration,
    /// The wait starts again at `base` only after something has worked for this long.
    /// Otherwise a server that accepts and then drops would be hammered.
    pub stable_after: Duration,
}

impl Default for BackoffPolicy {
    /// 0.5 s up to 30 s. The venue allows 300 connection attempts in 5 minutes.
    fn default() -> Self {
        Self {
            base: Duration::from_millis(500),
            max: Duration::from_secs(30),
            stable_after: Duration::from_secs(60),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Backoff {
    policy: BackoffPolicy,
    /// The first attempt after a start or a stable period does not wait.
    first_is_free: bool,
    attempt: u32,
    working_since: Option<Instant>,
}

impl Backoff {
    pub(crate) fn new(policy: BackoffPolicy) -> Self {
        Self { policy, first_is_free: false, attempt: 0, working_since: None }
    }

    pub(crate) fn first_is_free(policy: BackoffPolicy) -> Self {
        Self { first_is_free: true, ..Self::new(policy) }
    }

    /// Something works now; it counts as stable after a while.
    pub(crate) fn works(&mut self) {
        self.working_since = Some(Instant::now());
    }

    /// The wait before the next attempt.
    pub(crate) fn next(&mut self) -> Duration {
        let stable =
            self.working_since.take().is_some_and(|t| t.elapsed() >= self.policy.stable_after);
        if stable {
            self.attempt = 0;
        }
        let ceiling = self.ceiling();
        if self.first_is_free && self.attempt == 0 {
            self.attempt = 1;
            return Duration::ZERO;
        }
        self.attempt = self.attempt.saturating_add(1);
        // Half fixed, half random: never immediate, and clients do not return in step.
        ceiling / 2 + Duration::from_millis(fastrand::u64(0..=ceiling.as_millis() as u64 / 2))
    }

    fn ceiling(&self) -> Duration {
        let factor = 1_u32.checked_shl(self.attempt.min(20)).unwrap_or(u32::MAX);
        self.policy.base.saturating_mul(factor).min(self.policy.max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const POLICY: BackoffPolicy = BackoffPolicy {
        base: Duration::from_millis(100),
        max: Duration::from_millis(1000),
        stable_after: Duration::from_secs(10),
    };

    #[tokio::test(start_paused = true)]
    async fn waits_double_with_jitter_up_to_the_maximum() {
        for _ in 0..50 {
            let mut backoff = Backoff::new(POLICY);
            for ceiling in [100, 200, 400, 800, 1000, 1000] {
                let wait = backoff.next().as_millis();
                assert!((ceiling / 2..=ceiling).contains(&wait), "{wait} for {ceiling}");
            }
        }
        let mut waits: Vec<_> = (0..50).map(|_| Backoff::new(POLICY).next()).collect();
        waits.sort();
        waits.dedup();
        assert!(waits.len() > 1, "no jitter");
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_stable_connection_resets_the_wait() {
        let mut backoff = Backoff::new(POLICY);
        for _ in 0..5 {
            backoff.works();
            tokio::time::advance(Duration::from_secs(1)).await;
            backoff.next();
        }
        assert!(backoff.next() >= Duration::from_millis(500));
        backoff.works();
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(backoff.next() <= Duration::from_millis(100));
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_wait_can_be_free_but_not_the_second() {
        let mut backoff = Backoff::first_is_free(POLICY);
        assert_eq!(backoff.next(), Duration::ZERO);
        assert!(backoff.next() > Duration::ZERO);
    }

    #[test]
    fn many_attempts_do_not_overflow() {
        let mut backoff = Backoff::new(POLICY);
        backoff.attempt = u32::MAX;
        assert!(backoff.next() <= POLICY.max);
    }
}
