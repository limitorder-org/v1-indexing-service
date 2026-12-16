//! The request rate (API.md 7; CONFIG.md 3.1 `service.rate_per_sec`): `rate_per_sec` requests per second per API key,
//! or per source IP without one, as a token bucket holding one second of requests; over it, `429 rate_limited`
//! (1.5). `0` is unlimited. `/v1/health` and `/v1/live` are not limited: the container health check and monitoring
//! read them, and a refusal would restart a process that is working (2.2).

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

/// A request's cost in thousandths of a token: a bucket's tokens are kept in thousandths so that it refills each
/// millisecond.
const COST: u64 = 1_000;
/// Buckets not touched for this long are dropped once the map holds more than `PRUNE_ABOVE` of them.
const IDLE_MILLIS: u64 = 60_000;
const PRUNE_ABOVE: usize = 10_000;

/// One caller's bucket: its tokens in thousandths and when it was last refilled.
#[derive(Clone, Copy, Debug)]
struct Bucket {
    tokens: u64,
    at: Instant,
}

/// The buckets of every caller.
#[derive(Debug)]
pub struct RateLimiter {
    rate: u64,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl RateLimiter {
    /// A limiter of `rate` requests per second per caller; `0` admits every request.
    pub fn new(rate: u32) -> Self {
        RateLimiter {
            rate: u64::from(rate),
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Whether `caller`'s request at `now` is admitted, taking a token when it is.
    pub fn admit(&self, caller: &str, now: Instant) -> bool {
        if self.rate == 0 {
            return true;
        }
        // a bucket holds one second of requests: rate ≤ 100,000 (CONFIG.md 3.1), so far below u64::MAX
        let capacity = self.rate.saturating_mul(COST);
        let mut buckets = self.buckets.lock().unwrap_or_else(PoisonError::into_inner);
        if buckets.len() > PRUNE_ABOVE {
            buckets.retain(|_, b| millis(now, b.at) < IDLE_MILLIS);
        }
        let bucket = buckets.entry(caller.to_owned()).or_insert(Bucket {
            tokens: capacity,
            at: now,
        });
        // the rate in thousandths per millisecond is the rate per second; capped at the capacity
        let refill = millis(now, bucket.at).saturating_mul(self.rate);
        bucket.tokens = bucket.tokens.saturating_add(refill).min(capacity);
        bucket.at = now;
        match bucket.tokens.checked_sub(COST) {
            Some(left) => {
                bucket.tokens = left;
                true
            }
            None => false,
        }
    }
}

/// Milliseconds from `earlier` to `now`, 0 when `now` is earlier.
fn millis(now: Instant, earlier: Instant) -> u64 {
    u64::try_from(now.saturating_duration_since(earlier).as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// Spec: API 7 (`rate_per_sec` per API key or per source IP; 0 unlimited), 1.5 (`429 rate_limited` over it);
    /// CONFIG 3.1
    #[test]
    fn a_caller_gets_its_rate_per_second() {
        let start = Instant::now();
        let limiter = RateLimiter::new(2);
        assert!(limiter.admit("a", start));
        assert!(limiter.admit("a", start));
        assert!(
            !limiter.admit("a", start),
            "a third request in the same instant"
        );
        assert!(
            limiter.admit("b", start),
            "another caller has its own bucket"
        );
        assert!(!limiter.admit("a", start + Duration::from_millis(499)));
        assert!(
            limiter.admit("a", start + Duration::from_millis(500)),
            "half a second refills one"
        );
        assert!(!limiter.admit("a", start + Duration::from_millis(500)));
        let unlimited = RateLimiter::new(0);
        assert!((0..1_000).all(|_| unlimited.admit("a", start)));
    }
}
