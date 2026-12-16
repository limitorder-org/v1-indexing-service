//! The retry backoff of SYNC.md 2.5: `min(15 s, 250 ms × 2^n) × uniform[0.5, 1)` before attempt `n + 1`. Used for a
//! failing RPC request, a disagreeing round (SYNC.md 3.6), a failed batch (SYNC.md 6.1) and a cursor read after an
//! unknown commit (SYNC.md 6.2).

use std::time::Duration;

/// SYNC.md 2.5: the first retry waits about 250 ms.
const BASE: Duration = Duration::from_millis(250);
/// SYNC.md 2.5: no wait exceeds 15 s.
const CAP: Duration = Duration::from_secs(15);

/// The wait before attempt `attempt + 1`, `attempt` counting from 0.
pub fn delay(attempt: u32) -> Duration {
    let exponential = BASE
        .checked_mul(2_u32.checked_pow(attempt).unwrap_or(u32::MAX))
        .unwrap_or(CAP)
        .min(CAP);
    exponential.mul_f64(0.5 + fastrand::f64() / 2.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: SYNC 2.5 (backoff `min(15 s, 250 ms × 2^n) × uniform[0.5, 1)`)
    #[test]
    fn delays_double_up_to_the_cap() {
        for _ in 0..100 {
            let first = delay(0);
            assert!(first >= Duration::from_millis(125) && first < Duration::from_millis(250));
            let fourth = delay(3);
            assert!(
                fourth >= Duration::from_millis(1_000) && fourth < Duration::from_millis(2_000)
            );
            let late = delay(40);
            assert!(late >= Duration::from_millis(7_500) && late < CAP);
        }
    }
}
