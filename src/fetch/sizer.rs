//! The range sizer (SYNC.md 2.2): one per deployment, shared by every filter and provider. It halves on a refusal or on
//! many logs, grows on quick small answers, remembers the span a provider refused (its ceiling) and probes above it now
//! and then.

use std::time::Duration;

/// SYNC.md 2.2: a filter returning more logs than this halves the range.
pub const TARGET_LOGS: usize = 5_000;
/// SYNC.md 2.2: an answer quicker than this, with few logs, lets the range grow.
const QUICK: Duration = Duration::from_secs(3);
/// SYNC.md 2.2: after this many ranges in a row that could not grow, the ceiling is probed once.
const PROBE_AFTER: u32 = 64;

/// The size of the next range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeSizer {
    size: u64,
    max: u64,
    /// The smallest span a provider refused (and the hints' spans plus one).
    ceiling: Option<u64>,
    /// The largest span any provider answered.
    good: u64,
    /// The ceiling before a probe raised it.
    probing: Option<u64>,
    /// Ranges in a row that could not grow.
    flat: u32,
}

impl RangeSizer {
    /// `fetch.range_initial` and `fetch.range_max` (CONFIG.md 3.4).
    pub fn new(initial: u64, max: u64) -> Self {
        let max = max.max(1);
        Self {
            size: initial.clamp(1, max),
            max,
            ceiling: None,
            good: 0,
            probing: None,
            flat: 0,
        }
    }

    /// The span of the next range.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// A provider refused `[from, to]` as too big, naming `hint` (SYNC.md 2.5): the ranges to refetch instead, in
    /// order. A single block is refetched as it is: it cannot be split.
    pub fn refused(&mut self, from: u64, to: u64, hint: Option<u64>) -> Vec<(u64, u64)> {
        let span = to.saturating_sub(from).saturating_add(1);
        if self.probing.is_some_and(|probing| span >= probing) {
            self.ceiling = self.probing.take();
        }
        let hinted = hint.map_or(u64::MAX, |hint| hint.saturating_add(1));
        let ceiling = self.ceiling.unwrap_or(u64::MAX).min(span).min(hinted);
        self.ceiling = Some(ceiling);
        if self.good >= ceiling {
            // a ceiling is a span, at least 1: no floor is crossed
            self.good = ceiling.saturating_sub(1);
        }
        let below_span = hint.filter(|hint| *hint < span && *hint > 0);
        let choice = match below_span {
            Some(hint) => hint,
            None if self.good > 0 => self.good,
            None => span / 2,
        };
        // a ceiling of 1 floors at 0, which max(1) lifts
        self.size = self.size.min(choice).min(ceiling.saturating_sub(1)).max(1);
        if span <= 1 {
            return vec![(from, to)];
        }
        match below_span {
            Some(hint) => {
                let mut parts = Vec::new();
                let mut start = from;
                // block numbers stay far below u64::MAX, and a hint is at least 1
                while start <= to {
                    let end = start.saturating_add(hint.saturating_sub(1)).min(to);
                    parts.push((start, end));
                    match end.checked_add(1) {
                        Some(next) => start = next,
                        None => break,
                    }
                }
                parts
            }
            None => {
                // from <= to, far below u64::MAX
                let mid = from.saturating_add(to.saturating_sub(from) / 2);
                vec![(from, mid), (mid.saturating_add(1), to)]
            }
        }
    }

    /// One filter of a range returned `logs` logs (SYNC.md 2.2, "Many logs").
    pub fn filter_logs(&mut self, logs: usize) {
        if logs > TARGET_LOGS {
            self.size = (self.size / 2).max(1);
        }
    }

    /// A range of `span` blocks was answered with at most `logs` logs a filter, in `elapsed` (SYNC.md 2.2,
    /// "Growth").
    pub fn answered(&mut self, span: u64, logs: usize, elapsed: Duration) {
        self.good = self.good.max(span);
        if let Some(ceiling) = self.ceiling
            && self.good >= ceiling
        {
            self.good = ceiling.saturating_sub(1);
        }
        if self.probing.is_some_and(|probing| span >= probing) {
            self.probing = None;
        }
        if span < self.size || logs >= TARGET_LOGS / 4 || elapsed >= QUICK {
            return;
        }
        // a size is at most range_max, a u32
        let mut next = self.max.min(self.size.saturating_mul(2));
        if let Some(ceiling) = self.ceiling {
            let between = self.good.saturating_add(ceiling) / 2;
            next = next.min(self.size.max(between));
        }
        if next <= self.size && self.size < self.max {
            // reset at PROBE_AFTER, or growth resets it
            self.flat = self.flat.saturating_add(1);
            if self.flat >= PROBE_AFTER
                && self.probing.is_none()
                && let Some(ceiling) = self.ceiling
            {
                self.probing = Some(ceiling);
                // ceil(1.5 × ceiling)
                self.ceiling = Some(ceiling.saturating_add(ceiling.saturating_add(1) / 2));
                self.flat = 0;
            }
        } else {
            self.flat = 0;
        }
        self.size = next.max(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const QUICKLY: Duration = Duration::from_millis(100);

    /// Spec: SYNC 2.2 (starts at range_initial; a refusal without a hint halves the range and refetches its halves; a
    /// hint below the span is the new size and the refetch's chunk; the ceiling is min(span, hint + 1))
    #[test]
    fn a_refusal_shrinks_and_splits() {
        let mut sizer = RangeSizer::new(5_000, 100_000);
        assert_eq!(sizer.size(), 5_000);
        assert_eq!(
            sizer.refused(100, 5_099, None),
            vec![(100, 2_599), (2_600, 5_099)]
        );
        assert_eq!(sizer.size(), 2_500);
        let mut sizer = RangeSizer::new(5_000, 100_000);
        assert_eq!(
            sizer.refused(0, 4_999, Some(2_000)),
            vec![(0, 1_999), (2_000, 3_999), (4_000, 4_999)]
        );
        assert_eq!(sizer.size(), 2_000);
        // a range at the ceiling cannot grow past it again
        sizer.answered(2_000, 10, QUICKLY);
        assert_eq!(
            sizer.size(),
            2_000,
            "next = min(4,000, max(2,000, (2,000 + 2,001) / 2))"
        );
        // a single block is refetched as it is
        assert_eq!(sizer.refused(7, 7, None), vec![(7, 7)]);
        assert_eq!(sizer.size(), 1);
    }

    /// Spec: SYNC 2.2 (good: the largest span answered, which a later refusal without a hint falls back to)
    #[test]
    fn a_refusal_falls_back_to_the_largest_span_answered() {
        let mut sizer = RangeSizer::new(1_000, 100_000);
        sizer.answered(1_000, 10, QUICKLY);
        assert_eq!(sizer.size(), 2_000);
        sizer.answered(2_000, 10, QUICKLY);
        assert_eq!(sizer.size(), 4_000);
        sizer.refused(0, 3_999, None);
        assert_eq!(
            sizer.size(),
            2_000,
            "good = 2,000, below the ceiling of 4,000"
        );
    }

    /// Spec: SYNC 2.2 (more than targetLogs logs from one filter halves; growth only after a span ≥ rangeSize with
    /// fewer than targetLogs / 4 logs in under 3 s, doubling up to range_max)
    #[test]
    fn logs_and_time_steer_the_growth() {
        let mut sizer = RangeSizer::new(5_000, 8_000);
        sizer.filter_logs(TARGET_LOGS + 1);
        assert_eq!(sizer.size(), 2_500);
        sizer.answered(2_500, TARGET_LOGS / 4, QUICKLY);
        assert_eq!(sizer.size(), 2_500, "too many logs to grow");
        sizer.answered(2_500, 10, QUICK);
        assert_eq!(sizer.size(), 2_500, "too slow to grow");
        sizer.answered(1_000, 10, QUICKLY);
        assert_eq!(sizer.size(), 2_500, "a shorter span does not grow it");
        sizer.answered(2_500, 10, QUICKLY);
        sizer.answered(5_000, 10, QUICKLY);
        assert_eq!(sizer.size(), 8_000, "range_max caps it");
    }

    /// Spec: SYNC 2.2 (after 64 ranges in a row that could not grow, the ceiling is probed once at ceil(1.5 ×
    /// ceiling); a refusal of a span ≥ the old ceiling restores it; an answer of one clears the probe)
    #[test]
    fn the_ceiling_is_probed_after_64_flat_ranges() {
        let mut sizer = RangeSizer::new(1_000, 100_000);
        sizer.refused(0, 999, None);
        assert_eq!(sizer.size(), 500);
        sizer.answered(500, 10, QUICKLY);
        assert_eq!(sizer.size(), 750, "between good 500 and the ceiling 1,000");
        // it creeps up to 999, below the ceiling, then cannot grow: 64 such ranges probe the ceiling
        let mut rounds = 0;
        while sizer.probing.is_none() && rounds < 1_000 {
            sizer.answered(sizer.size(), 10, QUICKLY);
            rounds += 1;
        }
        assert_eq!(sizer.size(), 999);
        assert_eq!(sizer.ceiling, Some(1_500));
        assert_eq!(sizer.probing, Some(1_000));
        sizer.refused(0, 1_099, None);
        assert_eq!(
            sizer.ceiling,
            Some(1_000),
            "a refused span ≥ the old ceiling restores it"
        );
        assert_eq!(sizer.probing, None);
    }
}
