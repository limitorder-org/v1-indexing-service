//! A process's metrics (SYNC.md 9) as the scenarios read them from its Prometheus text: a series' values summed by the
//! values of some of its labels.

use std::collections::BTreeMap;

/// The sum of `name`'s series in a Prometheus text by the values of `labels`, joined with `/`; a series whose sum is 0
/// is left out.
pub(crate) fn series(text: &str, name: &str, labels: &[&str]) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    for line in text.lines() {
        let Some(rest) = line.strip_prefix(name) else {
            continue;
        };
        let (inner, value) = match rest.strip_prefix('{') {
            Some(labelled) => labelled.split_once("} ").unwrap(),
            None if rest.starts_with(' ') => ("", rest.trim()),
            None => continue,
        };
        let pairs: BTreeMap<&str, &str> = (inner.split(','))
            .filter_map(|pair| pair.split_once('='))
            .map(|(k, v)| (k, v.trim_matches('"')))
            .collect();
        let key: Vec<&str> = (labels.iter())
            .map(|l| pairs.get(l).copied().unwrap_or(""))
            .collect();
        *out.entry(key.join("/")).or_insert(0) += value.trim().parse::<u64>().unwrap();
    }
    out.retain(|_, n| *n > 0);
    out
}

/// `olobook_live_blocks_total` by `reason`: the blocks the live mode applied (SYNC.md 9, 10.4).
pub(crate) fn live_blocks(text: &str) -> BTreeMap<String, u64> {
    series(text, "olobook_live_blocks_total", &["reason"])
}

/// `olobook_tokens_pending`: the tokens whose metadata is not read yet (SYNC.md 5.3, 9).
pub(crate) fn tokens_pending(text: &str) -> u64 {
    series(text, "olobook_tokens_pending", &[]).values().sum()
}

/// `olobook_live_handovers_total` by `reason`: the live mode's handovers to catch-up mode (SYNC.md 9, 10.1).
pub(crate) fn handovers(text: &str) -> BTreeMap<String, u64> {
    series(text, "olobook_live_handovers_total", &["reason"])
}
