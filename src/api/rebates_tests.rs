//! Tests of the rebates' held sums (ALGORITHMS.md 6; API.md 6.4).

use super::*;

/// Spec: ALGORITHMS 6 (the lifetime sums, paid over every record and unclaimed over the live ones, held at
/// 2^256 − 1 past it; paid unknown for an imported deployment), API 6.4 (`lifetime`, `summary.rebate`), EVENTS 1.5
#[test]
fn the_lifetime_sums_are_held() {
    let max = U256::MAX;
    let u = U256::from;
    assert_eq!(
        lifetime_sums(Some(u(5)), &[(u(1), u(2)), (u(3), u(4))]),
        (Some(u(9)), u(6))
    );
    assert_eq!(
        lifetime_sums(Some(max), &[(u(1), max), (u(3), u(4))]),
        (Some(max), max)
    );
    assert_eq!(lifetime_sums(None, &[(max, u(1))]), (None, u(1)));
    assert_eq!(
        held_sum([max, max, u(1)].into_iter(), U256::ZERO),
        max,
        "in whatever order"
    );
    assert_eq!(held_sum([u(1), max].into_iter(), u(2)), max);
    assert_eq!(held_sum(std::iter::empty(), u(2)), u(2));
}
