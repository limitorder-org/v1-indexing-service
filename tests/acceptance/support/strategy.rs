//! What a FlipStrategy itself says of its pairs (EVENTS.md 5.6, "Pairs and legs"): `legPairOf` and `pairOf`, read from
//! the chain at its head. They are the truth that the service's bindings and pairs are held to.

use super::actions::{Abi, abi_call};
use super::anvil::Anvil;
use alloy_primitives::{Address, U256};
use serde_json::json;

/// A live pair as `pairOf` gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Legs {
    pub(crate) bid_pos: u32,
    pub(crate) ask_pos: u32,
    pub(crate) bid_tick: u32,
    pub(crate) ask_tick: u32,
}

/// `eth_call` of `data` to `to` at the head: the answer's words.
pub(crate) async fn words(anvil: &Anvil, to: Address, data: &[u8]) -> Vec<U256> {
    words_at(anvil, to, data, "latest").await
}

/// As [`words`], at the block `block` (a number or a tag).
pub(crate) async fn words_at(anvil: &Anvil, to: Address, data: &[u8], block: &str) -> Vec<U256> {
    let answer: String = anvil
        .call(
            "eth_call",
            json!([{ "to": format!("{to:#x}"), "data": format!("0x{}", alloy_primitives::hex::encode(data)) }, block]),
        )
        .await;
    let bytes = alloy_primitives::hex::decode(answer).unwrap();
    let (words, rest) = bytes.as_chunks::<32>();
    assert!(rest.is_empty(), "no whole words: {bytes:?}");
    words.iter().map(|w| U256::from_be_bytes(*w)).collect()
}

fn small(word: U256) -> u32 {
    u32::try_from(word).unwrap()
}

/// `legPairOf(c, pos)`: the id of the pair `strategy` bound the position to, none when it never bound it.
pub(crate) async fn leg_pair_of(
    anvil: &Anvil,
    strategy: Address,
    c: U256,
    pos: u32,
) -> Option<u32> {
    let data = abi_call(
        "legPairOf(uint256,uint32)",
        vec![Abi::Word(c), Abi::uint(u64::from(pos))],
    );
    let answer = words(anvil, strategy, &data).await;
    (!answer[0].is_zero()).then(|| small(answer[1]))
}

/// `pairOf(c, pair_id)`: the pair's legs, none once it is not live.
pub(crate) async fn pair_of(
    anvil: &Anvil,
    strategy: Address,
    c: U256,
    pair_id: u32,
) -> Option<Legs> {
    let data = abi_call(
        "pairOf(uint256,uint32)",
        vec![Abi::Word(c), Abi::uint(u64::from(pair_id))],
    );
    let answer = words(anvil, strategy, &data).await;
    (!answer[4].is_zero()).then(|| Legs {
        bid_pos: small(answer[0]),
        ask_pos: small(answer[1]),
        bid_tick: small(answer[2]),
        ask_tick: small(answer[3]),
    })
}
