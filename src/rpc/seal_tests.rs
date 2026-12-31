//! Tests of a pushed header's seal (SYNC.md 10.4, "Pushed headers") on headers public nodes pushed to a `newHeads`
//! subscription (tests/fixtures/pushed-heads): Robinhood Chain's (Arbitrum Nitro), Base's (the OP Stack) and
//! Ethereum's. The hash each must give is the chain's own.

use super::*;
use serde_json::json;

fn heads() -> [Value; 3] {
    [
        include_str!("../../tests/fixtures/pushed-heads/robinhood.json"),
        include_str!("../../tests/fixtures/pushed-heads/base.json"),
        include_str!("../../tests/fixtures/pushed-heads/ethereum.json"),
    ]
    .map(|text| serde_json::from_str(text).unwrap())
}

fn seal(header: &Value) -> Seal {
    of(
        header,
        serde_json::from_value(header["hash"].clone()).unwrap(),
    )
}

/// Spec: SYNC 10.4 ("Pushed headers": a header whose fields give the hash it states is proven); expected values: the
/// chains' own hashes, tests/fixtures/pushed-heads
#[test]
fn a_real_header_gives_its_own_hash() {
    for header in heads() {
        assert_eq!(seal(&header), Seal::Proven, "{}", header["number"]);
    }
}

/// Spec: SYNC 10.4 ("Pushed headers": a header with a changed field, a zeroed bloom among them, does not give the hash
/// it states; one that does not state its own field's value is never proven)
#[test]
fn a_header_with_a_changed_field_gives_another_hash() {
    for header in heads() {
        for (name, value) in [
            ("logsBloom", json!(Bloom::ZERO)),
            ("parentHash", json!(B256::ZERO)),
            ("timestamp", json!("0x1")),
            ("number", json!("0x1")),
            ("baseFeePerGas", json!("0x1")),
        ] {
            let mut changed = header.clone();
            changed[name] = value;
            assert_eq!(seal(&changed), Seal::Broken, "{name}");
        }
    }
    // a field a later fork added is hashed too: Base's and Ethereum's `requestsHash`
    for mut header in heads().into_iter().skip(1) {
        header["requestsHash"] = json!(B256::ZERO);
        assert_eq!(seal(&header), Seal::Broken);
    }
}

/// Spec: SYNC 10.4 ("Pushed headers": a header that lacks a field, or whose field does not decode, proves nothing)
#[test]
fn a_header_that_lacks_a_field_proves_nothing() {
    for header in heads() {
        for name in ["logsBloom", "stateRoot", "extraData", "baseFeePerGas"] {
            for value in [None, Some(Value::Null), Some(json!("0xzz"))] {
                let mut lacking = header.clone();
                match value {
                    Some(value) => lacking[name] = value,
                    None => drop(lacking.as_object_mut().unwrap().remove(name)),
                }
                assert_eq!(seal(&lacking), Seal::Lacking, "{name}");
            }
        }
    }
    // a missing field with a later one given
    let mut lacking = heads()[1].clone();
    lacking["blobGasUsed"] = Value::Null;
    assert_eq!(seal(&lacking), Seal::Lacking);
}
