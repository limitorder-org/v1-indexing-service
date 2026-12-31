//! The manifest (STATE.md 8.5): `latest.json`, its canonical JSON (RFC 8785: keys sorted by their UTF-16 code units,
//! no whitespace, every number an integer of at most 2^53 − 1), and its signature: ECDSA P-256 (DER, hex) over the
//! SHA-256 of the canonical JSON without the `signature` member. A manifest with a larger number, or a fraction, is
//! neither signed nor accepted.

use p256::ecdsa::signature::hazmat::PrehashVerifier;
use p256::ecdsa::{DerSignature, VerifyingKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// RFC 8785 writes a number as an IEEE 754 double: a manifest's numbers stay at or below 2^53 − 1.
const MAX_SAFE: u64 = (1 << 53) - 1;

/// The format of the snapshot file and its manifest (STATE.md 8.4, 8.5).
pub const FORMAT: u16 = 1;

/// Why a manifest is refused.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ManifestError {
    /// It is no JSON of the manifest's shape.
    #[error("manifest: {0}")]
    Shape(String),
    /// A number is a fraction, negative, or above 2^53 − 1.
    #[error("manifest: the number {0} is not an integer of at most 2^53 - 1")]
    Number(String),
    /// It has no signature, or the signature does not verify with the key.
    #[error("manifest signature: {0}")]
    Signature(String),
}

/// A source a manifest names (STATE.md 8.5 `sources`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Source {
    /// Lowercase hex address.
    pub address: String,
    /// Its start block.
    pub start_block: u64,
}

/// The deployment's history coverage (STATE.md 8.5 `historyFrom`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryFrom {
    /// The first block with history rows.
    pub block: u64,
    /// Every block after this time has its rows.
    pub time: u64,
}

/// `latest.json` (STATE.md 8.5).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Manifest {
    /// The file format, 1.
    pub format: u16,
    /// The reducer version that made it.
    pub reducer_version: u32,
    /// The chain id.
    pub chain_id: u64,
    /// The book, lowercase hex.
    pub book: String,
    /// The snapshot's block.
    pub block: u64,
    /// Its hash.
    pub block_hash: String,
    /// Its time, unix seconds.
    pub block_time: u64,
    /// The full hash (STATE.md 9.1) of the state at the block.
    pub state_hash: String,
    /// `book`, the one source this build names. An exporter also reads the pointer of the stack before it, which may
    /// name more.
    pub sources: BTreeMap<String, Source>,
    /// The coverage of the deployment that made it.
    pub history_from: HistoryFrom,
    /// The stack that made it.
    pub stack: String,
    /// The immutable object's key.
    pub object: String,
    /// The object's size.
    pub size: u64,
    /// The object's SHA-256, `0x` hex.
    pub sha256: String,
    /// When it was made, RFC 3339 in UTC.
    pub created_at: String,
    /// The signature, `0x` hex of DER; none before signing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
}

/// RFC 8785's string: `"` and `\` escaped, control characters as their short escapes or `\u00xx`, the rest as is.
fn string(out: &mut String, text: &str) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
}

/// The canonical JSON of `value` (RFC 8785, for the shapes a manifest holds).
pub fn canonical(value: &Value) -> Result<String, ManifestError> {
    let mut out = String::new();
    write(&mut out, value)?;
    Ok(out)
}

fn write(out: &mut String, value: &Value) -> Result<(), ManifestError> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => match n.as_u64().filter(|n| *n <= MAX_SAFE) {
            Some(n) => out.push_str(&n.to_string()),
            None => return Err(ManifestError::Number(n.to_string())),
        },
        Value::String(s) => string(out, s),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write(out, item)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by_key(|k| k.encode_utf16().collect::<Vec<u16>>());
            out.push('{');
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                string(out, key);
                out.push(':');
                if let Some(item) = map.get(key) {
                    write(out, item)?;
                }
            }
            out.push('}');
        }
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let digits = text.strip_prefix("0x")?;
    if digits.len() % 2 != 0 {
        return None;
    }
    (0..digits.len())
        .step_by(2)
        .map(|i| {
            digits
                .get(i..i.checked_add(2)?)
                .and_then(|d| u8::from_str_radix(d, 16).ok())
        })
        .collect()
}

impl Manifest {
    /// What the signature covers: the SHA-256 of the canonical JSON without `signature`.
    pub fn digest(&self) -> Result<[u8; 32], ManifestError> {
        let mut unsigned = self.clone();
        unsigned.signature = None;
        let value =
            serde_json::to_value(&unsigned).map_err(|e| ManifestError::Shape(e.to_string()))?;
        let mut digest = [0_u8; 32];
        digest.copy_from_slice(&Sha256::digest(canonical(&value)?.as_bytes()));
        Ok(digest)
    }

    /// Sets the signature from its DER bytes.
    pub fn sign_with(&mut self, der: &[u8]) {
        self.signature = Some(format!("0x{}", hex(der)));
    }

    /// The file: the canonical JSON with the signature.
    pub fn to_bytes(&self) -> Result<Vec<u8>, ManifestError> {
        let value = serde_json::to_value(self).map_err(|e| ManifestError::Shape(e.to_string()))?;
        Ok(canonical(&value)?.into_bytes())
    }

    /// A manifest file: its shape, and every number an integer of at most 2^53 − 1.
    pub fn parse(bytes: &[u8]) -> Result<Manifest, ManifestError> {
        let value: Value =
            serde_json::from_slice(bytes).map_err(|e| ManifestError::Shape(e.to_string()))?;
        canonical(&value)?;
        serde_json::from_value(value).map_err(|e| ManifestError::Shape(e.to_string()))
    }

    /// Checks the signature with the PEM `SubjectPublicKeyInfo` of a P-256 key (STATE.md 8.3 step 1).
    pub fn verify(&self, public_key_pem: &str) -> Result<(), ManifestError> {
        let key: VerifyingKey = public_key_pem.trim().parse().map_err(|_| {
            ManifestError::Signature("the public key is no P-256 PEM key".to_owned())
        })?;
        let der = self
            .signature
            .as_deref()
            .and_then(unhex)
            .ok_or_else(|| ManifestError::Signature("no signature".to_owned()))?;
        let signature = DerSignature::from_bytes(&der)
            .map_err(|_| ManifestError::Signature("the signature is no DER".to_owned()))?;
        key.verify_prehash(&self.digest()?, &signature)
            .map_err(|_| ManifestError::Signature("it does not verify".to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use p256::ecdsa::SigningKey;
    use p256::ecdsa::signature::hazmat::PrehashSigner;
    use p256::pkcs8::{EncodePublicKey, LineEnding};

    fn manifest() -> Manifest {
        Manifest {
            format: FORMAT,
            reducer_version: 1,
            chain_id: 56,
            book: "0x1111111111111111111111111111111111111111".to_owned(),
            block: 1_050_559,
            block_hash: format!("0x{}", "11".repeat(32)),
            block_time: 1_795_536_000,
            state_hash: format!("0x{}", "22".repeat(32)),
            sources: BTreeMap::from([(
                "book".to_owned(),
                Source {
                    address: "0x1111111111111111111111111111111111111111".to_owned(),
                    start_block: 1_000_000,
                },
            )]),
            history_from: HistoryFrom {
                block: 1_000_000,
                time: 1_795_517_245,
            },
            stack: "r1-e1-a".to_owned(),
            object: "56/0x1111/stacks/r1-e1-a/snapshots/x.snap.zst".to_owned(),
            size: 123,
            sha256: format!("0x{}", "33".repeat(32)),
            created_at: "2026-11-25T00:03:12Z".to_owned(),
            signature: None,
        }
    }

    /// Spec: STATE 8.5 (the canonical JSON: keys sorted, no whitespace, numbers integers at most 2^53 − 1; a larger
    /// one is refused)
    #[test]
    fn the_canonical_json_sorts_keys_and_refuses_large_numbers() {
        let value = serde_json::json!({ "b": 1, "a": { "d": "x\"y", "c": [2, 3] } });
        assert_eq!(
            canonical(&value).unwrap(),
            r#"{"a":{"c":[2,3],"d":"x\"y"},"b":1}"#
        );
        let big = serde_json::json!({ "n": 9_007_199_254_740_992_u64 });
        assert!(matches!(canonical(&big), Err(ManifestError::Number(_))));
        assert!(matches!(
            canonical(&serde_json::json!({ "n": 1.5 })),
            Err(ManifestError::Number(_))
        ));
        let text = String::from_utf8(manifest().to_bytes().unwrap()).unwrap();
        assert!(
            text.starts_with(r#"{"block":1050559,"blockHash":"#),
            "{text}"
        );
        assert!(!text.contains(' '));
    }

    /// Spec: STATE 8.5 (the signature: ECDSA P-256, DER hex, over the SHA-256 of the canonical JSON without
    /// `signature`), 8.3 step 1 (the signature checked with `snapshot_pubkey`)
    #[test]
    fn a_signed_manifest_verifies_and_a_changed_one_does_not() {
        let key = SigningKey::from_slice(&[7_u8; 32]).unwrap();
        let pem = key
            .verifying_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap();
        let mut signed = manifest();
        let der: DerSignature = key.sign_prehash(&signed.digest().unwrap()).unwrap();
        signed.sign_with(der.as_bytes());
        let parsed = Manifest::parse(&signed.to_bytes().unwrap()).unwrap();
        assert_eq!(parsed, signed);
        parsed.verify(&pem).unwrap();
        let mut changed = parsed.clone();
        changed.block += 1;
        assert!(
            changed.verify(&pem).is_err(),
            "a changed field breaks the signature"
        );
        let other = SigningKey::from_slice(&[9_u8; 32]).unwrap();
        let other_pem = other
            .verifying_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap();
        assert!(
            parsed.verify(&other_pem).is_err(),
            "another key does not verify it"
        );
        let mut unsigned = parsed;
        unsigned.signature = None;
        assert!(unsigned.verify(&pem).is_err());
    }
}
