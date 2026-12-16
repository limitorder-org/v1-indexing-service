//! What signs a manifest (STATE.md 8.5; CONFIG.md 3.3 `kms_key`): the asymmetric KMS key (`ECC_NIST_P256`,
//! `SIGN_VERIFY`), asked to sign the manifest's SHA-256 as a digest with ECDSA-SHA-256, which answers DER. A
//! `fault-injection` build also takes `kms_key = "file://<path>"`, a local P-256 key in PKCS#8 PEM (ACCEPTANCE.md 1).

use p256::ecdsa::SigningKey;
use std::time::Duration;

/// A KMS call answers within this (CONTRIBUTING.md: a timeout on every network call).
const KMS_TIMEOUT: Duration = Duration::from_secs(30);

/// Why a signature was not made.
#[derive(Debug, thiserror::Error)]
pub enum SignError {
    /// The local key does not load.
    #[error("signing key: {0}")]
    Key(String),
    /// KMS refused or did not answer.
    #[error("kms: {0}")]
    Kms(String),
}

/// The manifest signer.
pub enum Signer {
    /// A local P-256 key (`fault-injection` builds only).
    Local(Box<SigningKey>),
    /// The KMS key.
    Kms {
        /// The client.
        client: aws_sdk_kms::Client,
        /// The key's id or ARN.
        key: String,
    },
}

impl std::fmt::Debug for Signer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Signer::Local(_) => f.write_str("Signer::Local"),
            Signer::Kms { key, .. } => write!(f, "Signer::Kms({key})"),
        }
    }
}

impl Signer {
    /// The signer `kms_key` names: a KMS key, or in a `fault-injection` build `file://<path>` of a local key.
    pub async fn of(
        kms_key: &str,
        aws: Option<&aws_config::SdkConfig>,
    ) -> Result<Signer, SignError> {
        if let Some(path) = kms_key.strip_prefix("file://") {
            if !cfg!(feature = "fault-injection") {
                return Err(SignError::Key(
                    "a local key needs a fault-injection build".to_owned(),
                ));
            }
            let pem = tokio::fs::read_to_string(path)
                .await
                .map_err(|e| SignError::Key(e.to_string()))?;
            let key: SigningKey = pem
                .trim()
                .parse()
                .map_err(|_| SignError::Key("no P-256 PKCS#8 PEM key".to_owned()))?;
            return Ok(Signer::Local(Box::new(key)));
        }
        let aws = aws.ok_or_else(|| SignError::Kms("no AWS configuration".to_owned()))?;
        Ok(Signer::Kms {
            client: aws_sdk_kms::Client::new(aws),
            key: kms_key.to_owned(),
        })
    }

    /// The DER signature of `digest` (a SHA-256).
    pub async fn sign(&self, digest: &[u8; 32]) -> Result<Vec<u8>, SignError> {
        match self {
            Signer::Local(key) => {
                use p256::ecdsa::signature::hazmat::PrehashSigner;
                let der: p256::ecdsa::DerSignature = key
                    .sign_prehash(digest)
                    .map_err(|e| SignError::Key(e.to_string()))?;
                Ok(der.as_bytes().to_vec())
            }
            Signer::Kms { client, key } => {
                let call = client
                    .sign()
                    .key_id(key)
                    .message(aws_sdk_kms::primitives::Blob::new(digest.to_vec()))
                    .message_type(aws_sdk_kms::types::MessageType::Digest)
                    .signing_algorithm(aws_sdk_kms::types::SigningAlgorithmSpec::EcdsaSha256)
                    .send();
                let answer = tokio::time::timeout(KMS_TIMEOUT, call)
                    .await
                    .map_err(|_| SignError::Kms("timed out".to_owned()))?
                    .map_err(|e| SignError::Kms(e.to_string()))?;
                answer
                    .signature()
                    .map(|blob| blob.as_ref().to_vec())
                    .ok_or_else(|| SignError::Kms("no signature in the answer".to_owned()))
            }
        }
    }
}
