//! The object store of the snapshots (STATE.md 8.2): S3 with conditional writes (`If-None-Match: *` for an immutable
//! object or a first manifest, `If-Match: <ETag>` for a manifest's compare-and-write), object tags for retention
//! (`olobook-retention=superseded`) and listings for the sweep. A `fault-injection` build also takes `bucket =
//! "file://<dir>"`, a local directory with the same conditional semantics, which appends the key of every object it
//! writes (not its tags) and the writing process's id to `writes.log` at its root, so that a test counts the writes
//! and tells whose each is (ACCEPTANCE.md 1).

use aws_sdk_s3::primitives::ByteStream;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The tag that makes the bucket's lifecycle rule expire a superseded object (STATE.md 8.2, "Retention").
pub const RETENTION_KEY: &str = "olobook-retention";
/// Its value.
pub const RETENTION_VALUE: &str = "superseded";
/// An S3 call answers within this (CONTRIBUTING.md: a timeout on every network call).
const S3_TIMEOUT: Duration = Duration::from_secs(60);

/// Why an object operation failed.
#[derive(Debug, thiserror::Error)]
#[error("object store: {0}")]
pub struct ObjectError(pub String);

fn err(e: impl std::fmt::Display) -> ObjectError {
    ObjectError(e.to_string())
}

/// A listed object (STATE.md 8.2, "Sweep").
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listed {
    /// Its key.
    pub key: String,
    /// When it was uploaded, unix seconds.
    pub uploaded: u64,
    /// Whether it carries the retention tag.
    pub tagged: bool,
}

/// The object store.
#[derive(Debug)]
pub enum Objects {
    /// A local directory (`fault-injection` builds only).
    Local(PathBuf),
    /// An S3 bucket.
    S3 {
        /// The client.
        client: aws_sdk_s3::Client,
        /// The bucket.
        bucket: String,
    },
}

fn etag_of(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A key's path under a local store's root; keys are relative and never climb out of it.
fn local_path(root: &Path, key: &str) -> Result<PathBuf, ObjectError> {
    if key.starts_with('/') || key.split('/').any(|part| part == ".." || part.is_empty()) {
        return Err(ObjectError(format!("no such key: {key}")));
    }
    Ok(root.join(key))
}

/// Appends a write of the object `key` to the local store's `writes.log`, under the store's lock: one line a write, in
/// order, `<key> <process id>`.
async fn record_write(root: &Path, key: &str) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut log = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join("writes.log"))
        .await?;
    log.write_all(format!("{key} {}\n", std::process::id()).as_bytes())
        .await?;
    log.flush().await
}

fn tags_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".tags");
    PathBuf::from(name)
}

/// The local store's lock for a compare-and-write: a directory made atomically, released by removing it.
struct LocalLock(PathBuf);

impl LocalLock {
    async fn take(root: &Path) -> Result<LocalLock, ObjectError> {
        let path = root.join(".lock");
        for _ in 0..500 {
            match tokio::fs::create_dir(&path).await {
                Ok(()) => return Ok(LocalLock(path)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(e) => return Err(err(e)),
            }
        }
        Err(ObjectError("the local store's lock is held".to_owned()))
    }

    async fn release(self) {
        drop(tokio::fs::remove_dir(&self.0).await);
    }
}

/// Whether an S3 error is a precondition that failed (HTTP 412).
fn precondition_failed<E>(error: &aws_sdk_s3::error::SdkError<E>) -> bool {
    error
        .raw_response()
        .is_some_and(|r| r.status().as_u16() == 412)
}

impl Objects {
    /// The store `bucket` names: an S3 bucket, or in a `fault-injection` build `file://<dir>`.
    pub fn of(bucket: &str, aws: Option<&aws_config::SdkConfig>) -> Result<Objects, ObjectError> {
        if let Some(dir) = bucket.strip_prefix("file://") {
            if !cfg!(feature = "fault-injection") {
                return Err(ObjectError(
                    "a local store needs a fault-injection build".to_owned(),
                ));
            }
            return Ok(Objects::Local(PathBuf::from(dir)));
        }
        let aws = aws.ok_or_else(|| ObjectError("no AWS configuration".to_owned()))?;
        Ok(Objects::S3 {
            client: aws_sdk_s3::Client::new(aws),
            bucket: bucket.to_owned(),
        })
    }

    /// An object's bytes and ETag; none when there is no such object.
    pub async fn get(&self, key: &str) -> Result<Option<(Vec<u8>, String)>, ObjectError> {
        match self {
            Objects::Local(root) => match tokio::fs::read(local_path(root, key)?).await {
                Ok(bytes) => {
                    let etag = etag_of(&bytes);
                    Ok(Some((bytes, etag)))
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(err(e)),
            },
            Objects::S3 { client, bucket } => {
                let call = client.get_object().bucket(bucket).key(key).send();
                let answer = match tokio::time::timeout(S3_TIMEOUT, call).await.map_err(err)? {
                    Ok(answer) => answer,
                    Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 404) => {
                        return Ok(None);
                    }
                    Err(e) => return Err(err(e)),
                };
                let etag = answer.e_tag().unwrap_or_default().to_owned();
                let bytes = tokio::time::timeout(S3_TIMEOUT, answer.body.collect())
                    .await
                    .map_err(err)?
                    .map_err(err)?
                    .into_bytes()
                    .to_vec();
                Ok(Some((bytes, etag)))
            }
        }
    }

    /// Writes `key` only when no object is there (`If-None-Match: *`); whether it wrote it.
    pub async fn put_new(&self, key: &str, bytes: Vec<u8>) -> Result<bool, ObjectError> {
        self.put_if(key, bytes, None).await
    }

    /// Writes `key` when its ETag is `etag`, or when there is none and `etag` is none (`If-Match`, `If-None-Match:
    /// *`); false when the precondition failed.
    pub async fn put_if(
        &self,
        key: &str,
        bytes: Vec<u8>,
        etag: Option<&str>,
    ) -> Result<bool, ObjectError> {
        match self {
            Objects::Local(root) => {
                let path = local_path(root, key)?;
                if let Some(parent) = path.parent() {
                    tokio::fs::create_dir_all(parent).await.map_err(err)?;
                }
                let lock = LocalLock::take(root).await?;
                let current = match tokio::fs::read(&path).await {
                    Ok(old) => Some(etag_of(&old)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => {
                        lock.release().await;
                        return Err(err(e));
                    }
                };
                let written = if current.as_deref() == etag {
                    let temp = path.with_extension("partial");
                    let write = async {
                        tokio::fs::write(&temp, &bytes).await?;
                        tokio::fs::rename(&temp, &path).await
                    };
                    let written = write.await.map_err(err).map(|()| true);
                    // the object is there once renamed: a log that fails is the test's to see, not a failed write
                    if written.is_ok()
                        && let Err(error) = record_write(root, key).await
                    {
                        tracing::error!(%error, key, "the local store's writes.log missed a write");
                    }
                    written
                } else {
                    Ok(false)
                };
                lock.release().await;
                written
            }
            Objects::S3 { client, bucket } => {
                let mut call = client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from(bytes));
                call = match etag {
                    Some(etag) => call.if_match(etag),
                    None => call.if_none_match("*"),
                };
                match tokio::time::timeout(S3_TIMEOUT, call.send())
                    .await
                    .map_err(err)?
                {
                    Ok(_) => Ok(true),
                    Err(e) if precondition_failed(&e) => Ok(false),
                    Err(e) => Err(err(e)),
                }
            }
        }
    }

    /// Clears the retention tag of `key` (`DeleteObjectTagging`).
    pub async fn clear_tag(&self, key: &str) -> Result<(), ObjectError> {
        match self {
            Objects::Local(root) => {
                match tokio::fs::remove_file(tags_path(&local_path(root, key)?)).await {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(err(e)),
                    _ => Ok(()),
                }
            }
            Objects::S3 { client, bucket } => {
                let call = client
                    .delete_object_tagging()
                    .bucket(bucket)
                    .key(key)
                    .send();
                tokio::time::timeout(S3_TIMEOUT, call)
                    .await
                    .map_err(err)?
                    .map_err(err)?;
                Ok(())
            }
        }
    }

    /// Gives `key` the retention tag (`PutObjectTagging`).
    pub async fn tag_superseded(&self, key: &str) -> Result<(), ObjectError> {
        match self {
            Objects::Local(root) => {
                let tags = format!("{RETENTION_KEY}={RETENTION_VALUE}");
                tokio::fs::write(tags_path(&local_path(root, key)?), tags)
                    .await
                    .map_err(err)
            }
            Objects::S3 { client, bucket } => {
                let tag = aws_sdk_s3::types::Tag::builder()
                    .key(RETENTION_KEY)
                    .value(RETENTION_VALUE)
                    .build()
                    .map_err(err)?;
                let tagging = aws_sdk_s3::types::Tagging::builder()
                    .tag_set(tag)
                    .build()
                    .map_err(err)?;
                let call = client
                    .put_object_tagging()
                    .bucket(bucket)
                    .key(key)
                    .tagging(tagging)
                    .send();
                tokio::time::timeout(S3_TIMEOUT, call)
                    .await
                    .map_err(err)?
                    .map_err(err)?;
                Ok(())
            }
        }
    }

    /// Every object under `prefix`, with its upload time and whether it carries the retention tag.
    pub async fn list(&self, prefix: &str) -> Result<Vec<Listed>, ObjectError> {
        match self {
            Objects::Local(root) => list_local(root, prefix).await,
            Objects::S3 { client, bucket } => {
                let mut listed = Vec::new();
                let mut pages = client
                    .list_objects_v2()
                    .bucket(bucket)
                    .prefix(prefix)
                    .into_paginator()
                    .send();
                while let Some(page) = tokio::time::timeout(S3_TIMEOUT, pages.next())
                    .await
                    .map_err(err)?
                {
                    for object in page.map_err(err)?.contents() {
                        let Some(key) = object.key() else { continue };
                        let call = client.get_object_tagging().bucket(bucket).key(key).send();
                        let tags = tokio::time::timeout(S3_TIMEOUT, call)
                            .await
                            .map_err(err)?
                            .map_err(err)?;
                        listed.push(Listed {
                            key: key.to_owned(),
                            uploaded: object
                                .last_modified()
                                .and_then(|t| u64::try_from(t.secs()).ok())
                                .unwrap_or(0),
                            tagged: tags.tag_set().iter().any(|t| t.key() == RETENTION_KEY),
                        });
                    }
                }
                Ok(listed)
            }
        }
    }
}

/// A local store's listing: every file under `prefix` but the tags files.
async fn list_local(root: &Path, prefix: &str) -> Result<Vec<Listed>, ObjectError> {
    let mut listed = Vec::new();
    let mut dirs = vec![root.join(prefix.trim_end_matches('/'))];
    while let Some(dir) = dirs.pop() {
        let mut entries = match tokio::fs::read_dir(&dir).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(err(e)),
        };
        while let Some(entry) = entries.next_entry().await.map_err(err)? {
            let path = entry.path();
            let meta = entry.metadata().await.map_err(err)?;
            if meta.is_dir() {
                dirs.push(path);
                continue;
            }
            let name = path.to_string_lossy();
            if name.ends_with(".tags") || name.ends_with(".partial") {
                continue;
            }
            let key = path
                .strip_prefix(root)
                .map_err(err)?
                .to_string_lossy()
                .replace('\\', "/");
            let uploaded = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map_or(0, |d| d.as_secs());
            listed.push(Listed {
                key,
                uploaded,
                tagged: tokio::fs::try_exists(tags_path(&path))
                    .await
                    .unwrap_or(false),
            });
        }
    }
    listed.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(listed)
}

/// The wall clock's unix seconds (retention's 24 hours, STATE.md 8.2; never part of the state).
pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec: STATE 8.2 (an immutable object is written with `If-None-Match: *`, so a second write of its name is a
    /// precondition failure; a manifest is written by compare-and-write on its ETag; retention tags; the sweep's
    /// listing)
    #[tokio::test]
    async fn the_local_store_keeps_s3s_conditional_writes() {
        let dir = std::env::temp_dir().join(format!("olobook-objects-{}", std::process::id()));
        drop(tokio::fs::remove_dir_all(&dir).await);
        let store = Objects::Local(dir.clone());
        assert!(
            store
                .put_new("a/b/x.snap.zst", b"one".to_vec())
                .await
                .unwrap()
        );
        assert!(
            !store
                .put_new("a/b/x.snap.zst", b"two".to_vec())
                .await
                .unwrap(),
            "never overwritten"
        );
        let (bytes, etag) = store.get("a/b/x.snap.zst").await.unwrap().unwrap();
        assert_eq!(bytes, b"one");
        assert!(
            store
                .put_if("a/latest.json", b"m1".to_vec(), None)
                .await
                .unwrap()
        );
        let (_, m1) = store.get("a/latest.json").await.unwrap().unwrap();
        assert!(
            !store
                .put_if("a/latest.json", b"m2".to_vec(), None)
                .await
                .unwrap(),
            "one exists"
        );
        assert!(
            !store
                .put_if("a/latest.json", b"m2".to_vec(), Some(&etag))
                .await
                .unwrap(),
            "another ETag"
        );
        assert!(
            store
                .put_if("a/latest.json", b"m2".to_vec(), Some(&m1))
                .await
                .unwrap()
        );
        store.tag_superseded("a/b/x.snap.zst").await.unwrap();
        let listed = store.list("a/b/").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert!(listed[0].tagged && listed[0].key == "a/b/x.snap.zst");
        store.clear_tag("a/b/x.snap.zst").await.unwrap();
        assert!(!store.list("a/b/").await.unwrap()[0].tagged);
        assert!(store.get("a/missing").await.unwrap().is_none());
        assert!(store.get("../x").await.is_err());
        drop(tokio::fs::remove_dir_all(&dir).await);
    }
}
