//! The snapshot export (STATE.md 8.2) on scenario A's committed state, to a local object store signed with a local key
//! (ACCEPTANCE.md 1): the object, the stack's manifest and the pointer, written monotonically; retention and the
//! sweep; an export abandoned when the generation changed; and the exported snapshot imported back.

use olobook_indexer::config::ExportConfig;
use olobook_indexer::snapshot::export::{Clone, Daily, ExportError, Exporter};
use olobook_indexer::snapshot::import;
use olobook_indexer::snapshot::manifest::Manifest;
use olobook_indexer::snapshot::objects::Objects;
use olobook_indexer::snapshot::signer::Signer;
use p256::ecdsa::SigningKey;
use p256::pkcs8::{EncodePublicKey, LineEnding};
use std::time::{Duration, SystemTime};

use crate::api::{ACCEPTANCE, acceptance_chain, tls};
use crate::import::serve_files;
use crate::round_trip::scenario_a;
use crate::sample_batch::pool_of;
use crate::support::fake_chain::read_stream;
use crate::support::pg::TestDb;

/// The deployment's exporter, its configuration's start block changed since the deployment was started.
fn exporter(db: &TestDb, dep: i16, root: &std::path::Path, key: &SigningKey) -> Exporter {
    let mut chain = acceptance_chain();
    chain.book.start_block += 1;
    Exporter {
        objects: Objects::Local(root.to_path_buf()),
        signer: Signer::Local(Box::new(key.clone())),
        config: ExportConfig {
            bucket: format!("file://{}", root.display()),
            kms_key: "file://unused".to_owned(),
            at: "00:00Z".to_owned(),
            max_attempts: 5,
            stack: "s1".to_owned(),
            publish: true,
        },
        chain,
        dep,
        pool: db.pool.clone(),
        daily: std::sync::Mutex::new(Daily::default()),
    }
}

async fn manifest_at(root: &std::path::Path, key: &str) -> Manifest {
    Manifest::parse(&tokio::fs::read(root.join(key)).await.unwrap()).unwrap()
}

/// Spec: STATE 8.2 (steps 1 to 4: the object at `<chainId>/<book>/stacks/<stack>/snapshots/<X>-<hash>-<sha>`, the
/// stack's manifest and, with `publish`, the pointer; the manifest never moves back; a replaced object neither names
/// is tagged; the sweep tags unnamed objects older than 24 hours; a changed generation abandons the export), 8.4, 8.5,
/// 8.3 (the export imports back to its full hash)
#[tokio::test]
async fn an_export_publishes_its_object_manifest_and_pointer() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let Some(other) = TestDb::new().await else {
        return;
    };
    tls();
    let (deployment, state, _) = scenario_a(&db).await;
    let root = std::env::temp_dir().join(format!("olobook-export-{}", std::process::id()));
    drop(tokio::fs::remove_dir_all(&root).await);
    let key = SigningKey::from_slice(&[3_u8; 32]).unwrap();
    let exporter = exporter(&db, deployment.dep, &root, &key);
    let book = format!("{:#x}", acceptance_chain().book.address.0);
    let snapshots = root.join(format!("31337/{book}/stacks/s1/snapshots"));
    tokio::fs::create_dir_all(&snapshots).await.unwrap();
    unnamed_objects(&snapshots).await;
    let clone = || Clone {
        state: state.clone(),
        generation: deployment.generation,
    };
    let wrong = exporter
        .run(Clone {
            state: state.clone(),
            generation: deployment.generation + 1,
        })
        .await
        .unwrap_err();
    assert!(matches!(wrong, ExportError::GenerationChanged), "{wrong}");
    let exported = exporter.run(clone()).await.unwrap();
    let manifest = manifest_at(&root, &format!("31337/{book}/stacks/s1/latest.json")).await;
    let pointer = manifest_at(&root, &format!("31337/{book}/latest.json")).await;
    assert_eq!(manifest, pointer, "the pointer is the stack's manifest");
    let pem = key
        .verifying_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    manifest.verify(&pem).unwrap();
    assert_eq!(manifest.object, exported.object);
    let named = serde_json::to_value(&manifest.sources).unwrap();
    let start = acceptance_chain().book.start_block;
    let only_book = serde_json::json!({ "book": { "address": book, "startBlock": start } });
    assert_eq!(named, only_book, "the state holds the other sources");
    assert_eq!(manifest.block, state.book().cursor().block);
    assert_eq!(
        manifest.state_hash,
        format!("{:#066x}", state.hashes().full)
    );
    assert!(manifest.object.starts_with(&format!(
        "31337/{book}/stacks/s1/snapshots/{}-",
        manifest.block
    )));
    let tagged = |name: &str| std::fs::exists(snapshots.join(format!("{name}.tags"))).unwrap();
    assert!(
        tagged("old.snap.zst") && !tagged("new.snap.zst"),
        "the sweep spares the last 24 hours"
    );
    let daily = exporter.daily.lock().unwrap().clone();
    assert_eq!(daily.manifest_block, Some(manifest.block));
    assert!(daily.pointer_settled);

    // again at the same block: the manifest is not rewritten
    let again = exporter.run(clone()).await.unwrap();
    assert_eq!(again, exported);
    assert_eq!(
        manifest_at(&root, &format!("31337/{book}/stacks/s1/latest.json")).await,
        manifest
    );

    // the export imports back
    let base = serve_files(root.clone()).await;
    let mut chain = acceptance_chain();
    chain.snapshot_import = format!("{base}/31337/{book}/latest.json");
    chain.snapshot_pubkey = Some(pem);
    let stream = read_stream(&format!("{ACCEPTANCE}/expected/oracle/a/blocks.jsonl"));
    let started = import::import(
        &other.pool,
        &pool_of(&stream),
        &chain,
        &reqwest::Client::new(),
    )
    .await
    .unwrap();
    assert_eq!(started.state.hashes(), state.hashes());
    drop(tokio::fs::remove_dir_all(&root).await);
}

/// An unnamed object of two days ago, and one of now: the sweep tags only the first (STATE 8.2, "Sweep").
async fn unnamed_objects(snapshots: &std::path::Path) {
    for (name, age) in [("old.snap.zst", 2 * 86_400), ("new.snap.zst", 0)] {
        let path = snapshots.join(name);
        tokio::fs::write(&path, b"x").await.unwrap();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(SystemTime::now() - Duration::from_secs(age))
            .unwrap();
    }
}
