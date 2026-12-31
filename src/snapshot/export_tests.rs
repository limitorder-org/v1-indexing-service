//! Tests of the export (STATE.md 8.2): the day an export is for, the published pointer's rules and its handover
//! (SYNC.md 7.7 step 4), and the sweep.

use super::*;

/// Spec: STATE 8.2 (day D's export time `T` = D at `at`; the export is done when the manifest names a block whose
/// time is ≥ T and the pointer owes it nothing ("Publishing"); the pointer alone when the manifest is written; a day's
/// attempts run out at `max_attempts`)
#[test]
fn a_day_is_due_until_its_manifest_and_pointer_are_written() {
    let at = 3_600; // 01:00Z
    let mut daily = Daily::default();
    let day = 20_000;
    let t = day * DAY_SECS + at;
    assert_eq!(daily.due(t - 1, at, 5), Due::Export { day: day - 1 });
    assert_eq!(daily.due(t, at, 5), Due::Export { day });
    daily.manifest_time = Some(t - 10);
    assert_eq!(
        daily.due(t + 5, at, 5),
        Due::Export { day },
        "the manifest is the day before's"
    );
    daily.manifest_time = Some(t);
    assert_eq!(
        daily.due(t + 5, at, 5),
        Due::Pointer { day },
        "a manifest at the export time itself is the day's"
    );
    daily.manifest_time = Some(t + 1);
    assert_eq!(daily.due(t + 5, at, 5), Due::Pointer { day });
    daily.pointer_settled = true;
    assert_eq!(daily.due(t + 5, at, 5), Due::Nothing);
    let mut failing = Daily::default();
    for _ in 0..4 {
        assert!(!failing.attempted(day, 5));
    }
    assert!(failing.attempted(day, 5));
    assert_eq!(
        failing.due(t, at, 5),
        Due::Nothing,
        "attempts ran out for the day"
    );
    assert_eq!(
        failing.due(t + DAY_SECS, at, 5),
        Due::Export { day: day + 1 }
    );
}

/// A local store under a directory of its own, named for `test`, empty.
fn store(test: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("olobook-{test}-{}", std::process::id()));
    drop(std::fs::remove_dir_all(&root));
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// The deployment the tests export.
fn chain() -> ChainConfig {
    let text = "[database]\nurl = \"postgres://localhost:1/none\"\n[[chains]]\nchain_id = 31337\nname = \"a\"\n\
                rpc_http = [\"http://127.0.0.1:1\"]\n[chains.book]\naddress = \"0x1111111111111111111111111111111111111111\"\n\
                start_block = 1\n";
    crate::config::parse(text, &std::collections::BTreeMap::<String, String>::new())
        .unwrap()
        .chains
        .remove(0)
}

/// The export config of `stack` on the local store at `root`, with `publish`.
fn export_config(root: &std::path::Path, stack: &str, publish: bool) -> ExportConfig {
    ExportConfig {
        bucket: format!("file://{}", root.display()),
        kms_key: "file://unused".to_owned(),
        at: "00:00Z".to_owned(),
        max_attempts: 5,
        stack: stack.to_owned(),
        publish,
    }
}

/// The exporter of `stack` on the local store at `root`, with `publish`; its database never reached.
fn exporter(root: &std::path::Path, stack: &str, publish: bool) -> Exporter {
    Exporter {
        objects: Objects::Local(root.to_path_buf()),
        signer: Signer::Local(Box::new(
            p256::ecdsa::SigningKey::from_slice(&[3_u8; 32]).unwrap(),
        )),
        config: export_config(root, stack, publish),
        chain: chain(),
        dep: 1,
        pool: sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost:1/none")
            .unwrap(),
        daily: Mutex::new(Daily::default()),
    }
}

/// A manifest of `stack` at `block`, naming its object of that block.
fn manifest(stack: &str, block: u64) -> Manifest {
    let chain = chain();
    Manifest {
        format: FORMAT,
        reducer_version: olobook_core::REDUCER_VERSION,
        chain_id: chain.chain_id,
        book: format!("{:#x}", chain.book.address.0),
        block,
        block_hash: format!("{:#x}", alloy_primitives::B256::repeat_byte(1)),
        block_time: block,
        state_hash: format!("{:#066x}", 7),
        sources: sources_of(chain.book.address.0, chain.book.start_block),
        history_from: HistoryFrom { block: 1, time: 1 },
        stack: stack.to_owned(),
        object: format!("{}/snapshots/{block}.snap.zst", stack_prefix(&chain, stack)),
        size: 1,
        sha256: format!("{:#066x}", 1),
        created_at: "2026-01-01T00:00:00Z".to_owned(),
        signature: None,
    }
}

/// The published pointer's stack and block; none when there is none.
async fn pointed(objects: &Objects) -> Option<(String, u64)> {
    let pointer = read_manifest(objects, &pointer_key(&chain()))
        .await
        .unwrap();
    pointer.map(|(pointer, _)| (pointer.stack, pointer.block))
}

/// Writes `manifest` as its stack's manifest.
async fn stack_manifest(objects: &Objects, manifest: &Manifest) {
    let key = manifest_key(&chain(), &manifest.stack);
    let current = read_manifest(objects, &key).await.unwrap();
    let etag = current.as_ref().map(|(_, etag)| etag.as_str());
    assert!(
        objects
            .put_if(&key, manifest.to_bytes().unwrap(), etag)
            .await
            .unwrap()
    );
}

/// Spec: STATE 8.2 ("Publishing": a stack writes the published pointer only while it names one of the stack's own
/// manifests at a lower block, or, with `publish`, while there is none; another stack's pointer is left as it is,
/// whatever its block and whatever `publish` says)
#[tokio::test]
async fn a_stack_writes_the_pointer_only_while_it_is_its_own() {
    let root = store("pointer-rules");
    let objects = Objects::Local(root.clone());
    let at = |stack: &'static str, block: u64| Some((stack.to_owned(), block));
    let green = exporter(&root, "green", false);
    green.write_pointer(&manifest("green", 10)).await.unwrap();
    assert_eq!(pointed(&objects).await, None, "none: publish is not set");
    let blue = exporter(&root, "blue", true);
    blue.write_pointer(&manifest("blue", 9)).await.unwrap();
    assert_eq!(
        pointed(&objects).await,
        at("blue", 9),
        "none: publish is set"
    );
    green.write_pointer(&manifest("green", 10)).await.unwrap();
    let publishing_green = exporter(&root, "green", true);
    publishing_green
        .write_pointer(&manifest("green", 10))
        .await
        .unwrap();
    assert_eq!(pointed(&objects).await, at("blue", 9), "another stack's");
    blue.write_pointer(&manifest("blue", 11)).await.unwrap();
    blue.write_pointer(&manifest("blue", 10)).await.unwrap();
    assert_eq!(
        pointed(&objects).await,
        at("blue", 11),
        "its own, never back"
    );
    assert!(green.daily.lock().unwrap().pointer_settled, "nothing owed");
    stack_manifest(&objects, &manifest("green", 10)).await;
    let started = exporter(&root, "green", true);
    started.refresh().await.unwrap();
    let settled = started.daily.lock().unwrap().pointer_settled;
    assert!(settled, "at a start: another stack's pointer owes nothing");
    drop(std::fs::remove_dir_all(&root));
}

/// Spec: SYNC 7.7 steps 4 and 5 (`publish-stack` hands the published pointer to its stack, whichever stack's it
/// names, and back again for a switch back, to a lower block too; run again it writes nothing; a stack without a
/// manifest of the deployment leaves the pointer as it is), STATE 8.2 ("Publishing": the stack it names writes it from
/// then on, `publish` or not, and the other stack no longer does)
#[tokio::test]
async fn publish_stack_hands_the_pointer_over() {
    let root = store("pointer-handover");
    let objects = Objects::Local(root.clone());
    let at = |stack: &'static str, block: u64| Some((stack.to_owned(), block));
    let (blue, green) = (
        exporter(&root, "blue", true),
        exporter(&root, "green", false),
    );
    // blue's release names the other sources too, each with a start block
    let mut older = manifest("blue", 9);
    for name in ["router", "brokerFactory", "flipFactory"] {
        let source = older.sources["book"].clone();
        older.sources.insert(name.to_owned(), source);
    }
    blue.write_pointer(&older).await.unwrap();
    stack_manifest(&objects, &manifest("green", 12)).await;
    let config = export_config(&root, "green", false);
    let handed = publish_stack(&objects, &config, &chain()).await.unwrap();
    let object = manifest("green", 12).object;
    let from = Some("blue".to_owned());
    assert_eq!(
        handed,
        Handed::Published {
            block: 12,
            object,
            from
        }
    );
    assert_eq!(pointed(&objects).await, at("green", 12));
    let again = publish_stack(&objects, &config, &chain()).await.unwrap();
    assert_eq!(again, Handed::Already { block: 12 });
    blue.write_pointer(&manifest("blue", 13)).await.unwrap();
    assert_eq!(
        pointed(&objects).await,
        at("green", 12),
        "blue no longer writes it"
    );
    green.write_pointer(&manifest("green", 14)).await.unwrap();
    assert_eq!(pointed(&objects).await, at("green", 14), "green writes it");
    let gray = export_config(&root, "gray", true);
    let none = publish_stack(&objects, &gray, &chain()).await.unwrap();
    assert_eq!(
        (none, pointed(&objects).await),
        (Handed::NoManifest, at("green", 14))
    );
    stack_manifest(&objects, &manifest("blue", 13)).await;
    let back = publish_stack(&objects, &export_config(&root, "blue", true), &chain()).await;
    assert!(
        matches!(back, Ok(Handed::Published { block: 13, .. })),
        "{back:?}"
    );
    assert_eq!(pointed(&objects).await, at("blue", 13), "the switch back");
    drop(std::fs::remove_dir_all(&root));
}

/// Spec: STATE 8.2 ("Sweep": an object is tagged only when neither the stack's manifest nor the pointer names it; a
/// pointer that does not read tags nothing, as "When" does; one that reads leaves its object untagged, and an old
/// object neither names is tagged)
#[tokio::test]
async fn a_sweep_whose_pointer_does_not_read_tags_nothing() {
    let root = store("sweep");
    let blue = exporter(&root, "blue", true);
    let snapshots = root.join(format!("{}/snapshots", stack_prefix(&chain(), "blue")));
    std::fs::create_dir_all(&snapshots).unwrap();
    let old = |name: &str| {
        let path = snapshots.join(name);
        std::fs::write(&path, b"x").unwrap();
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        let two_days = std::time::Duration::from_secs(2 * DAY_SECS);
        file.set_modified(std::time::SystemTime::now() - two_days)
            .unwrap();
    };
    old("8.snap.zst");
    old("9.snap.zst");
    let tagged = |name: &str| std::fs::exists(snapshots.join(format!("{name}.tags"))).unwrap();
    let pointer = root.join(pointer_key(&chain()));
    std::fs::write(&pointer, b"not a manifest").unwrap();
    blue.sweep(&manifest("blue", 10)).await;
    assert!(
        !tagged("8.snap.zst") && !tagged("9.snap.zst"),
        "nothing tagged"
    );
    std::fs::write(&pointer, manifest("blue", 9).to_bytes().unwrap()).unwrap();
    blue.sweep(&manifest("blue", 10)).await;
    assert!(
        tagged("8.snap.zst") && !tagged("9.snap.zst"),
        "the pointer's object kept"
    );
    drop(std::fs::remove_dir_all(&root));
}
