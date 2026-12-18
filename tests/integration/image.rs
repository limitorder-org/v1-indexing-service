//! The image's labels (SYNC.md 7.7): a deploy compares them with the running image's to tell a rolling release from a
//! rebuild, so they must be this build's; and `olobook.switch_fence` is `1`, an image whose exports defer to the stack
//! a rebuild's switch makes the publishing one (7.7 step 4).

/// The Dockerfile the tests read: the one `OLOBOOK_DOCKERFILE` names, else the repository's.
fn dockerfile() -> String {
    let path = std::env::var("OLOBOOK_DOCKERFILE")
        .unwrap_or_else(|_| concat!(env!("CARGO_MANIFEST_DIR"), "/Dockerfile").to_owned());
    std::fs::read_to_string(path).unwrap()
}

/// The value of a `LABEL key="value"` in the Dockerfile.
fn label(dockerfile: &str, key: &str) -> String {
    let needle = format!("{key}=\"");
    let start = dockerfile
        .find(&needle)
        .unwrap_or_else(|| panic!("no label {key}"))
        + needle.len();
    let end = dockerfile[start..].find('"').unwrap() + start;
    dockerfile[start..end].to_owned()
}

/// Spec: SYNC 7.7 (the labels olobook.reducer_version and olobook.rebuild_epoch: olobook-core's REDUCER_VERSION and
/// the number of rebuild migrations; olobook.switch_fence 1: the image defers to the publishing stack at a switch, step
/// 4); SCHEMA (opening section)
#[test]
fn the_labels_are_this_builds() {
    let dockerfile = dockerfile();
    assert_eq!(
        label(&dockerfile, "olobook.reducer_version"),
        olobook_core::REDUCER_VERSION.to_string()
    );
    let epoch = olobook_indexer::store::migrate::rebuild_epoch().unwrap();
    assert_eq!(
        label(&dockerfile, "olobook.rebuild_epoch"),
        epoch.to_string()
    );
    assert_eq!(label(&dockerfile, "olobook.switch_fence"), "1");
}

/// Spec: API 2.1 (`version`: the image's `OLOBOOK_VERSION`, `0.0.0-dev` when its build passed none, set in the build's
/// last step: the final stage's last instructions, after every step that makes a layer, so that a release's image
/// shares every layer with the same commit's build without a version)
#[test]
fn the_version_is_the_final_stages_last_and_reaches_no_layer() {
    use olobook_indexer::version::{DEV, VARIABLE};
    let dockerfile = dockerfile();
    let final_stage = dockerfile.rfind("\nFROM ").unwrap();
    assert!(
        !dockerfile[..final_stage].contains(VARIABLE),
        "no build stage takes the version"
    );
    // the instructions, without comments and continued lines
    let instructions: Vec<&str> = dockerfile[final_stage..]
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#') && !line.starts_with(' '))
        .collect();
    let arg = instructions
        .iter()
        .position(|line| *line == format!("ARG {VARIABLE}={DEV}"))
        .expect("the final stage declares the version with its default");
    assert_eq!(instructions[arg + 1], format!("ENV {VARIABLE}=${VARIABLE}"));
    for line in &instructions[arg..] {
        let keyword = line.split_whitespace().next().unwrap();
        assert!(
            !["RUN", "COPY", "ADD"].contains(&keyword),
            "{line}: a step that makes a layer after the version"
        );
    }
}

/// Spec: rust-toolchain.toml (the one pinned toolchain, which the gate builds and checks with): the Dockerfile's Rust
/// image and its `RUSTUP_TOOLCHAIN` name the same version, so the image is built by the compiler the gate ran
#[test]
fn the_image_builds_with_the_pinned_toolchain() {
    let root = env!("CARGO_MANIFEST_DIR");
    let toolchain = std::fs::read_to_string(format!("{root}/rust-toolchain.toml")).unwrap();
    let channel = toolchain
        .lines()
        .find_map(|line| line.strip_prefix("channel = \"")?.strip_suffix('"'))
        .expect("rust-toolchain.toml names its channel");
    let dockerfile = dockerfile();
    let words: Vec<&str> = dockerfile
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .flat_map(str::split_whitespace)
        .collect();
    let images: Vec<&str> = words
        .iter()
        .filter_map(|word| word.strip_prefix("rust:"))
        .map(|tag| tag.split(['-', '@']).next().unwrap())
        .collect();
    assert_eq!(images, [channel], "the Rust image's tag");
    let rustup: Vec<&str> = words
        .iter()
        .filter_map(|word| word.strip_prefix("RUSTUP_TOOLCHAIN="))
        .collect();
    assert_eq!(rustup, [channel], "RUSTUP_TOOLCHAIN");
}
