//! The binary's version (API.md 2.1): `OLOBOOK_VERSION`, or `0.0.0-dev` without it, is what `--version` prints, and
//! any other value refuses the start before anything else is read (CONFIG.md 1, "Version").

use std::process::Command;

/// The binary under test.
const BINARY: &str = env!("CARGO_BIN_EXE_olobook-indexer");

/// The binary run with `args` and `OLOBOOK_VERSION` set to `version` (unset for none), without a configuration: its
/// exit code, standard output and standard error.
fn run(version: Option<&str>, args: &[&str]) -> (Option<i32>, String, String) {
    let mut command = Command::new(BINARY);
    command.args(args).env_remove("OLOBOOK_CONFIG");
    match version {
        Some(version) => command.env("OLOBOOK_VERSION", version),
        None => command.env_remove("OLOBOOK_VERSION"),
    };
    let output = command.output().unwrap();
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// Spec: API 2.1 (`version`: `OLOBOOK_VERSION`, else `0.0.0-dev`; `--version` prints the same)
#[test]
fn version_prints_the_processs_version() {
    assert_eq!(
        run(Some("0.5.3"), &["--version"]),
        (Some(0), "olobook-indexer 0.5.3\n".to_owned(), String::new())
    );
    assert_eq!(
        run(None, &["--version"]),
        (
            Some(0),
            "olobook-indexer 0.0.0-dev\n".to_owned(),
            String::new()
        )
    );
}

/// Spec: API 2.1 (any other value refuses the start); CONFIG 1 ("Version")
#[test]
fn an_invalid_version_refuses_the_start() {
    for args in [&["run"][..], &["--version"]] {
        let (code, out, err) = run(Some("v0.5.3"), args);
        assert_eq!((code, out.as_str()), (Some(1), ""), "{args:?}");
        assert!(
            err.contains("OLOBOOK_VERSION is \"v0.5.3\", not a version"),
            "{args:?}: {err}"
        );
    }
}

/// Spec: API 2.1 (a value that is not a version, as one that is not UTF-8, refuses the start); CONFIG 1 ("Version")
#[test]
fn a_version_that_is_not_utf8_refuses_the_start() {
    use std::os::unix::ffi::OsStrExt;
    let output = Command::new(BINARY)
        .arg("--version")
        .env_remove("OLOBOOK_CONFIG")
        .env("OLOBOOK_VERSION", std::ffi::OsStr::from_bytes(b"0.5.\xff"))
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        (output.status.code(), output.stdout.len()),
        (Some(1), 0),
        "{err}"
    );
    assert!(
        err.contains("OLOBOOK_VERSION is") && err.contains("not a version"),
        "{err}"
    );
}
