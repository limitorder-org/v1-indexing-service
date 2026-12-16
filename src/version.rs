//! The release this process is (API.md 2.1; CONFIG.md 1, "Version"): `/v1/info`, `/v1/openapi.json` and `--version`
//! report it. The image's build sets `OLOBOOK_VERSION` to its release tag without the `v` (`v1.2.3` gives `1.2.3`), or
//! to `0.0.0-dev+<the commit's first 7 hex digits>` for a build no release names; a process started without it, as by
//! `cargo run` or a test, is `0.0.0-dev`. Any other value refuses the start, so the field is always a version.

use crate::config::{Environment, ProcessEnvironment};

/// The variable the image sets.
pub const VARIABLE: &str = "OLOBOOK_VERSION";

/// The version of a process started without [`VARIABLE`]: no release is it.
pub const DEV: &str = "0.0.0-dev";

/// Why the version refused the start.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum VersionError {
    /// [`VARIABLE`] is set to something that is not a version.
    #[error("OLOBOOK_VERSION is {0:?}, not a version (MAJOR.MINOR.PATCH[-PRE][+BUILD])")]
    Invalid(String),
}

/// The process's version: [`DEV`] when `env` has no [`VARIABLE`], else its value, which must be a version.
///
/// # Errors
///
/// [`VersionError::Invalid`] when the value is not a version, the empty string included.
pub fn resolve(env: &dyn Environment) -> Result<String, VersionError> {
    let Some(value) = env.var(VARIABLE) else {
        return Ok(DEV.to_owned());
    };
    if is_version(&value) {
        Ok(value)
    } else {
        Err(VersionError::Invalid(value))
    }
}

/// This process's version, from its own environment: as [`resolve`], but a value that is not UTF-8, which the
/// configuration's environment reads as unset, refuses the start too.
///
/// # Errors
///
/// [`VersionError::Invalid`] when the value is not a version or not UTF-8.
pub fn of_process() -> Result<String, VersionError> {
    match std::env::var_os(VARIABLE) {
        Some(raw) if raw.to_str().is_none() => {
            Err(VersionError::Invalid(raw.to_string_lossy().into_owned()))
        }
        _ => resolve(&ProcessEnvironment),
    }
}

/// `MAJOR.MINOR.PATCH` of ASCII digits, then optionally `-` and a pre-release, then optionally `+` and build metadata,
/// each a non-empty run of ASCII letters, digits, `.` and `-`: what the release build gives.
fn is_version(value: &str) -> bool {
    let (rest, build) = match value.split_once('+') {
        Some((rest, build)) => (rest, Some(build)),
        None => (value, None),
    };
    let (core, pre) = match rest.split_once('-') {
        Some((core, pre)) => (core, Some(pre)),
        None => (rest, None),
    };
    core.split('.').count() == 3
        && core
            .split('.')
            .all(|number| !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
        && [pre, build].into_iter().flatten().all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn with(value: Option<&str>) -> Result<String, VersionError> {
        let env: BTreeMap<String, String> = value
            .map(|v| (VARIABLE.to_owned(), v.to_owned()))
            .into_iter()
            .collect();
        resolve(&env)
    }

    /// Spec: API 2.1 (`version`: `0.0.0-dev` for a process started without `OLOBOOK_VERSION`)
    #[test]
    fn a_process_without_the_variable_is_the_dev_version() {
        assert_eq!(with(None), Ok("0.0.0-dev".to_owned()));
    }

    /// Spec: API 2.1 (`version`: a release tag without its `v`, and `0.0.0-dev+<commit>` for a build no release names)
    #[test]
    fn a_release_or_a_checked_build_is_reported_as_it_is_set() {
        for value in [
            "0.5.3",
            "10.0.200",
            "1.2.3-rc.1",
            "1.2.3-rc-1",
            "0.0.0-dev+1a2b3c4",
            "1.2.3+build.5",
        ] {
            assert_eq!(with(Some(value)), Ok(value.to_owned()), "{value}");
        }
    }

    /// Spec: API 2.1 (any other value refuses the start); CONFIG 1 ("Version")
    #[test]
    fn anything_else_refuses_the_start() {
        for value in [
            "",
            "v0.5.3",
            "0.5",
            "0.5.3.1",
            "0..3",
            "0.x.3",
            "0.5.3-",
            "0.5.3+",
            "0.5.3-rc_1",
            "0.5.3+dev+1",
            "0.5.3 ",
            "١.2.3",
        ] {
            assert_eq!(
                with(Some(value)),
                Err(VersionError::Invalid(value.to_owned())),
                "{value:?}"
            );
        }
    }
}
