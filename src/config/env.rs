//! Environment references in the configuration (CONFIG.md 1, "Environment" and "A non-string value from the
//! environment"): every string may hold `${NAME}`, replaced by the variable's value at load, `$${` writes a literal
//! `${`, an unset variable refuses the start. A key whose type is not a string may be given as a string that is exactly
//! one `${NAME}`: the value is then read strictly as the key's type. Values are never logged; errors name the key's
//! path and the variable, never its value.

use std::collections::BTreeMap;

/// A key whose type is not a string, by path (`chains.*` for every element of the `chains` array): what a value read
/// from the environment must parse as (CONFIG.md 3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyType {
    /// Exactly `true` or `false`.
    Bool,
    /// ASCII decimal digits, no sign, no separator, no leading zero but `0` itself.
    Integer,
    /// `finality`: decimal digits read as its integer, any other value as its string.
    IntegerOrString,
}

/// The non-string keys of CONFIG.md 3. A test gives every one of them through the environment.
pub(crate) const TYPED_KEYS: &[(&str, KeyType)] = &[
    ("service.events_window_secs", KeyType::Integer),
    ("service.takeover_grace_secs", KeyType::Integer),
    ("service.handover_wait_ms", KeyType::Integer),
    ("service.max_stream_connections", KeyType::Integer),
    ("service.rate_per_sec", KeyType::Integer),
    ("database.pool", KeyType::Integer),
    ("database.partitions_ahead", KeyType::Integer),
    ("database.statement_timeout_ms", KeyType::Integer),
    ("snapshots.export.max_attempts", KeyType::Integer),
    ("snapshots.export.publish", KeyType::Bool),
    ("chains.*.chain_id", KeyType::Integer),
    ("chains.*.rpc_threshold", KeyType::Integer),
    ("chains.*.max_head_age_secs", KeyType::Integer),
    ("chains.*.max_head_lag_blocks", KeyType::Integer),
    ("chains.*.quarantine_secs", KeyType::Integer),
    ("chains.*.max_disagreement_secs", KeyType::Integer),
    ("chains.*.finality", KeyType::IntegerOrString),
    ("chains.*.health_max_lag_blocks", KeyType::Integer),
    ("chains.*.verify_every_blocks", KeyType::Integer),
    ("chains.*.reconcile_in_backfill", KeyType::Bool),
    ("chains.*.book.start_block", KeyType::Integer),
    ("chains.*.router.start_block", KeyType::Integer),
    ("chains.*.broker_factory.start_block", KeyType::Integer),
    (
        "chains.*.flip_strategy_factory.start_block",
        KeyType::Integer,
    ),
    ("chains.*.fetch.range_initial", KeyType::Integer),
    ("chains.*.fetch.range_max", KeyType::Integer),
    ("chains.*.fetch.concurrency", KeyType::Integer),
    ("chains.*.fetch.poll_ms", KeyType::Integer),
    ("chains.*.live.max_lag_blocks", KeyType::Integer),
    ("chains.*.live.queue_blocks", KeyType::Integer),
    ("chains.*.live.ws_silence_ms", KeyType::Integer),
    ("chains.*.live.finalized_poll_ms", KeyType::Integer),
    ("chains.*.live.fetch_hedge_ms", KeyType::Integer),
    ("chains.*.live.logs_bloom", KeyType::Bool),
    ("chains.*.live.push_empty_blocks", KeyType::Bool),
];

/// Why an environment reference refused the start. The value itself is never part of it (CONFIG.md 1).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum EnvError {
    /// `${NAME}` names a variable that is not set.
    #[error("{path}: environment variable {name} is not set")]
    Unset {
        /// The key's path.
        path: String,
        /// The variable.
        name: String,
    },
    /// A `${` without its closing `}`, or with an empty or invalid name.
    #[error("{path}: malformed environment reference")]
    Malformed {
        /// The key's path.
        path: String,
    },
    /// A non-string key's variable does not parse strictly as the key's type.
    #[error("{path}: environment variable {name} is not a valid {expected}")]
    Type {
        /// The key's path.
        path: String,
        /// The variable.
        name: String,
        /// What it had to be.
        expected: &'static str,
    },
}

/// The environment a configuration is read with: the process's, or a test's own map.
pub trait Environment {
    /// The variable's value, if it is set.
    fn var(&self, name: &str) -> Option<String>;
}

/// The process environment.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProcessEnvironment;

impl Environment for ProcessEnvironment {
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok()
    }
}

impl Environment for BTreeMap<String, String> {
    fn var(&self, name: &str) -> Option<String> {
        self.get(name).cloned()
    }
}

/// Replaces every environment reference in the document, in place.
pub(crate) fn resolve(value: &mut toml::Value, env: &dyn Environment) -> Result<(), EnvError> {
    walk(value, &mut Vec::new(), env)
}

fn walk(
    value: &mut toml::Value,
    path: &mut Vec<String>,
    env: &dyn Environment,
) -> Result<(), EnvError> {
    match value {
        toml::Value::String(text) => {
            let shown = display(path);
            // Any other string in a non-string key stays a string: a wrong type, refused by the keys' parsing.
            if let Some(kind) = typed_key(path)
                && let Some(name) = whole_reference(text)
            {
                let raw = env.var(&name).ok_or_else(|| EnvError::Unset {
                    path: shown.clone(),
                    name: name.clone(),
                })?;
                *value = typed_value(kind, &raw, &shown, &name)?;
                return Ok(());
            }
            *text = substitute(text, &shown, env)?;
            Ok(())
        }
        toml::Value::Array(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                path.push(index.to_string());
                let result = walk(item, path, env);
                path.pop();
                result?;
            }
            Ok(())
        }
        toml::Value::Table(table) => {
            for (key, item) in table.iter_mut() {
                path.push(key.clone());
                let result = walk(item, path, env);
                path.pop();
                result?;
            }
            Ok(())
        }
        toml::Value::Integer(_)
        | toml::Value::Float(_)
        | toml::Value::Boolean(_)
        | toml::Value::Datetime(_) => Ok(()),
    }
}

/// A path as errors show it: `chains[0].rpc_http[1]`.
fn display(path: &[String]) -> String {
    let mut shown = String::new();
    for segment in path {
        if segment.bytes().all(|b| b.is_ascii_digit()) {
            shown.push('[');
            shown.push_str(segment);
            shown.push(']');
        } else {
            if !shown.is_empty() {
                shown.push('.');
            }
            shown.push_str(segment);
        }
    }
    shown
}

/// The type of the key at `path`, when it is one of [`TYPED_KEYS`] (an array index matches `*`).
fn typed_key(path: &[String]) -> Option<KeyType> {
    TYPED_KEYS.iter().find_map(|(pattern, kind)| {
        let parts: Vec<&str> = pattern.split('.').collect();
        let matches = parts.len() == path.len()
            && parts.iter().zip(path).all(|(part, segment)| {
                *part == segment || (*part == "*" && segment.bytes().all(|b| b.is_ascii_digit()))
            });
        matches.then_some(*kind)
    })
}

/// `NAME` when `text` is exactly one `${NAME}` and nothing else.
fn whole_reference(text: &str) -> Option<String> {
    let name = text.strip_prefix("${")?.strip_suffix('}')?;
    valid_name(name).then(|| name.to_owned())
}

fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|first| first == b'_' || first.is_ascii_alphabetic())
        && bytes.all(|b| b == b'_' || b.is_ascii_alphanumeric())
}

/// Every `${NAME}` of `text` replaced; `$${` written as `${`.
fn substitute(text: &str, path: &str, env: &dyn Environment) -> Result<String, EnvError> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('$') {
        let (before, from) = rest.split_at(start);
        out.push_str(before);
        if let Some(after) = from.strip_prefix("$${") {
            out.push_str("${");
            rest = after;
        } else if let Some(after) = from.strip_prefix("${") {
            let end = after.find('}').ok_or_else(|| EnvError::Malformed {
                path: path.to_owned(),
            })?;
            let (name, tail) = after.split_at(end);
            if !valid_name(name) {
                return Err(EnvError::Malformed {
                    path: path.to_owned(),
                });
            }
            let value = env.var(name).ok_or_else(|| EnvError::Unset {
                path: path.to_owned(),
                name: name.to_owned(),
            })?;
            out.push_str(&value);
            rest = tail.strip_prefix('}').unwrap_or(tail);
        } else {
            out.push('$');
            rest = from.strip_prefix('$').unwrap_or(from);
        }
    }
    out.push_str(rest);
    Ok(out)
}

/// A non-string key's value read from the environment, strictly (CONFIG.md 1).
fn typed_value(kind: KeyType, raw: &str, path: &str, name: &str) -> Result<toml::Value, EnvError> {
    let error = |expected| EnvError::Type {
        path: path.to_owned(),
        name: name.to_owned(),
        expected,
    };
    match kind {
        KeyType::Bool => match raw {
            "true" => Ok(toml::Value::Boolean(true)),
            "false" => Ok(toml::Value::Boolean(false)),
            _ => Err(error("boolean")),
        },
        KeyType::Integer => strict_integer(raw)
            .map(toml::Value::Integer)
            .ok_or_else(|| error("integer")),
        KeyType::IntegerOrString => Ok(
            if raw.bytes().all(|b| b.is_ascii_digit()) && !raw.is_empty() {
                toml::Value::Integer(strict_integer(raw).ok_or_else(|| error("integer"))?)
            } else {
                toml::Value::String(raw.to_owned())
            },
        ),
    }
}

/// ASCII decimal digits with no sign, separator or space, and no leading zero but `0` itself.
fn strict_integer(raw: &str) -> Option<i64> {
    let digits = !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit());
    let leading_zero = raw.len() > 1 && raw.starts_with('0');
    if !digits || leading_zero {
        return None;
    }
    raw.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    /// Spec: CONFIG 1 (Environment: `${NAME}` replaced, `$${` a literal, an unset variable refuses the start)
    #[test]
    fn strings_take_their_variables() {
        let vars = env(&[("A", "x"), ("B", "y")]);
        assert_eq!(substitute("p${A}q${B}", "k", &vars).unwrap(), "pxqy");
        assert_eq!(substitute("$${A}", "k", &vars).unwrap(), "${A}");
        assert_eq!(substitute("cost $5", "k", &vars).unwrap(), "cost $5");
        assert_eq!(
            substitute("${C}", "k", &vars),
            Err(EnvError::Unset {
                path: "k".into(),
                name: "C".into()
            })
        );
        assert!(matches!(
            substitute("${A", "k", &vars),
            Err(EnvError::Malformed { .. })
        ));
        assert!(matches!(
            substitute("${1A}", "k", &vars),
            Err(EnvError::Malformed { .. })
        ));
    }

    /// Spec: CONFIG 1 (a non-string value from the environment: booleans exactly true or false; integers digits with
    /// no sign, separator, space or leading zero but 0; finality digits as its integer, else its string)
    #[test]
    fn typed_values_are_strict() {
        let read = |kind, raw| typed_value(kind, raw, "k", "V");
        assert_eq!(read(KeyType::Bool, "true"), Ok(toml::Value::Boolean(true)));
        assert!(read(KeyType::Bool, "True").is_err());
        assert!(read(KeyType::Bool, "1").is_err());
        assert_eq!(read(KeyType::Integer, "0"), Ok(toml::Value::Integer(0)));
        assert_eq!(read(KeyType::Integer, "120"), Ok(toml::Value::Integer(120)));
        for bad in ["", "012", "+1", "-1", "1_000", " 1", "1 ", "1e3"] {
            assert!(read(KeyType::Integer, bad).is_err(), "{bad:?}");
        }
        assert_eq!(
            read(KeyType::IntegerOrString, "64"),
            Ok(toml::Value::Integer(64))
        );
        assert_eq!(
            read(KeyType::IntegerOrString, "safe"),
            Ok(toml::Value::String("safe".into()))
        );
        assert!(read(KeyType::IntegerOrString, "064").is_err());
    }

    /// Spec: CONFIG 1 (only a string that is exactly one `${NAME}` gives a non-string key its value)
    #[test]
    fn a_typed_key_takes_only_a_whole_reference() {
        let mut doc: toml::Value =
            toml::from_str("[snapshots.export]\npublish = \"${P}\"\nstack = \"s-${P}\"\n").unwrap();
        resolve(&mut doc, &env(&[("P", "true")])).unwrap();
        let export = &doc["snapshots"]["export"];
        assert_eq!(export["publish"], toml::Value::Boolean(true));
        assert_eq!(export["stack"], toml::Value::String("s-true".into()));

        let mut doc: toml::Value = toml::from_str("[database]\npool = \"${P}x\"\n").unwrap();
        resolve(&mut doc, &env(&[("P", "4")])).unwrap();
        assert_eq!(doc["database"]["pool"], toml::Value::String("4x".into()));
    }
}
