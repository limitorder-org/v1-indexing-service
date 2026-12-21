//! A request's query parameters, read strictly (API.md 1.1, 1.5): an unknown or repeated parameter, or a value that
//! does not parse or is out of range, is `400 bad_request` naming it. `minBlock` is accepted by every endpoint (1.4).

use alloy_primitives::{Address, B256};
use std::collections::BTreeMap;
use std::str::FromStr;

use super::error::ApiError;

/// The parameters of one request.
#[derive(Clone, Debug, Default)]
pub struct Params {
    values: BTreeMap<String, String>,
}

impl Params {
    /// The parameters `pairs` holds, each of `allowed` (or `minBlock`) at most once.
    pub fn new(pairs: Vec<(String, String)>, allowed: &[&str]) -> Result<Self, ApiError> {
        let mut values = BTreeMap::new();
        for (name, value) in pairs {
            if name != "minBlock" && !allowed.contains(&name.as_str()) {
                return Err(ApiError::bad_request(
                    &name,
                    format!("unknown parameter {name}"),
                ));
            }
            if values.insert(name.clone(), value).is_some() {
                return Err(ApiError::bad_request(
                    &name,
                    format!("{name} is given twice"),
                ));
            }
        }
        Ok(Params { values })
    }

    /// Whether `name` is given.
    pub fn has(&self, name: &str) -> bool {
        self.values.contains_key(name)
    }

    /// The raw text of `name`.
    pub fn text(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(String::as_str)
    }

    fn parse<T: FromStr>(&self, name: &str, what: &str) -> Result<Option<T>, ApiError> {
        self.text(name)
            .map(|text| {
                text.parse::<T>()
                    .map_err(|_| ApiError::bad_request(name, format!("{name} must be {what}")))
            })
            .transpose()
    }

    /// A number in `low..=high`.
    pub fn number(&self, name: &str, low: u64, high: u64) -> Result<Option<u64>, ApiError> {
        let value = self.parse::<u64>(name, "a decimal number")?;
        match value {
            Some(n) if !(low..=high).contains(&n) => Err(ApiError::bad_request(
                name,
                format!("{name} must be {low} to {high}"),
            )),
            other => Ok(other),
        }
    }

    /// A boolean, `true` or `false`; false when absent.
    pub fn flag(&self, name: &str) -> Result<bool, ApiError> {
        Ok(self
            .parse::<bool>(name, "true or false")?
            .unwrap_or_default())
    }

    /// An address (any case).
    pub fn address(&self, name: &str) -> Result<Option<Address>, ApiError> {
        self.parse::<Address>(name, "an address")
    }

    /// A 32-byte hash.
    pub fn hash(&self, name: &str) -> Result<Option<B256>, ApiError> {
        self.parse::<B256>(name, "a 32-byte hash")
    }

    /// `minBlock` (API.md 1.4).
    pub fn min_block(&self) -> Result<Option<u64>, ApiError> {
        self.number("minBlock", 0, u64::MAX)
    }

    /// At most one of `names` is given; which.
    pub fn at_most_one<'n>(&self, names: &[&'n str]) -> Result<Option<&'n str>, ApiError> {
        let given: Vec<&str> = names
            .iter()
            .copied()
            .filter(|name| self.has(name))
            .collect();
        match given.as_slice() {
            [] => Ok(None),
            [one] => Ok(Some(one)),
            [_, second, ..] => Err(ApiError::bad_request(
                second,
                format!("at most one of {}", names.join(", ")),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
            .collect()
    }

    /// Spec: API 1.1 (unknown query parameters are a 400), 1.5 (`details.param` names it), 1.4 (`minBlock` on any
    /// request)
    #[test]
    fn parameters_are_read_strictly() {
        let params = Params::new(pairs(&[("limit", "5"), ("minBlock", "9")]), &["limit"]).unwrap();
        assert_eq!(params.number("limit", 1, 1_000).unwrap(), Some(5));
        assert_eq!(params.min_block().unwrap(), Some(9));
        let unknown = Params::new(pairs(&[("lmit", "5")]), &["limit"]).unwrap_err();
        assert_eq!(
            (unknown.code, unknown.details),
            ("bad_request", Some(serde_json::json!({ "param": "lmit" })))
        );
        assert!(Params::new(pairs(&[("limit", "5"), ("limit", "6")]), &["limit"]).is_err());
        let range = Params::new(pairs(&[("limit", "0")]), &["limit"]).unwrap();
        assert_eq!(
            range.number("limit", 1, 1_000).unwrap_err().code,
            "bad_request"
        );
        let flags = Params::new(
            pairs(&[("a", "true"), ("b", "false"), ("c", "1")]),
            &["a", "b", "c"],
        );
        let flags = flags.unwrap();
        let read = |name: &str| flags.flag(name).map_err(|e| e.code);
        assert_eq!(
            (read("a"), read("b"), read("c"), read("absent")),
            (Ok(true), Ok(false), Err("bad_request"), Ok(false))
        );
        let two = Params::new(pairs(&[("market", "1"), ("tx", "0x")]), &["market", "tx"]).unwrap();
        assert!(two.at_most_one(&["market", "owner", "tx"]).is_err());
    }
}
