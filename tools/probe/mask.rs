//! What the probe prints of a provider's words (VERIFICATION.md 7; README.md, "What it never prints"): a
//! provider's URL may hold its key (CONFIG.md 1), and its answers may quote it or name links of its own, so every text
//! a provider sent passes through a [`Mask`] before it is printed: each part of the configured URLs that could be a
//! key, every URL and every host name of a common top-level domain are replaced, control characters dropped, and the
//! text cut short.

use regex::Regex;

/// A part of a configured URL shorter than this (`v1`, `rpc`, `ws`) is too common to be a key, and is kept.
const SECRET_MIN: usize = 6;
/// A masked text is cut at this many characters: an error's code and message, not a page of HTML.
const SHOWN: usize = 240;

/// The masking of one run's texts, built from its providers' URLs.
pub(crate) struct Mask {
    /// The configured URLs' parts that could be a key, longest first; none when no URL has one.
    secrets: Option<Regex>,
    urls: Regex,
    hosts: Regex,
}

impl Mask {
    /// The masking of texts of a run whose providers are `urls`: each whole; its host, with and without the brackets of
    /// an IPv6 address, and each of its labels; its user and path segments, as written and decoded; its query keys and
    /// values, decoded and as written; its fragment; each part of at least `SECRET_MIN` characters, and its password,
    /// as written and decoded, whatever its length. An error when a pattern does not compile: the run then prints
    /// nothing a provider sent.
    pub(crate) fn new<'a>(urls: impl IntoIterator<Item = &'a str>) -> Result<Mask, regex::Error> {
        let (mut parts, mut passwords): (Vec<String>, Vec<String>) = (Vec::new(), Vec::new());
        for url in urls {
            parts.push(url.to_owned());
            let Ok(parsed) = reqwest::Url::parse(url) else {
                // not a URL: its every word of SECRET_MIN characters or more
                parts.extend(
                    url.split(|c: char| !c.is_ascii_alphanumeric())
                        .map(str::to_owned),
                );
                continue;
            };
            if let Some(host) = parsed.host_str() {
                parts.push(host.to_owned());
                parts.push(
                    host.trim_start_matches('[')
                        .trim_end_matches(']')
                        .to_owned(),
                );
                parts.extend(host.split('.').map(str::to_owned));
            }
            let path = parsed.path_segments().into_iter().flatten();
            for raw in std::iter::once(parsed.username()).chain(path) {
                parts.push(raw.to_owned());
                parts.push(decoded(raw));
            }
            if let Some(password) = parsed.password() {
                passwords.push(password.to_owned());
                passwords.push(decoded(password));
            }
            for (key, value) in parsed.query_pairs() {
                parts.push(key.into_owned());
                parts.push(value.into_owned());
            }
            // as written too: a provider may echo `a+b=` where the decoded value is `a b=`
            for pair in parsed.query().unwrap_or_default().split('&') {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                parts.push(key.to_owned());
                parts.push(value.to_owned());
            }
            parts.extend(parsed.fragment().map(str::to_owned));
        }
        parts.retain(|part| part.chars().count() >= SECRET_MIN);
        passwords.retain(|password| !password.is_empty());
        parts.extend(passwords);
        parts.sort_by_key(|part| std::cmp::Reverse(part.len()));
        parts.dedup();
        let alternatives: Vec<String> = parts.iter().map(|part| regex::escape(part)).collect();
        let secrets = if alternatives.is_empty() {
            None
        } else {
            Some(Regex::new(&format!("(?i){}", alternatives.join("|")))?)
        };
        Ok(Mask {
            secrets,
            urls: Regex::new(r#"(?i)\b[a-z][a-z0-9+.-]*://[^\s"'<>()\\,]*"#)?,
            hosts: Regex::new(
                r"(?i)\b(?:[a-z0-9-]+\.)+(?:com|io|org|net|xyz|dev|cloud|app|co|ai|tech|network|sh|gg|me|info|pro|link|run|services|systems|build|tools)\b",
            )?,
        })
    }

    /// `raw` as it may be printed: the configured URLs' parts `<redacted>`, every URL `<url>`, every host name
    /// `<host>`, control characters as spaces, at most `SHOWN` characters.
    pub(crate) fn text(&self, raw: &str) -> String {
        let mut text: String = raw
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        if let Some(secrets) = &self.secrets {
            text = secrets.replace_all(&text, "<redacted>").into_owned();
        }
        text = self.urls.replace_all(&text, "<url>").into_owned();
        text = self.hosts.replace_all(&text, "<host>").into_owned();
        if text.chars().count() > SHOWN {
            text = text.chars().take(SHOWN).collect();
            text.push('…');
        }
        text
    }
}

/// `raw` with each `%XX` decoded: the form of an encoded part a provider may echo.
fn decoded(raw: &str) -> String {
    let mut out = Vec::with_capacity(raw.len());
    let mut rest = raw.as_bytes().iter();
    while let Some(&byte) = rest.next() {
        let pair = rest
            .as_slice()
            .get(..2)
            .filter(|pair| pair.iter().all(u8::is_ascii_hexdigit));
        let value = pair
            .and_then(|pair| std::str::from_utf8(pair).ok())
            .and_then(|pair| u8::from_str_radix(pair, 16).ok());
        match (byte, value) {
            (b'%', Some(value)) => {
                out.push(value);
                rest.nth(1);
            }
            _ => out.push(byte),
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
