//! The probe's report (VERIFICATION.md 7; README.md, "Reading the report"): per provider and per check, pass,
//! FAIL or needs-judgement with its evidence; then the providers' fingerprints side by side, for a person to judge
//! whether two of them resell one backend (CONFIG.md 3.4). Every text is masked as it is printed (mask.rs).

use super::mask::Mask;

/// A check's outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// The provider does what the service needs.
    Pass,
    /// It does not: the provider is not configured until it does (VERIFICATION.md 7).
    Fail,
    /// The probe cannot decide: a person reads the evidence.
    Judge,
}

impl Verdict {
    fn word(self) -> &'static str {
        match self {
            Verdict::Pass => "pass",
            Verdict::Fail => "FAIL",
            Verdict::Judge => "needs-judgement",
        }
    }
}

/// One check of one provider, or of all of them (`provider` none).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Finding {
    /// The provider's index in `rpc_http`.
    pub(crate) provider: Option<usize>,
    /// The check's name.
    pub(crate) check: &'static str,
    /// Its outcome.
    pub(crate) verdict: Verdict,
    /// What the provider answered: codes, messages, counts and timings, as the provider sent them (masked when
    /// printed).
    pub(crate) evidence: String,
}

impl Finding {
    pub(crate) fn new(
        provider: Option<usize>,
        check: &'static str,
        verdict: Verdict,
        evidence: impl Into<String>,
    ) -> Finding {
        Finding {
            provider,
            check,
            verdict,
            evidence: evidence.into(),
        }
    }
}

/// One fingerprint of every provider: its name, and each provider's value (`None`: not asked, no WebSocket).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Fingerprint {
    pub(crate) name: &'static str,
    pub(crate) values: Vec<Option<String>>,
}

/// A run's report.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Report {
    /// What was probed.
    pub(crate) title: String,
    pub(crate) findings: Vec<Finding>,
    pub(crate) fingerprints: Vec<Fingerprint>,
}

impl Report {
    /// Whether a check failed.
    pub(crate) fn failed(&self) -> bool {
        self.findings.iter().any(|f| f.verdict == Verdict::Fail)
    }

    /// The report as printed, every text through `mask`.
    pub(crate) fn render(&self, mask: &Mask) -> String {
        let mut out = String::new();
        let mut line = |text: String| {
            out.push_str(&text);
            out.push('\n');
        };
        line(mask.text(&self.title));
        let mut providers: Vec<Option<usize>> = self.findings.iter().map(|f| f.provider).collect();
        providers.sort_by_key(|provider| provider.unwrap_or(usize::MAX));
        providers.dedup();
        for provider in providers {
            line(String::new());
            line(provider.map_or("all providers".to_owned(), |index| {
                format!("provider {index}")
            }));
            for finding in self.findings.iter().filter(|f| f.provider == provider) {
                line(format!(
                    "  {:<16} {:<16} {}",
                    finding.verdict.word(),
                    finding.check,
                    mask.text(&finding.evidence)
                ));
            }
        }
        if !self.fingerprints.is_empty() {
            line(String::new());
            line("fingerprints, side by side (CONFIG.md 3.4: two resellers of one backend count as one)".to_owned());
        }
        for fingerprint in &self.fingerprints {
            line(format!("  {}", fingerprint.name));
            let first = fingerprint.values.first().cloned().flatten();
            for (index, value) in fingerprint.values.iter().enumerate() {
                let shown = value
                    .as_deref()
                    .map_or("-".to_owned(), |value| mask.text(value));
                let same = index > 0 && value.is_some() && *value == first;
                line(format!(
                    "    provider {index}  {shown}{}",
                    if same { "   [same as provider 0]" } else { "" }
                ));
            }
        }
        let count = |verdict| {
            self.findings
                .iter()
                .filter(|f| f.verdict == verdict)
                .count()
        };
        line(String::new());
        line(format!(
            "result: {} FAIL, {} needs-judgement, {} pass",
            count(Verdict::Fail),
            count(Verdict::Judge),
            count(Verdict::Pass)
        ));
        out
    }
}
