//! A read's outvoted answers (SYNC.md 3.3 step 5, 3.2): what a read touches, by the latest `Fz` as it begins, decides
//! what an answer that differs from the accepted value costs its provider, and what a disagreement does (3.6). A read
//! that touches a finalized block, its lowest block number at or below the latest `Fz` agreed, or a read whose blocks
//! are not known, or one before any `Fz`: the provider's quarantine, at once, for an answer that is wrong. A read of
//! unfinalized blocks only: a failed answer, which quarantines it only under 3.2's rule (failed for 10 s, at least 3 of
//! them, with none between that was not), for such a provider is usually on another fork near the head, or a moment
//! behind one the others have taken, such as a block just replaced. Either way, one WARN line names the provider, the
//! read and, for a read of headers, the block in dispute with the hash each side gives, or that one side has no such
//! block. An answer counts as not failed once the read knows it agreed, or that no value did.

use alloy_primitives::{B256, Bytes};
use std::sync::PoisonError;

use super::{AgreeError, Agreed, Answer, Pool, Quarantine};
use crate::rpc::calls::{Header, RpcLog, TxSender};
use crate::rpc::classify::Attempt;
use crate::rpc::normalize;
use crate::rpc::transport::RpcTransport;

/// A read: its name, for its alerts and errors, and the lowest block number it touches. None for a read that names no
/// block by number, as one pinned by a block's hash (a provider that lacks the block fails it rather than answers
/// otherwise), and for the read of the block that is being agreed as finalized: both count as touching a finalized
/// block.
#[derive(Clone, Copy, Debug)]
pub struct Read<'a> {
    /// The read's name, such as "the header of block 12".
    pub name: &'a str,
    /// The lowest block number it touches.
    pub lowest: Option<u64>,
    /// Whether its answers say something of their providers: a failed answer, and one that did not fail, then counts in
    /// 3.2, an answer unlike the accepted value is outvoted (SYNC.md 3.3 step 5), and a read no value agrees on is a
    /// disagreement (3.6, `olobook_rpc_disagreements_total`). Every read of the chain's; not a token's metadata, whose
    /// answers, and the time they take, the token's code decides (5.3).
    pub judges_providers: bool,
    /// Whether it touches a finalized block (SYNC.md 3.6), once it has [begun](Pool::begun).
    pub(super) finalized: bool,
}

impl<'a> Read<'a> {
    /// A read whose lowest block number is `lowest`.
    pub fn at(name: &'a str, lowest: u64) -> Read<'a> {
        Read {
            name,
            lowest: Some(lowest),
            judges_providers: true,
            finalized: true,
        }
    }

    /// A read that touches a finalized block whatever the latest `Fz`, or whose blocks are not known.
    pub fn finalized(name: &'a str) -> Read<'a> {
        Read {
            name,
            lowest: None,
            judges_providers: true,
            finalized: true,
        }
    }

    /// A field of a token's metadata, pinned by a block's hash (SYNC.md 5.3): its answers judge no provider.
    pub fn token(name: &'a str) -> Read<'a> {
        Read {
            name,
            lowest: None,
            judges_providers: false,
            finalized: true,
        }
    }
}

/// Where an outvoted answer and the accepted value part: the block in dispute, and the hash each gives for it, none for a
/// block that side does not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dispute {
    /// The block's number.
    pub number: u64,
    /// The outvoted answer's hash for it.
    pub answered: Option<B256>,
    /// The accepted value's hash for it.
    pub accepted: Option<B256>,
}

/// What a read's values say of the block in dispute, for the log of an outvoted answer; a read that is not of headers
/// says none, and its log names the two answers' digests instead.
pub trait Disputed {
    /// The block where this answer and the `accepted` one part, none when it cannot tell.
    fn dispute(&self, _accepted: &Self) -> Option<Dispute> {
        None
    }
}

impl Disputed for Option<Header> {
    fn dispute(&self, accepted: &Self) -> Option<Dispute> {
        let number = self.or(*accepted)?.number.to::<u64>();
        let (answered, accepted) = (self.map(|h| h.hash), accepted.map(|h| h.hash));
        (answered != accepted).then_some(Dispute {
            number,
            answered,
            accepted,
        })
    }
}

impl Disputed for Header {
    fn dispute(&self, accepted: &Self) -> Option<Dispute> {
        Some(*self).dispute(&Some(*accepted))
    }
}

/// Headers of several blocks: the highest block where the two differ, the one nearest the head.
impl Disputed for Vec<Header> {
    fn dispute(&self, accepted: &Self) -> Option<Dispute> {
        let hash_at = |headers: &[Header], number: u64| {
            (headers.iter())
                .find(|h| h.number.to::<u64>() == number)
                .map(|h| h.hash)
        };
        let mut numbers: Vec<u64> = (self.iter().chain(accepted))
            .map(|h| h.number.to::<u64>())
            .collect();
        numbers.sort_unstable();
        numbers.dedup();
        numbers.into_iter().rev().find_map(|number| {
            let (answered, accepted) = (hash_at(self, number), hash_at(accepted, number));
            (answered != accepted).then_some(Dispute {
                number,
                answered,
                accepted,
            })
        })
    }
}

impl Disputed for Vec<Vec<RpcLog>> {}
impl Disputed for Vec<Option<TxSender>> {}
impl Disputed for Vec<Option<Bytes>> {}

/// A hash for the log, `none` for a block that side does not have.
fn shown(hash: Option<B256>) -> String {
    hash.map_or_else(|| "none".to_owned(), |hash| format!("{hash:#x}"))
}

/// What an outvoted answer said against the accepted value, for its log: the block in dispute and each side's hash,
/// `none` for a side without the block; a read that is not of headers, the two answers' digests.
fn dispute_text<V: Disputed>(answered: (&V, &[u8]), accepted: (&V, B256)) -> String {
    match answered.0.dispute(accepted.0) {
        Some(dispute) => format!(
            "block {}: {} against {}",
            dispute.number,
            shown(dispute.answered),
            shown(dispute.accepted)
        ),
        None => format!(
            "an answer of digest {:#x} against {:#x}",
            normalize::digest(answered.1),
            accepted.1
        ),
    }
}

/// How many of `answers` did not fail.
pub(super) fn answered<V>(answers: &[(usize, Answer<V>)]) -> usize {
    answers.iter().filter(|(_, answer)| answer.is_ok()).count()
}

impl<T: RpcTransport> Pool<T> {
    /// The number of the latest `Fz` agreed, none before any (SYNC.md 3.4).
    pub fn latest_finalized(&self) -> Option<u64> {
        let finalized = self.finalized.lock();
        (finalized.unwrap_or_else(PoisonError::into_inner)).map(|(number, _)| number)
    }

    /// `read` as it begins: whether it touches a finalized block (SYNC.md 3.6), its lowest block number at or below the
    /// latest `Fz` agreed; a read whose blocks are not known, or one before any `Fz`, counts as one. An `Fz` that moves
    /// while it is asked changes nothing: its answers may be from before.
    pub(super) fn begun<'a>(&self, read: Read<'a>) -> Read<'a> {
        let fz = self.latest_finalized();
        let above = matches!((read.lowest, fz), (Some(lowest), Some(fz)) if lowest > fz);
        Read {
            finalized: !above,
            ..read
        }
    }

    /// The read agreed on `hash` (SYNC.md 3.3 steps 3 and 5): the value, every agreeing answer, each counted as not
    /// failed (3.2), and every answer of another value outvoted; neither when the read judges no provider (5.3). None
    /// only when no answer has `hash`, which `winning` rules out.
    pub(super) fn settle<V: Clone + Disputed>(
        &self,
        read: Read<'_>,
        hash: B256,
        answers: Vec<(usize, Answer<V>)>,
    ) -> Option<Agreed<V>> {
        let value = answers.iter().find_map(|(_, answer)| match answer {
            Ok((value, bytes)) if normalize::digest(bytes) == hash => Some(value.clone()),
            Ok(_) | Err(_) => None,
        })?;
        let mut votes = Vec::new();
        for (index, answer) in answers {
            match answer {
                Ok((answered, bytes)) if normalize::digest(&bytes) == hash => {
                    if read.judges_providers {
                        self.answered(index, false, read.name);
                    }
                    votes.push(answered);
                }
                Ok((answered, bytes)) if read.judges_providers => {
                    let dispute = dispute_text((&answered, &bytes), (&value, hash));
                    self.outvoted(index, read, &dispute);
                }
                // SYNC.md 5.3: the token's code decides its answer, which says nothing of the provider
                Ok(_) | Err(_) => {}
            }
        }
        Some(Agreed { value, votes })
    }

    /// Provider `index` outvoted on `read` (SYNC.md 3.3 step 5): quarantined at once on a read that touches a finalized
    /// block, a failed answer (3.2) on one of unfinalized blocks only; one WARN line with `dispute` either way.
    fn outvoted(&self, index: usize, read: Read<'_>, dispute: &str) {
        if read.finalized {
            if self.hold(index, Quarantine::Outvoted) {
                tracing::warn!(provider = index, reason = ?Quarantine::Outvoted, read = read.name, dispute, "provider quarantined");
            }
        } else {
            tracing::warn!(
                provider = index,
                read = read.name,
                dispute,
                "provider outvoted on unfinalized blocks: a failed answer"
            );
            self.answered(index, true, read.name);
        }
    }

    /// What `read` ended with when no value of its `answers` had `T` votes (SYNC.md 3.6): a disagreement, counted (9),
    /// when `T` of them did not fail, else too few answers. Each that did not fail counts as such (3.2). A token's
    /// metadata counts in neither (5.3). A read whose blocks are not known, pinned by a block's hash, says nothing of
    /// finality: the caller knows.
    pub(super) fn unagreed<V>(&self, read: Read<'_>, answers: &[(usize, Answer<V>)]) -> AgreeError {
        let disagree = answered(answers) >= self.settings.threshold.max(1);
        let error = if disagree {
            AgreeError::Disagreement {
                read: read.name.to_owned(),
                finalized: read.finalized && read.lowest.is_some(),
            }
        } else {
            self.unanswered(read.name, answers)
        };
        if !read.judges_providers {
            return error;
        }
        for (index, _) in answers.iter().filter(|(_, answer)| answer.is_ok()) {
            self.answered(*index, false, read.name);
        }
        if disagree {
            crate::metrics::rpc_disagreement(&self.label);
        }
        error
    }

    /// What a read that fewer than `T` providers answered ended with (SYNC.md 3.6): the block too big when fewer than
    /// `T` of the deployment's providers are left without those that refused it in every way (2.3), else the list ran
    /// out.
    fn unanswered<V>(&self, read: &str, answers: &[(usize, Answer<V>)]) -> AgreeError {
        let mut refused = answers.iter().filter_map(|(_, answer)| match answer {
            Err(Attempt::TooBig { block, .. }) => Some(*block),
            Ok(_) | Err(Attempt::Split { .. } | Attempt::Failed { .. }) => None,
        });
        let count = refused.clone().count();
        match refused.next() {
            // each provider is asked once a read: no more answers than providers
            Some(block) if self.leaves_too_few(count) => AgreeError::TooBig { block },
            Some(_) | None => AgreeError::Unavailable {
                read: read.to_owned(),
            },
        }
    }

    /// Whether fewer than `T` of the deployment's providers are left without the `refused` ones that refused a block in
    /// every way (SYNC.md 3.6, "The block is too big").
    pub(super) fn leaves_too_few(&self, refused: usize) -> bool {
        self.slots.len().saturating_sub(refused) < self.settings.threshold.max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::U64;

    fn header(number: u64, byte: u8) -> Header {
        Header {
            number: U64::from(number),
            hash: B256::repeat_byte(byte),
            parent_hash: B256::ZERO,
            timestamp: U64::from(1),
        }
    }

    /// Spec: SYNC 3.3 step 5 (an outvoted provider's log names the block in dispute and each side's hash: one still on
    /// the block just replaced, or without it; a read that is not of headers, the answers' digests)
    #[test]
    fn an_outvoted_answer_says_where_it_parts_from_the_accepted_one() {
        let accepted = vec![header(38, 38), header(39, 0xf1), header(40, 0xf0)];
        let old = vec![header(38, 38), header(39, 39), header(40, 40)];
        let behind = vec![header(38, 38), header(39, 0xf1)];
        let hash = |byte: u8| format!("{:#x}", B256::repeat_byte(byte));
        let digest = normalize::digest(b"accepted");
        assert_eq!(
            dispute_text((&old, b"old"), (&accepted, digest)),
            format!("block 40: {} against {}", hash(40), hash(0xf0)),
            "the block nearest the head"
        );
        assert_eq!(
            dispute_text((&behind, b"behind"), (&accepted, digest)),
            format!("block 40: none against {}", hash(0xf0))
        );
        assert_eq!(
            Some(header(7, 1)).dispute(&None),
            Some(Dispute {
                number: 7,
                answered: Some(B256::repeat_byte(1)),
                accepted: None
            })
        );
        assert_eq!(accepted.dispute(&accepted.clone()), None);
        let logs: Vec<Vec<RpcLog>> = Vec::new();
        assert_eq!(
            dispute_text((&logs, b"logs"), (&logs, digest)),
            format!(
                "an answer of digest {:#x} against {digest:#x}",
                normalize::digest(b"logs")
            )
        );
    }
}
