//! Whether two listings may be compared at all.
//!
//! Similar titles, identical rule text and even a published counterpart id do not prove that
//! two markets pay out together. Eligibility is therefore a reviewed relation between two
//! specific listings ([`MatchEdge`]), built from what each listing says about its own settlement
//! ([`SettlementSpec`]). It is never inferred transitively: A↔B and A↔C say nothing about B↔C.

use serde::{Deserialize, Serialize};

use crate::model::Side;

/// How a market is built on its venue.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Structure {
    /// A standalone yes/no market.
    Binary,
    /// One outcome of a categorical event, tradable as its own yes/no market.
    CategoricalChild {
        event: String,
    },
    /// A negative-risk event: outcomes convert into each other and may be added later.
    NegRisk {
        event: String,
    },
    Other,
}

impl Structure {
    /// Structures the sizing model understands: exactly two outcomes, one pays 1 and one pays 0.
    pub fn is_supported(&self) -> bool {
        matches!(self, Structure::Binary | Structure::CategoricalChild { .. })
    }
}

/// What a listing says about how it pays out.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettlementSpec {
    pub structure: Structure,
    /// Who decides the outcome (an oracle contract, a named resolver, the venue).
    pub resolution_authority: Option<String>,
    /// The identifier of the decision being read, when the venue exposes one (a condition id).
    pub underlying_question_id: Option<String>,
    /// The moment the underlying event is observed, as the venue states it (RFC 3339).
    pub observation_deadline: Option<String>,
    /// Hash of the canonical structured rules record. `None` when the rules are missing.
    pub rules_hash: Option<String>,
    /// Version of the canonicalisation that produced `rules_hash`.
    pub canonicalization_version: u32,
}

/// How strongly two listings' settlements are tied together.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Coupling {
    /// Both settle from the same underlying decision, read by the same authority.
    SharedDecision,
    /// Settled independently under rules a reviewer found equivalent. Carries resolution risk.
    EquivalentRules,
}

/// Which outcome of listing B is the same event as listing A's YES.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutcomeMapping {
    /// A's YES is B's YES.
    Same,
    /// A's YES is B's NO.
    Inverted,
}

impl OutcomeMapping {
    /// The side of B that completes a set with `side` of A.
    pub fn complement_on_b(self, side_on_a: Side) -> Side {
        match self {
            OutcomeMapping::Same => side_on_a.flip(),
            OutcomeMapping::Inverted => side_on_a,
        }
    }
}

/// The review status of a pair of listings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum MatchStatus {
    /// Proposed, not reviewed.
    Candidate,
    /// Reviewed and found to settle together. The hashes are the rules as reviewed.
    Verified {
        coupling: Coupling,
        rules_hash_a: String,
        rules_hash_b: String,
    },
    /// Reviewed and found different. Overrides everything else.
    Rejected,
}

/// The relation between two specific listings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchEdge {
    pub mapping: OutcomeMapping,
    pub status: MatchStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum Ineligible {
    NotReviewed,
    Rejected,
    UnsupportedStructure { listing: Listing },
    MissingRules { listing: Listing },
    RulesChanged { listing: Listing },
    ObservationDeadlineDiffers,
    DecisionNotShared,
}

impl std::fmt::Display for Ineligible {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotReviewed => f.write_str("match has not been reviewed"),
            Self::Rejected => f.write_str("match was reviewed and rejected"),
            Self::UnsupportedStructure { listing } => {
                write!(f, "listing {listing} has an unsupported market structure")
            }
            Self::MissingRules { listing } => {
                write!(f, "listing {listing} has no rules to compare")
            }
            Self::RulesChanged { listing } => {
                write!(
                    f,
                    "listing {listing}'s rules changed since the match was verified"
                )
            }
            Self::ObservationDeadlineDiffers => {
                f.write_str("the listings observe the event at different times")
            }
            Self::DecisionNotShared => f.write_str(
                "shared-decision coupling needs the same question id and resolution authority",
            ),
        }
    }
}

impl std::error::Error for Ineligible {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Listing {
    A,
    B,
}

impl std::fmt::Display for Listing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Listing::A => "A",
            Listing::B => "B",
        })
    }
}

impl MatchEdge {
    /// Whether the pair may be shown as an opportunity given the listings' current specs.
    /// Returns the coupling to display, or the first reason it may not.
    pub fn eligibility(
        &self,
        a: &SettlementSpec,
        b: &SettlementSpec,
    ) -> Result<Coupling, Ineligible> {
        let (coupling, hash_a, hash_b) = match &self.status {
            MatchStatus::Rejected => return Err(Ineligible::Rejected),
            MatchStatus::Candidate => return Err(Ineligible::NotReviewed),
            MatchStatus::Verified {
                coupling,
                rules_hash_a,
                rules_hash_b,
            } => (*coupling, rules_hash_a, rules_hash_b),
        };
        for (listing, spec, verified) in [(Listing::A, a, hash_a), (Listing::B, b, hash_b)] {
            if !spec.structure.is_supported() {
                return Err(Ineligible::UnsupportedStructure { listing });
            }
            match &spec.rules_hash {
                None => return Err(Ineligible::MissingRules { listing }),
                Some(current) if current != verified => {
                    return Err(Ineligible::RulesChanged { listing });
                }
                Some(_) => {}
            }
        }
        // A venue that does not state the deadline is covered by the rules comparison; two
        // stated deadlines must agree.
        if let (Some(x), Some(y)) = (&a.observation_deadline, &b.observation_deadline)
            && x != y
        {
            return Err(Ineligible::ObservationDeadlineDiffers);
        }
        if coupling == Coupling::SharedDecision {
            let shared = |x: &Option<String>, y: &Option<String>| x.is_some() && x == y;
            if !shared(&a.underlying_question_id, &b.underlying_question_id)
                || !shared(&a.resolution_authority, &b.resolution_authority)
            {
                return Err(Ineligible::DecisionNotShared);
            }
        }
        Ok(coupling)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(hash: &str) -> SettlementSpec {
        SettlementSpec {
            structure: Structure::Binary,
            resolution_authority: Some("uma".into()),
            underlying_question_id: Some("0xabc".into()),
            observation_deadline: Some("2028-11-07T00:00:00Z".into()),
            rules_hash: Some(hash.into()),
            canonicalization_version: 1,
        }
    }

    fn verified(coupling: Coupling) -> MatchEdge {
        MatchEdge {
            mapping: OutcomeMapping::Same,
            status: MatchStatus::Verified {
                coupling,
                rules_hash_a: "ha".into(),
                rules_hash_b: "hb".into(),
            },
        }
    }

    #[test]
    fn verified_pair_is_eligible() {
        assert_eq!(
            verified(Coupling::SharedDecision).eligibility(&spec("ha"), &spec("hb")),
            Ok(Coupling::SharedDecision)
        );
    }

    #[test]
    fn unreviewed_and_rejected_pairs_are_not() {
        let mut edge = verified(Coupling::EquivalentRules);
        edge.status = MatchStatus::Candidate;
        assert_eq!(
            edge.eligibility(&spec("ha"), &spec("hb")),
            Err(Ineligible::NotReviewed)
        );
        edge.status = MatchStatus::Rejected;
        assert_eq!(
            edge.eligibility(&spec("ha"), &spec("hb")),
            Err(Ineligible::Rejected)
        );
    }

    #[test]
    fn a_rules_change_suspends_the_pair() {
        assert_eq!(
            verified(Coupling::EquivalentRules).eligibility(&spec("ha"), &spec("edited")),
            Err(Ineligible::RulesChanged {
                listing: Listing::B
            })
        );
        let mut missing = spec("ha");
        missing.rules_hash = None;
        assert_eq!(
            verified(Coupling::EquivalentRules).eligibility(&missing, &spec("hb")),
            Err(Ineligible::MissingRules {
                listing: Listing::A
            })
        );
    }

    #[test]
    fn neg_risk_is_not_supported() {
        let mut neg = spec("ha");
        neg.structure = Structure::NegRisk { event: "e".into() };
        assert_eq!(
            verified(Coupling::EquivalentRules).eligibility(&neg, &spec("hb")),
            Err(Ineligible::UnsupportedStructure {
                listing: Listing::A
            })
        );
    }

    #[test]
    fn different_observation_times_are_different_bets() {
        // "by March 31" against "after March" is the classic false match.
        let mut later = spec("hb");
        later.observation_deadline = Some("2028-12-31T00:00:00Z".into());
        assert_eq!(
            verified(Coupling::EquivalentRules).eligibility(&spec("ha"), &later),
            Err(Ineligible::ObservationDeadlineDiffers)
        );
    }

    #[test]
    fn shared_decision_needs_the_same_question_and_authority() {
        let mut own_resolver = spec("hb");
        own_resolver.resolution_authority = Some("venue".into());
        assert_eq!(
            verified(Coupling::SharedDecision).eligibility(&spec("ha"), &own_resolver),
            Err(Ineligible::DecisionNotShared)
        );
        // The weaker claim still holds for the same pair.
        assert_eq!(
            verified(Coupling::EquivalentRules).eligibility(&spec("ha"), &own_resolver),
            Ok(Coupling::EquivalentRules)
        );
    }

    #[test]
    fn mapping_picks_the_completing_side() {
        assert_eq!(OutcomeMapping::Same.complement_on_b(Side::Yes), Side::No);
        assert_eq!(
            OutcomeMapping::Inverted.complement_on_b(Side::Yes),
            Side::Yes
        );
    }
}
