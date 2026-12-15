//! Exact matching: pairs two listings only on evidence the venues themselves publish.
//!
//! A pair is made when one venue names the other's market as its mirror, the outcome labels
//! correspond, and the canonical rules texts are identical. Nothing is inferred from titles.
//! Identical rules still settle through separate oracles, so every pair made here carries
//! [`Coupling::EquivalentRules`], never `SharedDecision`.

use arbscope_core::settlement::{
    Coupling, Ineligible, MatchEdge, MatchStatus, OutcomeMapping, SettlementSpec, Structure,
};
use arbscope_core::terms::MarketTerms;
use arbscope_venues::{Listing, Terms, VenueId};
use serde::{Deserialize, Serialize};

/// Risk gates the user may open. Everything is closed by default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Policy {
    /// Price outcomes of negative-risk events. Their yes/no tokens pay 1 or 0 like any other,
    /// but the event's outcome set can change after listing.
    pub include_neg_risk: bool,
    /// Price markets where a venue holds marketable orders before matching, so the book seen
    /// is not the book hit.
    pub include_delayed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Flag {
    NegRisk,
    TakerDelay,
    /// Paired because both venues state the same price window (feed, open, close), not
    /// because their rules texts are identical.
    Window,
    /// A venue's price is a quote that is only fixed when an order is requested.
    Indicative,
}

/// Why two listings were not paired.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum Rejection {
    /// The mirror names a market the other venue does not list.
    CounterpartNotFound,
    NotBinary {
        venue: VenueId,
    },
    NotTradable {
        venue: VenueId,
    },
    LabelsDiffer,
    /// The two venues word the question differently, so identical rules text does not show
    /// they ask the same thing (rules often defer to "the date in the title").
    TitlesDiffer,
    /// A reviewed listing's title is no longer what the reviewer saw.
    TitleChanged {
        venue: VenueId,
    },
    RulesMissing {
        venue: VenueId,
    },
    RulesDiffer,
    /// The two markets are not the same price window, or one of them is not a window at all.
    WindowsDiffer,
    Settlement {
        detail: Ineligible,
    },
    NegRisk {
        venue: VenueId,
    },
    TermsUnknown {
        venue: VenueId,
        detail: String,
    },
    TakerDelay {
        venue: VenueId,
    },
    /// The listing could not be read just now.
    Unavailable {
        venue: VenueId,
        detail: String,
    },
}

impl Rejection {
    /// A short stable key, for counting.
    pub fn key(&self) -> String {
        let venue = |v: &VenueId| v.short().to_lowercase();
        match self {
            Rejection::CounterpartNotFound => "counterpart_not_found".into(),
            Rejection::NotBinary { venue: v } => format!("not_binary_{}", venue(v)),
            Rejection::NotTradable { venue: v } => format!("not_tradable_{}", venue(v)),
            Rejection::LabelsDiffer => "labels_differ".into(),
            Rejection::TitlesDiffer => "titles_differ".into(),
            Rejection::TitleChanged { venue: v } => format!("title_changed_{}", venue(v)),
            Rejection::RulesMissing { venue: v } => format!("rules_missing_{}", venue(v)),
            Rejection::RulesDiffer => "rules_differ".into(),
            Rejection::WindowsDiffer => "windows_differ".into(),
            Rejection::Settlement { .. } => "settlement".into(),
            Rejection::NegRisk { venue: v } => format!("neg_risk_{}", venue(v)),
            Rejection::TermsUnknown { venue: v, .. } => format!("terms_unknown_{}", venue(v)),
            Rejection::TakerDelay { venue: v } => format!("taker_delay_{}", venue(v)),
            Rejection::Unavailable { venue: v, .. } => format!("unavailable_{}", venue(v)),
        }
    }
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Rejection::CounterpartNotFound => write!(f, "the mirrored market was not found"),
            Rejection::NotBinary { venue } => {
                write!(
                    f,
                    "{} market does not have exactly two outcomes",
                    venue.name()
                )
            }
            Rejection::NotTradable { venue } => {
                write!(f, "{} is not accepting orders", venue.name())
            }
            Rejection::LabelsDiffer => write!(f, "outcome labels do not correspond"),
            Rejection::TitlesDiffer => write!(f, "the two venues word the question differently"),
            Rejection::TitleChanged { venue } => {
                write!(
                    f,
                    "{} title changed since the pair was reviewed",
                    venue.name()
                )
            }
            Rejection::RulesMissing { venue } => write!(f, "{} publishes no rules", venue.name()),
            Rejection::RulesDiffer => write!(f, "rules texts differ"),
            Rejection::WindowsDiffer => {
                write!(f, "the two markets do not state the same price window")
            }
            Rejection::Settlement { detail } => write!(f, "{detail}"),
            Rejection::NegRisk { venue } => {
                write!(
                    f,
                    "{} market is part of a negative-risk event",
                    venue.name()
                )
            }
            Rejection::TermsUnknown { venue, detail } => {
                write!(f, "{} order terms unknown: {detail}", venue.name())
            }
            Rejection::Unavailable { venue, detail } => {
                write!(f, "{} could not be read: {detail}", venue.name())
            }
            Rejection::TakerDelay { venue } => {
                write!(
                    f,
                    "{} holds marketable orders before matching",
                    venue.name()
                )
            }
        }
    }
}

/// Two listings that may be priced against each other.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pair {
    pub a: Listing,
    pub b: Listing,
    pub mapping: OutcomeMapping,
    pub coupling: Coupling,
    pub terms_a: MarketTerms,
    pub terms_b: MarketTerms,
    pub flags: Vec<Flag>,
}

impl Pair {
    /// The outcome index on `b` that pays when outcome `on_a` of `a` does not.
    pub fn complement_on_b(&self, on_a: usize) -> usize {
        match self.mapping {
            OutcomeMapping::Same => 1 - on_a,
            OutcomeMapping::Inverted => on_a,
        }
    }
}

/// How `b`'s outcomes line up with `a`'s, by the names each venue gives them. Never by
/// position. `None` unless exactly one arrangement fits.
pub fn mapping(a: &Listing, b: &Listing) -> Option<OutcomeMapping> {
    let fits = |on_a: usize, on_b: usize| a.names(on_a).any(|name| b.outcome_is(on_b, name));
    let same = fits(0, 0) && fits(1, 1);
    let inverted = fits(0, 1) && fits(1, 0);
    match (same, inverted) {
        (true, false) => Some(OutcomeMapping::Same),
        (false, true) => Some(OutcomeMapping::Inverted),
        _ => None,
    }
}

/// Whether two titles are the same question: the same words and numbers in the same order,
/// whatever the case, spacing and punctuation.
pub fn same_title(a: &str, b: &str) -> bool {
    let words = |text: &str| -> Vec<String> {
        text.split(|c: char| !c.is_alphanumeric())
            .filter(|word| !word.is_empty())
            .map(str::to_lowercase)
            .collect()
    };
    let (a, b) = (words(a), words(b));
    !a.is_empty() && a == b
}

/// Whether `name`, what one venue calls a market within its event, appears in the other
/// venue's question as the same words in the same order. A name with no letter or digit
/// names nothing.
pub fn names_outcome(title: &str, name: &str) -> bool {
    let words = |text: &str| -> Vec<String> {
        text.split(|c: char| !c.is_alphanumeric())
            .filter(|word| !word.is_empty())
            .map(str::to_lowercase)
            .collect()
    };
    let (title, name) = (words(title), words(name));
    !name.is_empty() && title.windows(name.len()).any(|run| run == name.as_slice())
}

/// Pairs `b`, which names `a` as the market it mirrors, with `a`: the two must ask the same
/// question, the names of the outcomes must line up and the canonical rules texts must be
/// identical.
///
/// The same question means the same title, or, where `b`'s venue lists the market under its
/// event's heading rather than as a question, that `a`'s question contains `b`'s name for
/// it. Rules shared by a whole event do not say which outcome a market is; the mirror `b`
/// names and this check are what do.
pub fn pair(a: &Listing, b: &Listing, policy: Policy) -> Result<Pair, Rejection> {
    tradable(a, b)?;
    let mapping = mapping(a, b).ok_or(Rejection::LabelsDiffer)?;
    let named = b
        .outcome_name
        .as_deref()
        .is_some_and(|name| names_outcome(&a.title, name));
    if !same_title(&a.title, &b.title) && !named {
        return Err(Rejection::TitlesDiffer);
    }
    let hash = |listing: &Listing| {
        listing
            .settlement
            .rules_hash
            .clone()
            .ok_or(Rejection::RulesMissing {
                venue: listing.venue,
            })
    };
    let (hash_a, hash_b) = (hash(a)?, hash(b)?);
    if hash_a != hash_b {
        return Err(Rejection::RulesDiffer);
    }
    let review = Review {
        mapping,
        coupling: Coupling::EquivalentRules,
        rules_hash_a: hash_a,
        rules_hash_b: hash_b,
        titles: None,
    };
    build(a, b, review, policy)
}

/// Pairs two listings that each state, in structured data, the same price window: the same
/// feed read at the same two moments, the later reading winning ties for the same outcome.
/// The rules texts need not match (each venue words the window its own way); both are hashed
/// so a later change of either is noticed.
pub fn pair_window(a: &Listing, b: &Listing, policy: Policy) -> Result<Pair, Rejection> {
    tradable(a, b)?;
    match (&a.window, &b.window) {
        (Some(x), Some(y)) if x == y => {}
        _ => return Err(Rejection::WindowsDiffer),
    }
    let mapping = mapping(a, b).ok_or(Rejection::LabelsDiffer)?;
    let hash = |listing: &Listing| {
        listing
            .settlement
            .rules_hash
            .clone()
            .ok_or(Rejection::RulesMissing {
                venue: listing.venue,
            })
    };
    let review = Review {
        mapping,
        coupling: Coupling::EquivalentRules,
        rules_hash_a: hash(a)?,
        rules_hash_b: hash(b)?,
        titles: None,
    };
    let mut pair = build(a, b, review, policy)?;
    pair.flags.push(Flag::Window);
    Ok(pair)
}

/// What a reviewer recorded about two listings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Review {
    pub mapping: OutcomeMapping,
    pub coupling: Coupling,
    /// The rules as they were when reviewed. If either listing's rules have changed since,
    /// the pair is not eligible until it is reviewed again.
    pub rules_hash_a: String,
    pub rules_hash_b: String,
    /// Both titles as they were when reviewed. Rules shared by a whole event do not say
    /// which of its outcomes a market is; the title does.
    pub titles: Option<[String; 2]>,
}

/// Pairs two listings a reviewer found to settle together. The rules need not be identical
/// text, only unchanged since the review.
pub fn pair_reviewed(
    a: &Listing,
    b: &Listing,
    review: Review,
    policy: Policy,
) -> Result<Pair, Rejection> {
    tradable(a, b)?;
    if let Some([title_a, title_b]) = &review.titles {
        for (listing, reviewed) in [(a, title_a), (b, title_b)] {
            if !same_title(&listing.title, reviewed) {
                return Err(Rejection::TitleChanged {
                    venue: listing.venue,
                });
            }
        }
    }
    // Where the outcome names do line up, they must agree with the reviewer.
    if mapping(a, b).is_some_and(|by_name| by_name != review.mapping) {
        return Err(Rejection::LabelsDiffer);
    }
    build(a, b, review, policy)
}

fn tradable(a: &Listing, b: &Listing) -> Result<(), Rejection> {
    for listing in [a, b] {
        if !listing.tradable {
            return Err(Rejection::NotTradable {
                venue: listing.venue,
            });
        }
    }
    Ok(())
}

fn build(a: &Listing, b: &Listing, review: Review, policy: Policy) -> Result<Pair, Rejection> {
    let mapping = review.mapping;
    let mut flags = Vec::new();
    let mut spec = |listing: &Listing| -> Result<SettlementSpec, Rejection> {
        let mut spec = listing.settlement.clone();
        if let Structure::NegRisk { event } = &spec.structure {
            if !policy.include_neg_risk {
                return Err(Rejection::NegRisk {
                    venue: listing.venue,
                });
            }
            if !flags.contains(&Flag::NegRisk) {
                flags.push(Flag::NegRisk);
            }
            spec.structure = Structure::CategoricalChild {
                event: event.clone(),
            };
        }
        Ok(spec)
    };
    let (spec_a, spec_b) = (spec(a)?, spec(b)?);
    let edge = MatchEdge {
        mapping,
        status: MatchStatus::Verified {
            coupling: review.coupling,
            rules_hash_a: review.rules_hash_a,
            rules_hash_b: review.rules_hash_b,
        },
    };
    let coupling = edge
        .eligibility(&spec_a, &spec_b)
        .map_err(|detail| Rejection::Settlement { detail })?;

    let terms = |listing: &Listing| match &listing.terms {
        Terms::Known(terms) => Ok(terms.clone()),
        Terms::Unknown { reason } => Err(Rejection::TermsUnknown {
            venue: listing.venue,
            detail: reason.clone(),
        }),
    };
    let (terms_a, terms_b) = (terms(a)?, terms(b)?);
    let mut pair = Pair {
        a: a.clone(),
        b: b.clone(),
        mapping,
        coupling,
        terms_a,
        terms_b,
        flags,
    };
    if !(a.venue.firm_quotes() && b.venue.firm_quotes()) {
        pair.flags.push(Flag::Indicative);
    }
    check_delay(&mut pair, policy)?;
    Ok(pair)
}

/// Applies the taker-delay gate to the pair's current terms. Called again whenever terms are
/// refreshed, since a delay can switch on (a game going live).
pub fn check_delay(pair: &mut Pair, policy: Policy) -> Result<(), Rejection> {
    for (venue, terms) in [(pair.a.venue, &pair.terms_a), (pair.b.venue, &pair.terms_b)] {
        if terms.taker_delay {
            if !policy.include_delayed {
                return Err(Rejection::TakerDelay { venue });
            }
            if !pair.flags.contains(&Flag::TakerDelay) {
                pair.flags.push(Flag::TakerDelay);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use arbscope_core::fees::{FeeModel, FeeProvenance};
    use arbscope_core::rules;
    use rust_decimal::Decimal;

    pub(crate) fn listing(venue: VenueId, outcomes: [&str; 2], rules_text: &str) -> Listing {
        Listing {
            venue,
            id: "id".into(),
            title: "Will it happen?".into(),
            url: None,
            outcomes: outcomes.map(str::to_string),
            aliases: Default::default(),
            tradable: true,
            settlement: SettlementSpec {
                structure: Structure::Binary,
                resolution_authority: None,
                underlying_question_id: None,
                observation_deadline: None,
                rules_hash: rules::hash(rules_text),
                canonicalization_version: rules::CANONICALIZATION_VERSION,
            },
            rules: rules::canonical(rules_text),
            terms: Terms::Known(MarketTerms {
                fee: FeeModel::None,
                fee_provenance: FeeProvenance::Exact,
                min_notional: Decimal::ZERO,
                min_size: Decimal::ZERO,
                fixed_cost: Decimal::ZERO,
                taker_delay: false,
                collateral: "USD".into(),
            }),
            volume_24h: None,
            book_keys: vec![],
            window: None,
            outcome_name: None,
        }
    }

    const RULES: &str = "Resolves \"Yes\" if it happens by March 31, 2027.";

    fn both() -> (Listing, Listing) {
        (
            listing(VenueId::Polymarket, ["Yes", "No"], RULES),
            listing(VenueId::Predict, ["Yes", "No"], RULES),
        )
    }

    #[test]
    fn identical_rules_pair_as_equivalent_never_shared() {
        let (a, b) = both();
        let pair = pair(&a, &b, Policy::default()).unwrap();
        assert_eq!(pair.coupling, Coupling::EquivalentRules);
        assert_eq!(pair.mapping, OutcomeMapping::Same);
        assert_eq!(pair.complement_on_b(0), 1);
        assert!(pair.flags.is_empty());
    }

    #[test]
    fn outcomes_map_by_label_not_position() {
        let (a, mut b) = both();
        b.outcomes = ["no".into(), " YES ".into()];
        let pair = pair(&a, &b, Policy::default()).unwrap();
        assert_eq!(pair.mapping, OutcomeMapping::Inverted);
        // Buying a's "Yes" (0) is completed by b's "no", which sits at index 0.
        assert_eq!(pair.complement_on_b(0), 0);

        b.outcomes = ["Up".into(), "Down".into()];
        assert_eq!(
            super::pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::LabelsDiffer
        );
        // The venue's own alias lines them up; the bare label would not.
        b.aliases = [vec!["Yes".into()], vec!["No".into()]];
        assert_eq!(
            super::pair(&a, &b, Policy::default()).unwrap().mapping,
            OutcomeMapping::Same
        );
        b.aliases = Default::default();
        b.outcomes = ["Yes".into(), "Yes".into()];
        assert_eq!(
            super::pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::LabelsDiffer
        );
    }

    #[test]
    fn a_one_word_rules_difference_rejects() {
        let (a, mut b) = both();
        b.settlement.rules_hash = rules::hash("Resolves \"Yes\" if it happens after March 2027.");
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::RulesDiffer
        );
        b.settlement.rules_hash = None;
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::RulesMissing {
                venue: VenueId::Predict
            }
        );
    }

    fn window_pair() -> (Listing, Listing) {
        use arbscope_venues::PriceWindow;
        let window = PriceWindow::new("chainlink:btc-usd:twap60".into(), 1_000, 1_300);
        let mut a = listing(
            VenueId::Polymarket,
            ["Up", "Down"],
            "Up if the TWAP is not lower.",
        );
        a.title = "Bitcoin Up or Down - 11:55PM-12:00AM ET".into();
        a.window = window.clone();
        let mut b = listing(
            VenueId::World,
            ["Yes", "No"],
            "Yes if the price is at least.",
        );
        b.title = "BTC price up in next 5 mins?".into();
        b.aliases = [vec!["Up".into()], vec!["Down".into()]];
        b.window = window;
        (a, b)
    }

    #[test]
    fn an_outcome_listed_under_its_event_pairs_when_the_question_names_it() {
        let shared = "Resolves to the team that wins the 2027 title.";
        let mut a = listing(VenueId::Polymarket, ["Yes", "No"], shared);
        let mut b = listing(VenueId::Limitless, ["Yes", "No"], shared);
        a.title = "Will the New York Knicks win the 2027 NBA Finals?".into();
        b.title = "NBA: 2027 Champion: New York Knicks".into();
        // Without the venue's own name for the outcome, the titles simply differ.
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::TitlesDiffer
        );
        b.outcome_name = Some("New York Knicks".into());
        assert!(pair(&a, &b, Policy::default()).is_ok());
        // The rules are the same for every team: a question about another team must not pair.
        a.title = "Will the Brooklyn Nets win the 2027 NBA Finals?".into();
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::TitlesDiffer
        );
        // The name still does not stand in for the rules.
        a.title = "Will the New York Knicks win the 2027 NBA Finals?".into();
        let other = listing(VenueId::Polymarket, ["Yes", "No"], "Other rules.");
        a.settlement = other.settlement;
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::RulesDiffer
        );
    }

    #[test]
    fn a_name_matches_whole_words_in_order() {
        assert!(names_outcome(
            "Variational FDV above $5B one day after launch?",
            "$5B"
        ));
        assert!(!names_outcome(
            "Variational FDV above $500M one day after launch?",
            "$5B"
        ));
        assert!(names_outcome(
            "Will Ethereum reach $1,900 December 14-20?",
            "↑ 1,900"
        ));
        assert!(!names_outcome(
            "Will the Republicans win in 2028?",
            "Republican"
        ));
        assert!(!names_outcome(
            "Will Knicks of New York win?",
            "New York Knicks"
        ));
        assert!(!names_outcome("Will it happen?", "↑"));
    }

    #[test]
    fn the_same_price_window_pairs_whatever_the_wording() {
        let (a, b) = window_pair();
        // Different titles and rules texts: the ordinary mirror check refuses.
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::TitlesDiffer
        );
        let pair = pair_window(&a, &b, Policy::default()).unwrap();
        assert_eq!(pair.coupling, Coupling::EquivalentRules);
        assert_eq!(pair.mapping, OutcomeMapping::Same);
        // World's price is a quote, not a resting order.
        assert_eq!(pair.flags, [Flag::Indicative, Flag::Window]);
    }

    #[test]
    fn a_different_or_missing_window_does_not_pair() {
        let (a, b) = window_pair();
        for change in [
            |w: &mut arbscope_venues::PriceWindow| w.closes += 60,
            |w: &mut arbscope_venues::PriceWindow| w.opens -= 60,
            |w: &mut arbscope_venues::PriceWindow| w.feed = "chainlink:eth-usd:twap60".into(),
        ] {
            let mut other = b.clone();
            change(other.window.as_mut().unwrap());
            assert_eq!(
                pair_window(&a, &other, Policy::default()).unwrap_err(),
                Rejection::WindowsDiffer
            );
        }
        let mut other = b.clone();
        other.window = None;
        assert_eq!(
            pair_window(&a, &other, Policy::default()).unwrap_err(),
            Rejection::WindowsDiffer
        );
        // Without the venue's own "Up" alias, Yes/No does not line up with Up/Down.
        let mut other = b;
        other.aliases = Default::default();
        assert_eq!(
            pair_window(&a, &other, Policy::default()).unwrap_err(),
            Rejection::LabelsDiffer
        );
    }

    #[test]
    fn the_question_must_be_worded_the_same() {
        let rules = "Resolves to the outcome named in the title, by the date in the title.";
        let a = listing(VenueId::Polymarket, ["Yes", "No"], rules);
        let mut b = listing(VenueId::Predict, ["Yes", "No"], rules);
        // Identical rules that defer to the title say nothing when the titles differ.
        b.title = "Will Director J win Best Director?".into();
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::TitlesDiffer
        );
        // Case, spacing and punctuation are not wording.
        assert!(same_title(
            "Will X launch by December 31, 2026?",
            "will x launch by  December 31 2026"
        ));
        assert!(!same_title(
            "Will X launch by March 31?",
            "Will X launch by April 30?"
        ));
        assert!(!same_title("", ""));
    }

    #[test]
    fn a_reviewed_pair_needs_unchanged_rules_not_identical_ones() {
        let a = listing(
            VenueId::Polymarket,
            ["Yes", "No"],
            "Resolves Yes if Kelly is nominated.",
        );
        let b = listing(
            VenueId::Opinion,
            ["YES", "NO"],
            "Resolves Yes if the named person is nominated.",
        );
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::RulesDiffer
        );
        let review = Review {
            mapping: OutcomeMapping::Same,
            coupling: Coupling::EquivalentRules,
            rules_hash_a: a.settlement.rules_hash.clone().unwrap(),
            rules_hash_b: b.settlement.rules_hash.clone().unwrap(),
            titles: Some([a.title.clone(), b.title.clone()]),
        };
        let paired = pair_reviewed(&a, &b, review.clone(), Policy::default()).unwrap();
        // A listing whose title is no longer the one reviewed is refused.
        let mut renamed = b.clone();
        renamed.title = "Will someone else win?".into();
        assert_eq!(
            pair_reviewed(&a, &renamed, review.clone(), Policy::default()).unwrap_err(),
            Rejection::TitleChanged { venue: b.venue }
        );
        assert_eq!(paired.coupling, Coupling::EquivalentRules);

        // The venue edits its rules after the review: no longer eligible.
        let mut edited = b.clone();
        edited.settlement.rules_hash = rules::hash("Resolves Yes if the named person is elected.");
        assert!(matches!(
            pair_reviewed(&a, &edited, review.clone(), Policy::default()).unwrap_err(),
            Rejection::Settlement {
                detail: Ineligible::RulesChanged { .. }
            }
        ));
        // A reviewer's mapping that contradicts the outcome names is refused.
        let wrong = Review {
            mapping: OutcomeMapping::Inverted,
            ..review
        };
        assert_eq!(
            pair_reviewed(&a, &b, wrong, Policy::default()).unwrap_err(),
            Rejection::LabelsDiffer
        );
    }

    #[test]
    fn gates_are_closed_unless_opened() {
        let (mut a, mut b) = both();
        a.settlement.structure = Structure::NegRisk { event: "e".into() };
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::NegRisk {
                venue: VenueId::Polymarket
            }
        );
        let Terms::Known(terms) = &mut b.terms else {
            unreachable!()
        };
        terms.taker_delay = true;
        let open = Policy {
            include_neg_risk: true,
            include_delayed: false,
        };
        assert_eq!(
            pair(&a, &b, open).unwrap_err(),
            Rejection::TakerDelay {
                venue: VenueId::Predict
            }
        );
        let open = Policy {
            include_neg_risk: true,
            include_delayed: true,
        };
        assert_eq!(
            pair(&a, &b, open).unwrap().flags,
            [Flag::NegRisk, Flag::TakerDelay]
        );

        // An unknown structure has no gate to open.
        a.settlement.structure = Structure::Other;
        assert!(matches!(
            pair(&a, &b, open).unwrap_err(),
            Rejection::Settlement { .. }
        ));
    }

    #[test]
    fn unknown_terms_or_closed_markets_reject() {
        let (mut a, b) = both();
        a.terms = Terms::Unknown {
            reason: "no fee".into(),
        };
        assert!(matches!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::TermsUnknown {
                venue: VenueId::Polymarket,
                ..
            }
        ));
        a.tradable = false;
        assert_eq!(
            pair(&a, &b, Policy::default()).unwrap_err(),
            Rejection::NotTradable {
                venue: VenueId::Polymarket
            }
        );
    }
}
