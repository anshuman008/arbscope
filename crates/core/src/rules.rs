//! Canonical form and hash of a market's resolution rules.
//!
//! The hash pins what a reviewer (or the exact matcher) compared. Canonicalisation is
//! deliberately light: it removes differences that cannot change meaning (line endings, runs of
//! whitespace, HTML tags and entities a venue wraps the same text in) and nothing else. Case,
//! punctuation, numbers, dates and URLs are preserved, including link targets. Only known HTML
//! tags count as markup: `<` and `>` in a condition such as `X < 10 or X > 20` are text.

use sha2::{Digest, Sha256};

/// Bump when [`canonical`] changes: hashes from different versions are not comparable.
pub const CANONICALIZATION_VERSION: u32 = 3;

/// The canonical text of a rules document.
pub fn canonical(rules: &str) -> String {
    let mut text = String::with_capacity(rules.len());
    let mut rest = rules;
    // Drop tags but keep link targets: `<a href="X">label</a>` becomes `label (X)`.
    while let Some(open) = rest.find('<') {
        text.push_str(&rest[..open]);
        let Some(close) = rest[open..].find('>') else {
            text.push_str(&rest[open..]);
            rest = "";
            break;
        };
        let tag = &rest[open + 1..open + close];
        if !is_html_tag(tag) {
            // A comparison, not markup: keep the `<` and carry on after it.
            text.push('<');
            rest = &rest[open + 1..];
            continue;
        }
        if let Some(href) = attribute(tag, "href") {
            pending_link(&mut text, href);
        } else if tag.eq_ignore_ascii_case("/a") {
            close_link(&mut text);
        } else if is_block_break(tag) {
            text.push('\n');
        }
        rest = &rest[open + close + 1..];
    }
    text.push_str(rest);
    let text = text
        .replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace('\u{a0}', " ");
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Hex SHA-256 of the canonical text. `None` for missing or empty rules.
pub fn hash(rules: &str) -> Option<String> {
    let canonical = canonical(rules);
    if canonical.is_empty() {
        return None;
    }
    let digest = Sha256::digest(canonical.as_bytes());
    Some(digest.iter().map(|b| format!("{b:02x}")).collect())
}

const LINK_MARK: char = '\u{1}';

fn pending_link(text: &mut String, href: &str) {
    text.push(LINK_MARK);
    text.push_str(href);
    text.push(LINK_MARK);
}

/// Moves the pending link target behind its label. A link whose label is its own target is
/// written once: one venue prints such a URL as text and another makes it a link.
fn close_link(text: &mut String) {
    let Some(start) = text.find(LINK_MARK) else {
        return;
    };
    let Some(len) = text[start + 1..].find(LINK_MARK) else {
        return;
    };
    let href = text[start + 1..start + 1 + len].to_string();
    text.replace_range(start..start + len + 2, "");
    if text[start..].trim() != href {
        text.push_str(&format!(" ({href})"));
    }
}

fn attribute<'a>(tag: &'a str, name: &str) -> Option<&'a str> {
    let at = tag.find(&format!("{name}=\""))? + name.len() + 2;
    let len = tag[at..].find('"')?;
    Some(&tag[at..at + len])
}

fn tag_name(tag: &str) -> &str {
    let tag = tag.strip_prefix('/').unwrap_or(tag);
    tag.split(|c: char| c.is_whitespace() || c == '/')
        .next()
        .unwrap_or_default()
}

/// The tags venues wrap rules in. Anything else between `<` and `>` is kept as text.
const HTML_TAGS: [&str; 34] = [
    "a",
    "abbr",
    "b",
    "blockquote",
    "br",
    "code",
    "div",
    "em",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "hr",
    "i",
    "img",
    "li",
    "ol",
    "p",
    "pre",
    "s",
    "small",
    "span",
    "strong",
    "sub",
    "sup",
    "table",
    "tbody",
    "td",
    "th",
    "tr",
    "u",
    "ul",
];

fn is_html_tag(tag: &str) -> bool {
    let name = tag_name(tag);
    !tag.contains('<') && HTML_TAGS.iter().any(|t| name.eq_ignore_ascii_case(t))
}

fn is_block_break(tag: &str) -> bool {
    let name = tag_name(tag);
    ["p", "br", "div", "li", "ul", "ol"]
        .iter()
        .any(|b| name.eq_ignore_ascii_case(b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whitespace_and_markup_do_not_matter() {
        let plain =
            "Resolves \"Yes\" if X happens by March 31, 2027, 11:59 PM ET.\n\nOtherwise \"No\".";
        let html = "<p>Resolves &quot;Yes&quot; if X happens by   March 31, 2027, 11:59 PM ET.</p><p><br></p><p>Otherwise &quot;No&quot;.</p>";
        assert_eq!(canonical(plain), canonical(html));
        assert_eq!(hash(plain), hash(html));
    }

    #[test]
    fn meaning_does_matter() {
        let by = "Will Rockstar release GTA VI on PC by March 31, 2027?";
        let after = "Will Rockstar release GTA VI on PC after March 2027?";
        assert_ne!(hash(by), hash(after));
        // Case and numbers are preserved.
        assert_ne!(hash("above $2B"), hash("above $2b"));
        assert_ne!(hash("above 2.0"), hash("above 2.00"));
    }

    #[test]
    fn link_targets_are_kept() {
        let a =
            "Source: <a href=\"https://data.chain.link/eth-usd\" target=\"_blank\">Chainlink</a>.";
        let b = "Source: <a href=\"https://example.com/other\">Chainlink</a>.";
        assert_eq!(
            canonical(a),
            "Source: Chainlink (https://data.chain.link/eth-usd)."
        );
        assert_ne!(hash(a), hash(b));
    }

    #[test]
    fn a_link_labelled_with_its_own_target_is_written_once() {
        let linked = "See <a href=\"https://www.nfl.com/\">https://www.nfl.com/</a>; or ask.";
        assert_eq!(canonical(linked), "See https://www.nfl.com/; or ask.");
        assert_eq!(hash(linked), hash("See https://www.nfl.com/; or ask."));
        // A label that is not exactly the target keeps the target.
        let other = "See <a href=\"https://www.nfl.com/\">https://www.nfl.com</a>.";
        assert_eq!(
            canonical(other),
            "See https://www.nfl.com (https://www.nfl.com/)."
        );
    }

    #[test]
    fn comparisons_are_text_not_markup() {
        let a = "Yes if X < 10 or X > 20.";
        let b = "Yes if X < 15 or X > 20.";
        assert_eq!(canonical(a), a);
        assert_ne!(hash(a), hash(b));
        // Unknown or unclosed "tags" are kept too; real ones around them still go.
        assert_eq!(
            canonical("<p>if a <b>and</b> c<d or e>f</p>"),
            "if a and c<d or e>f"
        );
        assert_eq!(canonical("price < 5"), "price < 5");
        assert_eq!(canonical("line<br/>break<BR>again"), "line break again");
    }

    #[test]
    fn empty_rules_have_no_hash() {
        assert_eq!(hash(""), None);
        assert_eq!(hash("<p> </p>"), None);
    }
}
