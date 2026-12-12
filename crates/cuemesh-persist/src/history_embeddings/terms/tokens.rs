//! Deterministic tokenization for the FTS input and the query. No tokenizer
//! extension or model is required on other connections to the same database.
use super::Passage;
use std::collections::BTreeSet;
use std::fmt::Write;

fn normalize(text: &str) -> String {
    // Full-width ASCII is common when pasting ticket IDs through an IME.
    text.chars()
        .map(|c| match c {
            '\u{ff01}'..='\u{ff5e}' => (c as u32 - 0xfee0) as u8 as char,
            '\u{2010}' | '\u{2011}' | '\u{2212}' => '-',
            _ => c,
        })
        .flat_map(char::to_lowercase)
        .collect()
}

fn cjk(c: char) -> bool {
    matches!(c, '\u{3400}'..='\u{9fff}' | '\u{3040}'..='\u{30ff}'
        | '\u{ac00}'..='\u{d7af}' | '\u{20000}'..='\u{2fa1f}')
}

/// Index each CJK character as well as overlapping pairs. A multi-character
/// query uses pairs only, so a common particle cannot drown the specific terms.
fn words(text: &str, query: bool) -> Vec<String> {
    let mut out = Vec::new();
    let mut chars = text.chars().peekable();
    while let Some(first) = chars.next() {
        if cjk(first) {
            let mut previous = first;
            let mut single = true;
            while let Some(next) = chars.next_if(|c| cjk(*c)) {
                if !query {
                    out.push(previous.to_string());
                }
                out.push(String::from_iter([previous, next]));
                previous = next;
                single = false;
            }
            if !query || single {
                out.push(previous.to_string());
            }
        } else if first.is_alphanumeric() {
            let mut word = first.to_string();
            while let Some(next) = chars.next_if(|c| c.is_alphanumeric() && !cjk(*c)) {
                word.push(next);
            }
            out.push(word);
        }
    }
    out
}

/// Match `[a-z0-9]+([._-][a-z0-9]+)*` as one token. Hex keeps punctuation
/// significant under unicode61, including the difference between FX-7 and FX_7.
fn identifiers(text: &str, boundary: usize) -> BTreeSet<String> {
    let mut ids = BTreeSet::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if !bytes[i].is_ascii_alphanumeric() {
            i += 1;
            continue;
        }
        let start = i;
        i += 1;
        while i < bytes.len()
            && (bytes[i].is_ascii_alphanumeric()
                || (matches!(bytes[i], b'.' | b'_' | b'-')
                    && bytes.get(i + 1).is_some_and(u8::is_ascii_alphanumeric)))
        {
            i += 1;
        }
        let word = &bytes[start..i];
        if i <= boundary
            && word.iter().any(u8::is_ascii_digit)
            && (word.iter().any(u8::is_ascii_alphabetic) || word.contains(&b'.'))
        {
            let mut token = String::with_capacity(word.len() * 2);
            for byte in word {
                write!(token, "{byte:02x}").expect("formatting into a String");
            }
            ids.insert(token);
        }
    }
    ids
}

pub(super) fn document(text: &str, lookahead: &str) -> (String, String) {
    let mut text = normalize(text);
    let terms = words(&text, false).join(" ");
    // The projection may end in the middle of an ID or just before ".7".
    // Inspect the next two characters without indexing either of them.
    let end = text.len();
    text.push_str(&normalize(lookahead));
    let ids = identifiers(&text, end)
        .into_iter()
        .collect::<Vec<_>>()
        .join(" ");
    (terms, ids)
}

#[derive(Clone)]
pub(super) struct Query {
    pub words: String,
    pub ids: Option<String>,
    pub characters: Option<String>,
    wanted: BTreeSet<String>,
}

impl Query {
    pub fn new(text: &str) -> Self {
        let text = normalize(text);
        let mut wanted: BTreeSet<_> = words(&text, true).into_iter().collect();
        let ids = identifiers(&text, text.len());
        // Only alphanumeric tokens enter MATCH. Quoting also makes FTS
        // operators such as AND and NEAR ordinary search terms.
        let expression = |column: &str, tokens: &BTreeSet<String>, op: &str| {
            let joined = tokens
                .iter()
                .map(|w| format!("\"{w}\""))
                .collect::<Vec<_>>()
                .join(op);
            format!("{column} : ({joined})")
        };
        let terms = expression("words", &wanted, " OR ");
        let singles: BTreeSet<_> = text
            .chars()
            .filter(|c| cjk(*c))
            .map(|c| c.to_string())
            .filter(|word| !wanted.contains(word))
            .collect();
        wanted.retain(|term| term.chars().count() >= 2);
        Self {
            words: terms,
            characters: (ids.is_empty() && !singles.is_empty())
                .then(|| expression("words", &singles, " OR ")),
            ids: (!ids.is_empty()).then(|| expression("identifiers", &ids, " AND ")),
            wanted,
        }
    }

    pub fn strong_text(&self, hits: &[Passage]) -> bool {
        if self.wanted.is_empty() || self.ids.is_some() {
            return false;
        }
        let mut coverage = hits.iter().take(5).map(|hit| {
            let found = words(&normalize(&hit.text), false).into_iter().collect();
            self.wanted.intersection(&found).count()
        });
        let first = coverage.next().unwrap_or(0);
        first >= self.wanted.len().min(2)
            && 2 * first >= self.wanted.len()
            && first > coverage.max().unwrap_or(0)
    }
}
