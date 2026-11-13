//! The Analyzer: UAX #29 words, lowercased, stop words dropped, then stemmed. Its configuration
//! is part of the text Index definition's identity, so changing it is a new definition.
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use thoth_format::limits::MAX_TERM_BYTES;
use unicode_segmentation::UnicodeSegmentation;

/// Version of the pipeline's algorithm: tokenizer rules, case mapping, stemmer. Part of every
/// text definition's hash; bump it whenever a change (an upgraded crate or Unicode table
/// included) could change one term, so old Segments are rebuilt under a new definition.
pub const ANALYZER_VERSION: u32 = 1;

/// Lucene's English stop set.
pub const ENGLISH_STOP_WORDS: [&str; 33] = [
    "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it",
    "no", "not", "of", "on", "or", "such", "that", "the", "their", "then", "there", "these",
    "they", "this", "to", "was", "will", "with",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Language {
    English,
}

/// What an [`Analyzer`] does; the default is English.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct AnalyzerConfig {
    pub lowercase: bool,
    /// Compared with each token after lowercasing, before stemming. A set: order and
    /// duplicates do not change the definition.
    pub stop_words: BTreeSet<String>,
    /// Snowball stemmer, `None` to keep tokens whole.
    pub stemmer: Option<Language>,
}

impl Default for AnalyzerConfig {
    fn default() -> Self {
        Self {
            lowercase: true,
            stop_words: ENGLISH_STOP_WORDS.iter().map(|s| s.to_string()).collect(),
            stemmer: Some(Language::English),
        }
    }
}

impl AnalyzerConfig {
    /// A canonical encoding for the definition hash.
    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&ANALYZER_VERSION.to_le_bytes());
        out.push(self.lowercase as u8);
        out.extend_from_slice(&(self.stop_words.len() as u32).to_le_bytes());
        for w in &self.stop_words {
            out.extend_from_slice(&(w.len() as u32).to_le_bytes());
            out.extend_from_slice(w.as_bytes());
        }
        out.push(match self.stemmer {
            None => 0,
            Some(Language::English) => 1,
        });
    }
}

pub struct Analyzer {
    config: AnalyzerConfig,
    stemmer: Option<rust_stemmers::Stemmer>,
}

impl Analyzer {
    pub fn new(config: &AnalyzerConfig) -> Self {
        let stemmer = config.stemmer.map(|l| match l {
            Language::English => rust_stemmers::Stemmer::create(rust_stemmers::Algorithm::English),
        });
        Self {
            config: config.clone(),
            stemmer,
        }
    }

    /// Appends `text`'s terms in order. Terms longer than [`MAX_TERM_BYTES`] are dropped.
    pub fn analyze(&self, text: &str, out: &mut Vec<String>) {
        self.each_term(text, &mut String::new(), |t| out.push(t.to_owned()));
    }

    /// Calls `f` with each of `text`'s terms in order, lowercasing into `buf`.
    pub(crate) fn each_term(&self, text: &str, buf: &mut String, mut f: impl FnMut(&str)) {
        for word in text.unicode_words() {
            let token = if !self.config.lowercase {
                word
            } else if word.is_ascii() {
                buf.clear();
                buf.push_str(word);
                buf.make_ascii_lowercase();
                buf.as_str()
            } else {
                // `str::to_lowercase` maps a final sigma as no per-char mapping does.
                *buf = word.to_lowercase();
                buf.as_str()
            };
            if self.config.stop_words.contains(token) {
                continue;
            }
            let stemmed;
            let term = match &self.stemmer {
                Some(s) => {
                    stemmed = s.stem(token);
                    &*stemmed
                }
                None => token,
            };
            if !term.is_empty() && term.len() <= MAX_TERM_BYTES {
                f(term);
            }
        }
    }

    /// Each distinct term of `texts` with its count, and the total count (the field length).
    pub fn term_frequencies<'a>(
        &self,
        texts: impl IntoIterator<Item = &'a str>,
    ) -> (foldhash::HashMap<String, u32>, u32) {
        let mut tf = foldhash::HashMap::<String, u32>::default();
        let mut len = 0;
        let mut buf = String::new();
        for t in texts {
            self.each_term(t, &mut buf, |term| {
                len += 1;
                // Only a term new to the document allocates.
                match tf.get_mut(term) {
                    Some(n) => *n += 1,
                    None => {
                        tf.insert(term.to_owned(), 1);
                    }
                }
            });
        }
        (tf, len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terms(config: &AnalyzerConfig, text: &str) -> Vec<String> {
        let mut out = Vec::new();
        Analyzer::new(config).analyze(text, &mut out);
        out
    }

    #[test]
    fn english_lowercases_drops_stop_words_and_stems() {
        let got = terms(
            &AnalyzerConfig::default(),
            "The Runners were RUNNING into the Connections, it's 3.14 o'clock",
        );
        assert_eq!(
            got,
            ["runner", "were", "run", "connect", "it", "3.14", "o'clock"]
        );
    }

    /// Pins the pipeline's output over many scripts: a failure here means tokenization, case
    /// mapping or stemming changed, which needs a new ANALYZER_VERSION. No Unicode
    /// normalization runs: a combining accent stays apart from its letter.
    #[test]
    fn golden_terms_over_multilingual_text_are_stable() {
        let text = "Straße MÜNCHEN naïve café İstanbul ΣΊΣΥΦΟΣ Москва 東京タワー \
                    e\u{301}clair can't 3.14 x.org foo_bar 🦀rust running flies";
        let got = terms(&AnalyzerConfig::default(), text);
        assert_eq!(
            got,
            [
                "straße",
                "münchen",
                "naïv",
                "café",
                "i̇stanbul",
                "σίσυφος",
                "москва",
                "東",
                "京",
                "タワー",
                "e\u{301}clair",
                "can't",
                "3.14",
                "x.org",
                "foo_bar",
                "rust",
                "run",
                "fli",
            ]
        );
    }

    #[test]
    fn each_stage_can_be_turned_off() {
        let plain = AnalyzerConfig {
            lowercase: false,
            stop_words: BTreeSet::new(),
            stemmer: None,
        };
        assert_eq!(terms(&plain, "The Runners"), ["The", "Runners"]);
        let custom = AnalyzerConfig {
            stop_words: ["runners".to_string()].into(),
            stemmer: None,
            ..Default::default()
        };
        assert_eq!(terms(&custom, "The Runners ran"), ["the", "ran"]);
    }

    #[test]
    fn overlong_tokens_are_dropped_and_frequencies_count_every_occurrence() {
        let long = "x".repeat(MAX_TERM_BYTES + 1);
        let a = Analyzer::new(&AnalyzerConfig::default());
        let (tf, len) = a.term_frequencies([format!("cats cat {long}").as_str(), "cat"]);
        assert_eq!(len, 3);
        assert_eq!(tf.get("cat"), Some(&3));
        assert_eq!(tf.len(), 1);
    }
}
