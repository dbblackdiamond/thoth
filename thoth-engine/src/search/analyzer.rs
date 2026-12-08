//! The Analyzer: UAX #29 words, lowercased, stop words dropped, then stemmed. Its configuration
//! is part of the text Index definition's identity, so changing it is a new definition.
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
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

/// What an [`Analyzer`] does; the default is English. Read from a human-readable format, as a
/// client's JSON, a member it does not know is refused; from CBOR, as a manifest, the Catalog
/// or a message between Nodes, it is skipped, as one a later release added (clustering design
/// section 13.5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AnalyzerConfig {
    pub lowercase: bool,
    /// Compared with each token after lowercasing, before stemming. A set: order and
    /// duplicates do not change the definition.
    pub stop_words: BTreeSet<String>,
    /// Snowball stemmer, `None` to keep tokens whole.
    pub stemmer: Option<Language>,
}

impl<'de> Deserialize<'de> for AnalyzerConfig {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(
            remote = "AnalyzerConfig",
            deny_unknown_fields,
            default = "AnalyzerConfig::default"
        )]
        struct Strict {
            lowercase: bool,
            stop_words: BTreeSet<String>,
            stemmer: Option<Language>,
        }
        #[derive(Deserialize)]
        #[serde(remote = "AnalyzerConfig", default = "AnalyzerConfig::default")]
        struct Lenient {
            lowercase: bool,
            stop_words: BTreeSet<String>,
            stemmer: Option<Language>,
        }
        match d.is_human_readable() {
            true => Strict::deserialize(d),
            false => Lenient::deserialize(d),
        }
    }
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
    /// Unique per Analyzer, so a thread's [`Memo`] never answers for another configuration.
    id: u64,
}

/// Tokens a thread's [`Memo`] holds at most, each of at most [`MEMO_TOKEN_BYTES`]: under 2 MiB
/// per analysing thread, outside the index-build pool. On the soak's text (Zipf over 50k
/// words) 4k, 8k and 16k tokens analysed 2.0, 2.3 and 2.9 times as fast as none (weod).
const MEMO_TOKENS: usize = 16384;
const MEMO_TOKEN_BYTES: usize = 24;

/// A thread's terms by lowercased token (`None`: a stop word or no term) for the Analyzer it
/// last ran. Snowball stemming and the stop-word lookup were three quarters of a text build's
/// analysis CPU, and a text's tokens repeat (thoth-ng-weod). The first tokens seen stay: on
/// Zipf-like text they are mostly the frequent ones.
#[derive(Default)]
struct Memo {
    analyzer: u64,
    terms: foldhash::HashMap<Box<str>, Option<Box<str>>>,
}

thread_local! {
    static MEMO: RefCell<Memo> = RefCell::default();
}

impl Analyzer {
    pub fn new(config: &AnalyzerConfig) -> Self {
        let stemmer = config.stemmer.map(|l| match l {
            Language::English => rust_stemmers::Stemmer::create(rust_stemmers::Algorithm::English),
        });
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self {
            config: config.clone(),
            stemmer,
            id: NEXT.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Appends `text`'s terms in order. Terms longer than [`MAX_TERM_BYTES`] are dropped.
    pub fn analyze(&self, text: &str, out: &mut Vec<String>) {
        self.each_term(text, &mut String::new(), |t| out.push(t.to_owned()));
    }

    /// Calls `f` with each of `text`'s terms in order, lowercasing into `buf`.
    pub(crate) fn each_term(&self, text: &str, buf: &mut String, f: impl FnMut(&str)) {
        self.walk(text, buf, None, f)
    }

    /// [`Self::each_term`] through this thread's [`Memo`]: the same terms, for an index build's
    /// analysis.
    pub(crate) fn each_term_memo(&self, text: &str, buf: &mut String, f: impl FnMut(&str)) {
        MEMO.with(|memo| match memo.try_borrow_mut() {
            Ok(mut memo) => {
                if memo.analyzer != self.id {
                    memo.terms.clear();
                    memo.analyzer = self.id;
                }
                self.walk(text, buf, Some(&mut memo.terms), f)
            }
            // Called from within `f`: the outer call holds it.
            Err(_) => self.walk(text, buf, None, f),
        })
    }

    fn walk(
        &self,
        text: &str,
        buf: &mut String,
        mut memo: Option<&mut foldhash::HashMap<Box<str>, Option<Box<str>>>>,
        mut f: impl FnMut(&str),
    ) {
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
            if let Some(hit) = memo.as_ref().and_then(|m| m.get(token)) {
                if let Some(term) = hit {
                    f(term);
                }
                continue;
            }
            let term = self.term(token);
            if let Some(m) = memo.as_mut() {
                if m.len() < MEMO_TOKENS && token.len() <= MEMO_TOKEN_BYTES {
                    m.insert(token.into(), term.as_deref().map(Box::from));
                }
            }
            if let Some(term) = term {
                f(&term);
            }
        }
    }

    /// `token`'s term, lowercased already: none for a stop word, an empty or overlong one.
    fn term<'t>(&self, token: &'t str) -> Option<std::borrow::Cow<'t, str>> {
        if self.config.stop_words.contains(token) {
            return None;
        }
        let term = match &self.stemmer {
            Some(s) => s.stem(token),
            None => token.into(),
        };
        (!term.is_empty() && term.len() <= MAX_TERM_BYTES).then_some(term)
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

    /// The memo gives the terms the Analyzer gives, per Analyzer on one thread, past its
    /// capacity, for tokens too long to be held, and when called from within its own callback.
    #[test]
    fn the_memo_gives_the_same_terms_per_analyzer() {
        let plain = Analyzer::new(&AnalyzerConfig {
            stop_words: ["runners".to_string()].into(),
            stemmer: None,
            ..Default::default()
        });
        let english = Analyzer::new(&AnalyzerConfig::default());
        let long = format!("{}ing", "x".repeat(MEMO_TOKEN_BYTES));
        let many: String = (0..MEMO_TOKENS + 10).map(|i| format!("w{i}ing ")).collect();
        let texts = [
            "The Runners were RUNNING into the Connections",
            "the runners ran, Straße naïve flies",
            long.as_str(),
            many.as_str(),
            "The Runners were RUNNING again",
        ];
        let memo = |a: &Analyzer, t: &str| {
            let mut out = Vec::new();
            a.each_term_memo(t, &mut String::new(), |term| out.push(term.to_owned()));
            out
        };
        let direct = |a: &Analyzer, t: &str| {
            let mut out = Vec::new();
            a.analyze(t, &mut out);
            out
        };
        // Each Analyzer's second pass reads its terms from the memo.
        for a in [&english, &plain] {
            for t in texts.iter().chain(&texts) {
                assert_eq!(memo(a, t), direct(a, t), "{t}");
            }
        }
        memo(&english, &many);
        assert_eq!(MEMO.with_borrow(|m| m.terms.len()), MEMO_TOKENS, "bounded");
        let mut nested = Vec::new();
        english.each_term_memo("runners running", &mut String::new(), |term| {
            nested.extend(memo(&plain, term));
        });
        assert_eq!(nested, ["runner", "run"]);
    }

    #[test]
    fn a_member_it_does_not_know_is_refused_from_yaml_or_json_and_skipped_from_cbor() {
        let refused = serde_yaml_ng::from_str::<AnalyzerConfig>("stemmer: null\nfolding: true");
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("unknown field `folding`"), "{refused}");
        // As a later release's manifest, Catalog or message carries it: skipped, and a member
        // it lacks takes its default.
        let later = ciborium::Value::Map(vec![
            ("stemmer".into(), ciborium::Value::Null),
            ("folding".into(), true.into()),
        ]);
        let mut cbor = Vec::new();
        ciborium::into_writer(&later, &mut cbor).unwrap();
        let read: AnalyzerConfig = ciborium::from_reader(cbor.as_slice()).unwrap();
        let expected = AnalyzerConfig {
            stemmer: None,
            ..Default::default()
        };
        assert_eq!(read, expected);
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
