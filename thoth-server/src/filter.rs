//! The filter grammar of a search and of a Delete job: one JSON object per node of the engine's
//! `Filter` AST, naming fields where the engine has field ids.
//!
//! ```text
//! {"and": [f, ...]}   {"or": [f, ...]}   {"not": f}
//! {"eq":    {"field": name, "value": bool | number | string}}
//! {"in":    {"field": name, "values": [...]}}
//! {"range": {"field": name, "gt" | "gte": number, "lt" | "lte": number}}
//! ```
//!
//! Numbers follow the rule of the documents: an integer within the signed 64-bit range is an
//! integer, any other number a 64-bit float.
use crate::coordinator::ApiError;
use serde::{Deserialize, Serialize};
use std::ops::Bound;
use thoth_engine::config::TextIndexConfig;
use thoth_engine::search::{Filter, FilterValue, Number};

/// A filter as a client writes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase", deny_unknown_fields)]
pub enum FilterIn {
    And(Vec<FilterIn>),
    Or(Vec<FilterIn>),
    Not(Box<FilterIn>),
    Eq {
        field: String,
        value: ValueIn,
    },
    In {
        field: String,
        values: Vec<ValueIn>,
    },
    Range {
        field: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gt: Option<NumberIn>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gte: Option<NumberIn>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lt: Option<NumberIn>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lte: Option<NumberIn>,
    },
    /// `{"all": true}`, every document: accepted only as the whole filter of a Delete job,
    /// which reads it before [`FilterIn::to_filter`] would refuse it.
    All(bool),
}

/// A value an `eq` or an `in` compares.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ValueIn {
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

/// A bound of a `range`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum NumberIn {
    Int(i64),
    Float(f64),
}

impl From<&ValueIn> for FilterValue {
    fn from(v: &ValueIn) -> Self {
        match v {
            ValueIn::Bool(b) => Self::Bool(*b),
            ValueIn::Int(i) => Self::Int(*i),
            ValueIn::Float(f) => Self::Float(*f),
            ValueIn::Text(t) => Self::Text(t.clone()),
        }
    }
}

impl From<&FilterValue> for ValueIn {
    fn from(v: &FilterValue) -> Self {
        match v {
            FilterValue::Bool(b) => Self::Bool(*b),
            FilterValue::Int(i) => Self::Int(*i),
            FilterValue::Float(f) => Self::Float(*f),
            FilterValue::Text(t) => Self::Text(t.clone()),
        }
    }
}

impl From<NumberIn> for Number {
    fn from(n: NumberIn) -> Self {
        match n {
            NumberIn::Int(i) => Self::Int(i),
            NumberIn::Float(f) => Self::Float(f),
        }
    }
}

impl From<Number> for NumberIn {
    fn from(n: Number) -> Self {
        match n {
            Number::Int(i) => Self::Int(i),
            Number::Float(f) => Self::Float(f),
        }
    }
}

/// The bound of `included` or else of `excluded`; both is refused.
fn bound(
    field: &str,
    (included, excluded): (Option<NumberIn>, Option<NumberIn>),
) -> Result<Bound<Number>, ApiError> {
    match (included, excluded) {
        (Some(_), Some(_)) => Err(ApiError::InvalidRequest(format!(
            "range on `{field}`: at most one lower and one upper bound"
        ))),
        (Some(n), None) => Ok(Bound::Included(n.into())),
        (None, Some(n)) => Ok(Bound::Excluded(n.into())),
        (None, None) => Ok(Bound::Unbounded),
    }
}

impl FilterIn {
    /// The engine's filter, `field_id` giving each field's id. Refused past
    /// `text_index.max_filter_depth` or `max_filter_leaves`, as the engine would refuse it.
    pub fn to_filter(
        &self,
        field_id: &impl Fn(&str) -> Result<u16, ApiError>,
        limits: &TextIndexConfig,
    ) -> Result<Filter, ApiError> {
        self.at(1, &mut 0, field_id, limits)
    }

    fn at(
        &self,
        depth: u32,
        leaves: &mut u32,
        field_id: &impl Fn(&str) -> Result<u16, ApiError>,
        limits: &TextIndexConfig,
    ) -> Result<Filter, ApiError> {
        let refuse = |why: String| Err(ApiError::InvalidRequest(why));
        if depth > limits.max_filter_depth {
            let max = limits.max_filter_depth;
            return refuse(format!("the filter is deeper than {max}"));
        }
        let mut children = |fs: &[FilterIn]| -> Result<Vec<Filter>, ApiError> {
            (fs.iter())
                .map(|f| f.at(depth + 1, leaves, field_id, limits))
                .collect()
        };
        let leaf = match self {
            Self::And(fs) => return Ok(Filter::And(children(fs)?)),
            Self::Or(fs) => return Ok(Filter::Or(children(fs)?)),
            Self::Not(f) => {
                let f = f.at(depth + 1, leaves, field_id, limits)?;
                return Ok(Filter::Not(Box::new(f)));
            }
            Self::Eq { field, value } => Filter::Eq {
                field_id: field_id(field)?,
                value: value.into(),
            },
            Self::In { field, values } => Filter::In {
                field_id: field_id(field)?,
                values: values.iter().map(FilterValue::from).collect(),
            },
            Self::Range {
                field,
                gt,
                gte,
                lt,
                lte,
            } => Filter::Range {
                field_id: field_id(field)?,
                lower: bound(field, (*gte, *gt))?,
                upper: bound(field, (*lte, *lt))?,
            },
            Self::All(_) => {
                return refuse("`all` is accepted only as the whole filter of a Delete job".into())
            }
        };
        *leaves += 1;
        if *leaves > limits.max_filter_leaves {
            let max = limits.max_filter_leaves;
            return refuse(format!("the filter has more than {max} leaves"));
        }
        Ok(leaf)
    }

    /// The filter as a client writes it, `name` giving each field id's name.
    pub fn of(f: &Filter, name: &impl Fn(u16) -> String) -> Self {
        let included = |b: &Bound<Number>| match b {
            Bound::Included(n) => Some(NumberIn::from(*n)),
            _ => None,
        };
        let excluded = |b: &Bound<Number>| match b {
            Bound::Excluded(n) => Some(NumberIn::from(*n)),
            _ => None,
        };
        match f {
            Filter::And(fs) => Self::And(fs.iter().map(|f| Self::of(f, name)).collect()),
            Filter::Or(fs) => Self::Or(fs.iter().map(|f| Self::of(f, name)).collect()),
            Filter::Not(f) => Self::Not(Box::new(Self::of(f, name))),
            Filter::Eq { field_id, value } => Self::Eq {
                field: name(*field_id),
                value: value.into(),
            },
            Filter::In { field_id, values } => Self::In {
                field: name(*field_id),
                values: values.iter().map(ValueIn::from).collect(),
            },
            Filter::Range {
                field_id,
                lower,
                upper,
            } => Self::Range {
                field: name(*field_id),
                gte: included(lower),
                gt: excluded(lower),
                lte: included(upper),
                lt: excluded(upper),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use thoth_engine::search::{decode_filter, encode_filter};

    const FIELDS: [&str; 3] = ["lang", "year", "tags"];

    fn field_id(name: &str) -> Result<u16, ApiError> {
        match FIELDS.iter().position(|f| *f == name) {
            Some(at) => Ok(at as u16 + 10),
            None => Err(ApiError::InvalidRequest(format!(
                "`{name}` is not declared"
            ))),
        }
    }

    fn name(id: u16) -> String {
        FIELDS[usize::from(id - 10)].to_owned()
    }

    fn parse(json: serde_json::Value) -> Result<Filter, ApiError> {
        let f: FilterIn =
            serde_json::from_value(json).map_err(|e| ApiError::InvalidRequest(e.to_string()))?;
        f.to_filter(&field_id, &TextIndexConfig::default())
    }

    #[test]
    fn the_grammar_round_trips_through_encode_filter() {
        let sent = json!({ "and": [
            { "eq": { "field": "lang", "value": "en" } },
            { "eq": { "field": "year", "value": 2024 } },
            { "eq": { "field": "tags", "value": true } },
            { "eq": { "field": "year", "value": -1.5 } },
            { "in": { "field": "tags", "values": ["a", 7, 2.5, false] } },
            { "in": { "field": "tags", "values": [] } },
            { "not": { "or": [
                { "range": { "field": "year", "gte": 2020, "lt": 2024.5 } },
                { "range": { "field": "year", "gt": -3 } },
                { "range": { "field": "year", "lte": 9223372036854775807_i64 } },
                { "range": { "field": "year" } },
            ] } },
            { "or": [] },
            { "and": [] },
        ] });
        let filter = parse(sent.clone()).unwrap();
        let limits = TextIndexConfig::default();
        let (depth, leaves) = (limits.max_filter_depth, limits.max_filter_leaves);
        let decoded = decode_filter(&encode_filter(&filter), depth, leaves).unwrap();
        assert_eq!(decoded, filter);
        let back = serde_json::to_value(FilterIn::of(&decoded, &name)).unwrap();
        assert_eq!(back, sent);
    }

    #[test]
    fn numbers_follow_the_rule_of_the_documents() {
        let eq = |value: &str| {
            let text = format!(r#"{{"eq": {{"field": "year", "value": {value}}}}}"#);
            parse(serde_json::from_str(&text).unwrap()).unwrap()
        };
        let year = |value| Filter::Eq {
            field_id: 11,
            value,
        };
        assert_eq!(eq("-9223372036854775808"), year(FilterValue::Int(i64::MIN)));
        assert_eq!(
            eq("9223372036854775808"),
            year(FilterValue::Float(9223372036854775808.0))
        );
        assert_eq!(eq("1.0"), year(FilterValue::Float(1.0)));
        assert_eq!(eq("1e2"), year(FilterValue::Float(100.0)));
    }

    #[test]
    fn filters_past_the_engines_limits_or_off_the_grammar_are_refused() {
        let leaf = json!({ "eq": { "field": "lang", "value": "en" } });
        let limits = TextIndexConfig::default();
        let mut deep = leaf.clone();
        for _ in 1..limits.max_filter_depth {
            deep = json!({ "not": deep });
        }
        assert!(parse(deep.clone()).is_ok(), "at the depth limit");
        assert!(parse(json!({ "not": deep })).is_err(), "one deeper");
        let wide = |n| json!({ "or": vec![leaf.clone(); n] });
        assert!(parse(wide(limits.max_filter_leaves as usize)).is_ok());
        assert!(parse(wide(limits.max_filter_leaves as usize + 1)).is_err());
        for bad in [
            json!({ "eq": { "field": "nope", "value": 1 } }),
            json!({ "eq": { "field": "lang", "value": null } }),
            json!({ "eq": { "field": "lang", "value": [1] } }),
            json!({ "eq": { "field": "lang", "value": 1, "extra": 1 } }),
            json!({ "eq": { "field": "lang" } }),
            json!({ "range": { "field": "year", "gt": 1, "gte": 1 } }),
            json!({ "range": { "field": "year", "lt": 1, "lte": 1 } }),
            json!({ "range": { "field": "year", "lt": "a" } }),
            json!({ "and": [leaf.clone()], "or": [] }),
            json!({ "all": true }),
            json!({ "not": [] }),
            json!([]),
        ] {
            assert!(
                matches!(parse(bad.clone()), Err(ApiError::InvalidRequest(_))),
                "{bad}"
            );
        }
    }
}
