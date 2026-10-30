//! A Filter as CBOR, for the `DeleteByFilter` command's predicate: `[tag, ...]` arrays, tags
//! 0 And `[0, [f*]]`, 1 Or, 2 Not `[2, f]`, 3 Eq `[3, field, value]`, 4 In `[4, field,
//! [value*]]`, 5 Range `[5, field, lower, upper]`. A value is `[0, bool]`, `[1, int]`, `[2,
//! float]` or `[3, text]`; a bound is null (unbounded), `[0, number]` (included) or `[1,
//! number]` (excluded), a number `[1, int]` or `[2, float]`.
use super::{Filter, FilterValue, Number};
use ciborium::Value;
use std::ops::Bound;

fn int(i: i64) -> Value {
    Value::Integer(i.into())
}

fn tagged(tag: i64, rest: impl IntoIterator<Item = Value>) -> Value {
    Value::Array(std::iter::once(int(tag)).chain(rest).collect())
}

fn value(v: &FilterValue) -> Value {
    match v {
        FilterValue::Bool(b) => tagged(0, [Value::Bool(*b)]),
        FilterValue::Int(i) => tagged(1, [int(*i)]),
        FilterValue::Float(f) => tagged(2, [Value::Float(*f)]),
        FilterValue::Text(t) => tagged(3, [Value::Text(t.clone())]),
    }
}

fn number(n: Number) -> Value {
    match n {
        Number::Int(i) => tagged(1, [int(i)]),
        Number::Float(f) => tagged(2, [Value::Float(f)]),
    }
}

fn bound(b: Bound<Number>) -> Value {
    match b {
        Bound::Unbounded => Value::Null,
        Bound::Included(n) => tagged(0, [number(n)]),
        Bound::Excluded(n) => tagged(1, [number(n)]),
    }
}

/// The filter as CBOR bytes.
pub fn encode_filter(f: &Filter) -> Vec<u8> {
    fn go(f: &Filter) -> Value {
        match f {
            Filter::And(fs) => tagged(0, [Value::Array(fs.iter().map(go).collect())]),
            Filter::Or(fs) => tagged(1, [Value::Array(fs.iter().map(go).collect())]),
            Filter::Not(f) => tagged(2, [go(f)]),
            Filter::Eq { field_id, value: v } => tagged(3, [int((*field_id).into()), value(v)]),
            Filter::In { field_id, values } => tagged(
                4,
                [
                    int((*field_id).into()),
                    Value::Array(values.iter().map(value).collect()),
                ],
            ),
            Filter::Range {
                field_id,
                lower,
                upper,
            } => tagged(5, [int((*field_id).into()), bound(*lower), bound(*upper)]),
        }
    }
    let mut out = Vec::new();
    ciborium::into_writer(&go(f), &mut out).expect("writing CBOR to a Vec cannot fail");
    out
}

type Parsed<T> = Result<T, String>;

fn parts(v: &Value) -> Parsed<(i128, &[Value])> {
    match v {
        Value::Array(items) => match items.split_first() {
            Some((Value::Integer(t), rest)) => Ok((i128::from(*t), rest)),
            _ => Err("a tagged array without its tag".into()),
        },
        _ => Err("not a tagged array".into()),
    }
}

fn field(v: &Value) -> Parsed<u16> {
    v.as_integer()
        .and_then(|i| u16::try_from(i128::from(i)).ok())
        .ok_or_else(|| "a field id that is not a u16".into())
}

fn as_i64(v: &Value) -> Parsed<i64> {
    v.as_integer()
        .and_then(|i| i64::try_from(i128::from(i)).ok())
        .ok_or_else(|| "an integer beyond i64".into())
}

fn parse_value(v: &Value) -> Parsed<FilterValue> {
    match parts(v)? {
        (0, [Value::Bool(b)]) => Ok(FilterValue::Bool(*b)),
        (1, [i]) => Ok(FilterValue::Int(as_i64(i)?)),
        (2, [Value::Float(f)]) => Ok(FilterValue::Float(*f)),
        (3, [Value::Text(t)]) => Ok(FilterValue::Text(t.clone())),
        _ => Err("not a filter value".into()),
    }
}

fn parse_number(v: &Value) -> Parsed<Number> {
    match parts(v)? {
        (1, [i]) => Ok(Number::Int(as_i64(i)?)),
        (2, [Value::Float(f)]) => Ok(Number::Float(*f)),
        _ => Err("not a number".into()),
    }
}

fn parse_bound(v: &Value) -> Parsed<Bound<Number>> {
    if v.is_null() {
        return Ok(Bound::Unbounded);
    }
    match parts(v)? {
        (0, [n]) => Ok(Bound::Included(parse_number(n)?)),
        (1, [n]) => Ok(Bound::Excluded(parse_number(n)?)),
        _ => Err("not a bound".into()),
    }
}

/// Decodes a filter, refusing one deeper than `max_depth` or with more than `max_leaves`
/// leaves, so a forged command cannot exhaust the stack.
pub fn decode_filter(bytes: &[u8], max_depth: u32, max_leaves: u32) -> Parsed<Filter> {
    let mut rest = bytes;
    let v: Value =
        ciborium::de::from_reader_with_recursion_limit(&mut rest, 2 * max_depth as usize + 8)
            .map_err(|e| e.to_string())?;
    if !rest.is_empty() {
        return Err("trailing bytes after the filter".into());
    }
    let mut leaves = 0u32;
    fn go(v: &Value, depth: u32, max: (u32, u32), leaves: &mut u32) -> Parsed<Filter> {
        if depth > max.0 {
            return Err("filter too deep".into());
        }
        let mut leaf = || {
            *leaves += 1;
            if *leaves > max.1 {
                Err("filter with too many leaves".to_string())
            } else {
                Ok(())
            }
        };
        let children = |items: &Value, leaves: &mut u32| -> Parsed<Vec<Filter>> {
            match items {
                Value::Array(fs) => fs.iter().map(|f| go(f, depth + 1, max, leaves)).collect(),
                _ => Err("not a list of filters".into()),
            }
        };
        Ok(match parts(v)? {
            (0, [fs]) => Filter::And(children(fs, leaves)?),
            (1, [fs]) => Filter::Or(children(fs, leaves)?),
            (2, [f]) => Filter::Not(Box::new(go(f, depth + 1, max, leaves)?)),
            (3, [fid, val]) => {
                leaf()?;
                Filter::Eq {
                    field_id: field(fid)?,
                    value: parse_value(val)?,
                }
            }
            (4, [fid, Value::Array(vals)]) => {
                leaf()?;
                Filter::In {
                    field_id: field(fid)?,
                    values: vals.iter().map(parse_value).collect::<Parsed<_>>()?,
                }
            }
            (5, [fid, lo, hi]) => {
                leaf()?;
                Filter::Range {
                    field_id: field(fid)?,
                    lower: parse_bound(lo)?,
                    upper: parse_bound(hi)?,
                }
            }
            _ => return Err("not a filter".into()),
        })
    }
    go(&v, 1, (max_depth, max_leaves), &mut leaves)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_round_trip_and_forged_ones_are_refused() {
        let f = Filter::And(vec![
            Filter::Not(Box::new(Filter::Eq {
                field_id: 2,
                value: FilterValue::Text("red".into()),
            })),
            Filter::In {
                field_id: 3,
                values: vec![
                    FilterValue::Int(-4),
                    FilterValue::Float(2.5),
                    FilterValue::Bool(true),
                ],
            },
            Filter::Range {
                field_id: 3,
                lower: Bound::Included(Number::Int(1)),
                upper: Bound::Excluded(Number::Float(9.5)),
            },
            Filter::Or(vec![]),
            Filter::Range {
                field_id: 4,
                lower: Bound::Unbounded,
                upper: Bound::Unbounded,
            },
        ]);
        assert_eq!(decode_filter(&encode_filter(&f), 64, 1024).unwrap(), f);
        let mut deep = Filter::Or(vec![]);
        for _ in 0..70 {
            deep = Filter::Not(Box::new(deep));
        }
        assert!(decode_filter(&encode_filter(&deep), 64, 1024).is_err());
        let wide = Filter::Or((0..10).map(|_| f.clone()).collect());
        assert!(decode_filter(&encode_filter(&wide), 64, 20).is_err());
        for junk in [
            &b""[..],
            &[0xff],
            &[0x80],
            &[0x82, 0x09, 0x00],
            &[0x82, 0x03, 0x00],
        ] {
            assert!(decode_filter(junk, 64, 1024).is_err(), "{junk:?}");
        }
        let mut trailing = encode_filter(&f);
        trailing.push(0);
        assert!(decode_filter(&trailing, 64, 1024).is_err());
    }
}
