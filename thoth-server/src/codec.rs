//! The document codec: between a document on the wire (JSON, field names) and the engine's
//! `Put` (one CBOR map keyed by field id, vectors beside it as inline vectors).
//!
//! To a `Put`: every name must be declared, a value must fit what its field declares, and
//! numbers follow one rule: a JSON integer within the signed 64-bit range is stored as an
//! integer, any other number as a 64-bit float. A `Revision` back to a document is the
//! inverse, leaving out what the Collection does not declare.
use crate::catalog::{FieldDecl, VectorDecl};
use crate::coordinator::ApiError;
use ciborium::Value;
use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize, Serializer};
use std::collections::{BTreeMap, HashMap, HashSet};
use thoth_engine::log::Revision;
use thoth_format::limits::{MAX_PK_BYTES, MAX_RECORD_BYTES, MAX_VECTOR_FIELDS_PER_RECORD};
use thoth_format::{decode_payload, encode_payload, InlineVector, PayloadEncoding, Put};

/// A document as a client writes it. Its Primary key travels beside it.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentIn {
    /// The payload, under declared top-level names. Read straight into CBOR values: no JSON
    /// tree is built on the way.
    #[serde(default)]
    pub fields: BTreeMap<String, Value>,
    #[serde(default)]
    pub vectors: BTreeMap<String, Option<VectorIn>>,
}

/// A vector on the wire: a JSON array of numbers, or base64 of little-endian 16-bit floats.
/// A multi-vector's rows: a JSON array of such arrays, or base64 of the rows one after the
/// other.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum VectorIn {
    Values(Vec<f32>),
    Rows(Vec<Vec<f32>>),
    Base64(String),
}

/// A stored vector as a get or a search returns it: a multi-vector field's as rows.
#[derive(Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum VectorOut {
    Values(Vec<f64>),
    Rows(Vec<Vec<f64>>),
}

/// A document as a get returns it.
#[derive(Debug, PartialEq, Serialize)]
pub struct Document {
    pub pk: String,
    pub shard: u32,
    pub seq: u64,
    #[serde(serialize_with = "stored_fields")]
    pub fields: BTreeMap<String, Value>,
    /// The stored 16-bit values, when asked for. As 64-bit floats: JSON prints a 32-bit float
    /// with the fewest digits that read back as that float, which a 64-bit reader takes for
    /// another number.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vectors: Option<BTreeMap<String, VectorOut>>,
}

/// A payload value as JSON. Not through ciborium's own `Serialize`: it writes a float that
/// fits 32 bits as one, which JSON prints with the digits of a 32-bit float: another number.
struct Stored<'a>(&'a Value);

impl Serialize for Stored<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Float(x) => s.serialize_f64(*x),
            Value::Array(items) => s.collect_seq(items.iter().map(Stored)),
            Value::Map(entries) => {
                s.collect_map(entries.iter().map(|(k, v)| (Stored(k), Stored(v))))
            }
            other => other.serialize(s),
        }
    }
}

fn stored_fields<S: Serializer>(fields: &BTreeMap<String, Value>, s: S) -> Result<S::Ok, S::Error> {
    s.collect_map(fields.iter().map(|(name, value)| (name, Stored(value))))
}

/// A Collection's declared fields and their field ids.
pub struct Codec {
    by_name: HashMap<String, (u16, FieldDecl)>,
    by_id: HashMap<u16, String>,
}

fn refuse<T>(why: String) -> Result<T, ApiError> {
    Err(ApiError::InvalidRequest(why))
}

/// The number rule: an integer outside the signed 64-bit range becomes a 64-bit float.
fn normalize(value: &mut Value) {
    match value {
        Value::Integer(i) if i64::try_from(*i).is_err() => {
            *value = Value::Float(i128::from(*i) as f64);
        }
        Value::Array(items) => items.iter_mut().for_each(normalize),
        Value::Map(entries) => entries.iter_mut().for_each(|(_, v)| normalize(v)),
        _ => {}
    }
}

/// Whether `value` fits what its field declares (the table of section 6.1).
fn fits(decl: &FieldDecl, value: &Value) -> bool {
    let text = |v: &Value| v.is_text();
    let scalar = |v: &Value| v.is_text() || v.is_bool() || v.is_integer() || v.is_float();
    let one_or_many = |ok: &dyn Fn(&Value) -> bool| {
        ok(value) || value.as_array().is_some_and(|items| items.iter().all(ok))
    };
    value.is_null()
        || match (decl.text.is_some(), decl.filter) {
            (true, _) => one_or_many(&text),
            (false, true) => one_or_many(&scalar),
            (false, false) => true,
        }
}

/// Standard base64, with or without padding.
fn base64(text: &str) -> Option<Vec<u8>> {
    let text = text.trim_end_matches('=');
    if text.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    let (mut acc, mut bits) = (0u32, 0);
    for c in text.bytes() {
        let six = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        acc = acc << 6 | u32::from(six);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

/// Refuses a Primary key the engine would refuse.
pub fn check_pk(pk: &str) -> Result<(), ApiError> {
    if pk.len() > MAX_PK_BYTES {
        return Err(ApiError::Refused(format!(
            "a Primary key of {} bytes is over the limit of {MAX_PK_BYTES}",
            pk.len()
        )));
    }
    Ok(())
}

/// One document of a batch request.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchDocument {
    pk: String,
    #[serde(default)]
    fields: BTreeMap<String, Value>,
    #[serde(default)]
    vectors: BTreeMap<String, Option<VectorIn>>,
}

/// A batch request being decoded: visits the body, then its `documents` array.
struct Batch<'a> {
    codec: &'a Codec,
    max_documents: usize,
    puts: Vec<Put>,
    keys: HashSet<Vec<u8>>,
    /// Why the request is refused, when it is not for its JSON.
    refused: Option<ApiError>,
}

impl Batch<'_> {
    fn add(&mut self, document: BatchDocument) -> Result<(), ApiError> {
        if self.puts.len() == self.max_documents {
            let why = format!("more than {} documents in one request", self.max_documents);
            return Err(ApiError::TooLarge(why));
        }
        let BatchDocument {
            pk,
            fields,
            vectors,
        } = document;
        let at = |why: String| format!("document `{pk}`: {why}");
        let put = (self.codec.put(&pk, DocumentIn { fields, vectors })).map_err(|e| match e {
            ApiError::InvalidRequest(why) => ApiError::InvalidRequest(at(why)),
            ApiError::Refused(why) => ApiError::Refused(at(why)),
            other => other,
        })?;
        if !self.keys.insert(put.pk.clone()) {
            return refuse(format!("Primary key `{pk}` comes twice in one request"));
        }
        self.puts.push(put);
        Ok(())
    }
}

impl<'de> Visitor<'de> for &mut Batch<'_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("an object with a `documents` array")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut body: A) -> Result<(), A::Error> {
        let mut seen = false;
        while let Some(member) = body.next_key::<String>()? {
            if member != "documents" || seen {
                let why = format!("member `{member}`: only `documents` is known, once");
                return Err(A::Error::custom(why));
            }
            seen = true;
            body.next_value_seed(&mut *self)?;
        }
        match seen {
            true => Ok(()),
            false => Err(A::Error::missing_field("documents")),
        }
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut documents: A) -> Result<(), A::Error> {
        while let Some(document) = documents.next_element()? {
            if let Err(refused) = self.add(document) {
                let why = A::Error::custom(&refused);
                self.refused = Some(refused);
                return Err(why);
            }
        }
        Ok(())
    }
}

impl<'de> DeserializeSeed<'de> for &mut Batch<'_> {
    type Value = ();

    /// The `documents` member.
    fn deserialize<D: serde::Deserializer<'de>>(self, documents: D) -> Result<(), D::Error> {
        documents.deserialize_seq(self)
    }
}

/// The 16-bit floats of a base64 vector, widened.
fn f16s(name: &str, text: &str) -> Result<Vec<f32>, ApiError> {
    let bytes = base64(text).filter(|b| b.len() % 2 == 0);
    let Some(bytes) = bytes else {
        return refuse(format!(
            "vector `{name}`: not base64 of little-endian 16-bit floats"
        ));
    };
    // The engine's constructor takes 32-bit values and rounds them back to the same 16-bit
    // ones.
    Ok((bytes.as_chunks::<2>().0.iter())
        .map(|&b| half::f16::from_le_bytes(b).to_f32())
        .collect())
}

/// A vector's values, of the dimensions `declared`.
pub fn values(name: &str, declared: VectorDecl, vector: VectorIn) -> Result<Vec<f32>, ApiError> {
    let values = match vector {
        VectorIn::Values(values) => values,
        VectorIn::Base64(text) => f16s(name, &text)?,
        VectorIn::Rows(_) => {
            return refuse(format!(
                "vector `{name}`: one vector is an array of numbers, not of rows"
            ))
        }
    };
    if values.len() != declared.dims as usize {
        return refuse(format!(
            "vector `{name}`: {} dimensions, the field declares {}",
            values.len(),
            declared.dims
        ));
    }
    Ok(values)
}

/// A multi-vector's rows, row-major: 1 to `max_rows` rows of `dims` values each.
pub fn rows(
    name: &str,
    dims: u32,
    max_rows: usize,
    vector: VectorIn,
) -> Result<(u32, Vec<f32>), ApiError> {
    let width = dims as usize;
    let values = match vector {
        VectorIn::Rows(rows) => {
            if let Some(row) = rows.iter().find(|r| r.len() != width) {
                return refuse(format!(
                    "multi-vector `{name}`: a row of {} dimensions, the field declares {dims}",
                    row.len()
                ));
            }
            rows.concat()
        }
        VectorIn::Base64(text) => f16s(name, &text)?,
        // `[]` reads as an empty array of numbers: no rows.
        VectorIn::Values(values) if values.is_empty() => values,
        VectorIn::Values(_) => {
            return refuse(format!(
                "multi-vector `{name}`: an array of rows, each an array of numbers"
            ))
        }
    };
    let n = values.len() / width;
    if !values.len().is_multiple_of(width) || !(1..=max_rows).contains(&n) {
        return refuse(format!(
            "multi-vector `{name}`: 1 to {max_rows} rows of {dims} values, not {} values",
            values.len()
        ));
    }
    Ok((n as u32, values))
}

impl Codec {
    /// `ids` are the field dictionary's ids of `fields`, in the map's order.
    pub fn new(fields: &BTreeMap<String, FieldDecl>, ids: &[u16]) -> Self {
        let declared = || fields.iter().zip(ids);
        Self {
            by_name: declared()
                .map(|((name, decl), id)| (name.clone(), (*id, decl.clone())))
                .collect(),
            by_id: declared()
                .map(|((name, _), id)| (*id, name.clone()))
                .collect(),
        }
    }

    /// Whether it is the codec of a Collection that declares `fields`.
    pub fn is_of(&self, fields: &BTreeMap<String, FieldDecl>) -> bool {
        let same = |(name, decl)| matches!(self.by_name.get(name), Some((_, own)) if own == decl);
        self.by_name.len() == fields.len() && fields.iter().all(same)
    }

    /// The id and the declaration of the field `name`, or why it is refused.
    pub fn declared(&self, name: &str) -> Result<(u16, &FieldDecl), ApiError> {
        match self.by_name.get(name) {
            Some((id, decl)) => Ok((*id, decl)),
            None => refuse(format!("field `{name}` is not declared")),
        }
    }

    /// The ids of the fields with a text definition, ascending.
    pub fn text_fields(&self) -> Vec<u16> {
        let text = self
            .by_name
            .values()
            .filter(|(_, decl)| decl.text.is_some());
        let mut ids: Vec<u16> = text.map(|(id, _)| *id).collect();
        ids.sort_unstable();
        ids
    }

    /// The `Put` of `document` under `pk`, or why it is refused. Nothing is appended yet; the
    /// engine checks the vectors and the payload again.
    pub fn put(&self, pk: &str, document: DocumentIn) -> Result<Put, ApiError> {
        let mut payload = Vec::with_capacity(document.fields.len());
        for (name, mut value) in document.fields {
            let (id, decl) = self.declared(&name)?;
            if decl.in_vectors() {
                return refuse(format!("field `{name}` is a vector: send it in `vectors`"));
            }
            normalize(&mut value);
            if !fits(decl, &value) {
                return refuse(format!(
                    "field `{name}`: the value does not fit what the field declares"
                ));
            }
            payload.push((id, value));
        }
        let mut vectors = Vec::new();
        for (name, vector) in document.vectors {
            let (id, decl) = self.declared(&name)?;
            if !decl.in_vectors() {
                return refuse(format!(
                    "field `{name}` is not a vector: send it in `fields`"
                ));
            }
            let Some(vector) = vector else { continue };
            let vector = match (decl.vector, decl.multi_vector) {
                (Some(declared), _) => InlineVector::f32(id, values(&name, declared, vector)?),
                (None, Some(m)) => {
                    let (n, values) = rows(&name, m.dims, m.max_vectors as usize, vector)?;
                    InlineVector::f32_rows(id, n, m.dims, values)
                }
                (None, None) => unreachable!("checked: in `vectors`"),
            };
            if !vector.is_finite() {
                return refuse(format!(
                    "vector `{name}`: a value is not finite or is past the 16-bit float range"
                ));
            }
            vectors.push(vector);
        }
        check_pk(pk)?;
        let put = Put {
            pk: pk.as_bytes().to_vec(),
            vectors,
            payload_encoding: PayloadEncoding::Cbor,
            payload: encode_payload(&payload),
        };
        // What the engine would refuse, refused here: a batch must fail before any Shard is
        // touched, not on the one Shard that gets this document.
        if put.vectors.len() > MAX_VECTOR_FIELDS_PER_RECORD {
            return Err(ApiError::Refused(format!(
                "{} vectors in one document, over the limit of {MAX_VECTOR_FIELDS_PER_RECORD}",
                put.vectors.len()
            )));
        }
        if put.record_bytes() > MAX_RECORD_BYTES {
            return Err(ApiError::Refused(format!(
                "a document of {} encoded bytes is over the limit of {MAX_RECORD_BYTES}",
                put.record_bytes()
            )));
        }
        Ok(put)
    }

    /// The `Put`s of a batch request's body, `{"documents": [{"pk", "fields", "vectors"}]}`,
    /// in the request's order. The array is decoded one element at a time and each document is
    /// encoded as it is read, so no tree of the whole request is built. Refused as a whole: on
    /// a document that [`Codec::put`] refuses, a Primary key that comes twice, or more than
    /// `max_documents` documents.
    pub fn batch(&self, body: &[u8], max_documents: usize) -> Result<Vec<Put>, ApiError> {
        let mut batch = Batch {
            codec: self,
            max_documents,
            puts: Vec::new(),
            keys: HashSet::new(),
            refused: None,
        };
        let mut json = serde_json::Deserializer::from_slice(body);
        let read =
            serde::Deserializer::deserialize_map(&mut json, &mut batch).and_then(|()| json.end());
        match (batch.refused, read) {
            (Some(refused), _) => Err(refused),
            (None, Err(e)) => refuse(e.to_string()),
            (None, Ok(())) => Ok(batch.puts),
        }
    }

    /// The document of `revision`, without the fields the Collection no longer declares.
    pub fn document(&self, revision: &Revision, vectors: bool) -> Result<Document, ApiError> {
        let payload = decode_payload(&revision.payload)
            .map_err(|e| ApiError::Internal(format!("a stored payload does not decode: {e}")))?;
        let name = |id: u16| self.by_id.get(&id).cloned();
        let widened = |v: &InlineVector| {
            let name = name(v.field_id)?;
            let mut row = Vec::new();
            let mut rows = (0..v.rows()).map(|i| {
                v.widen_row_into(i, &mut row);
                row.iter().map(|&x| f64::from(x)).collect()
            });
            let out = match self.by_name[&name].1.multi_vector {
                Some(_) => VectorOut::Rows(rows.collect()),
                None => VectorOut::Values(rows.next()?),
            };
            Some((name, out))
        };
        Ok(Document {
            pk: String::from_utf8_lossy(&revision.pk).into_owned(),
            shard: revision.doc_key.origin_shard_id,
            seq: revision.doc_key.put_seq,
            fields: (payload.into_iter())
                .filter_map(|(id, value)| Some((name(id)?, value)))
                .collect(),
            vectors: vectors.then(|| revision.vectors.iter().filter_map(widened).collect()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Metric;
    use proptest::prelude::*;
    use serde_json::json;
    use thoth_engine::search::AnalyzerConfig;
    use thoth_format::DocKey;

    /// One field per row of the table of section 6.1.
    fn codec() -> Codec {
        let text = Some(AnalyzerConfig::default());
        let vector = Some(VectorDecl {
            dims: 4,
            metric: Metric::Cosine,
        });
        let fields = BTreeMap::from([
            (
                "text".to_string(),
                FieldDecl {
                    text: text.clone(),
                    ..Default::default()
                },
            ),
            (
                "filter".to_string(),
                FieldDecl {
                    filter: true,
                    ..Default::default()
                },
            ),
            (
                "both".to_string(),
                FieldDecl {
                    text,
                    filter: true,
                    ..Default::default()
                },
            ),
            ("stored".to_string(), FieldDecl::default()),
            (
                "embedding".to_string(),
                FieldDecl {
                    vector,
                    ..Default::default()
                },
            ),
        ]);
        // In the names' order (both, embedding, filter, stored, text): ids that do not follow
        // it, as after an alter.
        Codec::new(&fields, &[7, 4, 3, 9, 0])
    }

    fn put(document: serde_json::Value) -> Result<Put, ApiError> {
        let document = serde_json::from_str(&document.to_string()).expect("a document");
        codec().put("pk-1", document)
    }

    /// The document a get returns for what `put` stored, as JSON.
    fn stored(put: Put) -> serde_json::Value {
        let revision = Revision {
            doc_key: DocKey {
                origin_shard_id: 2,
                put_seq: 41,
            },
            pk: put.pk,
            payload_encoding: put.payload_encoding,
            payload: put.payload,
            vectors: put.vectors,
        };
        let document = codec().document(&revision, true).unwrap();
        serde_json::from_str(&serde_json::to_string(&document).unwrap()).unwrap()
    }

    fn accepts(field: &str, values: &[serde_json::Value]) {
        for value in values.iter().chain([&json!(null)]) {
            let document = json!({ "fields": { field: value } });
            let back = stored(put(document).unwrap_or_else(|e| panic!("{field}: {value}: {e}")));
            assert_eq!(&back["fields"][field], value, "{field}");
        }
    }

    fn refuses(field: &str, values: &[serde_json::Value]) {
        for value in values {
            let refused = put(json!({ "fields": { field: value } }));
            assert!(
                matches!(refused, Err(ApiError::InvalidRequest(_))),
                "{field}: {value}: {refused:?}"
            );
        }
    }

    fn others() -> Vec<serde_json::Value> {
        vec![
            json!({ "a": 1 }),
            json!([["nested"]]),
            json!([{}]),
            json!(["a", null]),
        ]
    }

    #[test]
    fn a_text_field_takes_a_string_or_an_array_of_strings() {
        accepts("text", &[json!("disk first"), json!(["a", "b"]), json!([])]);
        refuses(
            "text",
            &[json!(1), json!(true), json!(1.5), json!(["a", 1])],
        );
        refuses("text", &others());
    }

    #[test]
    fn a_filter_field_takes_a_bool_a_number_or_a_string_or_an_array_of_those() {
        let scalars = [json!(true), json!(2024), json!(-1.5), json!("en")];
        accepts("filter", &scalars);
        accepts("filter", &[json!(scalars), json!([])]);
        refuses("filter", &others());
    }

    #[test]
    fn a_field_with_both_takes_what_both_accept() {
        accepts("both", &[json!("en"), json!(["en", "fr"])]);
        refuses("both", &[json!(1), json!(false), json!(["en", 1])]);
        refuses("both", &others());
    }

    #[test]
    fn a_stored_only_field_takes_any_json() {
        accepts(
            "stored",
            &[json!(1), json!("s"), json!(false), json!([1, "a", null])],
        );
        accepts("stored", &others());
        accepts(
            "stored",
            &[json!({ "deep": [{ "k": { "n": [1.5, null, "x"] } }] })],
        );
    }

    #[test]
    fn a_vector_field_takes_a_vector_of_the_declared_dimensions_in_vectors() {
        let document = json!({ "vectors": { "embedding": [0.5, -1, 0.25, 2] } });
        let back = stored(put(document).unwrap());
        assert_eq!(
            back["vectors"],
            json!({ "embedding": [0.5, -1.0, 0.25, 2.0] })
        );
        assert_eq!(back["fields"], json!({}));
        // null is accepted for any field: no vector is stored.
        let none = put(json!({ "vectors": { "embedding": null } })).unwrap();
        assert!(none.vectors.is_empty());
        for refused in [
            json!({ "vectors": { "embedding": [1, 2, 3] } }),
            json!({ "vectors": { "embedding": [1, 2, 3, 4, 5] } }),
            json!({ "vectors": { "embedding": [1, 2, 3, 1e30] } }),
            json!({ "vectors": { "embedding": "AAAA" } }),
            json!({ "vectors": { "embedding": "not base64!" } }),
            json!({ "vectors": { "embedding": "AAAAAAAAAA" } }),
            json!({ "vectors": { "embedding": "AAAAAAAAAAAAA" } }),
            json!({ "vectors": { "stored": [1, 2, 3, 4] } }),
            json!({ "vectors": { "unknown": [1, 2, 3, 4] } }),
            json!({ "fields": { "embedding": [1, 2, 3, 4] } }),
        ] {
            let outcome = put(refused.clone());
            assert!(
                matches!(outcome, Err(ApiError::InvalidRequest(_))),
                "{refused}: {outcome:?}"
            );
        }
    }

    #[test]
    fn an_undeclared_field_and_an_unknown_member_are_refused() {
        refuses("unknown", &[json!(1)]);
        let unknown: Result<DocumentIn, _> = serde_json::from_str(r#"{"pk":"a","fields":{}}"#);
        assert!(unknown.is_err());
    }

    #[test]
    fn a_document_is_stored_under_field_ids_and_read_back_without_undeclared_ones() {
        let put = put(json!({ "fields": { "stored": 1, "filter": "a" } })).unwrap();
        let mut ids: Vec<u16> = (decode_payload(&put.payload).unwrap().iter())
            .map(|(id, _)| *id)
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, [3, 9]);
        // A payload entry under an id the Collection does not declare is left out.
        let revision = Revision {
            doc_key: DocKey {
                origin_shard_id: 1,
                put_seq: 5,
            },
            pk: b"pk-1".to_vec(),
            payload_encoding: PayloadEncoding::Cbor,
            payload: encode_payload(&[(9, Value::Bool(true)), (500, Value::Bool(false))]),
            vectors: vec![
                InlineVector::f32(4, vec![1.0; 4]),
                InlineVector::f32(600, vec![1.0]),
            ],
        };
        let document = codec().document(&revision, true).unwrap();
        assert_eq!(
            serde_json::to_value(&document).unwrap(),
            json!({ "pk": "pk-1", "shard": 1, "seq": 5, "fields": { "stored": true },
                    "vectors": { "embedding": [1.0, 1.0, 1.0, 1.0] } })
        );
        let without = codec().document(&revision, false).unwrap();
        assert_eq!(serde_json::to_value(&without).unwrap().get("vectors"), None);
    }

    #[test]
    fn integers_within_the_signed_64_bit_range_are_exact_and_other_numbers_are_floats() {
        let round_trip = |number: &str| {
            let text = format!(r#"{{"fields":{{"stored":[{number}],"filter":{number}}}}}"#);
            let back = stored(
                codec()
                    .put("pk", serde_json::from_str(&text).unwrap())
                    .unwrap(),
            );
            assert_eq!(back["fields"]["filter"], back["fields"]["stored"][0]);
            back["fields"]["filter"].clone()
        };
        for exact in [
            "0",
            "-1",
            "9223372036854775807",
            "-9223372036854775808",
            "9007199254740993",
        ] {
            assert_eq!(round_trip(exact).to_string(), exact);
        }
        // 1 and 1.0 are different documents: a float comes back written as one.
        for (sent, float) in [
            ("9223372036854775808", 9223372036854775808.0),
            ("18446744073709551615", 18446744073709551615.0),
            ("-9223372036854775809", -9223372036854775809.0),
            ("123456789012345678901234567890", 1.2345678901234568e29),
            ("1.0", 1.0),
            ("1e2", 100.0),
            ("-0.5", -0.5),
            ("0.1", 0.1),
            ("1.3853403403396224e72", 1.3853403403396224e72),
        ] {
            let back = round_trip(sent);
            assert!(back.is_f64(), "{sent}: {back}");
            assert_eq!(back.as_f64(), Some(float), "{sent}");
        }
    }

    fn base64_of(bytes: &[u8]) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let n =
                chunk.iter().fold(0u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - chunk.len()));
            for i in 0..=chunk.len() {
                out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
            }
            out.push_str(&"=".repeat(3 - chunk.len()));
        }
        out
    }

    #[test]
    fn base64_decodes_the_standard_alphabet_with_or_without_padding() {
        for bytes in [
            &b""[..],
            b"f",
            b"fo",
            b"foo",
            b"foob",
            &[0xfb, 0xff, 0xfe, 0x3e],
        ] {
            let text = base64_of(bytes);
            assert_eq!(base64(&text).as_deref(), Some(bytes), "{text}");
            assert_eq!(base64(text.trim_end_matches('=')).as_deref(), Some(bytes));
        }
        assert_eq!(base64_of(b"foob"), "Zm9vYg==");
        assert_eq!(base64("Zm9v Yg"), None);
    }

    /// JSON as a client may send it: integers of the signed 64-bit range and finite floats.
    fn any_json() -> impl Strategy<Value = serde_json::Value> {
        let leaf = prop_oneof![
            Just(json!(null)),
            any::<bool>().prop_map(|b| json!(b)),
            any::<i64>().prop_map(|i| json!(i)),
            any::<f64>()
                .prop_filter("finite", |f| f.is_finite())
                .prop_map(|f| json!(f)),
            ".{0,12}".prop_map(|s| json!(s)),
        ];
        leaf.prop_recursive(4, 32, 6, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..6).prop_map(|v| json!(v)),
                prop::collection::btree_map(".{0,6}", inner, 0..6).prop_map(|m| json!(m)),
            ]
        })
    }

    proptest! {
        #[test]
        fn a_document_round_trips_through_the_payload(
            value in any_json(),
            text in prop::collection::vec(".{0,12}", 0..4),
            vector in prop::collection::vec(-60000.0f32..60000.0, 4),
        ) {
            let document = json!({
                "fields": { "stored": value, "text": text, "both": "x", "filter": [1, "a", true] },
                "vectors": { "embedding": vector },
            });
            let back = stored(put(document.clone()).unwrap());
            prop_assert_eq!(&back["fields"], &document["fields"]);
            // The stored vector is the sent one rounded to 16 bits, and reads back exactly.
            let rounded: Vec<f32> = vector.iter().map(|x| half::f16::from_f32(*x).to_f32()).collect();
            prop_assert_eq!(&back["vectors"]["embedding"], &json!(rounded));
            let again = stored(put(json!({ "vectors": back["vectors"] })).unwrap());
            prop_assert_eq!(&again["vectors"], &back["vectors"]);
        }

        #[test]
        fn a_vector_sent_as_base64_and_as_an_array_store_the_same(
            vector in prop::collection::vec(-60000.0f32..60000.0, 4),
        ) {
            let bytes: Vec<u8> = (vector.iter())
                .flat_map(|x| half::f16::from_f32(*x).to_le_bytes())
                .collect();
            let array = put(json!({ "vectors": { "embedding": vector } })).unwrap();
            let encoded = put(json!({ "vectors": { "embedding": base64_of(&bytes) } })).unwrap();
            prop_assert_eq!(array, encoded);
        }
    }

    #[test]
    fn a_batch_is_the_puts_of_its_documents_in_the_requests_order() {
        let documents = [
            json!({ "pk": "b", "fields": { "stored": [1, 2.5, null] }, "vectors": { "embedding": [1, 2, 3, 4] } }),
            json!({ "pk": "a", "fields": { "text": "x", "filter": 7 } }),
            json!({ "pk": "c" }),
        ];
        let body = json!({ "documents": documents }).to_string();
        let puts = codec().batch(body.as_bytes(), 3).unwrap();
        let alone: Vec<Put> = (documents.iter().cloned())
            .map(|mut document| {
                let pk = document["pk"].as_str().unwrap().to_owned();
                document.as_object_mut().unwrap().remove("pk");
                codec()
                    .put(&pk, serde_json::from_value(document).unwrap())
                    .unwrap()
            })
            .collect();
        assert_eq!(puts, alone);
        assert_eq!(codec().batch(br#"{"documents":[]}"#, 0).unwrap(), []);
    }

    #[test]
    fn a_batch_is_refused_as_a_whole() {
        let refused =
            |body: serde_json::Value, max| codec().batch(body.to_string().as_bytes(), max);
        let good = json!({ "pk": "a", "fields": { "stored": 1 } });
        for (body, why) in [
            (
                json!({ "documents": [good, { "pk": "b", "fields": { "nope": 1 } }] }),
                "document `b`: field `nope`",
            ),
            (
                json!({ "documents": [good, { "pk": "b", "fields": { "text": 1 } }] }),
                "document `b`: field `text`",
            ),
            (
                json!({ "documents": [good, { "pk": "b" }, { "pk": "a" }] }),
                "Primary key `a` comes twice",
            ),
            (
                json!({ "documents": [good, { "fields": {} }] }),
                "missing field `pk`",
            ),
            (
                json!({ "documents": [good, { "pk": "b", "more": 1 }] }),
                "unknown field `more`",
            ),
            (
                json!({ "documents": [good], "deletes": [] }),
                "member `deletes`",
            ),
            (json!({ "documents": { "a": good } }), "invalid type"),
            (json!({}), "missing field `documents`"),
            (json!([good]), "invalid type"),
        ] {
            match refused(body.clone(), 10) {
                Err(ApiError::InvalidRequest(message)) => {
                    assert!(message.contains(why), "{body}: {message}")
                }
                other => panic!("{body}: {other:?}"),
            }
        }
        let long = json!({ "documents": [good, { "pk": "k".repeat(513) }] });
        assert!(matches!(refused(long, 10), Err(ApiError::Refused(_))));
        // The limit is on the documents read so far: the rest is not decoded.
        let three = json!({ "documents": [good, { "pk": "b" }, { "pk": "c" }] });
        assert!(matches!(
            refused(three.clone(), 2),
            Err(ApiError::TooLarge(_))
        ));
        assert_eq!(refused(three, 3).unwrap().len(), 3);
        for body in [
            r#"{"documents":[]} {}"#,
            r#"{"documents":[],"documents":[]}"#,
        ] {
            let refused = codec().batch(body.as_bytes(), 10);
            assert!(
                matches!(refused, Err(ApiError::InvalidRequest(_))),
                "{body}: {refused:?}"
            );
        }
    }
}
