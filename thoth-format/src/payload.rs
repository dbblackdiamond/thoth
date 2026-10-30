//! CBOR payload codec: a top-level map keyed by integer field id (ADR-0002).
use crate::FormatError;
use ciborium::Value;

/// Encodes `field_id → value` pairs as a CBOR map, preserving the given order.
pub fn encode_payload(fields: &[(u16, Value)]) -> Vec<u8> {
    let map = Value::Map(
        fields
            .iter()
            .map(|(k, v)| (Value::Integer((*k).into()), v.clone()))
            .collect(),
    );
    let mut out = Vec::new();
    ciborium::into_writer(&map, &mut out).expect("writing CBOR to a Vec cannot fail");
    out
}

/// Decodes a payload, rejecting anything but one map with `u16` integer keys.
pub fn decode_payload(bytes: &[u8]) -> Result<Vec<(u16, Value)>, FormatError> {
    let mut rest = bytes;
    let value: Value =
        ciborium::from_reader(&mut rest).map_err(|e| FormatError::InvalidPayload(e.to_string()))?;
    if !rest.is_empty() {
        return Err(FormatError::TrailingBytes(rest.len()));
    }
    let Value::Map(entries) = value else {
        return Err(FormatError::InvalidPayload("payload is not a map".into()));
    };
    entries
        .into_iter()
        .map(|(k, v)| {
            let id = k
                .as_integer()
                .and_then(|i| u16::try_from(i).ok())
                .ok_or_else(|| {
                    FormatError::InvalidPayload(format!("map key {k:?} is not a u16 field id"))
                })?;
            Ok((id, v))
        })
        .collect()
}

/// Checks that `bytes` is what [`decode_payload`] accepts, without building any value: one map
/// with `u16` integer keys and well-formed values, nothing after it. Memory stays bounded by
/// ciborium's scratch buffer and its recursion limit, plus one string at a time, whatever the
/// payload holds. A bignum key that fits is a field id here as in `decode_payload`.
pub fn validate_payload(bytes: &[u8]) -> Result<(), FormatError> {
    use serde::de::{Error, IgnoredAny, MapAccess, Visitor};
    // `deserialize_any` everywhere a tag would matter: ciborium reports a tag as an enum, which
    // these visitors refuse, as `decode_payload` refuses a tagged map or key.
    struct Key;
    impl<'de> serde::Deserialize<'de> for Key {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Id;
            impl<'de> Visitor<'de> for Id {
                type Value = Key;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("a u16 field id")
                }
                fn visit_u64<E: Error>(self, v: u64) -> Result<Key, E> {
                    u16::try_from(v)
                        .map(|_| Key)
                        .map_err(|_| E::custom("field id beyond u16"))
                }
                // A bignum key (tag 2) that fits, which `decode_payload` reads as an integer.
                fn visit_u128<E: Error>(self, v: u128) -> Result<Key, E> {
                    u16::try_from(v)
                        .map(|_| Key)
                        .map_err(|_| E::custom("field id beyond u16"))
                }
            }
            d.deserialize_any(Id)
        }
    }
    struct Shape;
    impl<'de> serde::Deserialize<'de> for Shape {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Fields;
            impl<'de> Visitor<'de> for Fields {
                type Value = Shape;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("a map keyed by u16 field ids")
                }
                fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Shape, A::Error> {
                    while m.next_key::<Key>()?.is_some() {
                        m.next_value::<IgnoredAny>()?;
                    }
                    Ok(Shape)
                }
            }
            d.deserialize_any(Fields)
        }
    }
    let mut rest = bytes;
    ciborium::from_reader::<Shape, _>(&mut rest)
        .map_err(|e| FormatError::InvalidPayload(e.to_string()))?;
    if !rest.is_empty() {
        return Err(FormatError::TrailingBytes(rest.len()));
    }
    Ok(())
}
