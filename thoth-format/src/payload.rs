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

/// The values [`decode_payload`] holds for `field`, each one keyed by it in order; every other
/// value is checked as [`validate_payload`] checks it but never built, so this holds one
/// field's values, not the whole payload's (thoth-ng-ds2.69: an index on a short field of a
/// payload holding 64 Mi small ints built 3.2 GiB). It fails exactly when `decode_payload` does.
pub fn decode_field(bytes: &[u8], field: u16) -> Result<Vec<Value>, FormatError> {
    use serde::de::{Error, IgnoredAny, MapAccess, Visitor};
    use std::cell::Cell;
    // ciborium deserializes only owned types, with no seed: the field rides beside the call.
    thread_local!(static FIELD: Cell<u16> = const { Cell::new(0) });
    struct Values(Vec<Value>);
    impl<'de> serde::Deserialize<'de> for Values {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            d.deserialize_any(Fields(FIELD.get()))
        }
    }
    struct Fields(u16);
    impl<'de> Visitor<'de> for Fields {
        type Value = Values;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a map keyed by u16 field ids")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Values, A::Error> {
            let mut out = Vec::new();
            while let Some(Key(id)) = m.next_key()? {
                match id == self.0 {
                    true => out.push(m.next_value()?),
                    false => m.next_value::<IgnoredAny>().map(drop)?,
                }
            }
            Ok(Values(out))
        }
    }
    struct Key(u16);
    impl<'de> serde::Deserialize<'de> for Key {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            d.deserialize_any(Key(0))
        }
    }
    impl<'de> Visitor<'de> for Key {
        type Value = Key;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a u16 field id")
        }
        fn visit_u64<E: Error>(self, v: u64) -> Result<Key, E> {
            self.visit_u128(v.into())
        }
        // A bignum key (tag 2) that fits, which `decode_payload` reads as an integer.
        fn visit_u128<E: Error>(self, v: u128) -> Result<Key, E> {
            u16::try_from(v)
                .map(Key)
                .map_err(|_| E::custom("field id beyond u16"))
        }
    }
    FIELD.set(field);
    let mut rest = bytes;
    let Values(values) =
        ciborium::from_reader(&mut rest).map_err(|e| FormatError::InvalidPayload(e.to_string()))?;
    if !rest.is_empty() {
        return Err(FormatError::TrailingBytes(rest.len()));
    }
    Ok(values)
}

/// Checks that `bytes` is what [`decode_payload`] accepts, without building any value: one map
/// with `u16` integer keys and well-formed values, nothing after it. Memory stays bounded by
/// ciborium's scratch buffer and its recursion limit, plus one string at a time, whatever the
/// payload holds. A bignum key that fits is a field id here as in `decode_payload`.
pub fn validate_payload(bytes: &[u8]) -> Result<(), FormatError> {
    payload_shape(bytes).map(|_| ())
}

/// What [`payload_shape`] counts in a payload.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct PayloadShape {
    pub fields: std::collections::BTreeSet<u16>,
    /// CBOR data items: the map, its keys and values and all they nest, a tag and its content
    /// one each.
    pub items: u64,
    /// Bytes of its text and byte strings.
    pub string_bytes: u64,
}

/// Checks `bytes` as [`validate_payload`] does, in the same memory plus a set of field ids, and
/// counts what [`decode_payload`] would build from them.
pub fn payload_shape(bytes: &[u8]) -> Result<PayloadShape, FormatError> {
    use serde::de::{
        DeserializeSeed, EnumAccess, Error, IgnoredAny, MapAccess, SeqAccess, VariantAccess,
        Visitor,
    };
    // `deserialize_any` everywhere a tag would matter: ciborium reports a tag as an enum, which
    // `Fields` and `Key` refuse, as `decode_payload` refuses a tagged map or key.
    /// One item, counted, and visited by `V`.
    struct Counted<'a, V>(&'a mut PayloadShape, fn(&'a mut PayloadShape) -> V);
    impl<'de, 'a, V: Visitor<'de, Value = ()>> DeserializeSeed<'de> for Counted<'a, V> {
        type Value = ();
        fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            self.0.items += 1;
            d.deserialize_any((self.1)(self.0))
        }
    }
    struct Fields<'a>(&'a mut PayloadShape);
    impl<'de> Visitor<'de> for Fields<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a map keyed by u16 field ids")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<(), A::Error> {
            while m.next_key_seed(Counted(&mut *self.0, Key))?.is_some() {
                m.next_value_seed(Counted(&mut *self.0, Item))?;
            }
            Ok(())
        }
    }
    struct Key<'a>(&'a mut PayloadShape);
    impl<'de> Visitor<'de> for Key<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a u16 field id")
        }
        fn visit_u64<E: Error>(self, v: u64) -> Result<(), E> {
            self.visit_u128(v.into())
        }
        // A bignum key (tag 2) that fits, which `decode_payload` reads as an integer.
        fn visit_u128<E: Error>(self, v: u128) -> Result<(), E> {
            let id = u16::try_from(v).map_err(|_| E::custom("field id beyond u16"))?;
            self.0.fields.insert(id);
            Ok(())
        }
    }
    /// Any item, as `IgnoredAny` takes one.
    struct Item<'a>(&'a mut PayloadShape);
    impl<'de> Visitor<'de> for Item<'_> {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a CBOR item")
        }
        fn visit_bool<E: Error>(self, _: bool) -> Result<(), E> {
            Ok(())
        }
        fn visit_i64<E: Error>(self, _: i64) -> Result<(), E> {
            Ok(())
        }
        fn visit_i128<E: Error>(self, _: i128) -> Result<(), E> {
            Ok(())
        }
        fn visit_u64<E: Error>(self, _: u64) -> Result<(), E> {
            Ok(())
        }
        fn visit_u128<E: Error>(self, _: u128) -> Result<(), E> {
            Ok(())
        }
        fn visit_f64<E: Error>(self, _: f64) -> Result<(), E> {
            Ok(())
        }
        fn visit_str<E: Error>(self, v: &str) -> Result<(), E> {
            self.visit_bytes(v.as_bytes())
        }
        fn visit_bytes<E: Error>(self, v: &[u8]) -> Result<(), E> {
            self.0.string_bytes += v.len() as u64;
            Ok(())
        }
        fn visit_none<E: Error>(self) -> Result<(), E> {
            Ok(())
        }
        fn visit_unit<E: Error>(self) -> Result<(), E> {
            Ok(())
        }
        fn visit_some<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
        fn visit_newtype_struct<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut s: A) -> Result<(), A::Error> {
            while s.next_element_seed(Counted(&mut *self.0, Item))?.is_some() {}
            Ok(())
        }
        fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<(), A::Error> {
            while m.next_key_seed(Counted(&mut *self.0, Item))?.is_some() {
                m.next_value_seed(Counted(&mut *self.0, Item))?;
            }
            Ok(())
        }
        fn visit_enum<A: EnumAccess<'de>>(self, e: A) -> Result<(), A::Error> {
            let (IgnoredAny, content) = e.variant()?;
            content.newtype_variant_seed(Counted(self.0, Item))
        }
    }
    // ciborium deserializes only owned values from a reader.
    struct Shape(PayloadShape);
    impl<'de> serde::Deserialize<'de> for Shape {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            let mut shape = PayloadShape::default();
            Counted(&mut shape, Fields).deserialize(d)?;
            Ok(Shape(shape))
        }
    }
    let mut rest = bytes;
    let Shape(shape) =
        ciborium::from_reader(&mut rest).map_err(|e| FormatError::InvalidPayload(e.to_string()))?;
    if !rest.is_empty() {
        return Err(FormatError::TrailingBytes(rest.len()));
    }
    Ok(shape)
}
