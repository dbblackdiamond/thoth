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
    use serde::de::{IgnoredAny, MapAccess, Visitor};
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
    FIELD.set(field);
    let mut rest = bytes;
    let Values(values) =
        ciborium::from_reader(&mut rest).map_err(|e| FormatError::InvalidPayload(e.to_string()))?;
    if !rest.is_empty() {
        return Err(FormatError::TrailingBytes(rest.len()));
    }
    Ok(values)
}

/// A map key as [`decode_payload`] reads a field id.
struct Key(u16);
impl<'de> serde::Deserialize<'de> for Key {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(Key(0))
    }
}
impl<'de> serde::de::Visitor<'de> for Key {
    type Value = Key;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a u16 field id")
    }
    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Key, E> {
        self.visit_u128(v.into())
    }
    // A bignum key (tag 2) that fits, which `decode_payload` reads as an integer.
    fn visit_u128<E: serde::de::Error>(self, v: u128) -> Result<Key, E> {
        u16::try_from(v)
            .map(Key)
            .map_err(|_| E::custom("field id beyond u16"))
    }
}

/// Calls `f` with each item a payload holds in `field`, in order, until `f` returns false: each
/// element of its value if that is an array, else the value itself. A payload that
/// [`decode_payload`] refuses, or that holds `field` twice, holds none, decided before any item
/// reaches `f`. A payload under `whole_below` bytes is decoded by [`decode_field`]; a larger one
/// is checked by [`payload_shape`] first, then streamed an item at a time, so its items are
/// never all held (thoth-ng-ds2.71: 64 Mi small items built 2 GiB of `Value`s).
pub fn field_items(bytes: &[u8], field: u16, whole_below: usize, f: &mut dyn FnMut(Value) -> bool) {
    if bytes.len() < whole_below {
        let Ok(mut found) = decode_field(bytes, field) else {
            return;
        };
        let items = match (found.pop(), found.is_empty()) {
            (Some(Value::Array(items)), true) => items,
            (Some(v), true) => vec![v],
            _ => return,
        };
        items.into_iter().all(f);
        return;
    }
    match payload_shape(bytes) {
        Ok(shape) if !shape.duplicated.contains(&field) => {}
        _ => return,
    }
    let streamed = stream_field(bytes, field, f);
    debug_assert!(streamed.is_ok(), "payload_shape accepted it: {streamed:?}");
}

/// Calls `f` with each item of every occurrence of `field` (see [`field_items`]) as it is
/// decoded, until `f` returns false; every other value is skipped unbuilt. Items reach `f`
/// before the rest of the payload is checked.
fn stream_field(
    bytes: &[u8],
    field: u16,
    f: &mut dyn FnMut(Value) -> bool,
) -> Result<(), FormatError> {
    use serde::de::value::{EnumAccessDeserializer, MapAccessDeserializer};
    use serde::de::{
        DeserializeSeed, EnumAccess, Error, IgnoredAny, MapAccess, SeqAccess, Visitor,
    };
    use serde::Deserialize;
    use std::cell::Cell;
    use std::ptr::NonNull;
    type Sink<'a> = dyn FnMut(Value) -> bool + 'a;
    type Installed = Option<(u16, NonNull<Sink<'static>>)>;
    // ciborium deserializes only owned types, with no seed: the field and sink ride beside the
    // call, the sink's lifetime erased (see `emit`).
    thread_local!(static SINK: Cell<Installed> = const { Cell::new(None) });
    /// Puts the enclosing call's sink back, on return or unwind.
    struct Restore(Installed);
    impl Drop for Restore {
        fn drop(&mut self) {
            SINK.set(self.0);
        }
    }
    const STOPPED: &str = "thoth: stopped by the caller";
    fn emit<E: Error>(v: Value) -> Result<(), E> {
        let (_, sink) = SINK.get().expect("set by stream_field");
        // SAFETY: `sink` was made from the `&mut` `stream_field` holds for the whole parse, and
        // `Restore` takes it out of `SINK` before that borrow ends (on return or unwind), so it
        // is live here. Nothing else reaches the closure while it runs: `stream_field` does not
        // touch `f` until the parse returns, and a `stream_field` nested inside the closure
        // installs its own sink and restores this one before returning.
        match unsafe { (*sink.as_ptr())(v) } {
            true => Ok(()),
            false => Err(E::custom(STOPPED)),
        }
    }
    struct Run;
    impl<'de> Deserialize<'de> for Run {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            d.deserialize_any(Fields)
        }
    }
    struct Fields;
    impl<'de> Visitor<'de> for Fields {
        type Value = Run;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a map keyed by u16 field ids")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Run, A::Error> {
            let (field, _) = SINK.get().expect("set by stream_field");
            while let Some(Key(id)) = m.next_key()? {
                match id == field {
                    true => m.next_value_seed(Items)?,
                    false => m.next_value::<IgnoredAny>().map(drop)?,
                }
            }
            Ok(Run)
        }
    }
    /// One occurrence's value: an array's elements one at a time, or the value, each built as
    /// `Value` builds it (from the same visitor call).
    struct Items;
    impl<'de> DeserializeSeed<'de> for Items {
        type Value = ();
        fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
    }
    macro_rules! one {
        ($($f:ident($t:ty)),+ $(,)?) => {$(
            fn $f<E: Error>(self, v: $t) -> Result<(), E> {
                emit(v.into())
            }
        )+};
    }
    impl<'de> Visitor<'de> for Items {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a CBOR item")
        }
        one! {
            visit_bool(bool), visit_i64(i64), visit_i128(i128), visit_u64(u64),
            visit_u128(u128), visit_f64(f64), visit_str(&str), visit_string(String),
            visit_bytes(&[u8]), visit_byte_buf(Vec<u8>),
        }
        fn visit_none<E: Error>(self) -> Result<(), E> {
            emit(Value::Null)
        }
        fn visit_unit<E: Error>(self) -> Result<(), E> {
            emit(Value::Null)
        }
        fn visit_some<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
        fn visit_newtype_struct<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
            d.deserialize_any(self)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut s: A) -> Result<(), A::Error> {
            while let Some(v) = s.next_element::<Value>()? {
                emit(v)?;
            }
            Ok(())
        }
        fn visit_map<A: MapAccess<'de>>(self, m: A) -> Result<(), A::Error> {
            emit(Value::deserialize(MapAccessDeserializer::new(m))?)
        }
        fn visit_enum<A: EnumAccess<'de>>(self, e: A) -> Result<(), A::Error> {
            emit(Value::deserialize(EnumAccessDeserializer::new(e))?)
        }
    }
    let sink: NonNull<Sink<'_>> = NonNull::from(f);
    // SAFETY: only the trait object's lifetime changes, not the pointer; `emit` dereferences it
    // only while this call borrows `f` (see there).
    let sink: NonNull<Sink<'static>> = unsafe { std::mem::transmute(sink) };
    let _restore = Restore(SINK.replace(Some((field, sink))));
    let mut rest = bytes;
    match ciborium::from_reader::<Run, _>(&mut rest) {
        Err(ciborium::de::Error::Semantic(_, m)) if m == STOPPED => Ok(()),
        Err(e) => Err(FormatError::InvalidPayload(e.to_string())),
        Ok(Run) if !rest.is_empty() => Err(FormatError::TrailingBytes(rest.len())),
        Ok(Run) => Ok(()),
    }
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
    /// Field ids it holds more than once.
    pub duplicated: std::collections::BTreeSet<u16>,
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
            if !self.0.fields.insert(id) {
                self.0.duplicated.insert(id);
            }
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
