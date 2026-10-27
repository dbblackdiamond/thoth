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
