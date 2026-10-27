---
status: accepted
---
# Payloads are CBOR maps keyed by field id

Record framing on disk is `primary key | inline vectors as typed f32 slices | payload`, and the payload is CBOR with integer map keys resolved through the collection's append-only field dictionary. We chose an existing self-describing encoding over a custom TLV format because the disk format freezes early and CBOR gives nested values, typed arrays (RFC 8746) and forward-compatible field addition for free. Vectors sit outside the payload so the raw-vector projection can be built as fixed-stride rows without decoding it. The record carries a `payload_encoding` byte, so a different encoding is additive, not a format break. The manifest uses the same encoding.
