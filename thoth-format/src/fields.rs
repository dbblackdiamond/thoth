//! Field dictionary: the Collection's append-only map from field name to `u16` field id, the
//! keys of every payload (ADR-0002).
//!
//! Layout: `FileHeader(PDSK) | version u64 | count u32 | (field_id u16 | name_len u16 | name)* |
//! crc32c u32`, the CRC over everything after the header. A field's id is its position: a new
//! version only appends, so no id is ever renumbered or reused, an orphaned name included.
use crate::codec::{check_crc, Reader};
use crate::limits::{MAX_FIELD_IDS, MAX_FIELD_NAME_BYTES};
use crate::rowset::check_derived_header;
use crate::{FileHeader, FileKind, FormatError};
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldDictionary {
    pub header: FileHeader,
    /// Bumped by every append.
    pub version: u64,
    /// `names[id]` is field `id`'s name.
    pub names: Vec<String>,
}

impl FieldDictionary {
    pub fn id(&self, name: &str) -> Option<u16> {
        self.names.iter().position(|n| n == name).map(|i| i as u16)
    }

    /// Adds `name` at the next id and bumps the version. A known, empty or oversize name, or a
    /// full id space, is refused and changes nothing.
    pub fn append(&mut self, name: &str) -> Result<u16, FormatError> {
        if self.id(name).is_some() {
            return Err(FormatError::Malformed(
                "field name already in the dictionary",
            ));
        }
        self.names.push(name.to_owned());
        if let Err(e) = self.check() {
            self.names.pop();
            return Err(e);
        }
        self.version += 1;
        Ok((self.names.len() - 1) as u16)
    }

    /// Whether `self` is a later version of `prev`: same Collection, higher version, and
    /// `prev`'s names as a prefix, so no id was renumbered.
    pub fn extends(&self, prev: &FieldDictionary) -> bool {
        self.header == prev.header
            && self.version > prev.version
            && self.names.starts_with(&prev.names)
    }

    fn check(&self) -> Result<(), FormatError> {
        check_derived_header(&self.header)?;
        if self.names.len() > MAX_FIELD_IDS {
            return Err(FormatError::Malformed("more field names than u16 ids"));
        }
        let mut seen = HashSet::with_capacity(self.names.len());
        for n in &self.names {
            if n.is_empty() || n.len() > MAX_FIELD_NAME_BYTES {
                return Err(FormatError::Malformed("field name empty or over the limit"));
            }
            if !seen.insert(n.as_str()) {
                return Err(FormatError::Malformed("field name listed twice"));
            }
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        self.check()?;
        let mut out = self.header.encode(FileKind::FieldDictionary).to_vec();
        out.extend_from_slice(&self.version.to_le_bytes());
        out.extend_from_slice(&(self.names.len() as u32).to_le_bytes());
        for (id, n) in self.names.iter().enumerate() {
            out.extend_from_slice(&(id as u16).to_le_bytes());
            out.extend_from_slice(&(n.len() as u16).to_le_bytes());
            out.extend_from_slice(n.as_bytes());
        }
        let crc = crc32c::crc32c(&out[FileHeader::LEN..]);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let header = FileHeader::decode(buf, FileKind::FieldDictionary)?;
        let needed = FileHeader::LEN + 12 + 4;
        if buf.len() < needed {
            return Err(FormatError::Truncated {
                needed,
                available: buf.len(),
            });
        }
        let body = &buf[FileHeader::LEN..buf.len() - 4];
        check_crc(
            body,
            u32::from_le_bytes(buf[buf.len() - 4..].try_into().unwrap()),
        )?;
        Self::decode_body(header, body).map_err(crate::projection::behind_crc)
    }

    fn decode_body(header: FileHeader, body: &[u8]) -> Result<Self, FormatError> {
        let mut r = Reader::new(body);
        let version = r.u64()?;
        let count = r.u32()? as usize;
        if count > MAX_FIELD_IDS {
            return Err(FormatError::Malformed("more field names than u16 ids"));
        }
        let mut names = Vec::with_capacity(count);
        for id in 0..count {
            if r.u16()? as usize != id {
                return Err(FormatError::Malformed("field id is not its position"));
            }
            let len = r.u16()? as usize;
            let name = std::str::from_utf8(r.bytes(len)?)
                .map_err(|_| FormatError::Malformed("field name not UTF-8"))?;
            names.push(name.to_owned());
        }
        r.finish()?;
        let d = Self {
            header,
            version,
            names,
        };
        d.check()?;
        Ok(d)
    }
}
