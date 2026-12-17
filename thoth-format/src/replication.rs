//! A Replica's Replication checkpoint: its durable record, published with its Manifest, of how
//! far it has applied its Shard's history (replication design section 9, "Two complementary
//! records of applied progress"; INVARIANTS.md RS4).
//!
//! Layout, little-endian: `version u16 | flags u8 | shard_incarnation u64 | entry (term u64,
//! index u64) | seq u64 | logical_time_ms u64 | op_ids_expired_through_ms u64 | policy_version
//! u32 | membership (term u64, index u64, len u32, bytes) | crc32c u32`, the CRC over everything
//! before it. `flags` says which of `entry`, `op_ids_expired_through_ms` and `membership` are
//! present; an absent one is written as zeros, its bytes too. Any other version is refused, never
//! read: version 1 held the last Batch entry's retention period where version 2 holds
//! `op_ids_expired_through_ms`.
use crate::codec::{check_crc, Reader};
use crate::{EntryId, FormatError};

/// The encoding's version.
pub const REPLICATION_CHECKPOINT_VERSION: u16 = 2;

const ENTRY: u8 = 1;
const EXPIRED: u8 = 2;
const MEMBERSHIP: u8 = 4;

/// The Membership a Replica holds, with the entry that made it: its encoding is the Replication
/// group's own, which this crate and the Engine store without reading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembershipRecord {
    pub entry: EntryId,
    pub encoded: Vec<u8>,
}

/// How far a Replica has applied its Shard's history, and what makes every Replica apply the
/// next entry alike (GLOSSARY.md, Replication checkpoint).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplicationCheckpoint {
    /// The Shard incarnation the Replica applied under.
    ///
    /// shortcut: always 0, never set nor checked: no Replication group starts anew under a
    /// new incarnation yet (replication design section 9, lossy recovery); set it there, and
    /// refuse a reopen under a lower one than it holds, with the Catalog's incarnation
    /// (thoth-ng-5eyq.26).
    pub shard_incarnation: u64,
    /// The last entry applied: a Batch's, a duplicate's, a conflict's, a Membership change's or
    /// a blank one's. `None` before the first.
    pub entry: Option<EntryId>,
    /// The last Seq those entries cover.
    pub seq: u64,
    /// The replicated logical time Op id expiry reads (INVARIANTS.md RS1).
    pub logical_time_ms: u64,
    /// Every Op id committed at or before this logical time is expired for every later entry:
    /// the highest of each Batch entry's logical time less the retention period it carried
    /// (INVARIANTS.md RS1). `None` while no entry has expired one.
    pub op_ids_expired_through_ms: Option<u64>,
    /// The version of the rules every Replica applies an entry by.
    pub policy_version: u32,
    /// The last Membership change applied; `None` before one.
    pub membership: Option<MembershipRecord>,
}

impl ReplicationCheckpoint {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(80);
        out.extend_from_slice(&REPLICATION_CHECKPOINT_VERSION.to_le_bytes());
        let flag = |present: bool, flag: u8| if present { flag } else { 0 };
        let flags = flag(self.entry.is_some(), ENTRY)
            | flag(self.op_ids_expired_through_ms.is_some(), EXPIRED)
            | flag(self.membership.is_some(), MEMBERSHIP);
        out.push(flags);
        out.extend_from_slice(&self.shard_incarnation.to_le_bytes());
        let entry = |out: &mut Vec<u8>, e: Option<EntryId>| {
            let e = e.unwrap_or(EntryId {
                primary_term: 0,
                index: 0,
            });
            out.extend_from_slice(&e.primary_term.to_le_bytes());
            out.extend_from_slice(&e.index.to_le_bytes());
        };
        entry(&mut out, self.entry);
        out.extend_from_slice(&self.seq.to_le_bytes());
        out.extend_from_slice(&self.logical_time_ms.to_le_bytes());
        out.extend_from_slice(&self.op_ids_expired_through_ms.unwrap_or(0).to_le_bytes());
        out.extend_from_slice(&self.policy_version.to_le_bytes());
        entry(&mut out, self.membership.as_ref().map(|m| m.entry));
        let encoded = self.membership.as_ref().map_or(&[][..], |m| &m.encoded);
        out.extend_from_slice(&(encoded.len() as u32).to_le_bytes());
        out.extend_from_slice(encoded);
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, FormatError> {
        let body_len = buf.len().checked_sub(4).ok_or(FormatError::Truncated {
            needed: 4,
            available: buf.len(),
        })?;
        let mut r = Reader::new(&buf[..body_len]);
        let version = r.u16()?;
        if version != REPLICATION_CHECKPOINT_VERSION {
            return Err(FormatError::UnsupportedVersion(version));
        }
        check_crc(
            &buf[..body_len],
            u32::from_le_bytes(buf[body_len..].try_into().unwrap()),
        )?;
        let flags = r.u8()?;
        if flags & !(ENTRY | EXPIRED | MEMBERSHIP) != 0 {
            return Err(FormatError::Malformed(
                "unknown Replication checkpoint flags",
            ));
        }
        let shard_incarnation = r.u64()?;
        let mut entry = || -> Result<EntryId, FormatError> {
            Ok(EntryId {
                primary_term: r.u64()?,
                index: r.u64()?,
            })
        };
        let applied = entry()?;
        let (seq, logical_time_ms, expired) = (r.u64()?, r.u64()?, r.u64()?);
        let policy_version = r.u32()?;
        let membership_entry = EntryId {
            primary_term: r.u64()?,
            index: r.u64()?,
        };
        let len = r.u32()? as usize;
        let encoded = r.bytes(len)?.to_vec();
        r.finish()?;
        let present = |flag| flags & flag != 0;
        Ok(Self {
            shard_incarnation,
            entry: present(ENTRY).then_some(applied),
            seq,
            logical_time_ms,
            op_ids_expired_through_ms: present(EXPIRED).then_some(expired),
            policy_version,
            membership: present(MEMBERSHIP).then_some(MembershipRecord {
                entry: membership_entry,
                encoded,
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> ReplicationCheckpoint {
        ReplicationCheckpoint {
            shard_incarnation: 3,
            entry: Some(EntryId {
                primary_term: 4,
                index: 102,
            }),
            seq: 1037,
            logical_time_ms: 1_700_000_000_000,
            op_ids_expired_through_ms: Some(1_699_996_400_000),
            policy_version: 1,
            membership: Some(MembershipRecord {
                entry: EntryId {
                    primary_term: 4,
                    index: 101,
                },
                encoded: b"three Data Replicas".to_vec(),
            }),
        }
    }

    #[test]
    fn a_checkpoint_decodes_to_itself_with_or_without_each_optional_field() {
        let full = sample();
        let empty = ReplicationCheckpoint::default();
        let no_membership = ReplicationCheckpoint {
            membership: None,
            ..sample()
        };
        for c in [full, empty, no_membership] {
            assert_eq!(ReplicationCheckpoint::decode(&c.encode()).unwrap(), c);
        }
    }

    /// A version this build does not know is refused, not read, and so is version 1, whose
    /// retention period this version's slot would read as an expiry time; so is a flipped bit
    /// anywhere, and a Replication checkpoint cut short.
    #[test]
    fn another_version_a_damaged_byte_or_a_short_checkpoint_is_refused() {
        let bytes = sample().encode();
        for version in [1, 3] {
            let mut other = bytes.clone();
            other[0] = version;
            assert_eq!(
                ReplicationCheckpoint::decode(&other),
                Err(FormatError::UnsupportedVersion(version.into()))
            );
        }
        for at in 2..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[at] ^= 0x10;
            assert!(
                ReplicationCheckpoint::decode(&damaged).is_err(),
                "a flipped bit at byte {at} decodes"
            );
        }
        for len in 0..bytes.len() {
            assert!(ReplicationCheckpoint::decode(&bytes[..len]).is_err());
        }
    }
}
