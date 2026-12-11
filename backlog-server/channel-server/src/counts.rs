//! Partition counters: per state, per tier and per listing bucket.
//!
//! A [`Counts`] is what a partition generation's channel block stores
//! and what the store sums to answer `COUNTS`. The three parts are:
//!
//! - [`by_state`][Counts::by_state]: records per [`State`], indexed by
//!   `State as usize`;
//! - [`due_by_tier`][Counts::due_by_tier]: records that are
//!   `scheduled` and have `HAS_NEXT_DUE`, per tier. The vector grows
//!   on demand; a tier beyond its end is treated as zero;
//! - [`listing`][Counts::listing]: records per
//!   [`listing_bucket`], i.e. the `scheduled` ones only.
//!
//! [`add`][Counts::add] and [`sub`][Counts::sub] are exact inverses for
//! one record (all counts saturate at zero, so subtracting a record
//! that was never added cannot wrap), which lets the store apply a
//! record change as `sub(old)` / `add(new)`.
//!
//! ## Encoding
//!
//! [`Counts::encode`] writes a versioned, little-endian block:
//!
//! - a version byte (`1`);
//! - fourteen `u64` state counts;
//! - a `u32` tier count followed by that many `u64` counts;
//! - a `u32` bucket count followed by
//!   `(tier u8, listing status u8, count u64)` triples.
//!
//! Buckets are written in `BTreeMap` order, so the encoding is
//! deterministic.

use std::collections::BTreeMap;

use crate::record::{Flags, ListingStatus, Record, State, listing_bucket};

/// Version byte of the [`Counts::encode`] format.
pub const FORMAT_VERSION: u8 = 1;

/// Number of [`State`] variants, the length of [`Counts::by_state`].
pub const STATE_COUNT: usize = 14;

/// Distinct listing statuses, the second component of a bucket key.
const LISTING_STATUSES: usize = 4;
/// A tier is a `u8`, so this bounds both vector lengths.
const MAX_TIERS: usize = 256;

/// Why an encoded [`Counts`] block could not be read.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CountsError {
    /// The block was written by a newer format.
    #[error("unsupported counts version {0}")]
    Version(u8),
    /// The block is truncated, inconsistent or has trailing bytes.
    #[error("corrupt counts block: {0}")]
    Corrupt(&'static str),
}

/// Per-partition record counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Counts {
    /// Records per state, indexed by `State as usize`.
    pub by_state: [u64; STATE_COUNT],
    /// `scheduled` records with `HAS_NEXT_DUE`, per tier.
    pub due_by_tier: Vec<u64>,
    /// Records per `(tier, listing status)` bucket.
    pub listing: BTreeMap<(u8, ListingStatus), u64>,
}

impl Counts {
    /// Count one record.
    pub fn add(&mut self, rec: &Record) {
        self.by_state[rec.state as usize] += 1;
        if due(rec) {
            *self.due_slot(rec.tier) += 1;
        }
        if let Some(bucket) = listing_bucket(rec) {
            *self.listing.entry(bucket).or_insert(0) += 1;
        }
    }

    /// Uncount one record. Every part saturates at zero, a listing
    /// bucket that reaches zero is dropped and trailing zero tiers
    /// are trimmed, so `sub` after `add` restores the previous value
    /// exactly.
    pub fn sub(&mut self, rec: &Record) {
        let slot: &mut u64 = &mut self.by_state[rec.state as usize];
        *slot = slot.saturating_sub(1);
        if due(rec) {
            if let Some(slot) = self.due_by_tier.get_mut(usize::from(rec.tier))
            {
                *slot = slot.saturating_sub(1);
            }
            // Keep the vector canonical so `sub` exactly undoes the
            // growth `add` performed.
            while self.due_by_tier.last() == Some(&0) {
                self.due_by_tier.pop();
            }
        }
        if let Some(bucket) = listing_bucket(rec) {
            let empty: bool = match self.listing.get_mut(&bucket) {
                Some(count) => {
                    *count = count.saturating_sub(1);
                    *count == 0
                }
                None => false,
            };
            if empty {
                self.listing.remove(&bucket);
            }
        }
    }

    /// Add every counter of `other` to `self`.
    pub fn merge(&mut self, other: &Counts) {
        for (mine, theirs) in self.by_state.iter_mut().zip(other.by_state) {
            *mine += theirs;
        }
        if other.due_by_tier.len() > self.due_by_tier.len() {
            self.due_by_tier.resize(other.due_by_tier.len(), 0);
        }
        for (mine, theirs) in
            self.due_by_tier.iter_mut().zip(&other.due_by_tier)
        {
            *mine += theirs;
        }
        for (&bucket, &count) in &other.listing {
            *self.listing.entry(bucket).or_insert(0) += count;
        }
    }

    /// Encode into the versioned block format described in the module
    /// docs.
    pub fn encode(&self) -> Vec<u8> {
        let mut out: Vec<u8> = Vec::new();
        out.push(FORMAT_VERSION);
        for count in self.by_state {
            out.extend_from_slice(&count.to_le_bytes());
        }
        let tiers: u32 = u32::try_from(self.due_by_tier.len())
            .expect("a partition has at most 256 tiers");
        out.extend_from_slice(&tiers.to_le_bytes());
        for count in &self.due_by_tier {
            out.extend_from_slice(&count.to_le_bytes());
        }
        let buckets: u32 = u32::try_from(self.listing.len())
            .expect("a partition has at most 256 tiers");
        out.extend_from_slice(&buckets.to_le_bytes());
        for (&(tier, status), &count) in &self.listing {
            out.push(tier);
            out.push(status as u8);
            out.extend_from_slice(&count.to_le_bytes());
        }
        out
    }

    /// Decode the versioned block format. Rejects an unknown version,
    /// truncation, an unknown listing status and trailing bytes.
    pub fn decode(bytes: &[u8]) -> Result<Counts, CountsError> {
        let mut cursor: Cursor<'_> = Cursor::new(bytes);
        let version: u8 = cursor.u8()?;
        if version != FORMAT_VERSION {
            return Err(CountsError::Version(version));
        }
        let mut by_state: [u64; STATE_COUNT] = [0; STATE_COUNT];
        for slot in &mut by_state {
            *slot = cursor.u64()?;
        }
        let tiers: usize = cursor.u32()? as usize;
        if tiers > MAX_TIERS {
            return Err(CountsError::Corrupt("too many tiers"));
        }
        let mut due_by_tier: Vec<u64> = Vec::with_capacity(tiers);
        for _ in 0..tiers {
            due_by_tier.push(cursor.u64()?);
        }
        let buckets: usize = cursor.u32()? as usize;
        if buckets > MAX_TIERS * LISTING_STATUSES {
            return Err(CountsError::Corrupt("too many listing buckets"));
        }
        let mut listing: BTreeMap<(u8, ListingStatus), u64> = BTreeMap::new();
        for _ in 0..buckets {
            let tier: u8 = cursor.u8()?;
            let status: ListingStatus = match cursor.u8()? {
                0 => ListingStatus::Complete,
                1 => ListingStatus::Partial,
                2 => ListingStatus::PreTracking,
                3 => ListingStatus::NeverScraped,
                _ => {
                    return Err(CountsError::Corrupt("unknown listing status"));
                }
            };
            let count: u64 = cursor.u64()?;
            listing.insert((tier, status), count);
        }
        if cursor.pos != bytes.len() {
            return Err(CountsError::Corrupt("trailing bytes"));
        }
        Ok(Counts {
            by_state,
            due_by_tier,
            listing,
        })
    }

    /// The tier slot, extended with zeros when `tier` is beyond the
    /// current end.
    fn due_slot(&mut self, tier: u8) -> &mut u64 {
        let index: usize = usize::from(tier);
        if self.due_by_tier.len() <= index {
            self.due_by_tier.resize(index + 1, 0);
        }
        &mut self.due_by_tier[index]
    }
}

/// Whether the record counts as due in its tier.
fn due(rec: &Record) -> bool {
    rec.state == State::Scheduled && rec.flags.contains(Flags::HAS_NEXT_DUE)
}

/// A bounds-checked reader over an encoded block.
struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Cursor<'a> {
        Cursor { bytes, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], CountsError> {
        let end: usize = self
            .pos
            .checked_add(n)
            .filter(|end| *end <= self.bytes.len())
            .ok_or(CountsError::Corrupt("truncated block"))?;
        let slice: &'a [u8] = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, CountsError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, CountsError> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .expect("take(4) returns four bytes");
        Ok(u32::from_le_bytes(bytes))
    }

    fn u64(&mut self) -> Result<u64, CountsError> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .expect("take(8) returns eight bytes");
        Ok(u64::from_le_bytes(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::Opt32;

    fn scheduled(tier: u8, next_due: u32) -> Record {
        let mut flags: Flags = Flags::default();
        flags.insert(Flags::HAS_NEXT_DUE);
        Record {
            state: State::Scheduled,
            tier,
            next_due,
            flags,
            ..Record::default()
        }
    }

    #[test]
    fn counts_add_sub_inverse() {
        let records: Vec<Record> = vec![
            scheduled(0, 10),
            scheduled(3, 20),
            Record {
                state: State::NotFound,
                ..Record::default()
            },
            Record {
                state: State::Scheduled,
                tier: 2,
                ..Record::default()
            },
            Record {
                state: State::Scheduled,
                tier: 1,
                successful_scrapes: 2,
                ..Record::default()
            },
        ];
        for rec in &records {
            let mut counts: Counts = Counts::default();
            let before: Counts = counts.clone();
            counts.add(rec);
            assert_ne!(counts, before, "add changed nothing");
            counts.sub(rec);
            assert_eq!(counts, before, "add then sub changed the counts");
        }

        // A populated counter, not just the empty one.
        let mut counts: Counts = Counts::default();
        for rec in &records {
            counts.add(rec);
        }
        let before: Counts = counts.clone();
        counts.add(&records[0]);
        counts.sub(&records[0]);
        assert_eq!(counts, before);

        // Subtracting a record that was never added saturates at zero
        // and leaves no listing bucket behind.
        let mut counts: Counts = Counts::default();
        counts.sub(&records[0]);
        assert_eq!(counts, Counts::default());
        assert!(counts.listing.is_empty());
        assert!(counts.due_by_tier.is_empty());
        counts.sub(&records[0]);
        assert_eq!(counts, Counts::default());
    }

    #[test]
    fn due_by_tier_grows_with_zeros() {
        let mut counts: Counts = Counts::default();
        counts.add(&scheduled(3, 1));
        assert_eq!(counts.due_by_tier, vec![0, 0, 0, 1]);
        counts.sub(&scheduled(3, 1));
        assert!(counts.due_by_tier.is_empty());
    }

    #[test]
    fn merge_adds_every_part() {
        let mut left: Counts = Counts::default();
        left.add(&scheduled(0, 1));
        left.add(&scheduled(4, 2));
        let mut right: Counts = Counts::default();
        right.add(&scheduled(4, 3));
        right.add(&Record {
            state: State::LowSubs,
            ..Record::default()
        });
        let mut merged: Counts = left.clone();
        merged.merge(&right);
        assert_eq!(merged.by_state[State::Scheduled as usize], 3);
        assert_eq!(merged.by_state[State::LowSubs as usize], 1);
        assert_eq!(merged.due_by_tier, vec![1, 0, 0, 0, 2]);
        assert_eq!(
            merged.listing.get(&(4, ListingStatus::NeverScraped)),
            Some(&2)
        );
    }

    #[test]
    fn encode_decode_roundtrip() {
        let mut counts: Counts = Counts::default();
        counts.add(&scheduled(0, 1));
        counts.add(&scheduled(2, 2));
        let mut partial: Record = scheduled(2, 3);
        partial.flags.insert(Flags::PROGRESS_TRACKED);
        partial.successful_scrapes = 1;
        partial.meta_subs = Opt32::from_option(Some(5));
        counts.add(&partial);
        counts.add(&Record {
            state: State::Moved,
            ..Record::default()
        });
        let encoded: Vec<u8> = counts.encode();
        assert_eq!(encoded[0], FORMAT_VERSION);
        assert_eq!(Counts::decode(&encoded).unwrap(), counts);
        assert_eq!(Counts::decode(&encoded).unwrap().encode(), encoded);

        let empty: Counts = Counts::default();
        assert_eq!(Counts::decode(&empty.encode()).unwrap(), empty);
    }

    #[test]
    fn decode_rejects_bad_blocks() {
        assert_eq!(
            Counts::decode(&[]),
            Err(CountsError::Corrupt("truncated block"))
        );
        assert_eq!(Counts::decode(&[2]), Err(CountsError::Version(2)));
        let mut encoded: Vec<u8> = Counts::default().encode();
        encoded.push(0);
        assert_eq!(
            Counts::decode(&encoded),
            Err(CountsError::Corrupt("trailing bytes"))
        );
    }
}
