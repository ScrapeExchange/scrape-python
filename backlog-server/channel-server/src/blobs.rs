//! Per-channel blob fields, the variable part of a channel's state.
//!
//! Only channels with [`Flags::HAS_BLOBS`][crate::record::Flags] have a
//! blob entry. Every field has a byte cap from the design's blob table:
//!
//! - [`BlobField::ListingResume`]: 48 KiB, over the cap is rejected
//!   with [`BlobError::TooLarge`] (the client drops the resume point
//!   and logs; the enumeration restarts, as it would without it);
//! - [`BlobField::ChannelTitle`], [`BlobField::Name`]: 256 B,
//!   truncated;
//! - [`BlobField::Handle`], [`BlobField::ChannelHandle`]: 128 B,
//!   truncated;
//! - [`BlobField::RedirectedTo`], [`BlobField::MovedTo`]: must parse as
//!   a [`ChannelId`], else [`BlobError::NotChannelId`];
//! - [`BlobField::Note`], [`BlobField::LastError`],
//!   [`BlobField::LastPartialError`]: 512 B, truncated;
//! - [`BlobField::SourceLabel`]: 256 B, truncated.
//!
//! Truncation is in bytes and always lands on a UTF-8 character
//! boundary, so a multi-byte character is never split.
//!
//! [`SourceLabel`][BlobField::SourceLabel] holds the original source
//! label when the record's source is `Source::Other` (open-ended labels
//! such as `3rdparty:kaggle:<slug>` or a custom `DISCOVER_SOURCE`); the
//! read view returns this label for `source` instead of `other`, and it
//! is cleared when the source is set to a fixed label.
//!
//! ## Encoding
//!
//! The encoding is compact and versioned: a leading format byte, then
//! for every present field its id (`u8`), its length (`u32` little
//! endian) and its UTF-8 bytes. Fields are written in [`BlobField`]
//! order, so the encoding is deterministic. Version 1 used a `u16`
//! length, which capped every field at 64 KiB and could not hold the
//! continuation token of a channel with more than half a million
//! videos; version 2 is still read from and written as version 2,
//! while version 1 values from an older store keep decoding.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::id::ChannelId;

/// Format version of the blob encoding, the first byte of [`Blobs::encode`].
pub const FORMAT_VERSION: u8 = 2;
/// Version 1 wrote `u16` field lengths; only :func:`Blobs::decode`
/// still knows it, so an older store keeps opening.
const FORMAT_VERSION_U16: u8 = 1;

/// Cap of [`BlobField::ListingResume`] in bytes; larger values are
/// rejected. A channel's continuation token grows by roughly 3.3 bytes
/// per page, and a page holds 30 videos (both measured against a real
/// deep channel), so a million-video channel needs a token near
/// 110 KiB and a five-million-video one near 550 KiB. 1 MiB covers
/// more than nine million videos, and only a handful of channels ever
/// reach it.
const LISTING_RESUME_CAP: usize = 1024 * 1024;
/// Cap of [`BlobField::ChannelTitle`] and [`BlobField::Name`] in bytes.
const TITLE_CAP: usize = 256;
/// Cap of [`BlobField::Handle`] and [`BlobField::ChannelHandle`] in bytes.
const HANDLE_CAP: usize = 128;
/// Cap of the free-text fields in bytes.
const TEXT_CAP: usize = 512;
/// Cap of [`BlobField::SourceLabel`] in bytes.
const SOURCE_LABEL_CAP: usize = 256;

/// One field of a channel's blob entry. The variant order is the
/// encoding order; do not reorder it without bumping [`FORMAT_VERSION`].
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BlobField {
    ListingResume = 0,
    ChannelTitle = 1,
    Name = 2,
    Handle = 3,
    ChannelHandle = 4,
    RedirectedTo = 5,
    MovedTo = 6,
    Note = 7,
    LastError = 8,
    LastPartialError = 9,
    SourceLabel = 10,
}

impl BlobField {
    /// Every field, in encoding order.
    pub const ALL: [BlobField; 11] = [
        BlobField::ListingResume,
        BlobField::ChannelTitle,
        BlobField::Name,
        BlobField::Handle,
        BlobField::ChannelHandle,
        BlobField::RedirectedTo,
        BlobField::MovedTo,
        BlobField::Note,
        BlobField::LastError,
        BlobField::LastPartialError,
        BlobField::SourceLabel,
    ];

    /// The field for its Python wire name. [`BlobField::SourceLabel`]
    /// is the wire name `source`.
    pub fn from_name(name: &str) -> Option<BlobField> {
        Some(match name {
            "listing_resume" => BlobField::ListingResume,
            "channel_title" => BlobField::ChannelTitle,
            "name" => BlobField::Name,
            "handle" => BlobField::Handle,
            "channel_handle" => BlobField::ChannelHandle,
            "redirected_to" => BlobField::RedirectedTo,
            "moved_to" => BlobField::MovedTo,
            "note" => BlobField::Note,
            "last_error" => BlobField::LastError,
            "last_partial_error" => BlobField::LastPartialError,
            "source" => BlobField::SourceLabel,
            _ => return None,
        })
    }

    /// The Python wire name.
    pub fn name(self) -> &'static str {
        match self {
            BlobField::ListingResume => "listing_resume",
            BlobField::ChannelTitle => "channel_title",
            BlobField::Name => "name",
            BlobField::Handle => "handle",
            BlobField::ChannelHandle => "channel_handle",
            BlobField::RedirectedTo => "redirected_to",
            BlobField::MovedTo => "moved_to",
            BlobField::Note => "note",
            BlobField::LastError => "last_error",
            BlobField::LastPartialError => "last_partial_error",
            BlobField::SourceLabel => "source",
        }
    }

    /// The field's byte cap.
    fn cap(self) -> usize {
        match self {
            BlobField::ListingResume => LISTING_RESUME_CAP,
            BlobField::ChannelTitle | BlobField::Name => TITLE_CAP,
            BlobField::Handle | BlobField::ChannelHandle => HANDLE_CAP,
            BlobField::RedirectedTo | BlobField::MovedTo => 24,
            BlobField::Note
            | BlobField::LastError
            | BlobField::LastPartialError => TEXT_CAP,
            BlobField::SourceLabel => SOURCE_LABEL_CAP,
        }
    }

    /// Whether the field holds a channel ID instead of free text.
    fn is_channel_id(self) -> bool {
        matches!(self, BlobField::RedirectedTo | BlobField::MovedTo)
    }

    /// The field for its encoded id.
    fn from_id(id: u8) -> Option<BlobField> {
        BlobField::ALL
            .iter()
            .copied()
            .find(|field| *field as u8 == id)
    }
}

/// Why a blob value was rejected or an encoded blob could not be read.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum BlobError {
    /// The value is over the field's cap and the field rejects
    /// oversized values instead of truncating them.
    #[error("blob too large: {field:?} is {len} bytes")]
    TooLarge { field: BlobField, len: usize },
    /// The value must be a channel ID but is not one.
    #[error("not a channel ID: {0:?}")]
    NotChannelId(String),
    /// The encoded blob is malformed: unknown field, truncation or
    /// invalid UTF-8.
    #[error("corrupt blob: {0}")]
    Corrupt(String),
}

/// The variable fields of one channel, ordered by [`BlobField`].
///
/// The field map and every value are shared: a clone copies no
/// payload, it only bumps a refcount. [`Blobs::set`] and
/// [`Blobs::remove`] copy the small field map and its value pointers
/// with [`Arc::make_mut`], never an untouched payload such as a 1 MiB
/// `listing_resume`. An entry with no fields is `None`, so the common
/// empty case allocates nothing; `set`, `remove` and [`Blobs::decode`]
/// never leave an empty map behind, which keeps the derived
/// `PartialEq` comparing by contents.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Blobs(Option<Arc<BTreeMap<BlobField, Arc<str>>>>);

impl Blobs {
    /// An empty blob entry.
    pub fn new() -> Blobs {
        Blobs(None)
    }

    /// The field map for writing. It is created on first use and the
    /// caller inserts a field immediately, so `Some(empty)` never
    /// escapes.
    fn map_mut(&mut self) -> &mut BTreeMap<BlobField, Arc<str>> {
        let map: &mut Arc<BTreeMap<BlobField, Arc<str>>> =
            self.0.get_or_insert_with(|| Arc::new(BTreeMap::new()));
        Arc::make_mut(map)
    }

    /// Set one field, applying its cap. An empty value removes the
    /// field. Fields that truncate do so on a UTF-8 character
    /// boundary; [`BlobField::ListingResume`] rejects oversized values
    /// and the channel-ID fields reject values that do not parse.
    pub fn set(
        &mut self,
        field: BlobField,
        value: &str,
    ) -> Result<(), BlobError> {
        validate(field, value)?;
        if value.is_empty() {
            self.remove(field);
            return Ok(());
        }
        let stored: Arc<str> = if field.is_channel_id() {
            let id: ChannelId = ChannelId::parse(value)
                .expect("validate accepted a channel ID");
            Arc::from(id.to_string())
        } else {
            Arc::from(truncate_utf8(value, field.cap()))
        };
        self.map_mut().insert(field, stored);
        Ok(())
    }

    /// One field's value, or `None` when it is absent.
    pub fn get(&self, field: BlobField) -> Option<&str> {
        self.0.as_ref()?.get(&field).map(|value| &**value)
    }

    /// Remove one field, if present.
    pub fn remove(&mut self, field: BlobField) {
        let Some(map) = self.0.as_mut() else {
            return;
        };
        let map: &mut BTreeMap<BlobField, Arc<str>> = Arc::make_mut(map);
        map.remove(&field);
        if map.is_empty() {
            self.0 = None;
        }
    }

    /// Whether the entry holds no fields.
    pub fn is_empty(&self) -> bool {
        self.0.as_ref().is_none_or(|map| map.is_empty())
    }

    /// The number of fields set.
    pub fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |map| map.len())
    }

    /// The length [`Blobs::encode`] would return, without allocating.
    pub fn encoded_len(&self) -> usize {
        let mut len: usize = 1;
        if let Some(map) = &self.0 {
            for value in map.values() {
                // Field id (`u8`) plus the length (`u32`).
                len += 1 + 4 + value.len();
            }
        }
        len
    }

    /// Encode into the versioned byte format described in the module
    /// docs. Fields are written in [`BlobField`] order.
    pub fn encode(&self) -> Vec<u8> {
        let mut out: Vec<u8> = Vec::with_capacity(self.encoded_len());
        out.push(FORMAT_VERSION);
        if let Some(map) = &self.0 {
            for (field, value) in map.iter() {
                out.push(*field as u8);
                let len: u32 = u32::try_from(value.len())
                    .expect("blob values are capped far below u32::MAX");
                out.extend_from_slice(&len.to_le_bytes());
                out.extend_from_slice(value.as_bytes());
            }
        }
        out
    }

    /// Decode the versioned byte format. Rejects an unknown format
    /// byte, unknown field ids, truncated input and invalid UTF-8;
    /// never panics.
    pub fn decode(bytes: &[u8]) -> Result<Blobs, BlobError> {
        let mut rest: &[u8] = bytes;
        let Some(&version) = rest.first() else {
            return Err(BlobError::Corrupt("empty input".to_string()));
        };
        if version != FORMAT_VERSION && version != FORMAT_VERSION_U16 {
            return Err(BlobError::Corrupt(format!(
                "unknown format version {version}"
            )));
        }
        // Version 1 wrote a `u16` length; version 2 writes a `u32`.
        let header: usize = if version == FORMAT_VERSION_U16 { 3 } else { 5 };
        rest = &rest[1..];
        let mut fields: BTreeMap<BlobField, Arc<str>> = BTreeMap::new();
        while !rest.is_empty() {
            if rest.len() < header {
                return Err(BlobError::Corrupt(
                    "truncated field header".to_string(),
                ));
            }
            let id: u8 = rest[0];
            let len: usize = if version == FORMAT_VERSION_U16 {
                usize::from(u16::from_le_bytes([rest[1], rest[2]]))
            } else {
                usize::try_from(u32::from_le_bytes([
                    rest[1], rest[2], rest[3], rest[4],
                ]))
                .unwrap_or(usize::MAX)
            };
            rest = &rest[header..];
            if rest.len() < len {
                return Err(BlobError::Corrupt(format!(
                    "field {id} needs {len} bytes, {} left",
                    rest.len()
                )));
            }
            if len == 0 {
                return Err(BlobError::Corrupt(format!(
                    "field {id} has no value"
                )));
            }
            let Some(field) = BlobField::from_id(id) else {
                return Err(BlobError::Corrupt(format!(
                    "unknown field id {id}"
                )));
            };
            if fields.contains_key(&field) {
                return Err(BlobError::Corrupt(format!(
                    "duplicate field id {id}"
                )));
            }
            let value: &str =
                std::str::from_utf8(&rest[..len]).map_err(|err| {
                    BlobError::Corrupt(format!("invalid UTF-8: {err}"))
                })?;
            fields.insert(field, Arc::from(value));
            rest = &rest[len..];
        }
        if fields.is_empty() {
            return Ok(Blobs::new());
        }
        Ok(Blobs(Some(Arc::new(fields))))
    }
}

/// Check one field's value exactly as [`Blobs::set`] would, without
/// building or copying anything; `set` calls this so the cap and
/// format rules have one source.
pub fn validate(field: BlobField, value: &str) -> Result<(), BlobError> {
    if value.is_empty() {
        return Ok(());
    }
    if field.is_channel_id() {
        ChannelId::parse(value)
            .map_err(|_| BlobError::NotChannelId(value.to_string()))?;
        return Ok(());
    }
    let cap: usize = field.cap();
    if value.len() <= cap {
        return Ok(());
    }
    if field == BlobField::ListingResume {
        return Err(BlobError::TooLarge {
            field,
            len: value.len(),
        });
    }
    Ok(())
}

/// The longest prefix of `value` that is at most `cap` bytes and ends
/// on a UTF-8 character boundary.
fn truncate_utf8(value: &str, cap: usize) -> &str {
    if value.len() <= cap {
        return value;
    }
    let mut end: usize = cap;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record;

    const CHANNEL_A: &str = "UCIDDTKpFprPwQ36bbhYbSvw";
    const CHANNEL_B: &str = "UC6SOIzIoYSUqawUdE2MPMzA";

    #[test]
    fn listing_resume_over_cap_rejected() {
        let mut blobs: Blobs = Blobs::new();
        let value: String = "x".repeat(1024 * 1024 + 1);
        let err: BlobError = blobs
            .set(BlobField::ListingResume, &value)
            .expect_err("over the cap accepted");
        assert_eq!(
            err,
            BlobError::TooLarge {
                field: BlobField::ListingResume,
                len: 1024 * 1024 + 1,
            }
        );
        assert_eq!(blobs.get(BlobField::ListingResume), None);
        assert!(blobs.is_empty());
    }

    #[test]
    fn listing_resume_at_cap_accepted() {
        let mut blobs: Blobs = Blobs::new();
        let value: String = "x".repeat(1024 * 1024);
        blobs.set(BlobField::ListingResume, &value).unwrap();
        assert_eq!(blobs.get(BlobField::ListingResume), Some(&*value));
    }

    #[test]
    fn title_truncated_on_char_boundary() {
        let mut blobs: Blobs = Blobs::new();
        let value: String = "নমস্কার🙂".repeat(300 / "নমস্কার🙂".len() + 1);
        assert!(value.len() > 256);
        blobs.set(BlobField::ChannelTitle, &value).unwrap();
        let stored: &str = blobs.get(BlobField::ChannelTitle).unwrap();
        assert!(stored.len() <= 256, "{} bytes", stored.len());
        // Valid UTF-8 by construction of `&str`; it must also be a
        // prefix of the input, cut only at a character boundary.
        assert!(value.starts_with(stored));
        assert!(!stored.is_empty());
    }

    #[test]
    fn handle_truncated_at_128() {
        let mut blobs: Blobs = Blobs::new();
        let value: String = "a".repeat(200);
        blobs.set(BlobField::Handle, &value).unwrap();
        assert_eq!(
            blobs.get(BlobField::Handle).unwrap().len(),
            128,
            "handle not truncated to 128 bytes"
        );
    }

    #[test]
    fn note_truncated_at_512_on_char_boundary() {
        let mut blobs: Blobs = Blobs::new();
        // 4-byte characters, so 512 is a boundary but 511 would not be.
        let value: String = "🙂".repeat(200);
        blobs.set(BlobField::Note, &value).unwrap();
        let stored: &str = blobs.get(BlobField::Note).unwrap();
        assert_eq!(stored.len(), 512);
        assert_eq!(stored.chars().count(), 128);

        // 3-byte characters: 512 is not a boundary, so the cap lands
        // on the previous character (510 bytes).
        let mut blobs: Blobs = Blobs::new();
        let value: String = "ন".repeat(200);
        blobs.set(BlobField::LastError, &value).unwrap();
        let stored: &str = blobs.get(BlobField::LastError).unwrap();
        assert_eq!(stored.len(), 510);
        assert!(value.starts_with(stored));
    }

    #[test]
    fn source_label_truncated_at_256() {
        let mut blobs: Blobs = Blobs::new();
        let value: String = format!("3rdparty:kaggle:{}", "স".repeat(100));
        assert!(value.len() > 256);
        blobs.set(BlobField::SourceLabel, &value).unwrap();
        let stored: &str = blobs.get(BlobField::SourceLabel).unwrap();
        assert!(stored.len() <= 256, "{} bytes", stored.len());
        assert!(value.starts_with(stored));
    }

    #[test]
    fn moved_to_must_be_channel_id() {
        let mut blobs: Blobs = Blobs::new();
        let err: BlobError = blobs
            .set(BlobField::MovedTo, "not-a-channel-id")
            .expect_err("bad id accepted");
        assert_eq!(
            err,
            BlobError::NotChannelId("not-a-channel-id".to_string())
        );
        assert_eq!(blobs.get(BlobField::MovedTo), None);
        blobs.set(BlobField::MovedTo, CHANNEL_A).unwrap();
        assert_eq!(blobs.get(BlobField::MovedTo), Some(CHANNEL_A));
    }

    #[test]
    fn redirected_to_must_be_channel_id() {
        let mut blobs: Blobs = Blobs::new();
        let err: BlobError = blobs
            .set(BlobField::RedirectedTo, "UCshort")
            .expect_err("bad id accepted");
        assert!(matches!(err, BlobError::NotChannelId(_)), "{err:?}");
        blobs.set(BlobField::RedirectedTo, CHANNEL_B).unwrap();
        assert_eq!(blobs.get(BlobField::RedirectedTo), Some(CHANNEL_B));
    }

    #[test]
    fn encode_decode_roundtrip() {
        let mut blobs: Blobs = Blobs::new();
        blobs
            .set(BlobField::ListingResume, "{\"videos\":\"x\"}")
            .unwrap();
        blobs.set(BlobField::ChannelTitle, "A channel").unwrap();
        blobs.set(BlobField::Name, "a-channel").unwrap();
        blobs.set(BlobField::Handle, "@a_channel").unwrap();
        blobs.set(BlobField::ChannelHandle, "@other").unwrap();
        blobs.set(BlobField::RedirectedTo, CHANNEL_A).unwrap();
        blobs.set(BlobField::MovedTo, CHANNEL_B).unwrap();
        blobs.set(BlobField::Note, "a note").unwrap();
        blobs.set(BlobField::LastError, "boom").unwrap();
        blobs.set(BlobField::LastPartialError, "partial").unwrap();
        blobs
            .set(BlobField::SourceLabel, "3rdparty:kaggle:slug")
            .unwrap();

        let encoded: Vec<u8> = blobs.encode();
        assert_eq!(encoded[0], FORMAT_VERSION);
        let decoded: Blobs = Blobs::decode(&encoded).unwrap();
        assert_eq!(decoded, blobs);

        // Deterministic: encoding again gives the same bytes.
        assert_eq!(decoded.encode(), encoded);

        // Empty entries round-trip too.
        let empty: Blobs = Blobs::new();
        assert_eq!(Blobs::decode(&empty.encode()).unwrap(), empty);
    }

    /// A value written by the `u16`-length format keeps decoding.
    #[test]
    fn version_one_values_still_decode() {
        let case: Vec<u8> = vec![
            FORMAT_VERSION_U16, 0, 6, 0, b'r', b'e', b's', b'u', b'm', b'e',
            7, 4, 0, b'n', b'o', b't', b'e',
        ];
        let blobs: Blobs = Blobs::decode(&case).expect("version 1 rejected");
        assert_eq!(blobs.get(BlobField::ListingResume), Some("resume"));
        assert_eq!(blobs.get(BlobField::Note), Some("note"));
    }

    #[test]
    fn encoding_is_in_field_order() {
        let mut blobs: Blobs = Blobs::new();
        blobs.set(BlobField::SourceLabel, "src").unwrap();
        blobs.set(BlobField::ListingResume, "resume").unwrap();
        blobs.set(BlobField::Note, "note").unwrap();
        let encoded: Vec<u8> = blobs.encode();
        let ids: Vec<u8> = {
            let mut rest: &[u8] = &encoded[1..];
            let mut ids: Vec<u8> = Vec::new();
            while !rest.is_empty() {
                ids.push(rest[0]);
                let len: usize = usize::try_from(u32::from_le_bytes([
                    rest[1], rest[2], rest[3], rest[4],
                ]))
                .unwrap();
                rest = &rest[5 + len..];
            }
            ids
        };
        assert_eq!(
            ids,
            vec![
                BlobField::ListingResume as u8,
                BlobField::Note as u8,
                BlobField::SourceLabel as u8,
            ]
        );
    }

    #[test]
    fn empty_value_removes_field() {
        let mut blobs: Blobs = Blobs::new();
        assert!(blobs.is_empty());
        blobs.set(BlobField::Note, "hello").unwrap();
        assert!(!blobs.is_empty());
        assert_eq!(blobs.get(BlobField::Note), Some("hello"));
        blobs.set(BlobField::Note, "").unwrap();
        assert_eq!(blobs.get(BlobField::Note), None);
        assert!(blobs.is_empty());

        blobs.set(BlobField::Handle, "@h").unwrap();
        blobs.remove(BlobField::Handle);
        assert!(blobs.is_empty());

        // Removing an absent field is not an error.
        blobs.remove(BlobField::Name);
        assert!(blobs.is_empty());
    }

    #[test]
    fn decode_rejects_garbage() {
        let cases: Vec<Vec<u8>> = vec![
            Vec::new(),
            vec![0],
            vec![7],
            vec![FORMAT_VERSION, 0],
            vec![FORMAT_VERSION, 0, 1],
            // Unknown field id 200.
            vec![FORMAT_VERSION, 200, 1, 0, 0, 0, b'x'],
            // Length says 5, only one byte follows.
            vec![FORMAT_VERSION, 0, 5, 0, 0, 0, b'x'],
            // Invalid UTF-8.
            vec![FORMAT_VERSION, 0, 1, 0, 0, 0, 0xFF],
            // Duplicate field id.
            vec![
                FORMAT_VERSION, 0, 1, 0, 0, 0, b'a', 0, 1, 0, 0, 0, b'b',
            ],
            // A version 2 length far beyond the input.
            vec![FORMAT_VERSION, 0, 0xFF, 0xFF, 0xFF, 0x7F, b'x'],
        ];
        for case in cases {
            let err: BlobError =
                Blobs::decode(&case).expect_err("garbage decoded");
            assert!(matches!(err, BlobError::Corrupt(_)), "{err:?}");
        }

        // Every truncation of a one-field encoding after the format
        // byte is corrupt.
        let mut blobs: Blobs = Blobs::new();
        blobs.set(BlobField::Note, "hello").unwrap();
        let encoded: Vec<u8> = blobs.encode();
        for len in 2..encoded.len() {
            assert!(
                Blobs::decode(&encoded[..len]).is_err(),
                "prefix of {len} bytes decoded"
            );
        }

        // Random bytes with an unknown format byte never panic.
        let mut rng: fastrand::Rng = fastrand::Rng::with_seed(7);
        for _ in 0..1_000 {
            let mut bytes: Vec<u8> = vec![0xFF];
            bytes.extend((0..rng.usize(0..64)).map(|_| rng.u8(..)));
            assert!(Blobs::decode(&bytes).is_err());
        }
    }

    #[test]
    fn names_match_record_blob_fields() {
        let names: Vec<&str> =
            BlobField::ALL.iter().map(|field| field.name()).collect();
        let mut expected: Vec<&str> = record::BLOB_FIELDS.to_vec();
        expected.push("source");
        assert_eq!(names, expected);
        for field in BlobField::ALL {
            assert_eq!(BlobField::from_name(field.name()), Some(field));
        }
        assert_eq!(BlobField::from_name("no_such_field"), None);
    }

    #[test]
    fn unknown_field_names_have_no_blob_field() {
        for name in record::RESERVED_FIELDS {
            assert_eq!(BlobField::from_name(name), None, "{name}");
        }
        for name in record::DERIVED_FIELDS {
            assert_eq!(BlobField::from_name(name), None, "{name}");
        }
    }

    /// A value every field accepts, for the tests below.
    fn field_value(field: BlobField) -> &'static str {
        match field {
            BlobField::ListingResume => "resume",
            BlobField::ChannelTitle => "A channel",
            BlobField::Name => "a-channel",
            BlobField::Handle => "@a_channel",
            BlobField::ChannelHandle => "@other",
            BlobField::RedirectedTo => CHANNEL_A,
            BlobField::MovedTo => CHANNEL_B,
            BlobField::Note => "a note",
            BlobField::LastError => "boom",
            BlobField::LastPartialError => "partial",
            BlobField::SourceLabel => "3rdparty:kaggle:slug",
        }
    }

    /// Every empty spelling holds `None` and they compare equal, so
    /// an entry with no fields costs no allocation and `unwrap_or_default`
    /// clones nothing.
    #[test]
    fn empty_blobs_hold_no_map() {
        let default: Blobs = Blobs::default();
        let new: Blobs = Blobs::new();
        let mut set_then_removed: Blobs = Blobs::new();
        set_then_removed.set(BlobField::Note, "temporary").unwrap();
        set_then_removed.remove(BlobField::Note);
        let decoded: Blobs = Blobs::decode(&[FORMAT_VERSION]).unwrap();
        for blobs in [&default, &new, &set_then_removed, &decoded] {
            assert_eq!(blobs.0, None, "an empty entry holds a map");
        }
        assert_eq!(default, new);
        assert_eq!(default, set_then_removed);
        assert_eq!(default, decoded);
    }

    /// A clone shares the payload; it does not copy the 1 MiB value.
    #[test]
    fn clone_shares_the_payload() {
        let mut a: Blobs = Blobs::new();
        let big: String = "x".repeat(1024 * 1024);
        a.set(BlobField::ListingResume, &big).unwrap();
        let b: Blobs = a.clone();
        assert_eq!(a, b);
        let left: &str = a.get(BlobField::ListingResume).unwrap();
        let right: &str = b.get(BlobField::ListingResume).unwrap();
        assert_eq!(left.len(), 1024 * 1024);
        assert_eq!(left.as_ptr(), right.as_ptr(), "payload copied");
    }

    /// Setting one field copies the small field map and the value
    /// pointers, never an untouched payload.
    #[test]
    fn one_field_update_copies_no_payload() {
        let mut a: Blobs = Blobs::new();
        let big: String = "x".repeat(1024 * 1024);
        a.set(BlobField::ListingResume, &big).unwrap();
        a.set(BlobField::Note, "note").unwrap();
        let mut b: Blobs = a.clone();
        b.set(BlobField::Note, "z").unwrap();
        assert_eq!(a.get(BlobField::Note), Some("note"));
        assert_eq!(b.get(BlobField::Note), Some("z"));
        let left: &str = a.get(BlobField::ListingResume).unwrap();
        let right: &str = b.get(BlobField::ListingResume).unwrap();
        assert_eq!(left.as_ptr(), right.as_ptr(), "payload copied");
        let a_map = a.0.as_ref().unwrap();
        let b_map = b.0.as_ref().unwrap();
        assert!(!Arc::ptr_eq(a_map, b_map), "field map not copied");
    }

    #[test]
    fn encoded_len_matches_encode() {
        let mut short: Blobs = Blobs::new();
        short.set(BlobField::Note, "x").unwrap();
        let mut every: Blobs = Blobs::new();
        for field in BlobField::ALL {
            every.set(field, field_value(field)).unwrap();
        }
        let mut big: Blobs = Blobs::new();
        let value: String = "x".repeat(1024 * 1024);
        big.set(BlobField::ListingResume, &value).unwrap();
        for blobs in [Blobs::new(), short, every, big] {
            assert_eq!(blobs.encoded_len(), blobs.encode().len(), "{blobs:?}");
        }
    }

    /// `validate` accepts and rejects exactly what `set` does.
    #[test]
    fn validate_matches_set() {
        let over_cap: String = "x".repeat(1024 * 1024 + 1);
        let cases: Vec<(BlobField, String)> = vec![
            (BlobField::ListingResume, "resume".to_string()),
            (BlobField::ListingResume, over_cap),
            (BlobField::ChannelTitle, "A channel".to_string()),
            (BlobField::Note, String::new()),
            (BlobField::MovedTo, CHANNEL_A.to_string()),
            (BlobField::MovedTo, "not-a-channel-id".to_string()),
            (BlobField::RedirectedTo, CHANNEL_B.to_string()),
            (BlobField::RedirectedTo, "UCshort".to_string()),
        ];
        for (field, value) in cases {
            let validated: Result<(), BlobError> = validate(field, &value);
            let set: Result<(), BlobError> = Blobs::new().set(field, &value);
            assert_eq!(validated.is_ok(), set.is_ok(), "{field:?} {value:?}");
            if let (Err(expected), Err(actual)) = (&validated, &set) {
                assert_eq!(expected, actual, "{field:?} {value:?}");
            }
        }
    }
}
