//! Channel IDs and partition routing.
//!
//! A channel ID is `UC` followed by 22 base64url characters. The 22
//! characters carry 128 bits: 21 full characters (126 bits) plus two
//! bits in the last character, whose value is limited to `A`, `Q`, `g`
//! or `w`. Decoding then re-encoding must reproduce the input exactly,
//! so the codec keeps all 22 characters rather than normalising them.

/// Number of hash partitions channel records are spread over.
pub const PARTITIONS: usize = 256;

/// Length of a channel ID: `UC` plus 22 payload characters.
const ID_LEN: usize = 24;
/// Payload characters after `UC`.
const PAYLOAD_LEN: usize = 22;

/// Base64url alphabet, `A–Z a–z 0–9 - _` (`+` and `/` are invalid).
const ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// A YouTube channel ID decoded to its 128-bit value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChannelId(pub u128);

/// Why a string is not a valid channel ID. Each variant carries the
/// offending input.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum IdError {
    #[error("channel ID has the wrong length: {0:?}")]
    Length(String),
    #[error("channel ID does not start with UC: {0:?}")]
    Prefix(String),
    #[error("channel ID has an invalid character: {0:?}")]
    Char(String),
    #[error("channel ID has an invalid last character: {0:?}")]
    LastChar(String),
}

impl ChannelId {
    /// Parse `UC` plus 22 base64url characters. Padding, `+`, `/` and
    /// lowercase `uc` are rejected.
    pub fn parse(s: &str) -> Result<ChannelId, IdError> {
        if s.len() != ID_LEN {
            return Err(IdError::Length(s.to_string()));
        }
        let bytes: &[u8] = s.as_bytes();
        if &bytes[..2] != b"UC" {
            return Err(IdError::Prefix(s.to_string()));
        }
        let mut value: u128 = 0;
        for (index, &byte) in bytes[2..].iter().enumerate() {
            let Some(digit): Option<u8> = decode_char(byte) else {
                return Err(IdError::Char(s.to_string()));
            };
            if index + 1 == PAYLOAD_LEN {
                let two_bits: u8 = match byte {
                    b'A' => 0,
                    b'Q' => 1,
                    b'g' => 2,
                    b'w' => 3,
                    _ => return Err(IdError::LastChar(s.to_string())),
                };
                value = (value << 2) | u128::from(two_bits);
            } else {
                value = (value << 6) | u128::from(digit);
            }
        }
        Ok(ChannelId(value))
    }

    /// The partition this channel's data lives in. This is a fixed
    /// multiplicative mix; never change it, it decides where data lives.
    pub fn partition(&self) -> u8 {
        (self
            .0
            .wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835)
            >> 120) as u8
    }
}

/// Decode one base64url character to its 6-bit value.
fn decode_char(byte: u8) -> Option<u8> {
    let value: u8 = match byte {
        b'A'..=b'Z' => byte - b'A',
        b'a'..=b'z' => byte - b'a' + 26,
        b'0'..=b'9' => byte - b'0' + 52,
        b'-' => 62,
        b'_' => 63,
        _ => return None,
    };
    Some(value)
}

impl std::fmt::Display for ChannelId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut out: String = String::with_capacity(ID_LEN);
        out.push_str("UC");
        let mut rest: u128 = self.0 >> 2;
        let mut payload: [u8; PAYLOAD_LEN - 1] = [0; PAYLOAD_LEN - 1];
        for slot in payload.iter_mut().rev() {
            *slot = ALPHABET[(rest & 0x3F) as usize];
            rest >>= 6;
        }
        for byte in payload {
            out.push(char::from(byte));
        }
        let last: u8 = u8::try_from(self.0 & 3).expect("two bits") << 4;
        out.push(char::from(ALPHABET[usize::from(last)]));
        f.write_str(&out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const REAL_IDS: [&str; 3] = [
        "UCIDDTKpFprPwQ36bbhYbSvw",
        "UC6SOIzIoYSUqawUdE2MPMzA",
        "UCc6h2MjQQD3XcuT8LyfLB2A",
    ];

    #[test]
    fn roundtrip_real_ids() {
        for id in REAL_IDS {
            let parsed: ChannelId = ChannelId::parse(id).unwrap();
            assert_eq!(parsed.to_string(), id);
        }
    }

    #[test]
    fn rejects_bad_last_char() {
        let err: IdError = ChannelId::parse("UCIDDTKpFprPwQ36bbhYbSvx")
            .expect_err("bad last char accepted");
        assert!(matches!(err, IdError::LastChar(_)), "{err:?}");
    }

    #[test]
    fn rejects_lowercase_prefix() {
        let err: IdError = ChannelId::parse("ucIDDTKpFprPwQ36bbhYbSvw")
            .expect_err("lowercase prefix accepted");
        assert!(matches!(err, IdError::Prefix(_)), "{err:?}");
    }

    #[test]
    fn rejects_whitespace_and_length() {
        for bad in [
            " UCIDDTKpFprPwQ36bbhYbSvw",
            "UCIDDTKpFprPwQ36bbhYbSv",
            "UCIDDTKpFprPwQ36bbhYbSvww",
        ] {
            let err: IdError =
                ChannelId::parse(bad).expect_err("bad length accepted");
            let message: String = err.to_string();
            assert!(message.contains(bad), "{message:?} misses {bad:?}");
        }
    }

    #[test]
    fn partition_spread() {
        const N: usize = 1_000_000;
        let mut rng: fastrand::Rng =
            fastrand::Rng::with_seed(0x9E37_79B9_7F4A_7C15);
        let mut counts: [usize; PARTITIONS] = [0; PARTITIONS];
        for _ in 0..N {
            let id: ChannelId = ChannelId(rng.u128(..));
            let text: String = id.to_string();
            let parsed: ChannelId =
                ChannelId::parse(&text).expect("generated ID did not parse");
            counts[parsed.partition() as usize] += 1;
        }
        let expected: f64 = N as f64 / PARTITIONS as f64;
        let low: f64 = 0.8 * expected;
        let high: f64 = 1.2 * expected;
        for (partition, &count) in counts.iter().enumerate() {
            let share: f64 = count as f64;
            assert!(
                share >= low && share <= high,
                "partition {partition} has {count} ids, expected \
                 {low}..={high}"
            );
        }
    }
}
