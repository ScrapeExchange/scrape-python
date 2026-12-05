//! The one-byte per-ID state: state (bits 0-2), force (bit 3) and
//! reason code (bits 4-7).

/// Persisted lifecycle state of a known ID.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum State {
    Queued = 0,
    Scraped = 1,
    Failed = 2,
    Unavailable = 3,
    Removed = 4,
    /// Accepted by the bulk upload API: on scrape.exchange.
    Uploaded = 5,
    /// Rejected by the publication-date storage policy.
    TooOld = 6,
}

/// Every state, indexed by its discriminant.
pub const ALL_STATES: [State; 7] = [
    State::Queued,
    State::Scraped,
    State::Failed,
    State::Unavailable,
    State::Removed,
    State::Uploaded,
    State::TooOld,
];

impl State {
    pub fn name(&self) -> &'static str {
        match self {
            State::Queued => "queued",
            State::Scraped => "scraped",
            State::Failed => "failed",
            State::Unavailable => "unavailable",
            State::Removed => "removed",
            State::Uploaded => "uploaded",
            State::TooOld => "too_old",
        }
    }

    pub fn parse(name: &str) -> Option<State> {
        ALL_STATES.into_iter().find(|s| s.name() == name)
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            State::Failed | State::Unavailable | State::Removed | State::TooOld
        )
    }

    fn from_bits(b: u8) -> State {
        // Bits 0-2 only ever hold values written by Meta::new; 7
        // can only come from corruption, which file checksums catch.
        match b {
            0 => State::Queued,
            1 => State::Scraped,
            2 => State::Failed,
            3 => State::Unavailable,
            5 => State::Uploaded,
            6 => State::TooOld,
            _ => State::Removed,
        }
    }
}

/// Why a video ended in a terminal state.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    None = 0,
    RateLimit = 1,
    Transient = 2,
    Unavailable = 3,
    Premiere = 4,
    BindFailed = 5,
    BotDetection = 6,
    RateLimitWait = 7,
    RetriesExhausted = 8,
    Operator = 9,
    /// An upcoming premiere or live stream, deferred until it airs.
    Upcoming = 10,
    TooOld = 11,
    Other = 15,
}

const REASONS: [Reason; 13] = [
    Reason::None,
    Reason::RateLimit,
    Reason::Transient,
    Reason::Unavailable,
    Reason::Premiere,
    Reason::BindFailed,
    Reason::BotDetection,
    Reason::RateLimitWait,
    Reason::RetriesExhausted,
    Reason::Operator,
    Reason::Upcoming,
    Reason::TooOld,
    Reason::Other,
];

impl Reason {
    pub fn name(&self) -> &'static str {
        match self {
            Reason::None => "none",
            Reason::RateLimit => "rate_limit",
            Reason::Transient => "transient",
            Reason::Unavailable => "unavailable",
            Reason::Premiere => "premiere",
            Reason::BindFailed => "bind_failed",
            Reason::BotDetection => "bot_detection",
            Reason::RateLimitWait => "rate_limit_wait",
            Reason::RetriesExhausted => "retries_exhausted",
            Reason::Operator => "operator",
            Reason::Upcoming => "upcoming",
            Reason::TooOld => "too_old",
            Reason::Other => "other",
        }
    }

    /// Unknown names map to [`Reason::Other`].
    pub fn from_name(name: &str) -> Reason {
        REASONS
            .into_iter()
            .find(|r| r.name() == name)
            .unwrap_or(Reason::Other)
    }

    fn from_bits(b: u8) -> Reason {
        REASONS
            .into_iter()
            .find(|r| *r as u8 == b)
            .unwrap_or(Reason::Other)
    }
}

const FORCE_BIT: u8 = 1 << 3;

/// Earliest year the meta byte can store; earlier years clamp to it.
pub const YEAR_MIN: u16 = 2005;
/// Latest year the meta byte can store; later years are unknown.
pub const YEAR_MAX: u16 = 2035;

/// XOR key that keeps legacy reason bytes (`0xB6`) decoding as unknown.
const YEAR_XOR: u8 = 22;

/// The packed per-ID byte.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct Meta(pub u8);

impl Meta {
    pub fn new(state: State, force: bool, reason: Reason) -> Meta {
        let f: u8 = if force { FORCE_BIT } else { 0 };
        Meta(state as u8 | f | ((reason as u8) << 4))
    }

    /// Build a `too_old` byte carrying an optional publication year.
    ///
    /// Years before [`YEAR_MIN`] clamp to it; years after [`YEAR_MAX`]
    /// are stored as unknown. The result for `None` is exactly `0xB6`,
    /// matching every `too_old` record written before this encoding.
    pub fn too_old(year: Option<u16>) -> Meta {
        let code: u8 = match year {
            Some(y) if y < YEAR_MIN => 1,
            Some(y) if y > YEAR_MAX => 0,
            Some(y) => (y - 2004) as u8,
            None => 0,
        };
        let state: u8 = State::TooOld as u8;
        Meta(state | ((code ^ YEAR_XOR) << 3))
    }

    pub fn state(self) -> State {
        State::from_bits(self.0 & 0x7)
    }

    pub fn force(self) -> bool {
        self.0 & FORCE_BIT != 0
    }

    pub fn reason(self) -> Reason {
        if self.state() == State::TooOld {
            return Reason::TooOld;
        }
        Reason::from_bits(self.0 >> 4)
    }

    /// The stored publication year, for `too_old` only.
    pub fn year(self) -> Option<u16> {
        if self.state() != State::TooOld {
            return None;
        }
        let code: u8 = (self.0 >> 3) ^ YEAR_XOR;
        if code == 0 {
            None
        } else {
            Some(2004 + u16::from(code))
        }
    }

    /// Terminal bytes carry no force bit; return them unchanged so a
    /// `too_old` year (which lives in the same bits) survives.
    pub fn with_force(self, force: bool) -> Meta {
        if self.state().is_terminal() {
            return self;
        }
        Meta::new(self.state(), force, self.reason())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn too_old_is_a_durable_terminal_state() {
        let state: State = State::parse("too_old").unwrap();
        assert!(state.is_terminal());
        let meta: Meta = Meta::new(state, false, Reason::Other);
        assert_eq!(meta.state().name(), "too_old");
        assert_eq!(meta.0 & 7, 6);
    }

    #[test]
    fn meta_bits() {
        let m: Meta = Meta::new(State::Failed, true, Reason::BotDetection);
        assert_eq!(m.0, 2 | 8 | (6 << 4));
        assert_eq!(
            (m.state(), m.force(), m.reason()),
            (State::Failed, true, Reason::BotDetection)
        );
        // Terminal bytes are kept as is, even when clearing force.
        assert_eq!(m.with_force(false), m);
    }

    #[test]
    fn reason_names() {
        assert_eq!(Reason::from_name("nonsense"), Reason::Other);
        assert_eq!(
            Reason::from_name("retries_exhausted").name(),
            "retries_exhausted"
        );
        assert_eq!(Reason::from_name("none"), Reason::None);
    }

    #[test]
    fn upcoming_reason_round_trips() {
        assert_eq!(Reason::from_name("upcoming"), Reason::Upcoming);
        assert_eq!(Reason::Upcoming.name(), "upcoming");
        assert_eq!(Reason::Upcoming as u8, 10);
        let m: Meta = Meta::new(State::Unavailable, false, Reason::Upcoming);
        assert_eq!(m.reason(), Reason::Upcoming);
    }

    #[test]
    fn uploaded_round_trips_and_is_not_terminal() {
        assert_eq!(State::parse("uploaded"), Some(State::Uploaded));
        assert_eq!(State::Uploaded.name(), "uploaded");
        assert!(!State::Uploaded.is_terminal());
    }

    #[test]
    fn from_bits_maps_corrupt_values_to_removed() {
        assert_eq!(State::from_bits(5), State::Uploaded);
        assert_eq!(State::from_bits(6), State::TooOld);
        assert_eq!(State::from_bits(7), State::Removed);
    }

    #[test]
    fn state_names() {
        for s in [
            State::Queued,
            State::Scraped,
            State::Failed,
            State::Unavailable,
            State::Removed,
            State::Uploaded,
        ] {
            assert_eq!(State::parse(s.name()), Some(s));
        }
        assert!(State::Failed.is_terminal());
        assert!(!State::Scraped.is_terminal());
        assert_eq!(State::parse("hot"), None);
    }

    #[test]
    fn too_old_without_year_is_b6() {
        assert_eq!(Meta::too_old(None).0, 0xB6);
    }

    #[test]
    fn legacy_b6_is_unknown() {
        assert_eq!(Meta(0xB6).year(), None);
        assert_eq!(Meta(0xB6).state(), State::TooOld);
    }

    #[test]
    fn year_round_trip() {
        for y in YEAR_MIN..=YEAR_MAX {
            let m: Meta = Meta::too_old(Some(y));
            assert_eq!((m.state(), m.year()), (State::TooOld, Some(y)));
            assert_eq!(m.reason(), Reason::TooOld);
        }
        assert_eq!(Meta::too_old(Some(2026)).0, 0x06);
    }

    #[test]
    fn year_out_of_range() {
        assert_eq!(Meta::too_old(Some(1999)).year(), Some(2005));
        assert_eq!(Meta::too_old(Some(2036)).year(), None);
    }

    #[test]
    fn legacy_other_reasons_decode_as_years() {
        assert_eq!(Meta(0x06).year(), Some(2026));
        assert_eq!(Meta(0xF6).year(), Some(2012));
    }

    #[test]
    fn year_none_for_other_states() {
        let m: Meta = Meta::new(State::Failed, false, Reason::Other);
        assert_eq!(m.year(), None);
    }

    #[test]
    fn with_force_keeps_terminal_byte() {
        let m: Meta = Meta::too_old(Some(2019));
        assert_eq!(m.with_force(true), m);
    }
}
