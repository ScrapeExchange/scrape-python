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

/// The packed per-ID byte.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct Meta(pub u8);

impl Meta {
    pub fn new(state: State, force: bool, reason: Reason) -> Meta {
        let f: u8 = if force { FORCE_BIT } else { 0 };
        Meta(state as u8 | f | ((reason as u8) << 4))
    }

    pub fn state(self) -> State {
        State::from_bits(self.0 & 0x7)
    }

    pub fn force(self) -> bool {
        self.0 & FORCE_BIT != 0
    }

    pub fn reason(self) -> Reason {
        Reason::from_bits(self.0 >> 4)
    }

    pub fn with_force(self, force: bool) -> Meta {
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
        assert_eq!(m.with_force(false).0, 2 | (6 << 4));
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
}
