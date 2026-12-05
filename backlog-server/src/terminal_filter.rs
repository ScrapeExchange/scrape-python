//! Decide which terminal-timestamp pairs survive a rewrite of the
//! base generation.
//!
//! Both compaction and `mark-uploaded` push every entry of the new
//! generation in ascending ID order. Feeding those entries through
//! [`TerminalFilter`] keeps the pairs whose new meta is terminal but
//! not `too_old`, and returns the dropped ones so the live map can be
//! pruned afterwards.

use std::collections::HashMap;

use crate::meta::{Meta, State};

/// `(id, timestamp)` pairs in ascending ID order.
pub type TerminalPairs = Vec<(u64, u32)>;

pub struct TerminalFilter {
    pairs: Vec<(u64, u32)>,
    pos: usize,
    kept: Vec<(u64, u32)>,
    dropped: Vec<(u64, u32)>,
}

impl TerminalFilter {
    /// Take the job's map by value, convert it into a sorted vector
    /// and walk it in place. The map is dropped here, so it and its
    /// sorted copy are never both alive.
    pub fn new(terminal: HashMap<u64, u32>) -> TerminalFilter {
        let mut pairs: Vec<(u64, u32)> = Vec::with_capacity(terminal.len());
        pairs.extend(terminal);
        pairs.sort_unstable();
        TerminalFilter {
            pairs,
            pos: 0,
            kept: Vec::new(),
            dropped: Vec::new(),
        }
    }

    /// Observe the meta of the next entry pushed to the generation.
    /// IDs must arrive in ascending order.
    pub fn observe(&mut self, id: u64, meta: Meta) {
        while self.pos < self.pairs.len() && self.pairs[self.pos].0 < id {
            let pair: (u64, u32) = self.pairs[self.pos];
            self.pos += 1;
            // Never observed: the generation does not hold this ID.
            self.kept.push(pair);
        }
        if self.pos < self.pairs.len() && self.pairs[self.pos].0 == id {
            let pair: (u64, u32) = self.pairs[self.pos];
            self.pos += 1;
            let state: State = meta.state();
            if state.is_terminal() && state != State::TooOld {
                self.kept.push(pair);
            } else {
                self.dropped.push(pair);
            }
        }
    }

    /// `(kept, dropped)`; pairs never observed are kept.
    pub fn finish(mut self) -> (TerminalPairs, TerminalPairs) {
        self.kept.extend_from_slice(&self.pairs[self.pos..]);
        (self.kept, self.dropped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::{Meta, Reason, State};

    #[test]
    fn keeps_failed_drops_too_old() {
        let map: HashMap<u64, u32> =
            [(1u64, 10u32), (2, 20), (3, 30)].into_iter().collect();
        let mut f: TerminalFilter = TerminalFilter::new(map);
        f.observe(1, Meta::new(State::Failed, false, Reason::Other));
        f.observe(2, Meta::too_old(None));
        f.observe(3, Meta::new(State::Queued, false, Reason::None));
        let (kept, dropped) = f.finish();
        assert_eq!(kept, vec![(1, 10)]);
        assert_eq!(dropped, vec![(2, 20), (3, 30)]);
    }

    #[test]
    fn unobserved_pairs_are_kept() {
        let map: HashMap<u64, u32> =
            [(2u64, 20u32), (9, 90)].into_iter().collect();
        let mut f: TerminalFilter = TerminalFilter::new(map);
        f.observe(2, Meta::new(State::Failed, false, Reason::Other));
        f.observe(5, Meta::new(State::Queued, false, Reason::None));
        let (kept, dropped) = f.finish();
        assert_eq!(kept, vec![(2, 20), (9, 90)]);
        assert!(dropped.is_empty());
    }

    #[test]
    fn year_byte_is_dropped_like_any_too_old() {
        let map: HashMap<u64, u32> =
            [(4u64, 40u32), (8, 80)].into_iter().collect();
        let mut f: TerminalFilter = TerminalFilter::new(map);
        f.observe(4, Meta::too_old(Some(2019)));
        f.observe(8, Meta::new(State::Removed, false, Reason::Operator));
        let (kept, dropped) = f.finish();
        assert_eq!(kept, vec![(8, 80)]);
        assert_eq!(dropped, vec![(4, 40)]);
    }
}
