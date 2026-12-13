//! Fixed-capacity zero-allocation primitive reorder ring for small MoldUDP64 gaps.

use crate::mold_udp64::ItchEvent;

pub const DEFAULT_CAPACITY: usize = 256;
const EMPTY_SEQ: u64 = u64::MAX;

pub struct ReorderBuffer {
    seqs: Vec<u64>,
    events: Vec<ItchEvent>,
    mask: usize,
    size: usize,
}

impl ReorderBuffer {
    #[must_use]
    pub fn new(capacity_power_of_two: usize) -> Self {
        assert!(
            capacity_power_of_two.is_power_of_two(),
            "ReorderBuffer capacity must be power of two"
        );
        Self {
            seqs: vec![EMPTY_SEQ; capacity_power_of_two],
            events: vec![ItchEvent::default(); capacity_power_of_two],
            mask: capacity_power_of_two - 1,
            size: 0,
        }
    }

    #[inline]
    pub fn store(&mut self, seq: u64, ev: ItchEvent) -> bool {
        let idx = (seq as usize) & self.mask;
        let existing = self.seqs[idx];
        if existing == seq {
            return true;
        }
        if existing != EMPTY_SEQ {
            return false;
        }
        self.seqs[idx] = seq;
        self.events[idx] = ev;
        self.size += 1;
        true
    }

    #[inline]
    #[must_use]
    pub fn contains(&self, seq: u64) -> bool {
        self.seqs[(seq as usize) & self.mask] == seq
    }

    #[inline]
    pub fn take(&mut self, seq: u64) -> Option<ItchEvent> {
        let idx = (seq as usize) & self.mask;
        if self.seqs[idx] != seq {
            return None;
        }
        self.seqs[idx] = EMPTY_SEQ;
        self.size -= 1;
        Some(self.events[idx])
    }

    #[inline]
    #[must_use]
    pub const fn len(&self) -> usize {
        self.size
    }

    #[inline]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.size == 0
    }

    pub fn clear(&mut self) {
        self.seqs.fill(EMPTY_SEQ);
        self.size = 0;
    }
}

impl Default for ReorderBuffer {
    fn default() -> Self {
        Self::new(DEFAULT_CAPACITY)
    }
}
