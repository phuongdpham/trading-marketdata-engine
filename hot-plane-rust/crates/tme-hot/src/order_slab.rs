//! Pre-allocated L3 order slab with intrusive free list and zero-alloc open-addressed `order_id -> slot` table.

pub const NULL_SLOT: u32 = u32::MAX;
const EMPTY_KEY: u64 = 0;

#[derive(Clone, Copy, Debug, Default)]
pub struct OrderSlot {
    pub order_id: u64,
    pub price_ticks: i64,
    pub qty: i64,
    pub symbol_id: u32,
    pub side: u8,
    pub active: bool,
    next_free: u32,
}

/// Flat power-of-two linear-probing table with backward-shift deletion (no tombstones, zero allocations).
struct OrderIdTable {
    keys: Vec<u64>,
    vals: Vec<u32>,
    mask: usize,
}

impl OrderIdTable {
    fn with_capacity(max_orders: usize) -> Self {
        // Keep load factor <= 0.5 for O(1) probe chains.
        let cap = (max_orders.saturating_mul(2)).next_power_of_two().max(16);
        Self {
            keys: vec![EMPTY_KEY; cap],
            vals: vec![NULL_SLOT; cap],
            mask: cap - 1,
        }
    }

    #[inline]
    fn bucket(&self, key: u64) -> usize {
        // 64-bit Fibonacci hash mix.
        ((key.wrapping_mul(0x9E37_79B9_7F4A_7C15)) >> 32) as usize & self.mask
    }

    #[inline]
    fn get(&self, key: u64) -> u32 {
        if key == EMPTY_KEY {
            return NULL_SLOT;
        }
        let mut idx = self.bucket(key);
        loop {
            let k = self.keys[idx];
            if k == key {
                return self.vals[idx];
            }
            if k == EMPTY_KEY {
                return NULL_SLOT;
            }
            idx = (idx + 1) & self.mask;
        }
    }

    #[inline]
    fn insert(&mut self, key: u64, val: u32) {
        debug_assert_ne!(key, EMPTY_KEY);
        let mut idx = self.bucket(key);
        loop {
            let k = self.keys[idx];
            if k == EMPTY_KEY || k == key {
                self.keys[idx] = key;
                self.vals[idx] = val;
                return;
            }
            idx = (idx + 1) & self.mask;
        }
    }

    #[inline]
    fn remove(&mut self, key: u64) {
        if key == EMPTY_KEY {
            return;
        }
        let mut idx = self.bucket(key);
        loop {
            let k = self.keys[idx];
            if k == EMPTY_KEY {
                return;
            }
            if k == key {
                break;
            }
            idx = (idx + 1) & self.mask;
        }

        // Backward-shift deletion preserves probe chains without tombstones.
        let mut hole = idx;
        let mut next = (hole + 1) & self.mask;
        while self.keys[next] != EMPTY_KEY {
            let ideal = self.bucket(self.keys[next]);
            let dist_next = next.wrapping_sub(ideal) & self.mask;
            let dist_hole = hole.wrapping_sub(ideal) & self.mask;
            if dist_hole < dist_next {
                self.keys[hole] = self.keys[next];
                self.vals[hole] = self.vals[next];
                hole = next;
            }
            next = (next + 1) & self.mask;
        }
        self.keys[hole] = EMPTY_KEY;
        self.vals[hole] = NULL_SLOT;
    }

    fn clear(&mut self) {
        self.keys.fill(EMPTY_KEY);
        self.vals.fill(NULL_SLOT);
    }
}

pub struct OrderSlab {
    slots: Vec<OrderSlot>,
    index: OrderIdTable,
    free_head: u32,
    active_count: usize,
}

impl OrderSlab {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0 && capacity < u32::MAX as usize);
        let mut slots = vec![OrderSlot::default(); capacity];
        for (i, slot) in slots.iter_mut().enumerate() {
            slot.next_free = if i + 1 < capacity {
                (i + 1) as u32
            } else {
                NULL_SLOT
            };
        }
        Self {
            slots,
            index: OrderIdTable::with_capacity(capacity),
            free_head: 0,
            active_count: 0,
        }
    }

    #[inline]
    #[must_use]
    pub const fn active_count(&self) -> usize {
        self.active_count
    }

    #[inline]
    #[must_use]
    pub fn find_slot(&self, order_id: u64) -> u32 {
        self.index.get(order_id)
    }

    #[inline]
    #[must_use]
    pub fn slot(&self, idx: u32) -> &OrderSlot {
        &self.slots[idx as usize]
    }

    #[inline]
    pub fn add(
        &mut self,
        order_id: u64,
        symbol_id: u32,
        side: u8,
        price_ticks: i64,
        qty: i64,
    ) -> Option<u32> {
        let existing = self.index.get(order_id);
        if existing != NULL_SLOT {
            let s = &mut self.slots[existing as usize];
            s.symbol_id = symbol_id;
            s.side = side;
            s.price_ticks = price_ticks;
            s.qty = qty;
            return Some(existing);
        }
        if self.free_head == NULL_SLOT {
            return None;
        }
        let idx = self.free_head;
        let s = &mut self.slots[idx as usize];
        self.free_head = s.next_free;
        s.order_id = order_id;
        s.symbol_id = symbol_id;
        s.side = side;
        s.price_ticks = price_ticks;
        s.qty = qty;
        s.active = true;
        s.next_free = NULL_SLOT;
        self.index.insert(order_id, idx);
        self.active_count += 1;
        Some(idx)
    }

    #[inline]
    pub fn update(&mut self, idx: u32, new_price_ticks: i64, new_qty: i64) {
        let s = &mut self.slots[idx as usize];
        s.price_ticks = new_price_ticks;
        s.qty = new_qty;
    }

    #[inline]
    pub fn reduce_qty(&mut self, idx: u32, delta_qty: i64) -> i64 {
        let s = &mut self.slots[idx as usize];
        let rem = (s.qty - delta_qty).max(0);
        if rem == 0 {
            self.remove_slot(idx);
        } else {
            s.qty = rem;
        }
        rem
    }

    #[inline]
    pub fn remove_slot(&mut self, idx: u32) {
        let s = &mut self.slots[idx as usize];
        if !s.active {
            return;
        }
        let oid = s.order_id;
        s.active = false;
        s.order_id = 0;
        s.qty = 0;
        s.next_free = self.free_head;
        self.free_head = idx;
        self.index.remove(oid);
        self.active_count -= 1;
    }

    pub fn clear(&mut self) {
        let cap = self.slots.len();
        for (i, slot) in self.slots.iter_mut().enumerate() {
            *slot = OrderSlot {
                next_free: if i + 1 < cap { (i + 1) as u32 } else { NULL_SLOT },
                ..OrderSlot::default()
            };
        }
        self.index.clear();
        self.free_head = 0;
        self.active_count = 0;
    }
}
