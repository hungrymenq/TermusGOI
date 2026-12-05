use std::collections::BTreeMap;

use crate::wire::{OrderSideWire, WireBookAction, WireBookDelta};

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookLevel {
    pub price: f32,
    pub qty: f32,
}

#[derive(Debug, Clone, Default)]
pub struct ReconstructedBook {
    /// Bids sorted descending by price.
    pub bids: Vec<BookLevel>,
    /// Asks sorted ascending by price.
    pub asks: Vec<BookLevel>,
}

/// Client-side L2 order book reconstructor converting Nautilus `WireBookDelta` batches
/// into sorted bids/asks snapshots consumable by `moon-core::OrderBookModel`.
#[derive(Debug)]
pub struct ClientBookReconstructor {
    bids: BTreeMap<i128, (u128, u8)>,
    asks: BTreeMap<i128, (u128, u8)>,
    price_precision: u8,
    pub last_seq: u64,
    ready: bool,
    requested_snapshot: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum BookError {
    Stale,
    RequestSnapshot,
    AwaitingSnapshot,
}

impl Default for ClientBookReconstructor {
    fn default() -> Self {
        Self::with_precision(16)
    }
}

impl ClientBookReconstructor {
    pub fn with_precision(price_precision: u8) -> Self {
        Self {
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            price_precision,
            last_seq: 0,
            ready: false,
            requested_snapshot: false,
        }
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_seq = 0;
        self.ready = false;
        self.requested_snapshot = false;
    }

    pub fn awaiting_snapshot(&self) -> bool {
        self.requested_snapshot
    }

    fn invalidate(&mut self, sequence: u64) -> BookError {
        self.bids.clear();
        self.asks.clear();
        self.ready = false;
        self.last_seq = self.last_seq.max(sequence);
        if std::mem::replace(&mut self.requested_snapshot, true) {
            BookError::AwaitingSnapshot
        } else {
            BookError::RequestSnapshot
        }
    }

    pub fn apply_batch(
        &mut self,
        sequence: u64,
        is_snapshot: bool,
        deltas: &[WireBookDelta],
        max_levels: usize,
    ) -> Result<ReconstructedBook, BookError> {
        if sequence < self.last_seq || (self.ready && sequence == self.last_seq) {
            return Err(BookError::Stale);
        }
        if is_snapshot {
            self.bids.clear();
            self.asks.clear();
        } else if !self.ready || self.last_seq.checked_add(1) != Some(sequence) {
            return Err(self.invalidate(sequence));
        }
        for d in deltas {
            if self.apply_delta(d).is_none() {
                return Err(self.invalidate(sequence));
            }
        }
        self.ready = true;
        self.requested_snapshot = false;
        self.last_seq = sequence;

        let bids = self
            .bids
            .iter()
            .rev()
            .take(max_levels)
            .map(|(&raw, &(size, precision))| BookLevel {
                price: fixed_to_f64(raw, self.price_precision) as f32,
                qty: unsigned_to_f64(size, precision) as f32,
            })
            .collect();
        let asks = self
            .asks
            .iter()
            .take(max_levels)
            .map(|(&raw, &(size, precision))| BookLevel {
                price: fixed_to_f64(raw, self.price_precision) as f32,
                qty: unsigned_to_f64(size, precision) as f32,
            })
            .collect();

        Ok(ReconstructedBook { bids, asks })
    }

    fn apply_delta(&mut self, d: &WireBookDelta) -> Option<()> {
        if d.action == WireBookAction::Clear {
            self.bids.clear();
            self.asks.clear();
            return Some(());
        }
        let side_map = match d.side {
            OrderSideWire::Buy => &mut self.bids,
            OrderSideWire::Sell => &mut self.asks,
        };
        let key = if d.price_precision <= self.price_precision {
            d.price_raw.checked_mul(
                10_i128.checked_pow(u32::from(self.price_precision - d.price_precision))?,
            )?
        } else {
            let divisor =
                10_i128.checked_pow(u32::from(d.price_precision - self.price_precision))?;
            if d.price_raw % divisor != 0 {
                return None;
            }
            d.price_raw / divisor
        };
        if d.action == WireBookAction::Delete || d.size_raw == 0 {
            side_map.remove(&key);
        } else {
            side_map.insert(key, (d.size_raw, d.size_precision));
        }
        Some(())
    }
}

#[inline]
pub fn fixed_to_f64(raw: i128, precision: u8) -> f64 {
    let scale = 10_f64.powi(i32::from(precision));
    (raw as f64) / scale
}

pub fn unsigned_to_f64(raw: u128, precision: u8) -> f64 {
    (raw as f64) / 10_f64.powi(i32::from(precision))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_for_current_snapshot_and_never_rolls_back() {
        let mut book = ClientBookReconstructor::with_precision(2);
        assert_eq!(
            book.apply_batch(7, false, &[], 4).unwrap_err(),
            BookError::RequestSnapshot
        );
        assert_eq!(
            book.apply_batch(8, false, &[], 4).unwrap_err(),
            BookError::AwaitingSnapshot
        );
        assert_eq!(
            book.apply_batch(7, true, &[], 4).unwrap_err(),
            BookError::Stale
        );
        book.apply_batch(8, true, &[], 4).unwrap();
        book.apply_batch(9, false, &[], 4).unwrap();
        assert_eq!(
            book.apply_batch(9, false, &[], 4).unwrap_err(),
            BookError::Stale
        );
        assert_eq!(
            book.apply_batch(12, false, &[], 4).unwrap_err(),
            BookError::RequestSnapshot
        );
        book.apply_batch(12, true, &[], 4).unwrap();
        assert!(!book.awaiting_snapshot());
    }

    #[test]
    fn deletion_uses_instrument_precision_and_unsigned_quantity() {
        let mut rec = ClientBookReconstructor::with_precision(2);
        let mut delta = WireBookDelta {
            action: WireBookAction::Add,
            side: OrderSideWire::Buy,
            price_raw: 120,
            price_precision: 2,
            size_raw: u128::MAX,
            size_precision: 9,
            order_id: 0,
        };
        assert_eq!(
            rec.apply_batch(1, true, &[delta], 10).unwrap().bids.len(),
            1
        );
        delta.action = WireBookAction::Delete;
        delta.price_raw = 12;
        delta.price_precision = 1;
        assert!(rec
            .apply_batch(2, false, &[delta], 10)
            .unwrap()
            .bids
            .is_empty());
    }

    #[test]
    fn reconstructs_sorted_bids_and_asks_and_detects_gaps() {
        let mut rec = ClientBookReconstructor::new();
        let snap = vec![
            WireBookDelta {
                action: WireBookAction::Add,
                side: OrderSideWire::Buy,
                price_raw: 100_000_000_000,
                size_raw: 2_000_000_000,
                price_precision: 9,
                size_precision: 9,
                order_id: 1,
            },
            WireBookDelta {
                action: WireBookAction::Add,
                side: OrderSideWire::Buy,
                price_raw: 101_000_000_000,
                size_raw: 1_500_000_000,
                price_precision: 9,
                size_precision: 9,
                order_id: 2,
            },
            WireBookDelta {
                action: WireBookAction::Add,
                side: OrderSideWire::Sell,
                price_raw: 102_000_000_000,
                size_raw: 3_000_000_000,
                price_precision: 9,
                size_precision: 9,
                order_id: 3,
            },
        ];
        let book = rec.apply_batch(10, true, &snap, 50).unwrap();
        assert_eq!(book.bids.len(), 2);
        assert_eq!(book.bids[0].price, 101.0);
        assert_eq!(book.bids[1].price, 100.0);
        assert_eq!(book.asks[0].price, 102.0);

        // Sequence gap should trigger resync error
        assert!(rec.apply_batch(15, false, &[], 50).is_err());
    }
}
