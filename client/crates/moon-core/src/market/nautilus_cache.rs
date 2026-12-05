//! In-memory market cache for NautilusTrader QUIC feeds (`feed::nautilus`), allowing
//! `MarketDataSource` (Screener, Coin Search, `chartdx`, Ticker, Limits) to serve live ticks,
//! candles, order books, and instruments without a `moonproto::MoonClient`.

use std::collections::{HashMap, VecDeque};
use std::sync::{OnceLock, RwLock};

use nautilus_moon_proto::{InstrumentMeta, WireHistoryBar, WireTickerStats};

use super::candles::ChartCandle;
use super::kline_cache::{KlineCache, MergeItem};
use super::source::{
    CandleReadParams, ChartHistoryBuffers, ChartHistoryCursor, ChartHistoryRead, MarketLimits,
    MarketTickerReadout, MaxOrder, MaxOrderSource, PriceLineUpdate,
};
use super::ScreenerRow;
use crate::feed::{OrderBook, PricePoint, Tick};
use crate::session::CoreId;

const MAX_TICKS_PER_MARKET: usize = 50_000;
const MAX_CANDLES_1M: usize = 10_000;
const MAX_CANDLES_5M: usize = 4_000;
const MAX_CANDLES_1H: usize = 2_000;

static KLINE_CACHE: OnceLock<RwLock<Option<KlineCache>>> = OnceLock::new();

pub fn set_kline_cache(cache: Option<KlineCache>) {
    let lock = KLINE_CACHE.get_or_init(|| RwLock::new(None));
    if let Ok(mut guard) = lock.write() {
        *guard = cache;
    }
}

fn current_kline_cache() -> Option<KlineCache> {
    KLINE_CACHE
        .get()
        .and_then(|lock| lock.read().ok())
        .and_then(|guard| guard.clone())
}

#[derive(Debug, Clone)]
struct NautilusMarketEntry {
    meta: InstrumentMeta,
    ticks: VecDeque<Tick>,
    candles_1m: Vec<ChartCandle>,
    candles_5m: Vec<ChartCandle>,
    candles_1h: Vec<ChartCandle>,
    book: OrderBook,
    bid: Option<f32>,
    ask: Option<f32>,
    last_price: Option<f32>,
    last_trade_ms: f64,
    snapshot_vol_24h: f64,
    snapshot_d_24h: f64,
    generation: u64,
    next_tick: u64,
    history_revision: u64,
    tick_times: HashMap<(i64, i64), (f64, f64)>,
}

impl NautilusMarketEntry {
    fn new(meta: InstrumentMeta) -> Self {
        static GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self {
            meta,
            ticks: VecDeque::with_capacity(2048),
            candles_1m: Vec::new(),
            candles_5m: Vec::new(),
            candles_1h: Vec::new(),
            book: OrderBook::default(),
            bid: None,
            ask: None,
            last_price: None,
            last_trade_ms: f64::NEG_INFINITY,
            snapshot_vol_24h: 0.0,
            snapshot_d_24h: 0.0,
            generation: GENERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            next_tick: 0,
            history_revision: 1,
            tick_times: HashMap::new(),
        }
    }

    fn push_ticks(&mut self, ticks: &[Tick]) -> bool {
        if ticks.is_empty() {
            return false;
        }
        let mut rolled_bucket = false;
        for &t in ticks {
            if !(t.price.is_finite() && t.price > 0.0) {
                continue;
            }
            if !t.time_ms.is_finite() || !t.qty.is_finite() || t.qty < 0.0 {
                continue;
            }
            if t.time_ms >= self.last_trade_ms {
                self.last_price = Some(t.price);
                self.last_trade_ms = t.time_ms;
            }
            if self.ticks.len() == MAX_TICKS_PER_MARKET {
                self.ticks.pop_front();
            }
            self.ticks.push_back(t);
            self.next_tick += 1;
            for (tf, rows, capacity) in [
                (60_000_i64, &mut self.candles_1m, MAX_CANDLES_1M),
                (300_000, &mut self.candles_5m, MAX_CANDLES_5M),
                (3_600_000, &mut self.candles_1h, MAX_CANDLES_1H),
            ] {
                let open = super::candles::bucket_open_ms(t.time_ms, tf);
                let key = (tf, open as i64);
                match rows.binary_search_by(|bar| bar.t_open_ms.total_cmp(&open)) {
                    Ok(index) => {
                        let bar = &mut rows[index];
                        let (first, last) = self.tick_times.entry(key).or_insert((open, open));
                        if t.time_ms < *first {
                            bar.open = t.price;
                            *first = t.time_ms;
                        }
                        if t.time_ms >= *last {
                            bar.close = t.price;
                            *last = t.time_ms;
                        }
                        bar.high = bar.high.max(t.price);
                        bar.low = bar.low.min(t.price);
                        bar.volume += t.qty;
                        bar.quote_volume += t.price * t.qty;
                    }
                    Err(index) => {
                        if rows.len() == capacity && index == 0 {
                            continue;
                        }
                        rolled_bucket |= tf == 300_000 && index == rows.len() && index > 0;
                        rows.insert(
                            index,
                            ChartCandle {
                                t_open_ms: open,
                                open: t.price,
                                high: t.price,
                                low: t.price,
                                close: t.price,
                                volume: t.qty,
                                quote_volume: t.price * t.qty,
                            },
                        );
                        self.tick_times.insert(key, (t.time_ms, t.time_ms));
                        if rows.len() > capacity {
                            self.tick_times
                                .remove(&(tf, rows.remove(0).t_open_ms as i64));
                            self.history_revision += 1;
                        }
                    }
                }
            }
        }
        rolled_bucket
    }

    fn set_book(&mut self, book: &OrderBook) {
        self.book = book.clone();
        self.bid = book.bids.first().map(|l| l.price);
        self.ask = book.asks.first().map(|l| l.price);
        if self.last_price.is_none() {
            if let (Some(b), Some(a)) = (self.bid, self.ask) {
                self.last_price = Some((b + a) * 0.5);
            } else {
                self.last_price = self.bid.or(self.ask);
            }
        }
    }

    fn update_quote(&mut self, bid: f32, ask: f32) {
        if bid.is_finite() && bid > 0.0 {
            self.bid = Some(bid);
        }
        if ask.is_finite() && ask > 0.0 {
            self.ask = Some(ask);
        }
        if self.last_price.is_none() {
            if let (Some(b), Some(a)) = (self.bid, self.ask) {
                self.last_price = Some((b + a) * 0.5);
            }
        }
    }
}

#[derive(Default)]
struct NautilusProviderState {
    exchange_key: String,
    order: Vec<String>,
    markets: HashMap<String, NautilusMarketEntry>,
    revision: u64,
}

static NAUTILUS_CACHE: OnceLock<RwLock<HashMap<CoreId, NautilusProviderState>>> = OnceLock::new();

fn cache() -> &'static RwLock<HashMap<CoreId, NautilusProviderState>> {
    NAUTILUS_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

pub fn set_exchange_key(provider: CoreId, exchange_key: &str) {
    if exchange_key.is_empty() {
        return;
    }
    if let Ok(mut map) = cache().write() {
        let state = map.entry(provider).or_default();
        if state.exchange_key != exchange_key {
            state.exchange_key = exchange_key.to_string();
        }
    }
}

pub fn set_catalog(provider: CoreId, metas: &[InstrumentMeta]) {
    if let Ok(mut map) = cache().write() {
        let state = map.entry(provider).or_default();
        state.order = metas.iter().map(|m| m.instrument_id.clone()).collect();
        for meta in metas {
            state
                .markets
                .entry(meta.instrument_id.clone())
                .and_modify(|e| e.meta = meta.clone())
                .or_insert_with(|| NautilusMarketEntry::new(meta.clone()));
        }
        state.revision = state.revision.wrapping_add(1);
    }
}

fn merge_candles(dst: &mut Vec<ChartCandle>, incoming: &[ChartCandle], max_len: usize) {
    if incoming.is_empty() {
        return;
    }
    for &c in incoming {
        if !(c.t_open_ms.is_finite() && c.t_open_ms > 0.0 && c.close.is_finite() && c.close > 0.0) {
            continue;
        }
        if let Some(pos) = dst.iter().position(|e| (e.t_open_ms - c.t_open_ms).abs() < 1.0) {
            dst[pos] = c;
        } else {
            dst.push(c);
        }
    }
    dst.sort_by(|a, b| a.t_open_ms.total_cmp(&b.t_open_ms));
    dst.dedup_by(|b, a| {
        if (a.t_open_ms - b.t_open_ms).abs() < 1.0 {
            *a = *b;
            true
        } else {
            false
        }
    });
    if dst.len() > max_len {
        let drop = dst.len() - max_len;
        dst.drain(..drop);
    }
}

pub fn on_bars_batch(
    provider: CoreId,
    exchange_key: &str,
    market: &str,
    timeframe_secs: u32,
    bars: &[WireHistoryBar],
) {
    if bars.is_empty() {
        return;
    }
    let mut rows: Vec<ChartCandle> = bars
        .iter()
        .filter_map(|b| {
            if b.t_open_ms <= 0 || !b.close.is_finite() || b.close <= 0.0 {
                return None;
            }
            let open = if b.open.is_finite() && b.open > 0.0 { b.open } else { b.close };
            let high = if b.high.is_finite() && b.high > 0.0 { b.high.max(open).max(b.close) } else { open.max(b.close) };
            let low = if b.low.is_finite() && b.low > 0.0 { b.low.min(open).min(b.close) } else { open.min(b.close) };
            Some(ChartCandle {
                t_open_ms: b.t_open_ms as f64,
                open,
                high,
                low,
                close: b.close,
                volume: if b.volume.is_finite() { b.volume.max(0.0) } else { 0.0 },
                quote_volume: if b.quote_volume.is_finite() { b.quote_volume.max(0.0) } else { 0.0 },
            })
        })
        .collect();
    if rows.is_empty() {
        return;
    }
    rows.sort_by(|a, b| a.t_open_ms.total_cmp(&b.t_open_ms));

    let mut effective_exchange = exchange_key.to_string();
    let mut did_update = false;
    if let Ok(mut map) = cache().write() {
        if let Some(state) = map.get_mut(&provider) {
            if !exchange_key.is_empty() && state.exchange_key.is_empty() {
                state.exchange_key = exchange_key.to_string();
            } else if effective_exchange.is_empty() {
                effective_exchange = state.exchange_key.clone();
            }
            if let Some(entry) = state.markets.get_mut(market) {
                if timeframe_secs == 60 {
                    merge_candles(&mut entry.candles_1m, &rows, MAX_CANDLES_1M);
                } else if timeframe_secs == 300 {
                    merge_candles(&mut entry.candles_5m, &rows, MAX_CANDLES_5M);
                } else if timeframe_secs == 3600 {
                    merge_candles(&mut entry.candles_1h, &rows, MAX_CANDLES_1H);
                }
                let oldest = match timeframe_secs {
                    60 => entry.candles_1m.first(),
                    300 => entry.candles_5m.first(),
                    3600 => entry.candles_1h.first(),
                    _ => None,
                };
                if let Some(bar) = oldest {
                    entry.tick_times.retain(|&(tf, key), _| tf != i64::from(timeframe_secs) * 1000 || key >= bar.t_open_ms as i64);
                }
                if entry.last_price.is_none() {
                    entry.last_price = rows.last().map(|c| c.close);
                }
                entry.history_revision += 1;
                state.revision = state.revision.wrapping_add(1);
                did_update = true;
            }
        }
    }

    if did_update && !effective_exchange.is_empty() {
        if let Some(kc) = current_kline_cache() {
            let kind_min = match timeframe_secs {
                60 => 1,
                300 => 5,
                1800 => 30,
                3600 => 60,
                14_400 => 240,
                86_400 => 1440,
                s => (s / 60).max(1),
            };
            let mut items = vec![MergeItem {
                exchange: effective_exchange.clone(),
                market: market.to_string(),
                kind_min,
                rows: rows.clone(),
            }];
            if timeframe_secs == 3600 {
                let mut d1 = Vec::new();
                super::candles::resample(&rows, 86_400_000, &mut d1);
                if !d1.is_empty() {
                    items.push(MergeItem {
                        exchange: effective_exchange,
                        market: market.to_string(),
                        kind_min: 1440,
                        rows: d1,
                    });
                }
            }
            kc.merge_batch(items);
        }
    }
}

pub fn push_ticks(provider: CoreId, market: &str, ticks: &[Tick]) {
    if ticks.is_empty() {
        return;
    }
    let mut flush_5m: Option<(String, Vec<ChartCandle>)> = None;
    if let Ok(mut map) = cache().write() {
        if let Some(state) = map.get_mut(&provider) {
            let ex_key = state.exchange_key.clone();
            if let Some(entry) = state.markets.get_mut(market) {
                let rolled = entry.push_ticks(ticks);
                if rolled && !ex_key.is_empty() {
                    let start = entry.candles_5m.len().saturating_sub(3);
                    flush_5m = Some((ex_key, entry.candles_5m[start..].to_vec()));
                }
                state.revision = state.revision.wrapping_add(1);
            }
        }
    }
    if let Some((exchange, rows)) = flush_5m {
        if let Some(kc) = current_kline_cache() {
            kc.merge_batch(vec![MergeItem {
                exchange,
                market: market.to_string(),
                kind_min: 5,
                rows,
            }]);
        }
    }
}

pub fn set_book(provider: CoreId, market: &str, book: &OrderBook) {
    if let Ok(mut map) = cache().write() {
        if let Some(state) = map.get_mut(&provider) {
            if let Some(entry) = state.markets.get_mut(market) {
                entry.set_book(book);
                state.revision = state.revision.wrapping_add(1);
            }
        }
    }
}

pub fn update_quote(provider: CoreId, market: &str, bid: f32, ask: f32) {
    if let Ok(mut map) = cache().write() {
        if let Some(state) = map.get_mut(&provider) {
            if let Some(entry) = state.markets.get_mut(market) {
                entry.update_quote(bid, ask);
                state.revision = state.revision.wrapping_add(1);
            }
        }
    }
}

pub fn drop_provider(provider: CoreId) {
    if let Ok(mut map) = cache().write() {
        map.remove(&provider);
    }
}

pub fn has_provider(provider: CoreId) -> bool {
    cache()
        .read()
        .map(|m| m.contains_key(&provider))
        .unwrap_or(false)
}

pub fn on_ticker_snapshot(
    provider: CoreId,
    by_idx: &HashMap<u32, InstrumentMeta>,
    items: &[WireTickerStats],
) {
    let Ok(mut map) = cache().write() else {
        return;
    };
    let state = map.entry(provider).or_default();
    for item in items {
        let Some(meta) = by_idx.get(&item.instrument_idx) else {
            continue;
        };
        let entry = state
            .markets
            .entry(meta.instrument_id.clone())
            .or_insert_with(|| {
                state.order.push(meta.instrument_id.clone());
                NautilusMarketEntry::new(meta.clone())
            });
        if item.last_price.is_finite() && item.last_price > 0.0 && entry.last_price.is_none() {
            entry.last_price = Some(item.last_price as f32);
        }
        if item.bid_price.is_finite() && item.bid_price > 0.0 && entry.bid.is_none() {
            entry.bid = Some(item.bid_price as f32);
        }
        if item.ask_price.is_finite() && item.ask_price > 0.0 && entry.ask.is_none() {
            entry.ask = Some(item.ask_price as f32);
        }
        if item.volume_24h_usd.is_finite() && item.volume_24h_usd > 0.0 {
            entry.snapshot_vol_24h = item.volume_24h_usd;
        }
        if item.price_change_pct_24h.is_finite() {
            entry.snapshot_d_24h = item.price_change_pct_24h;
        }

    }
}

pub fn screener_market_rows(provider: CoreId) -> Option<Vec<ScreenerRow>> {
    let map = cache().read().ok()?;
    let state = map.get(&provider)?;
    let mut rows = Vec::with_capacity(state.order.len());
    for market_id in &state.order {
        let Some(entry) = state.markets.get(market_id) else {
            continue;
        };
        let coin = if entry.meta.base_currency.is_empty() {
            entry.meta.symbol.clone()
        } else {
            entry.meta.base_currency.clone()
        };
        let identity = coin.to_ascii_uppercase();
        let (candle_vol_24h, vol_1h, high_1h, d_1m, d_1h, candle_d_24h) =
            compute_stats(&entry.candles_1m);
        let vol_24h = if entry.snapshot_vol_24h > candle_vol_24h {
            entry.snapshot_vol_24h
        } else {
            candle_vol_24h
        };
        let d_24h = if entry.snapshot_d_24h != 0.0 {
            entry.snapshot_d_24h
        } else {
            candle_d_24h
        };
        rows.push(ScreenerRow {
            provider,
            core: provider,
            market: entry.meta.instrument_id.clone(),
            coin,
            identity,
            vol_24h,
            vol_1h,
            ask: f64::from(entry.ask.or(entry.last_price).unwrap_or(0.0)),
            high_1h,
            d_24h,
            d_1h,
            d_1m,
            price_step: entry.meta.price_increment,
            max_leverage: if entry.meta.instrument_id.contains("PERP") {
                20
            } else {
                0
            },
            futures_flag: entry.meta.instrument_id.contains("PERP")
                || entry.meta.instrument_id.contains("SWAP"),
            ..ScreenerRow::default()
        });
    }
    Some(rows)
}

pub fn market_label(core: CoreId, market: &str) -> Option<super::source::MarketLabel> {
    let map = cache().read().ok()?;
    let state = map.get(&core)?;
    let entry = state.markets.get(market).or_else(|| {
        state
            .markets
            .values()
            .find(|e| e.meta.symbol.eq_ignore_ascii_case(market))
    })?;
    let coin = if entry.meta.base_currency.is_empty() {
        entry.meta.symbol.clone()
    } else {
        entry.meta.base_currency.clone()
    };
    let canonic = coin.to_ascii_uppercase();
    let contract = if entry.meta.instrument_id.contains("PERP")
        || entry.meta.instrument_id.contains("LINEAR")
        || entry.meta.instrument_id.contains("SWAP")
    {
        Some(entry.meta.symbol.clone())
    } else {
        None
    };
    Some(super::source::MarketLabel {
        coin,
        canonic,
        quote: entry.meta.quote_currency.clone(),
        contract,
    })
}

pub fn search_markets(core: CoreId, query: &str, limit: usize) -> Vec<String> {
    let Ok(map) = cache().read() else {
        return Vec::new();
    };
    let Some(state) = map.get(&core) else {
        return Vec::new();
    };
    let q = query.trim().to_ascii_uppercase();
    let mut out = Vec::new();
    for market_id in &state.order {
        if out.len() >= limit {
            break;
        }
        let Some(entry) = state.markets.get(market_id) else {
            continue;
        };
        if q.is_empty()
            || market_id.to_ascii_uppercase().contains(&q)
            || entry.meta.symbol.to_ascii_uppercase().contains(&q)
            || entry.meta.base_currency.to_ascii_uppercase().contains(&q)
        {
            out.push(market_id.clone());
        }
    }
    out
}

pub fn resolve_market(provider: CoreId, query: &str) -> Option<String> {
    let q = query.trim();
    if q.is_empty() {
        return None;
    }
    let map = cache().read().ok()?;
    let state = map.get(&provider)?;
    if state.markets.contains_key(q) {
        return Some(q.to_string());
    }
    let q_upper = q.to_ascii_uppercase();
    state
        .order
        .iter()
        .find(|id| {
            let entry = &state.markets[*id];
            id.to_ascii_uppercase().starts_with(&q_upper)
                || entry.meta.symbol.eq_ignore_ascii_case(q)
                || entry.meta.base_currency.eq_ignore_ascii_case(q)
        })
        .cloned()
}

pub fn latest_price(provider: CoreId, market: &str) -> Option<f32> {
    let map = cache().read().ok()?;
    let entry = map.get(&provider)?.markets.get(market)?;
    entry.last_price.filter(|p| p.is_finite() && *p > 0.0)
}

pub fn market_ticker(provider: CoreId, market: &str) -> Option<MarketTickerReadout> {
    let map = cache().read().ok()?;
    let entry = map.get(&provider)?.markets.get(market)?;
    let last = f64::from(entry.last_price.filter(|p| p.is_finite() && *p > 0.0)?);
    Some(MarketTickerReadout {
        last,
        delta_1h_pct: 0.0,
        delta_24h_pct: 0.0,
    })
}

pub fn market_limits(provider: CoreId, market: &str) -> Option<MarketLimits> {
    let map = cache().read().ok()?;
    let entry = map.get(&provider)?.markets.get(market)?;
    Some(MarketLimits {
        max_order: MaxOrder {
            value: 0.0,
            source: MaxOrderSource::Absent,
        },
        max_leverage: if entry.meta.instrument_id.contains("PERP") {
            20
        } else {
            0
        },
        position_cap: None,
    })
}

pub fn latest_book(provider: CoreId, market: &str) -> Option<OrderBook> {
    let map = cache().read().ok()?;
    let entry = map.get(&provider)?.markets.get(market)?;
    Some(entry.book.clone())
}

#[allow(clippy::too_many_arguments)]
pub fn read_chart_history(
    provider: CoreId,
    market: &str,
    epoch_ms: f64,
    from_rel_ms: f32,
    to_rel_ms: f32,
    force_reset: bool,
    price_window: Option<(f32, f32)>,
    candle_params: Option<&CandleReadParams>,
    cursor: &mut ChartHistoryCursor,
    out: &mut ChartHistoryBuffers,
) -> Option<ChartHistoryRead> {
    let map = cache().read().ok()?;
    let entry = map.get(&provider)?.markets.get(market)?;
    let candles_1m = &entry.candles_1m;
    let candles_5m = &entry.candles_5m;
    let candles_1h = &entry.candles_1h;
    let ticks_snap = &entry.ticks;
    let oldest = entry.next_tick - ticks_snap.len() as u64;
    let next = cursor.nautilus_ticks.and_then(|(generation, seq)| {
        (generation == entry.generation && (oldest..=entry.next_tick).contains(&seq)).then_some(seq)
    });
    let combo_reset = force_reset || next.is_none();
    let offset = if combo_reset {
        0
    } else {
        (next.unwrap_or(oldest) - oldest) as usize
    };
    let ticks = || ticks_snap.range(offset..);
    let history_changed = cursor.nautilus_history_revision != entry.history_revision;
    let tf_ms = candle_params.map_or(60_000, |p| p.tf_ms).max(1_000);
    let (base, base_tf): (&[ChartCandle], i64) = if tf_ms % 3_600_000 == 0 && !candles_1h.is_empty()
    {
        (candles_1h, 3_600_000)
    } else if tf_ms % 300_000 == 0 && !candles_5m.is_empty() {
        (candles_5m, 300_000)
    } else {
        (candles_1m, 60_000)
    };
    let deep_present = !base.is_empty() || !candles_5m.is_empty() || !candles_1h.is_empty();
    let previous_revision = cursor.candle_series.revision();
    let mut patch_from = None;
    if candle_params.is_some() {
        if combo_reset
            || history_changed
            || !cursor.candle_series.is_valid()
            || cursor.candle_series.tf_ms() != tf_ms
        {
            if tf_ms % base_tf == 0 {
                cursor.candle_series.rebuild(tf_ms, base, base_tf, &[]);
            } else {
                let mut sorted: Vec<_> = ticks_snap.iter().copied().collect();
                sorted.sort_by(|a, b| a.time_ms.total_cmp(&b.time_ms));
                cursor.candle_series.rebuild(tf_ms, &[], 0, &sorted);
            }
        } else if let Some(earliest) = ticks().map(|t| t.time_ms).min_by(f64::total_cmp) {
            if tf_ms % base_tf == 0 {
                let open = super::candles::bucket_open_ms(earliest, tf_ms);
                let start = base.partition_point(|bar| bar.t_open_ms < open);
                patch_from = Some(cursor.candle_series.replace_base_tail(&base[start..], open));
            } else {
                cursor
                    .candle_series
                    .push_trades(&ticks().copied().collect::<Vec<_>>());
            }
        }
    } else {
        cursor.candle_series.invalidate();
    }
    cursor.nautilus_ticks = Some((entry.generation, entry.next_tick));
    cursor.nautilus_history_revision = entry.history_revision;
    let mut read = ChartHistoryRead {
        provider,
        revision: entry.history_revision.wrapping_add(entry.next_tick),
        combo_capacity: MAX_TICKS_PER_MARKET,
        price_line_capacity: MAX_TICKS_PER_MARKET + 4096,
        combo_reset,
        caught_up: true,
        deep_present,
        last_price: entry.last_price,
        candles_revision: cursor.candle_series.revision(),
        ..ChartHistoryRead::default()
    };

    if read.combo_reset {
        read.replace_price_lines();
    }

    let from_abs = epoch_ms + f64::from(from_rel_ms);
    let to_abs = epoch_ms + f64::from(to_rel_ms.max(from_rel_ms + 1.0));
    let trades_limit = candle_params.map_or(MAX_TICKS_PER_MARKET, |p| p.trades_limit.max(1));
    let show_trades = candle_params.is_none_or(|p| p.trades_from_rel_ms != f32::INFINITY);

    if show_trades {
        let trade_start = from_abs.max(candle_params.map_or(f64::NEG_INFINITY, |p| {
            epoch_ms + f64::from(p.trades_from_rel_ms)
        }));
        for &tick in ticks() {
            if tick.time_ms >= trade_start && tick.time_ms <= to_abs {
                out.ticks.push(tick);
            }
        }
        if out.ticks.len() > trades_limit {
            out.ticks.drain(..out.ticks.len() - trades_limit);
        }
        read.combo_left_rel_ms = out
            .ticks
            .iter()
            .map(|t| (t.time_ms - epoch_ms) as f32)
            .min_by(f32::total_cmp);
    }

    if combo_reset || history_changed {
        let first_tick_ms = ticks_snap.front().map_or(f64::INFINITY, |t| t.time_ms);
        let first_1m_ms = candles_1m.first().map_or(f64::INFINITY, |c| c.t_open_ms);
        let first_5m_ms = candles_5m.first().map_or(f64::INFINITY, |c| c.t_open_ms);
        for c in candles_1h {
            let t = c.t_open_ms + 1_800_000.0;
            if c.t_open_ms < first_5m_ms
                && c.t_open_ms < first_1m_ms
                && t < first_tick_ms
                && t >= from_abs
                && t <= to_abs
            {
                out.last_points.push(PricePoint {
                    time_ms: t,
                    price: c.close,
                });
            }
        }
        for c in candles_5m {
            let t = c.t_open_ms + 150_000.0;
            if c.t_open_ms < first_1m_ms && t < first_tick_ms && t >= from_abs && t <= to_abs {
                out.last_points.push(PricePoint {
                    time_ms: t,
                    price: c.close,
                });
            }
        }
        for c in candles_1m {
            let t = c.t_open_ms + 30_000.0;
            if t < first_tick_ms && t >= from_abs && t <= to_abs {
                out.last_points.push(PricePoint {
                    time_ms: t,
                    price: c.close,
                });
            }
        }
    }
    for &tick in ticks_snap.range(if history_changed { 0 } else { offset }..) {
        if tick.time_ms >= from_abs && tick.time_ms <= to_abs {
            out.last_points.push(PricePoint {
                time_ms: tick.time_ms,
                price: tick.price,
            });
        }
    }
    if !out.last_points.is_empty() {
        read.last_line = if combo_reset || history_changed {
            PriceLineUpdate::Replace
        } else {
            PriceLineUpdate::Append
        };
        read.price_lines_changed = true;
    }

    if let Some((p_from, p_to)) = price_window {
        let p_from_abs = epoch_ms + f64::from(p_from);
        let p_to_abs = epoch_ms + f64::from(p_to);
        let mut p_min = f32::INFINITY;
        let mut p_max = f32::NEG_INFINITY;
        // Тики уже учтены в OHLC; ищем только пересекающие окно корзины.
        for (bars, span_ms) in [
            (cursor.candle_series.candles(), tf_ms as f64),
            (candles_1m.as_slice(), 60_000.0),
            (candles_5m.as_slice(), 300_000.0),
            (candles_1h.as_slice(), 3_600_000.0),
        ] {
            let start = bars.partition_point(|bar| bar.t_open_ms + span_ms < p_from_abs);
            for bar in bars[start..]
                .iter()
                .take_while(|bar| bar.t_open_ms <= p_to_abs)
            {
                p_min = p_min.min(bar.low);
                p_max = p_max.max(bar.high);
            }
        }
        if p_min.is_finite() && p_max.is_finite() {
            read.tick_price_range = Some((p_min, p_max));
        }
    }

    if let Some(params) = candle_params {
        read.candles_changed = force_reset
            || params.series_reset
            || read.candles_revision != params.shipped_revision
            || previous_revision == 0;
        if read.candles_changed {
            if !params.series_reset && previous_revision == params.shipped_revision {
                read.candles_patch_from = patch_from;
            }
            out.candles.extend_from_slice(
                &cursor.candle_series.candles()[read.candles_patch_from.unwrap_or(0)..],
            );
        }
    }

    Some(read)
}

fn compute_stats(candles: &[ChartCandle]) -> (f64, f64, f64, f64, f64, f64) {
    if candles.is_empty() {
        return (0.0, 0.0, 0.0, 0.0, 0.0, 0.0);
    }
    let last_t = candles.last().map(|c| c.t_open_ms).unwrap_or(0.0);
    let mut vol_24h = 0.0_f64;
    let mut vol_1h = 0.0_f64;
    let mut high_1h = 0.0_f64;
    let mut lo_24 = f32::INFINITY;
    let mut hi_24 = f32::NEG_INFINITY;
    let mut lo_1h = f32::INFINITY;
    let mut hi_1h = f32::NEG_INFINITY;
    for c in candles {
        vol_24h += f64::from(c.quote_volume);
        lo_24 = lo_24.min(c.low);
        hi_24 = hi_24.max(c.high);
        if last_t - c.t_open_ms <= 3_600_000.0 {
            vol_1h += f64::from(c.quote_volume);
            high_1h = high_1h.max(f64::from(c.high));
            lo_1h = lo_1h.min(c.low);
            hi_1h = hi_1h.max(c.high);
        }
    }
    let d_24h = if lo_24 > 0.0 && hi_24 >= lo_24 {
        f64::from((hi_24 - lo_24) / lo_24 * 100.0).max(0.01)
    } else {
        0.0
    };
    let d_1h = if lo_1h > 0.0 && hi_1h >= lo_1h {
        f64::from((hi_1h - lo_1h) / lo_1h * 100.0).max(0.01)
    } else {
        0.0
    };
    let d_1m = candles
        .last()
        .filter(|c| c.low > 0.0 && c.high >= c.low)
        .map(|c| f64::from((c.high - c.low) / c.low * 100.0))
        .unwrap_or(0.0);
    (vol_24h, vol_1h, high_1h, d_1m, d_1h, d_24h)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feed::Side;

    #[test]
    fn populates_screener_latest_price_and_candles() {
        let provider = 999_001;
        set_catalog(
            provider,
            &[InstrumentMeta {
                instrument_idx: 1,
                instrument_id: "BTCUSDT-PERP.SIM".into(),
                symbol: "BTCUSDT".into(),
                venue: "SIM".into(),
                base_currency: "BTC".into(),
                quote_currency: "USDT".into(),
                price_precision: 2,
                size_precision: 4,
                price_increment: 0.1,
                size_increment: 0.001,
            }],
        );
        push_ticks(
            provider,
            "BTCUSDT-PERP.SIM",
            &[
                Tick {
                    time_ms: 1_700_000_000_000.0,
                    price: 96_500.0,
                    qty: 0.25,
                    side: Side::Buy,
                },
                Tick {
                    time_ms: 1_700_000_001_000.0,
                    price: 96_520.0,
                    qty: 0.15,
                    side: Side::Sell,
                },
            ],
        );
        assert_eq!(latest_price(provider, "BTCUSDT-PERP.SIM"), Some(96_520.0));
        let rows = screener_market_rows(provider).expect("screener rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].market, "BTCUSDT-PERP.SIM");
        assert!(rows[0].d_24h > 0.0);
        drop_provider(provider);
    }

    #[test]
    fn incremental_chart_preserves_equal_times_and_updates_longer_bars() {
        let provider = 999_003;
        let market = "BTC.SIM";
        set_catalog(
            provider,
            &[InstrumentMeta {
                instrument_idx: 1,
                instrument_id: market.into(),
                symbol: "BTC".into(),
                venue: "SIM".into(),
                base_currency: "BTC".into(),
                quote_currency: "USD".into(),
                price_precision: 2,
                size_precision: 2,
                price_increment: 0.01,
                size_increment: 0.01,
            }],
        );
        let tick = Tick {
            time_ms: 7_200_000.0,
            price: 10.0,
            qty: 1.0,
            side: Side::Buy,
        };
        push_ticks(provider, market, &[tick; 2]);
        let mut cursor = ChartHistoryCursor::default();
        let mut sample = |reset| {
            let mut out = ChartHistoryBuffers::default();
            let r = read_chart_history(
                provider,
                market,
                0.0,
                0.0,
                20_000_000.0,
                reset,
                None,
                None,
                &mut cursor,
                &mut out,
            )
            .unwrap();
            (r.combo_reset, out.ticks.len())
        };
        assert_eq!(sample(false), (true, 2));
        set_book(provider, market, &OrderBook::default());
        assert_eq!(sample(false), (false, 0));
        push_ticks(
            provider,
            market,
            &[Tick {
                price: 11.0,
                ..tick
            }],
        );
        assert_eq!(sample(false), (false, 1));
        push_ticks(
            provider,
            market,
            &[
                Tick {
                    time_ms: 10_800_001.0,
                    ..tick
                },
                Tick {
                    time_ms: tick.time_ms - 1.0,
                    ..tick
                },
            ],
        );
        {
            let guard = cache().read().unwrap();
            let entry = &guard[&provider].markets[market];
            for bars in [&entry.candles_5m, &entry.candles_1h] {
                assert_eq!(bars.len(), 3);
                assert_eq!((bars[1].close, bars[1].volume), (11.0, 3.0));
                assert!(bars.windows(2).all(|w| w[0].t_open_ms < w[1].t_open_ms));
            }
        }
        push_ticks(provider, market, &vec![tick; MAX_TICKS_PER_MARKET + 1]);
        assert_eq!(sample(false), (true, MAX_TICKS_PER_MARKET));
        assert_eq!(sample(false), (false, 0));
        let params = CandleReadParams {
            tf_ms: 300_000,
            shipped_revision: 0,
            trades_limit: MAX_TICKS_PER_MARKET,
            trades_from_rel_ms: 0.0,
            series_reset: false,
        };
        let mut cursor = ChartHistoryCursor::default();
        let mut buffers = ChartHistoryBuffers::default();
        let mut timed_read = |reset, shipped| {
            buffers.ticks.clear();
            buffers.candles.clear();
            buffers.last_points.clear();
            let started = std::time::Instant::now();
            let r = read_chart_history(
                provider,
                market,
                0.0,
                0.0,
                20_000_000.0,
                reset,
                Some((0.0, 20_000_000.0)),
                Some(&CandleReadParams {
                    shipped_revision: shipped,
                    ..params
                }),
                &mut cursor,
                &mut buffers,
            )
            .unwrap();
            (
                r,
                buffers.ticks.len(),
                buffers.candles.len(),
                started.elapsed(),
            )
        };
        let (full, count, _, full_time) = timed_read(true, 0);
        assert_eq!(count, MAX_TICKS_PER_MARKET);
        set_book(provider, market, &OrderBook::default());
        let (steady, count, bars, _) = timed_read(false, full.candles_revision);
        assert_eq!((count, bars, steady.candles_changed), (0, 0, false));
        push_ticks(
            provider,
            market,
            &[Tick {
                time_ms: 10_800_005.0,
                ..tick
            }],
        );
        let (delta, count, bars, delta_time) = timed_read(false, full.candles_revision);
        assert_eq!((count, bars, delta.candles_patch_from), (1, 1, Some(2)));
        println!("Чтение 50 000 тиков: {full_time:?}; приращение из одного тика: {delta_time:?}");
        drop_provider(provider);
    }

    #[test]
    fn on_bars_batch_populates_deep_present_line_history_and_timeframes() {
        let provider = 999_002;
        set_catalog(
            provider,
            &[InstrumentMeta {
                instrument_idx: 1,
                instrument_id: "ETHUSDT-PERP.BINANCE".into(),
                symbol: "ETHUSDT".into(),
                venue: "BINANCE".into(),
                base_currency: "ETH".into(),
                quote_currency: "USDT".into(),
                price_precision: 2,
                size_precision: 3,
                price_increment: 0.01,
                size_increment: 0.001,
            }],
        );
        let t0 = 1_700_000_000_000_i64;
        on_bars_batch(
            provider,
            "",
            "ETHUSDT-PERP.BINANCE",
            60,
            &[
                WireHistoryBar {
                    t_open_ms: t0,
                    open: 2000.0,
                    high: 2010.0,
                    low: 1990.0,
                    close: 2005.0,
                    volume: 10.0,
                    quote_volume: 20_050.0,
                },
                WireHistoryBar {
                    t_open_ms: t0 + 60_000,
                    open: 2005.0,
                    high: 2020.0,
                    low: 2000.0,
                    close: 2015.0,
                    volume: 12.0,
                    quote_volume: 24_180.0,
                },
            ],
        );
        on_bars_batch(
            provider,
            "",
            "ETHUSDT-PERP.BINANCE",
            300,
            &[WireHistoryBar {
                t_open_ms: t0 - 300_000,
                open: 1980.0,
                high: 2005.0,
                low: 1975.0,
                close: 2000.0,
                volume: 50.0,
                quote_volume: 100_000.0,
            }],
        );
        on_bars_batch(
            provider,
            "",
            "ETHUSDT-PERP.BINANCE",
            3600,
            &[WireHistoryBar {
                t_open_ms: t0 - 3_600_000,
                open: 1950.0,
                high: 1985.0,
                low: 1940.0,
                close: 1980.0,
                volume: 200.0,
                quote_volume: 396_000.0,
            }],
        );

        let mut cursor = ChartHistoryCursor::default();
        let mut buffers = ChartHistoryBuffers::default();
        let read = read_chart_history(
            provider,
            "ETHUSDT-PERP.BINANCE",
            t0 as f64,
            -7_200_000.0,
            600_000.0,
            true,
            Some((-7_200_000.0, 600_000.0)),
            Some(&CandleReadParams {
                tf_ms: 60_000,
                shipped_revision: 0,
                trades_limit: 1000,
                trades_from_rel_ms: -7_200_000.0,
                series_reset: true,
            }),
            &mut cursor,
            &mut buffers,
        )
        .expect("history read");
        assert!(read.deep_present);
        assert!(buffers.last_points.len() >= 3);
        assert!(!buffers.candles.is_empty());
        assert_eq!(read.tick_price_range, Some((1940.0, 2020.0)));
        drop_provider(provider);
    }
}
