use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use nautilus_binance::{
    common::enums::{BinanceEnvironment, BinanceProductType},
    config::{
        BinanceDataClientConfig, BinanceExecutionClientConfig, BinanceSpotMarketDataMode,
    },
    factories::{BinanceDataClientFactory, BinanceExecutionClientFactory},
};
use nautilus_bybit::{
    common::enums::{BybitEnvironment, BybitProductType},
    config::{BybitDataClientConfig, BybitExecutionClientConfig},
    factories::{BybitDataClientFactory, BybitExecutionClientFactory},
};
use nautilus_common::{
    actor::DataActor,
    enums::Environment,
    msgbus::{self, MStr, Pattern, TypedHandler},
    timer::TimeEvent,
};
use nautilus_core::{string::secret::SecretString, DurationNanos, UUID4, UnixNanos};
use nautilus_hyperliquid::{
    HyperliquidDataClientConfig, HyperliquidDataClientFactory, HyperliquidExecutionClientConfig,
    HyperliquidExecutionClientFactory, common::enums::HyperliquidEnvironment,
};
use nautilus_live::{
    config::{LiveExecutionEngineConfig, LiveRiskEngineConfig},
    node::{LiveNode, NodeRunMode},
};
use nautilus_model::{
    data::{OrderBookDeltas, QuoteTick, TradeTick},
    enums::{BookAction, BookType, OrderSide, OrderType, TimeInForce},
    events::{AccountState, OrderEventAny, OrderInitialized, PositionEvent},
    identifiers::{AccountId, InstrumentId, StrategyId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny},
    orderbook::OrderBook,
};
use nautilus_moon_proto::{
    BridgeServerMsg, ExecutionUpdate, InstrumentMeta, ManualTradingCommand, MarketDataUpdate,
    OrderSideWire, OrderTypeWire, StrategySchemaMeta, TimeInForceWire, WireBookAction,
    WireBookDelta, WireHistoryBar, WireTickerStats,
};
use nautilus_network::http::HttpClient;
use nautilus_okx::{
    common::enums::{OKXEnvironment, OKXInstrumentType, OKXMarginMode},
    config::{OKXDataClientConfig, OKXExecutionClientConfig},
    factories::{OKXDataClientFactory, OKXExecutionClientFactory},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use tokio::sync::{broadcast, mpsc, watch};

use crate::bridge::InboundBridgeTask;
use crate::config::{BridgeRuntimeConfig, VenueArg};
use crate::mapping::{
    account_state_to_wire, book_deltas_to_wire, instrument_to_meta, order_event_to_wire,
    position_event_to_wire, price_from_wire, qty_from_wire, quote_to_wire, trade_to_wire,
};

const BRIDGE_STRATEGY_ID: &str = "MANUAL-001";

fn priority_rank(sym: &str) -> u8 {
    let s = sym.to_ascii_uppercase();
    if s.starts_with("BTCUSDT") || s.starts_with("BTC-USDT") || s.starts_with("BTC-USD") {
        0
    } else if s.starts_with("ETHUSDT") || s.starts_with("ETH-USDT") || s.starts_with("ETH-USD") {
        1
    } else if s.starts_with("SOLUSDT") || s.starts_with("SOL-USDT") || s.starts_with("SOL-USD") {
        2
    } else if s.starts_with("BNBUSDT") || s.starts_with("XRPUSDT") || s.starts_with("XRP-USD") {
        3
    } else if s.starts_with("DOGE") || s.starts_with("SUI") || s.starts_with("ADA") {
        4
    } else {
        10
    }
}

fn unix_nanos_now() -> UnixNanos {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1_700_000_000_000_000_000);
    UnixNanos::from(nanos)
}

fn secret_opt(v: Option<&str>) -> Option<SecretString> {
    v.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(SecretString::from)
}

fn venue_for_arg(venue: VenueArg) -> Venue {
    match venue {
        VenueArg::BinanceUsdm | VenueArg::BinanceSpot | VenueArg::BinanceCoinm => {
            Venue::from("BINANCE")
        }
        VenueArg::Bybit | VenueArg::BybitSpot => Venue::from("BYBIT"),
        VenueArg::Okx | VenueArg::OkxSpot => Venue::from("OKX"),
        VenueArg::Hyperliquid | VenueArg::HyperliquidSpot => Venue::from("HYPERLIQUID"),
        VenueArg::Sim => Venue::from("SIM"),
    }
}

fn book_to_snapshot_msg(
    instrument_idx: u32,
    book: &OrderBook,
    inst: &InstrumentAny,
    sequence: u64,
) -> Option<MarketDataUpdate> {
    let price_precision = inst.price_precision();
    let size_precision = inst.size_precision();
    let mut deltas = Vec::new();
    for (side, level) in book.bids(None).map(|level| (OrderSideWire::Buy, level))
        .chain(book.asks(None).map(|level| (OrderSideWire::Sell, level))) {
        let quantity = nautilus_model::types::Quantity::from_raw_checked(level.size_raw(), size_precision).ok()?;
        deltas.push(WireBookDelta {
            action: WireBookAction::Add, side,
            price_raw: crate::mapping::price_at_scale(level.price.value, price_precision),
            size_raw: crate::mapping::qty_at_scale(quantity, size_precision),
            price_precision, size_precision, order_id: 0,
        });
    }
    Some(MarketDataUpdate::BookDeltas {
        instrument_idx,
        sequence,
        is_snapshot: true,
        ts_event_ns: book.ts_last.as_u64(),
        deltas,
    })
}

#[derive(Debug)]
struct BridgeLiveStrategy {
    core: StrategyCore,
    venue: Venue,
    venue_arg: VenueArg,
    testnet: bool,
    has_exec_client: bool,
    trader_id: TraderId,
    strategy_id: StrategyId,
    cmd_rx: mpsc::UnboundedReceiver<InboundBridgeTask>,
    broadcast_tx: broadcast::Sender<BridgeServerMsg>,
    catalog_tx: watch::Sender<Vec<InstrumentMeta>>,
    tickers_tx: watch::Sender<Vec<WireTickerStats>>,
    account_tx: watch::Sender<Option<ExecutionUpdate>>,
    ready_tx: Option<std::sync::mpsc::Sender<anyhow::Result<()>>>,
    idx_lookup: HashMap<InstrumentId, u32>,
    id_by_idx: HashMap<u32, InstrumentId>,
    raw_sym_by_idx: HashMap<u32, String>,
    bars_cache: Arc<tokio::sync::RwLock<HashMap<(u32, u32), (Instant, Vec<WireHistoryBar>)>>>,
    http_client: HttpClient,
    subscribed_trades: HashSet<u32>,
    subscribed_quotes: HashSet<u32>,
    subscribed_books: HashSet<u32>,
    book_sequences: HashMap<u32, u64>,
    order_uid_map: HashMap<String, u64>,
    next_order_uid: u64,
}

nautilus_strategy!(BridgeLiveStrategy, {
    fn on_order_event(&mut self, event: OrderEventAny) {
        let Some(order) = self.cache().order(&event.client_order_id()) else { return; };
        if let Some(exec) = order_event_to_wire(
            &event, &order,
            &self.idx_lookup,
            &mut self.order_uid_map,
            &mut self.next_order_uid,
            false,
        ) {
            let _ = self.broadcast_tx.send(BridgeServerMsg::Execution(exec));
        }
    }

    fn on_position_event(&mut self, event: PositionEvent) {
        let exec = position_event_to_wire(&event, &self.idx_lookup);
        let _ = self.broadcast_tx.send(BridgeServerMsg::Execution(exec));
    }
});

impl BridgeLiveStrategy {
    fn subscribe_instrument_streams(
        &mut self,
        instrument_idx: u32,
        include_book: bool,
        include_trades: bool,
        include_quotes: bool,
    ) {
        let Some(&instrument_id) = self.id_by_idx.get(&instrument_idx) else {
            return;
        };
        if include_trades && self.subscribed_trades.insert(instrument_idx) {
            self.subscribe_trades(instrument_id, None, None);
        }
        if include_quotes && self.subscribed_quotes.insert(instrument_idx) {
            self.subscribe_quotes(instrument_id, None, None);
        }
        if include_book && self.subscribed_books.insert(instrument_idx) {
            self.subscribe_book_deltas(
                instrument_id,
                BookType::L2_MBP,
                None,
                None,
                true,
                None,
            );
        }
    }

    fn handle_manual_command(&mut self, cmd: ManualTradingCommand) -> anyhow::Result<String> {
        if !self.has_exec_client {
            anyhow::bail!(
                "Bridge started without exchange API keys (read-only market data mode). Restart with --api-key / --api-secret or NAUTILUS_API_KEY / NAUTILUS_API_SECRET."
            );
        }

        match cmd {
            ManualTradingCommand::SubmitOrder {
                instrument_idx,
                client_order_id,
                side,
                order_type,
                time_in_force,
                price_raw,
                trigger_price_raw,
                qty_raw,
                post_only,
                reduce_only,
                command_id,
                ..
            } => {
                let instrument_id = self
                    .id_by_idx
                    .get(&instrument_idx)
                    .copied()
                    .ok_or_else(|| anyhow::anyhow!("unknown instrument_idx {instrument_idx}"))?;
                let instrument = {
                    let cache = self.cache();
                    cache
                        .instrument(&instrument_id)
                        .ok_or_else(|| anyhow::anyhow!("instrument not in cache: {instrument_id}"))?
                };

                let order_side = match side {
                    OrderSideWire::Buy => OrderSide::Buy,
                    OrderSideWire::Sell => OrderSide::Sell,
                };
                let nautilus_ot = match order_type {
                    OrderTypeWire::Market => OrderType::Market,
                    OrderTypeWire::Limit => OrderType::Limit,
                    OrderTypeWire::StopMarket => OrderType::StopMarket,
                    OrderTypeWire::StopLimit => OrderType::StopLimit,
                };
                let nautilus_tif = match time_in_force {
                    TimeInForceWire::Gtc => TimeInForce::Gtc,
                    TimeInForceWire::Ioc => TimeInForce::Ioc,
                    TimeInForceWire::Fok => TimeInForce::Fok,
                    TimeInForceWire::Day => TimeInForce::Day,
                };
                let price = price_raw.map(|raw| price_from_wire(raw, &instrument)).transpose()?;
                let trigger_price = trigger_price_raw.map(|raw| price_from_wire(raw, &instrument)).transpose()?;
                let qty = qty_from_wire(qty_raw, &instrument)?;
                let coid = nautilus_model::identifiers::ClientOrderId::new(&client_order_id);
                let cmd_uuid = UUID4::from_bytes(command_id);
                let ts_now = unix_nanos_now();

                let init = OrderInitialized::new_checked(
                    self.trader_id,
                    self.strategy_id,
                    instrument.id(),
                    coid,
                    order_side,
                    nautilus_ot,
                    qty,
                    nautilus_tif,
                    post_only,
                    reduce_only,
                    false,
                    false,
                    cmd_uuid,
                    ts_now,
                    ts_now,
                    price,
                    None,
                    trigger_price,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                )
                .map_err(|e| anyhow::anyhow!("OrderInitialized validation failed: {e}"))?;

                let order = nautilus_model::orders::OrderAny::try_from(init)
                    .map_err(|e| anyhow::anyhow!("OrderAny construction failed: {e}"))?;
                self.submit_order(order, None, None, None)?;
                Ok("submitted to live RiskEngine".to_string())
            }
            ManualTradingCommand::ModifyOrder {
                instrument_idx,
                client_order_id,
                new_price_raw,
                new_trigger_price_raw,
                new_qty_raw,
                ..
            } => {
                let instrument_id = self
                    .id_by_idx
                    .get(&instrument_idx)
                    .copied()
                    .ok_or_else(|| anyhow::anyhow!("unknown instrument_idx {instrument_idx}"))?;
                let instrument = {
                    let cache = self.cache();
                    cache
                        .instrument(&instrument_id)
                        .ok_or_else(|| anyhow::anyhow!("instrument not in cache: {instrument_id}"))?
                };
                let coid = nautilus_model::identifiers::ClientOrderId::new(&client_order_id);
                let price = new_price_raw.map(|raw| price_from_wire(raw, &instrument)).transpose()?;
                let trigger_price =
                    new_trigger_price_raw.map(|raw| price_from_wire(raw, &instrument)).transpose()?;
                let qty = new_qty_raw.map(|raw| qty_from_wire(raw, &instrument)).transpose()?;
                self.modify_order(coid, qty, price, trigger_price, None, None)?;
                Ok("modify submitted to live RiskEngine".to_string())
            }
            ManualTradingCommand::CancelOrder { client_order_id, .. } => {
                let coid = nautilus_model::identifiers::ClientOrderId::new(&client_order_id);
                self.cancel_order(coid, None, None)?;
                Ok("cancel submitted to live RiskEngine".to_string())
            }
            ManualTradingCommand::CancelAllOrders { instrument_idx, .. } => {
                if instrument_idx == u32::MAX {
                    let all_ids: Vec<InstrumentId> = self.idx_lookup.keys().copied().collect();
                    for inst_id in all_ids {
                        let _ = self.cancel_all_orders(inst_id, None, None, false, None);
                    }
                } else if let Some(&inst_id) = self.id_by_idx.get(&instrument_idx) {
                    self.cancel_all_orders(inst_id, None, None, false, None)?;
                }
                Ok("cancel-all submitted to live RiskEngine".to_string())
            }
            ManualTradingCommand::UpdateStrategyConfig { .. }
            | ManualTradingCommand::SetStrategyRunning { .. } => anyhow::bail!("Управление стратегией доступно в симуляции"),

        }
    }

    fn process_pending_commands(&mut self) {
        while let Ok(task) = self.cmd_rx.try_recv() {
            match task {
                InboundBridgeTask::SubscribeInstrument {
                    instrument_idx,
                    include_book,
                    include_trades,
                    include_quotes,
                } => {
                    self.subscribe_instrument_streams(
                        instrument_idx,
                        include_book,
                        include_trades,
                        include_quotes,
                    );
                }
                InboundBridgeTask::RequestBars {
                    instrument_idx,
                    timeframe_secs,
                    limit,
                    reply_tx,
                } => {
                    let Some(raw_sym) = self.raw_sym_by_idx.get(&instrument_idx).cloned() else {
                        let _ = reply_tx.send(None);
                        continue;
                    };
                    let venue_arg = self.venue_arg;
                    let testnet = self.testnet;
                    let client = self.http_client.clone();
                    let cache = Arc::clone(&self.bars_cache);
                    tokio::task::spawn_local(async move {
                        let msg = get_or_fetch_bars_cached(
                            &client,
                            &cache,
                            venue_arg,
                            testnet,
                            instrument_idx,
                            &raw_sym,
                            timeframe_secs,
                            limit,
                        )
                        .await;
                        let _ = reply_tx.send(msg);
                    });
                }
                InboundBridgeTask::ExecuteCommand { cmd, ack_tx } => {
                    let res = self.handle_manual_command(cmd);
                    match res {
                        Ok(msg) => {
                            let _ = ack_tx.send((true, msg));
                        }
                        Err(e) => {
                            let _ = ack_tx.send((false, format!("{e:#}")));
                        }
                    }
                }
                InboundBridgeTask::ResyncBook {
                    instrument_idx,
                    reply_tx,
                } => {
                    let cached = (|| {
                        let inst_id = self.id_by_idx.get(&instrument_idx)?;
                        let cache = self.cache();
                        let book = cache.order_book(inst_id)?;
                        let inst = cache.instrument(inst_id)?;
                        book_to_snapshot_msg(instrument_idx, &book, &inst, *self.book_sequences.get(&instrument_idx)?)
                    })();
                    let _ = reply_tx.send(cached);
                }
            }
        }
    }
}

impl DataActor for BridgeLiveStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let mut loaded: Vec<InstrumentAny> = {
            let cache = self.cache();
            cache.instruments(&self.venue, None)
        };

        // Prioritize perpetual swaps/major liquid contracts first while preserving every loaded instrument
        loaded.sort_by(|a, b| {
            let ida = a.id();
            let idb = b.id();
            let sa = ida.symbol.as_str();
            let sb = idb.symbol.as_str();
            let is_dated = |s: &str| s.contains('_');
            is_dated(sa)
                .cmp(&is_dated(sb))
                .then_with(|| priority_rank(sa).cmp(&priority_rank(sb)))
                .then_with(|| sa.cmp(sb))
        });

        let mut catalog = Vec::with_capacity(loaded.len());
        let mut sym_map: HashMap<String, u32> = HashMap::with_capacity(loaded.len() * 2);
        self.idx_lookup.clear();
        self.id_by_idx.clear();
        self.raw_sym_by_idx.clear();

        for (i, inst) in loaded.iter().enumerate() {
            let idx = i as u32;
            let inst_id = inst.id();
            self.idx_lookup.insert(inst_id, idx);
            self.id_by_idx.insert(idx, inst_id);
            let raw_sym = inst.raw_symbol().as_str().to_string();
            self.raw_sym_by_idx.insert(idx, raw_sym.clone());
            sym_map.insert(raw_sym.to_ascii_uppercase(), idx);
            sym_map.entry(inst_id.symbol.as_str().to_ascii_uppercase()).or_insert(idx);
            if let Some(base) = inst.base_currency() {
                let raw_hyphen = format!("{}-{}", base.code.as_str(), inst.quote_currency().code.as_str())
                    .to_ascii_uppercase();
                sym_map.entry(raw_hyphen).or_insert(idx);
            }
            catalog.push(instrument_to_meta(idx, inst));
        }

        log::info!(
            "LiveNode loaded {} instruments for venue {}",
            catalog.len(),
            self.venue
        );

        let _ = self.catalog_tx.send(catalog.clone());
        let _ = self
            .broadcast_tx
            .send(BridgeServerMsg::InstrumentCatalog(catalog.clone()));

        if let Some(ready_tx) = self.ready_tx.take() {
            let _ = ready_tx.send(Ok(()));
        }

        // Emit initial account balance snapshot if execution client reconciled one
        if let Some(acc_state) = {
            let cache = self.cache();
            cache
                .account_for_venue(&self.venue)
                .and_then(|acc| acc.last_event())
        } {
            let exec = account_state_to_wire(&acc_state);
            let _ = self.account_tx.send(Some(exec.clone()));
            let _ = self.broadcast_tx.send(BridgeServerMsg::Execution(exec));
        }

        // Spawn periodic bulk 24h ticker fetcher so Screener shows prices and 24h volumes for ALL instruments
        let v_arg = self.venue_arg;
        let testnet = self.testnet;
        let t_tx = self.tickers_tx.clone();
        let b_tx = self.broadcast_tx.clone();
        tokio::task::spawn_local(async move {
            poll_venue_tickers_loop(v_arg, testnet, sym_map, t_tx, b_tx).await;
        });

        // Subscribe to top 2 instruments upfront so chart and screener receive live ticks right away
        for idx in 0..catalog.len().min(2) {
            self.subscribe_instrument_streams(idx as u32, true, true, true);
        }

        // Fast 10ms timer to drain UI / QUIC commands safely on the Nautilus single thread
        self.clock().set_timer_ns(
            "bridge_cmd_poll",
            DurationNanos::new(10_000_000),
            None,
            None,
            None,
            Some(true),
            Some(true),
        )?;

        // Warm kline history cache for top instruments in background (5m/1m/1h)
        let prefetch_count = catalog.len().min(12);
        let syms: Vec<(u32, String)> = (0..prefetch_count)
            .filter_map(|i| {
                let idx = i as u32;
                self.raw_sym_by_idx.get(&idx).map(|s| (idx, s.clone()))
            })
            .collect();
        let pf_client = self.http_client.clone();
        let pf_cache = Arc::clone(&self.bars_cache);
        let pf_bcast = self.broadcast_tx.clone();
        let pf_venue = self.venue_arg;
        let pf_testnet = self.testnet;
        tokio::task::spawn_local(async move {
            for (pos, (idx, raw_sym)) in syms.into_iter().enumerate() {
                if let Some(msg) = get_or_fetch_bars_cached(
                    &pf_client, &pf_cache, pf_venue, pf_testnet, idx, &raw_sym, 300, 1000,
                )
                .await
                {
                    let _ = pf_bcast.send(BridgeServerMsg::MarketData(msg));
                }
                if pos < 2 {
                    for (tf, lim) in [(60_u32, 1000_u32), (3600_u32, 500_u32)] {
                        if let Some(msg) = get_or_fetch_bars_cached(
                            &pf_client, &pf_cache, pf_venue, pf_testnet, idx, &raw_sym, tf, lim,
                        )
                        .await
                        {
                            let _ = pf_bcast.send(BridgeServerMsg::MarketData(msg));
                        }
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
        });

        Ok(())
    }

    fn on_time_event(&mut self, _event: &TimeEvent) -> anyhow::Result<()> {
        self.process_pending_commands();
        Ok(())
    }

    fn on_trade(&mut self, trade: &TradeTick) -> anyhow::Result<()> {
        if let Some(&idx) = self.idx_lookup.get(&trade.instrument_id) {
            let _ = self.broadcast_tx.send(BridgeServerMsg::MarketData(
                MarketDataUpdate::TradeBatch {
                    instrument_idx: idx,
                    items: vec![trade_to_wire(trade)],
                },
            ));
        }
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        if let Some(&idx) = self.idx_lookup.get(&quote.instrument_id) {
            let _ = self.broadcast_tx.send(BridgeServerMsg::MarketData(
                MarketDataUpdate::Quote(quote_to_wire(idx, quote)),
            ));
        }
        Ok(())
    }

    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        if let Some(&idx) = self.idx_lookup.get(&deltas.instrument_id) {
            let is_snap = deltas
                .deltas
                .first()
                .is_some_and(|d| d.action == BookAction::Clear);
            let sequence = self.book_sequences.entry(idx).or_default();
            *sequence += 1;
            let mut msg = book_deltas_to_wire(idx, deltas, is_snap);
            if let MarketDataUpdate::BookDeltas { sequence: wire_seq, .. } = &mut msg {
                *wire_seq = *sequence;
            }
            let _ = self.broadcast_tx.send(BridgeServerMsg::MarketData(msg));
        }
        Ok(())
    }
}

pub async fn run_live_kernel_loop(
    cfg: BridgeRuntimeConfig,
    cmd_rx: mpsc::UnboundedReceiver<InboundBridgeTask>,
    broadcast_tx: broadcast::Sender<BridgeServerMsg>,
    catalog_tx: watch::Sender<Vec<InstrumentMeta>>,
    schemas_tx: watch::Sender<Vec<StrategySchemaMeta>>,
    tickers_tx: watch::Sender<Vec<WireTickerStats>>,
    account_tx: watch::Sender<Option<ExecutionUpdate>>,
    ready_tx: std::sync::mpsc::Sender<anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let trader_id = TraderId::from(cfg.trader_id.as_str());
    let strategy_id = StrategyId::from(BRIDGE_STRATEGY_ID);
    let venue = venue_for_arg(cfg.venue);
    let creds = cfg.creds.clone().unwrap_or_default();

    let exec_engine_config = LiveExecutionEngineConfig {
        open_check_interval_secs: Some(10.0),
        position_check_interval_secs: Some(30.0),
        ..Default::default()
    };
    let risk_engine_config = LiveRiskEngineConfig {
        full_position_exit_venues: vec![venue],
        ..Default::default()
    };

    let mut builder = LiveNode::builder(trader_id, Environment::Live)?
        .with_name(format!("nautilus-bridge-{}", cfg.venue.as_slug()))
        .with_exec_engine_config(exec_engine_config)
        .with_risk_engine_config(risk_engine_config)
        .with_timeout_connection_secs(30)
        .with_delay_post_stop_secs(3);

    let mut has_exec_client = false;

    match cfg.venue {
        VenueArg::BinanceUsdm | VenueArg::BinanceSpot | VenueArg::BinanceCoinm => {
            let product_type = match cfg.venue {
                VenueArg::BinanceSpot => BinanceProductType::Spot,
                VenueArg::BinanceCoinm => BinanceProductType::CoinM,
                _ => BinanceProductType::UsdM,
            };
            let environment = if cfg.testnet {
                BinanceEnvironment::Testnet
            } else {
                BinanceEnvironment::Live
            };
            let data_cfg = BinanceDataClientConfig {
                product_type,
                environment,
                api_key: None,
                api_secret: None,
                spot_market_data_mode: BinanceSpotMarketDataMode::Json,
                ..Default::default()
            };
            builder = builder.add_data_client(
                None,
                Box::new(BinanceDataClientFactory::new()),
                Box::new(data_cfg),
            )?;

            if creds.has_binance_or_bybit() {
                has_exec_client = true;
                let exec_cfg = BinanceExecutionClientConfig {
                    account_id: AccountId::from("BINANCE-001"),
                    product_type,
                    environment,
                    api_key: secret_opt(creds.api_key.as_deref()),
                    api_secret: secret_opt(creds.api_secret.as_deref()),
                    ..Default::default()
                };
                builder = builder
                    .add_exec_client(
                        None,
                        Box::new(BinanceExecutionClientFactory::new()),
                        Box::new(exec_cfg),
                    )?
                    .with_reconciliation(true);
            }
        }
        VenueArg::Bybit | VenueArg::BybitSpot => {
            let product_types = match cfg.venue {
                VenueArg::BybitSpot => vec![BybitProductType::Spot],
                _ => vec![BybitProductType::Linear],
            };
            let environment = if cfg.testnet {
                BybitEnvironment::Testnet
            } else {
                BybitEnvironment::Mainnet
            };
            let data_cfg = BybitDataClientConfig {
                environment,
                api_key: None,
                api_secret: None,
                product_types: product_types.clone(),
                ..Default::default()
            };
            builder = builder.add_data_client(
                None,
                Box::new(BybitDataClientFactory::new()),
                Box::new(data_cfg),
            )?;

            if creds.has_binance_or_bybit() {
                has_exec_client = true;
                let exec_cfg = BybitExecutionClientConfig {
                    environment,
                    api_key: secret_opt(creds.api_key.as_deref()),
                    api_secret: secret_opt(creds.api_secret.as_deref()),
                    product_types,
                    account_id: Some(AccountId::from("BYBIT-001")),
                    ..Default::default()
                };
                builder = builder
                    .add_exec_client(
                        None,
                        Box::new(BybitExecutionClientFactory::new()),
                        Box::new(exec_cfg),
                    )?
                    .with_reconciliation(true);
            }
        }
        VenueArg::Okx | VenueArg::OkxSpot => {
            let instrument_types = match cfg.venue {
                VenueArg::OkxSpot => vec![OKXInstrumentType::Spot],
                _ => vec![OKXInstrumentType::Swap],
            };
            let environment = if cfg.testnet {
                OKXEnvironment::Demo
            } else {
                OKXEnvironment::Live
            };
            let data_cfg = OKXDataClientConfig {
                api_key: secret_opt(creds.api_key.as_deref()),
                api_secret: secret_opt(creds.api_secret.as_deref()),
                api_passphrase: secret_opt(creds.api_passphrase.as_deref()),
                instrument_types: instrument_types.clone(),
                environment,
                ..Default::default()
            };
            builder = builder.add_data_client(
                None,
                Box::new(OKXDataClientFactory::new()),
                Box::new(data_cfg),
            )?;

            if creds.has_okx() {
                has_exec_client = true;
                let exec_cfg = OKXExecutionClientConfig {
                    account_id: AccountId::from("OKX-001"),
                    api_key: secret_opt(creds.api_key.as_deref()),
                    api_secret: secret_opt(creds.api_secret.as_deref()),
                    api_passphrase: secret_opt(creds.api_passphrase.as_deref()),
                    instrument_types,
                    margin_mode: Some(OKXMarginMode::Cross),
                    environment,
                    ..Default::default()
                };
                builder = builder
                    .add_exec_client(
                        None,
                        Box::new(OKXExecutionClientFactory::new()),
                        Box::new(exec_cfg),
                    )?
                    .with_reconciliation(true);
            }
        }
        VenueArg::Hyperliquid | VenueArg::HyperliquidSpot => {
            let environment = if cfg.testnet {
                HyperliquidEnvironment::Testnet
            } else {
                HyperliquidEnvironment::Mainnet
            };
            let data_cfg = HyperliquidDataClientConfig {
                environment,
                ..Default::default()
            };
            builder = builder.add_data_client(
                None,
                Box::new(HyperliquidDataClientFactory::new()),
                Box::new(data_cfg),
            )?;

            if creds.has_hyperliquid() {
                has_exec_client = true;
                let pk = creds
                    .private_key
                    .as_deref()
                    .or(creds.api_secret.as_deref());
                let exec_cfg = HyperliquidExecutionClientConfig {
                    account_id: AccountId::from("HYPERLIQUID-001"),
                    environment,
                    private_key: secret_opt(pk),
                    include_builder_attribution: false,
                    ..Default::default()
                };
                builder = builder
                    .add_exec_client(
                        None,
                        Box::new(HyperliquidExecutionClientFactory::new()),
                        Box::new(exec_cfg),
                    )?
                    .with_reconciliation(true);
            }
        }
        VenueArg::Sim => {
            anyhow::bail!("VenueArg::Sim cannot run via live node loop");
        }
    }

    if !has_exec_client {
        builder = builder.with_reconciliation(false);
    }

    let mut node = builder.build()?;

    let registry = crate::schema::StrategyRegistry::default();
    let _ = schemas_tx.send(registry.snapshot());

    // Subscribe msgbus account state events directly so balance snapshots propagate
    let acc_bcast = broadcast_tx.clone();
    let acc_watch = account_tx.clone();
    msgbus::subscribe_account_state(
        MStr::<Pattern>::from("events.account.*"),
        TypedHandler::from(move |acc: &AccountState| {
            let exec = account_state_to_wire(acc);
            let _ = acc_watch.send(Some(exec.clone()));
            let _ = acc_bcast.send(BridgeServerMsg::Execution(exec));
        }),
        None,
    );

    let http_client = HttpClient::builder().timeout_secs(12).build()?;

    let strategy = BridgeLiveStrategy {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy_id),
            ..Default::default()
        }),
        venue,
        venue_arg: cfg.venue,
        testnet: cfg.testnet,
        has_exec_client,
        trader_id,
        strategy_id,
        cmd_rx,
        broadcast_tx,
        catalog_tx,
        tickers_tx,
        account_tx,
        ready_tx: Some(ready_tx),
        idx_lookup: HashMap::new(),
        id_by_idx: HashMap::new(),
        raw_sym_by_idx: HashMap::new(),
        bars_cache: Arc::new(tokio::sync::RwLock::new(HashMap::new())),
        http_client,
        subscribed_trades: HashSet::new(),
        subscribed_quotes: HashSet::new(),
        subscribed_books: HashSet::new(),
        book_sequences: HashMap::new(),
        order_uid_map: HashMap::new(),
        next_order_uid: 1,
    };

    node.add_strategy(strategy)?;

    // Run until shutdown/error (Hosted leaves ctrl-c to outer tokio runtime in main.rs)
    node.run_with_mode(NodeRunMode::Hosted).await
}

fn parse_f64_field(obj: &serde_json::Value, key: &str) -> f64 {
    obj.get(key)
        .and_then(|v| {
            v.as_f64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
        })
        .filter(|x| x.is_finite())
        .unwrap_or(0.0)
}

async fn poll_venue_tickers_loop(
    venue: VenueArg,
    testnet: bool,
    sym_map: HashMap<String, u32>,
    tickers_tx: watch::Sender<Vec<WireTickerStats>>,
    broadcast_tx: broadcast::Sender<BridgeServerMsg>,
) {
    let Ok(client) = HttpClient::builder().timeout_secs(10).build() else {
        return;
    };
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(15));
    loop {
        interval.tick().await;
        match fetch_venue_tickers(&client, venue, testnet, &sym_map).await {
            Ok(list) if !list.is_empty() => {
                let _ = tickers_tx.send(list.clone());
                let _ = broadcast_tx.send(BridgeServerMsg::MarketData(
                    MarketDataUpdate::TickerSnapshot(list),
                ));
            }
            Ok(_) => {}
            Err(e) => {
                log::debug!("24h ticker poll ({}) skipped: {e:#}", venue.as_slug());
            }
        }
    }
}

async fn fetch_venue_tickers(
    client: &HttpClient,
    venue: VenueArg,
    testnet: bool,
    sym_map: &HashMap<String, u32>,
) -> anyhow::Result<Vec<WireTickerStats>> {
    let mut out = Vec::new();
    match venue {
        VenueArg::BinanceUsdm | VenueArg::BinanceSpot | VenueArg::BinanceCoinm => {
            let url = match (venue, testnet) {
                (VenueArg::BinanceUsdm, false) => "https://fapi.binance.com/fapi/v1/ticker/24hr",
                (VenueArg::BinanceUsdm, true) => {
                    "https://testnet.binancefuture.com/fapi/v1/ticker/24hr"
                }
                (VenueArg::BinanceCoinm, false) => "https://dapi.binance.com/dapi/v1/ticker/24hr",
                (VenueArg::BinanceCoinm, true) => {
                    "https://testnet.binancefuture.com/dapi/v1/ticker/24hr"
                }
                (VenueArg::BinanceSpot, false) => "https://api.binance.com/api/v3/ticker/24hr",
                (VenueArg::BinanceSpot, true) => {
                    "https://testnet.binance.vision/api/v3/ticker/24hr"
                }
                _ => return Ok(out),
            };
            let resp = client.get(url.to_string(), None, None, Some(10), None).await?;
            if !resp.status.is_success() {
                anyhow::bail!("HTTP {}", resp.status.as_u16());
            }
            let json: serde_json::Value = serde_json::from_slice(&resp.body)?;
            if let Some(arr) = json.as_array() {
                for row in arr {
                    let Some(sym) = row.get("symbol").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let key = sym.to_ascii_uppercase();
                    let Some(&idx) = sym_map
                        .get(&key)
                        .or_else(|| sym_map.get(&format!("{key}-PERP")))
                    else {
                        continue;
                    };
                    let last = parse_f64_field(row, "lastPrice");
                    let bid = parse_f64_field(row, "bidPrice");
                    let ask = parse_f64_field(row, "askPrice");
                    let vol = parse_f64_field(row, "quoteVolume");
                    let pct = parse_f64_field(row, "priceChangePercent");
                    out.push(WireTickerStats {
                        instrument_idx: idx,
                        last_price: last,
                        bid_price: if bid > 0.0 { bid } else { last },
                        ask_price: if ask > 0.0 { ask } else { last },
                        volume_24h_usd: vol,
                        price_change_pct_24h: pct,
                    });
                }
            }
        }
        VenueArg::Bybit | VenueArg::BybitSpot => {
            let base = if testnet {
                "https://api-testnet.bybit.com"
            } else {
                "https://api.bybit.com"
            };
            let cat = if venue == VenueArg::BybitSpot {
                "spot"
            } else {
                "linear"
            };
            let url = format!("{base}/v5/market/tickers?category={cat}");
            let resp = client.get(url, None, None, Some(10), None).await?;
            if !resp.status.is_success() {
                anyhow::bail!("HTTP {}", resp.status.as_u16());
            }
            let json: serde_json::Value = serde_json::from_slice(&resp.body)?;
            if let Some(arr) = json
                .get("result")
                .and_then(|r| r.get("list"))
                .and_then(|l| l.as_array())
            {
                let suffix = if venue == VenueArg::BybitSpot {
                    "-SPOT"
                } else {
                    "-LINEAR"
                };
                for row in arr {
                    let Some(sym) = row.get("symbol").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let key = sym.to_ascii_uppercase();
                    let Some(&idx) = sym_map
                        .get(&key)
                        .or_else(|| sym_map.get(&format!("{key}{suffix}")))
                    else {
                        continue;
                    };
                    let last = parse_f64_field(row, "lastPrice");
                    let bid = parse_f64_field(row, "bid1Price");
                    let ask = parse_f64_field(row, "ask1Price");
                    let vol = parse_f64_field(row, "turnover24h");
                    let pct = parse_f64_field(row, "price24hPcnt") * 100.0;
                    out.push(WireTickerStats {
                        instrument_idx: idx,
                        last_price: last,
                        bid_price: if bid > 0.0 { bid } else { last },
                        ask_price: if ask > 0.0 { ask } else { last },
                        volume_24h_usd: vol,
                        price_change_pct_24h: pct,
                    });
                }
            }
        }
        VenueArg::Okx | VenueArg::OkxSpot => {
            let inst_type = if venue == VenueArg::OkxSpot {
                "SPOT"
            } else {
                "SWAP"
            };
            let url = format!("https://www.okx.com/api/v5/market/tickers?instType={inst_type}");
            let resp = client.get(url, None, None, Some(10), None).await?;
            if !resp.status.is_success() {
                anyhow::bail!("HTTP {}", resp.status.as_u16());
            }
            let json: serde_json::Value = serde_json::from_slice(&resp.body)?;
            if let Some(arr) = json.get("data").and_then(|d| d.as_array()) {
                for row in arr {
                    let Some(sym) = row.get("instId").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let key = sym.to_ascii_uppercase();
                    let Some(&idx) = sym_map.get(&key) else {
                        continue;
                    };
                    let last = parse_f64_field(row, "last");
                    let bid = parse_f64_field(row, "bidPx");
                    let ask = parse_f64_field(row, "askPx");
                    let open = parse_f64_field(row, "open24h");
                    let vol_ccy = parse_f64_field(row, "volCcy24h");
                    let vol = if venue == VenueArg::OkxSpot {
                        vol_ccy
                    } else {
                        vol_ccy * last
                    };
                    let pct = if open > 0.0 {
                        (last - open) / open * 100.0
                    } else {
                        0.0
                    };
                    out.push(WireTickerStats {
                        instrument_idx: idx,
                        last_price: last,
                        bid_price: if bid > 0.0 { bid } else { last },
                        ask_price: if ask > 0.0 { ask } else { last },
                        volume_24h_usd: vol,
                        price_change_pct_24h: pct,
                    });
                }
            }
        }
        VenueArg::Hyperliquid | VenueArg::HyperliquidSpot => {
            let url = if testnet {
                "https://api.hyperliquid-testnet.xyz/info"
            } else {
                "https://api.hyperliquid.xyz/info"
            };
            let mut headers = HashMap::new();
            headers.insert("Content-Type".to_string(), "application/json".to_string());
            let body = Some(br#"{"type":"metaAndAssetCtxs"}"#.to_vec());
            let resp = client
                .post(url.to_string(), None, Some(headers), body, Some(10), None)
                .await?;
            if !resp.status.is_success() {
                anyhow::bail!("HTTP {}", resp.status.as_u16());
            }
            let json: serde_json::Value = serde_json::from_slice(&resp.body)?;
            if let Some(arr) = json.as_array()
                && arr.len() >= 2
                && let Some(universe) = arr[0].get("universe").and_then(|u| u.as_array())
                && let Some(ctxs) = arr[1].as_array()
            {
                for (u, ctx) in universe.iter().zip(ctxs.iter()) {
                    let Some(coin) = u.get("name").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let key_perp = format!("{}-USD-PERP", coin.to_ascii_uppercase());
                    let Some(&idx) = sym_map
                        .get(&key_perp)
                        .or_else(|| sym_map.get(&coin.to_ascii_uppercase()))
                    else {
                        continue;
                    };
                    let mid = parse_f64_field(ctx, "midPx");
                    let mark = parse_f64_field(ctx, "markPx");
                    let last = if mid > 0.0 { mid } else { mark };
                    let prev = parse_f64_field(ctx, "prevDayPx");
                    let vol = parse_f64_field(ctx, "dayNtlVlm");
                    let pct = if prev > 0.0 && last > 0.0 {
                        (last - prev) / prev * 100.0
                    } else {
                        0.0
                    };
                    out.push(WireTickerStats {
                        instrument_idx: idx,
                        last_price: last,
                        bid_price: last,
                        ask_price: last,
                        volume_24h_usd: vol,
                        price_change_pct_24h: pct,
                    });
                }
            }
        }
        VenueArg::Sim => {}
    }
    Ok(out)
}

fn val_as_f64(v: &serde_json::Value) -> f64 {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
        .filter(|x| x.is_finite())
        .unwrap_or(0.0)
}

fn val_as_i64(v: &serde_json::Value) -> i64 {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
        .unwrap_or(0)
}

async fn get_or_fetch_bars_cached(
    client: &HttpClient,
    cache: &Arc<tokio::sync::RwLock<HashMap<(u32, u32), (Instant, Vec<WireHistoryBar>)>>>,
    venue: VenueArg,
    testnet: bool,
    instrument_idx: u32,
    raw_sym: &str,
    timeframe_secs: u32,
    limit: u32,
) -> Option<MarketDataUpdate> {
    let tf = match timeframe_secs {
        60 | 300 | 1800 | 3600 | 14400 | 86400 => timeframe_secs,
        _ => 300,
    };
    let ttl_secs = match tf {
        60 => 45,
        300 => 180,
        _ => 600,
    };
    let cap_limit = limit.clamp(10, 1500);
    {
        let guard = cache.read().await;
        if let Some((ts, bars)) = guard.get(&(instrument_idx, tf))
            && ts.elapsed().as_secs() < ttl_secs
            && !bars.is_empty()
        {
            return Some(MarketDataUpdate::BarsBatch {
                instrument_idx,
                timeframe_secs: tf,
                is_history: true,
                bars: bars.clone(),
            });
        }
    }

    match fetch_venue_klines(client, venue, testnet, raw_sym, tf, cap_limit).await {
        Ok(bars) if !bars.is_empty() => {
            cache
                .write()
                .await
                .insert((instrument_idx, tf), (Instant::now(), bars.clone()));
            Some(MarketDataUpdate::BarsBatch {
                instrument_idx,
                timeframe_secs: tf,
                is_history: true,
                bars,
            })
        }
        Ok(_) => None,
        Err(e) => {
            log::debug!("fetch_venue_klines failed ({raw_sym} tf={tf}s): {e:#}");
            None
        }
    }
}

async fn fetch_venue_klines(
    client: &HttpClient,
    venue: VenueArg,
    testnet: bool,
    raw_sym: &str,
    tf_secs: u32,
    limit: u32,
) -> anyhow::Result<Vec<WireHistoryBar>> {
    let mut bars = Vec::new();
    match venue {
        VenueArg::BinanceUsdm | VenueArg::BinanceSpot | VenueArg::BinanceCoinm => {
            let interval = match tf_secs {
                60 => "1m",
                300 => "5m",
                1800 => "30m",
                3600 => "1h",
                14400 => "4h",
                86400 => "1d",
                _ => "5m",
            };
            let base_sym = raw_sym.strip_suffix("-PERP").unwrap_or(raw_sym);
            let url = match (venue, testnet) {
                (VenueArg::BinanceUsdm, false) => format!(
                    "https://fapi.binance.com/fapi/v1/klines?symbol={base_sym}&interval={interval}&limit={limit}"
                ),
                (VenueArg::BinanceUsdm, true) => format!(
                    "https://testnet.binancefuture.com/fapi/v1/klines?symbol={base_sym}&interval={interval}&limit={limit}"
                ),
                (VenueArg::BinanceCoinm, false) => format!(
                    "https://dapi.binance.com/dapi/v1/klines?symbol={base_sym}&interval={interval}&limit={limit}"
                ),
                (VenueArg::BinanceCoinm, true) => format!(
                    "https://testnet.binancefuture.com/dapi/v1/klines?symbol={base_sym}&interval={interval}&limit={limit}"
                ),
                (VenueArg::BinanceSpot, false) => format!(
                    "https://api.binance.com/api/v3/klines?symbol={base_sym}&interval={interval}&limit={limit}"
                ),
                (VenueArg::BinanceSpot, true) => format!(
                    "https://testnet.binance.vision/api/v3/klines?symbol={base_sym}&interval={interval}&limit={limit}"
                ),
                _ => return Ok(bars),
            };
            let resp = client.get(url, None, None, Some(12), None).await?;
            if !resp.status.is_success() {
                anyhow::bail!("HTTP {}", resp.status.as_u16());
            }
            let json: serde_json::Value = serde_json::from_slice(&resp.body)?;
            if let Some(rows) = json.as_array() {
                for row in rows {
                    let Some(cols) = row.as_array() else {
                        continue;
                    };
                    if cols.len() < 8 {
                        continue;
                    }
                    let t_open_ms = val_as_i64(&cols[0]);
                    let open = val_as_f64(&cols[1]) as f32;
                    let high = val_as_f64(&cols[2]) as f32;
                    let low = val_as_f64(&cols[3]) as f32;
                    let close = val_as_f64(&cols[4]) as f32;
                    let volume = val_as_f64(&cols[5]) as f32;
                    let quote_volume = val_as_f64(&cols[7]) as f32;
                    if t_open_ms > 0 && close > 0.0 {
                        bars.push(WireHistoryBar {
                            t_open_ms,
                            open,
                            high,
                            low,
                            close,
                            volume,
                            quote_volume,
                        });
                    }
                }
            }
        }
        VenueArg::Bybit | VenueArg::BybitSpot => {
            let interval = match tf_secs {
                60 => "1",
                300 => "5",
                1800 => "30",
                3600 => "60",
                14400 => "240",
                86400 => "D",
                _ => "5",
            };
            let base = if testnet {
                "https://api-testnet.bybit.com"
            } else {
                "https://api.bybit.com"
            };
            let cat = if venue == VenueArg::BybitSpot {
                "spot"
            } else {
                "linear"
            };
            let url = format!(
                "{base}/v5/market/kline?category={cat}&symbol={raw_sym}&interval={interval}&limit={}",
                limit.min(1000)
            );
            let resp = client.get(url, None, None, Some(12), None).await?;
            if !resp.status.is_success() {
                anyhow::bail!("HTTP {}", resp.status.as_u16());
            }
            let json: serde_json::Value = serde_json::from_slice(&resp.body)?;
            if let Some(rows) = json
                .get("result")
                .and_then(|r| r.get("list"))
                .and_then(|l| l.as_array())
            {
                for row in rows.iter().rev() {
                    let Some(cols) = row.as_array() else {
                        continue;
                    };
                    if cols.len() < 7 {
                        continue;
                    }
                    let t_open_ms = val_as_i64(&cols[0]);
                    let open = val_as_f64(&cols[1]) as f32;
                    let high = val_as_f64(&cols[2]) as f32;
                    let low = val_as_f64(&cols[3]) as f32;
                    let close = val_as_f64(&cols[4]) as f32;
                    let volume = val_as_f64(&cols[5]) as f32;
                    let quote_volume = val_as_f64(&cols[6]) as f32;
                    if t_open_ms > 0 && close > 0.0 {
                        bars.push(WireHistoryBar {
                            t_open_ms,
                            open,
                            high,
                            low,
                            close,
                            volume,
                            quote_volume,
                        });
                    }
                }
            }
        }
        VenueArg::Okx | VenueArg::OkxSpot => {
            let interval = match tf_secs {
                60 => "1m",
                300 => "5m",
                1800 => "30m",
                3600 => "1H",
                14400 => "4H",
                86400 => "1D",
                _ => "5m",
            };
            let url = format!(
                "https://www.okx.com/api/v5/market/candles?instId={raw_sym}&bar={interval}&limit={}",
                limit.min(300)
            );
            let resp = client.get(url, None, None, Some(12), None).await?;
            if !resp.status.is_success() {
                anyhow::bail!("HTTP {}", resp.status.as_u16());
            }
            let json: serde_json::Value = serde_json::from_slice(&resp.body)?;
            if let Some(rows) = json.get("data").and_then(|d| d.as_array()) {
                for row in rows.iter().rev() {
                    let Some(cols) = row.as_array() else {
                        continue;
                    };
                    if cols.len() < 8 {
                        continue;
                    }
                    let t_open_ms = val_as_i64(&cols[0]);
                    let open = val_as_f64(&cols[1]) as f32;
                    let high = val_as_f64(&cols[2]) as f32;
                    let low = val_as_f64(&cols[3]) as f32;
                    let close = val_as_f64(&cols[4]) as f32;
                    let volume = val_as_f64(&cols[5]) as f32;
                    let qv = val_as_f64(&cols[7]) as f32;
                    let quote_volume = if qv > 0.0 { qv } else { volume * close };
                    if t_open_ms > 0 && close > 0.0 {
                        bars.push(WireHistoryBar {
                            t_open_ms,
                            open,
                            high,
                            low,
                            close,
                            volume,
                            quote_volume,
                        });
                    }
                }
            }
        }
        VenueArg::Hyperliquid | VenueArg::HyperliquidSpot => {
            let interval = match tf_secs {
                60 => "1m",
                300 => "5m",
                1800 => "30m",
                3600 => "1h",
                14400 => "4h",
                86400 => "1d",
                _ => "5m",
            };
            let url = if testnet {
                "https://api.hyperliquid-testnet.xyz/info"
            } else {
                "https://api.hyperliquid.xyz/info"
            };
            let now_ms = (unix_nanos_now().as_u64() / 1_000_000) as i64;
            let start_ms = now_ms - (i64::from(limit) * i64::from(tf_secs) * 1_000);
            let coin = raw_sym.split('-').next().unwrap_or(raw_sym);
            let payload = serde_json::json!({
                "type": "candleSnapshot",
                "req": {
                    "coin": coin,
                    "interval": interval,
                    "startTime": start_ms,
                    "endTime": now_ms,
                }
            });
            let mut headers = HashMap::new();
            headers.insert("Content-Type".to_string(), "application/json".to_string());
            let body = Some(serde_json::to_vec(&payload)?);
            let resp = client
                .post(url.to_string(), None, Some(headers), body, Some(12), None)
                .await?;
            if !resp.status.is_success() {
                anyhow::bail!("HTTP {}", resp.status.as_u16());
            }
            let json: serde_json::Value = serde_json::from_slice(&resp.body)?;
            if let Some(rows) = json.as_array() {
                for row in rows {
                    let t_open_ms = row.get("t").map(val_as_i64).unwrap_or(0);
                    let open = row.get("o").map(val_as_f64).unwrap_or(0.0) as f32;
                    let high = row.get("h").map(val_as_f64).unwrap_or(0.0) as f32;
                    let low = row.get("l").map(val_as_f64).unwrap_or(0.0) as f32;
                    let close = row.get("c").map(val_as_f64).unwrap_or(0.0) as f32;
                    let volume = row.get("v").map(val_as_f64).unwrap_or(0.0) as f32;
                    if t_open_ms > 0 && close > 0.0 {
                        bars.push(WireHistoryBar {
                            t_open_ms,
                            open,
                            high,
                            low,
                            close,
                            volume,
                            quote_volume: volume * close,
                        });
                    }
                }
            }
        }
        VenueArg::Sim => {}
    }
    Ok(bars)
}
