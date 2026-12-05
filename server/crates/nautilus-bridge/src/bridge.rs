use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nautilus_backtest::{
    config::{BacktestEngineConfig, SimulatedVenueConfig},
    engine::BacktestEngine,
};
use nautilus_common::msgbus::{self, MStr, MessagingSwitchboard, Pattern, TypedHandler};
use nautilus_core::UnixNanos;
use nautilus_data::engine::config::DataEngineConfig;
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_model::{
    data::{BookOrder, Data, OrderBookDelta, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AccountType, AggressorSide, BookAction, BookType, OmsType, OrderSide, RecordFlag},
    events::{AccountState, OrderEventAny, PositionEvent},
    identifiers::{InstrumentId, Symbol, TradeId, TraderId, Venue},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    types::{Currency, Money, Price, Quantity},
};
use nautilus_moon_proto::{
    AdapterKind, BridgeServerMsg, ExecutionUpdate, InstrumentMeta, ManualTradingCommand,
    MarketDataUpdate, NodeMode, StrategySchemaMeta, WireHistoryBar, WireTickerStats,
};
use rust_decimal_macros::dec;
use tokio::sync::{broadcast, mpsc, oneshot, watch};

use crate::config::{BridgeRuntimeConfig, VenueArg};
use crate::mapping::{
    account_state_to_wire, book_deltas_to_wire, build_trading_command, instrument_to_meta,
    order_event_to_wire, position_event_to_wire, quote_to_wire, trade_to_wire,
};
use crate::schema::StrategyRegistry;

pub struct BridgeControl {
    pub cmd_tx: mpsc::UnboundedSender<InboundBridgeTask>,
    pub broadcast_tx: broadcast::Sender<BridgeServerMsg>,
    pub catalog_rx: watch::Receiver<Vec<InstrumentMeta>>,
    pub schemas_rx: watch::Receiver<Vec<StrategySchemaMeta>>,
    pub tickers_rx: watch::Receiver<Vec<WireTickerStats>>,
    pub account_rx: watch::Receiver<Option<ExecutionUpdate>>,
    pub mode: NodeMode,
    pub trader_id: String,
    pub adapters: Vec<AdapterKind>,
}

pub enum InboundBridgeTask {
    SubscribeInstrument {
        instrument_idx: u32,
        include_book: bool,
        include_trades: bool,
        include_quotes: bool,
    },
    RequestBars {
        instrument_idx: u32,
        timeframe_secs: u32,
        limit: u32,
        reply_tx: oneshot::Sender<Option<MarketDataUpdate>>,
    },
    ExecuteCommand {
        cmd: ManualTradingCommand,
        ack_tx: oneshot::Sender<(bool, String)>,
    },
    ResyncBook {
        instrument_idx: u32,
        reply_tx: oneshot::Sender<Option<MarketDataUpdate>>,
    },
}

#[derive(Debug, Clone)]
enum KernelMsgBusEvent {
    Trade(TradeTick),
    Quote(QuoteTick),
    BookDeltas(OrderBookDeltas),
    Order(OrderEventAny, nautilus_model::orders::OrderAny),
    Position(PositionEvent),
    Account(AccountState),
}

fn unix_nanos_now() -> UnixNanos {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1_700_000_000_000_000_000);
    UnixNanos::from(nanos)
}

fn sim_price(inst: &InstrumentAny, value: f64) -> Price {
    // Синтетический поток строится вокруг положительной цены. Точность цены и шаг
    // инструмента различаются, поэтому после округления к точности выравниваем raw по сетке.
    let raw = inst.make_price(value).raw();
    let step = inst.price_increment().raw();
    Price::from_raw(((raw + step / 2) / step) * step, inst.price_precision())
}

fn build_demo_instruments() -> anyhow::Result<Vec<InstrumentAny>> {
    let usdt = Currency::USDT();
    let btc = Currency::get_or_create_crypto("BTC");
    let eth = Currency::get_or_create_crypto("ETH");
    let ts = unix_nanos_now();

    let btc_perp = CryptoPerpetual::builder()
        .instrument_id(InstrumentId::from("BTCUSDT-PERP.SIM"))
        .raw_symbol(Symbol::from("BTCUSDT"))
        .base_currency(btc)
        .quote_currency(usdt)
        .settlement_currency(usdt)
        .is_inverse(false)
        .price_precision(2)
        .size_precision(4)
        .price_increment(Price::from("0.10"))
        .size_increment(Quantity::from("0.0010"))
        .min_quantity(Quantity::from("0.0010"))
        .min_notional(Money::from_decimal(dec!(5), usdt)?)
        .margin_init(dec!(0.05))
        .margin_maint(dec!(0.025))
        .ts_event(ts)
        .ts_init(ts)
        .build()?;

    let eth_perp = CryptoPerpetual::builder()
        .instrument_id(InstrumentId::from("ETHUSDT-PERP.SIM"))
        .raw_symbol(Symbol::from("ETHUSDT"))
        .base_currency(eth)
        .quote_currency(usdt)
        .settlement_currency(usdt)
        .is_inverse(false)
        .price_precision(2)
        .size_precision(3)
        .price_increment(Price::from("0.05"))
        .size_increment(Quantity::from("0.010"))
        .min_quantity(Quantity::from("0.010"))
        .min_notional(Money::from_decimal(dec!(5), usdt)?)
        .margin_init(dec!(0.05))
        .margin_maint(dec!(0.025))
        .ts_event(ts)
        .ts_init(ts)
        .build()?;

    Ok(vec![
        InstrumentAny::CryptoPerpetual(btc_perp),
        InstrumentAny::CryptoPerpetual(eth_perp),
    ])
}

/// Starts the single-threaded NautilusKernel (SimulatedExchange in Sim/Sandbox mode,
/// or LiveNode when compiled with `--features live --mode live`) on a dedicated OS thread
/// because `NautilusKernel` uses `Rc<RefCell<_>>` (`!Send`).
#[allow(dead_code)]
pub fn spawn_nautilus_kernel_thread(
    mode: NodeMode,
    trader_id_str: String,
) -> anyhow::Result<BridgeControl> {
    spawn_nautilus_kernel_thread_with_config(BridgeRuntimeConfig {
        mode,
        venue: if mode == NodeMode::Live {
            VenueArg::BinanceUsdm
        } else {
            VenueArg::Sim
        },
        trader_id: trader_id_str,
        testnet: false,
        read_only: false,
        creds: None,
    })
}

pub fn spawn_nautilus_kernel_thread_with_config(
    cfg: BridgeRuntimeConfig,
) -> anyhow::Result<BridgeControl> {
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<InboundBridgeTask>();
    let (broadcast_tx, _) = broadcast::channel::<BridgeServerMsg>(4096);
    let (catalog_tx, catalog_rx) = watch::channel(Vec::new());
    let (schemas_tx, schemas_rx) = watch::channel(Vec::new());
    let (tickers_tx, tickers_rx) = watch::channel(Vec::new());
    let (account_tx, account_rx) = watch::channel(None);

    let broadcast_clone = broadcast_tx.clone();
    let cfg_clone = cfg.clone();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel::<anyhow::Result<()>>();

    std::thread::Builder::new()
        .name("nautilus-kernel".to_string())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = ready_tx.send(Err(e.into()));
                    return;
                }
            };

            let local = tokio::task::LocalSet::new();
            local.block_on(&rt, async move {
                let res = if cfg_clone.venue != VenueArg::Sim {
                    crate::live_bridge::run_live_kernel_loop(
                        cfg_clone,
                        cmd_rx,
                        broadcast_clone,
                        catalog_tx,
                        schemas_tx,
                        tickers_tx,
                        account_tx,
                        ready_tx,
                    )
                    .await
                } else {
                    run_kernel_loop(
                        cfg_clone.mode,
                        &cfg_clone.trader_id,
                        &mut cmd_rx,
                        broadcast_clone,
                        catalog_tx,
                        schemas_tx,
                        ready_tx,
                    )
                    .await
                };
                if let Err(e) = res {
                    log::error!("Nautilus kernel exited with error: {e:#}");
                }
            });
        })?;

    ready_rx
        .recv()
        .map_err(|e| anyhow::anyhow!("kernel startup channel dropped: {e}"))??;

    let adapters = if cfg.venue == VenueArg::Sim {
        vec![AdapterKind::Simulated]
    } else {
        vec![cfg.venue.adapter_kind()]
    };

    Ok(BridgeControl {
        cmd_tx,
        broadcast_tx,
        catalog_rx,
        schemas_rx,
        tickers_rx,
        account_rx,
        mode: cfg.mode,
        trader_id: cfg.trader_id,
        adapters,
    })
}

async fn run_kernel_loop(
    mode: NodeMode,
    trader_id_str: &str,
    cmd_rx: &mut mpsc::UnboundedReceiver<InboundBridgeTask>,
    broadcast_tx: broadcast::Sender<BridgeServerMsg>,
    catalog_tx: watch::Sender<Vec<InstrumentMeta>>,
    schemas_tx: watch::Sender<Vec<StrategySchemaMeta>>,
    ready_tx: std::sync::mpsc::Sender<anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let trader_id = TraderId::from(trader_id_str);
    let data_engine_cfg = DataEngineConfig::builder()
        .emit_quotes_from_book(true)
        .build();
    let engine_cfg = BacktestEngineConfig::builder()
        .trader_id(trader_id)
        .data_engine(data_engine_cfg)
        .bypass_logging(false)
        .build();

    let mut engine = BacktestEngine::new(engine_cfg)?;
    let sim_venue = Venue::from("SIM");
    let usdt = Currency::USDT();
    let venue_cfg = SimulatedVenueConfig::builder()
        .venue(sim_venue)
        .oms_type(OmsType::Netting)
        .account_type(AccountType::Margin)
        .book_type(BookType::L2_MBP)
        .starting_balances(vec![Money::from_decimal(dec!(100_000), usdt)?])
        .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
        .trade_execution(true)
        .build()?;
    engine.add_venue(venue_cfg)?;

    let instruments = build_demo_instruments()?;
    let mut idx_lookup: HashMap<InstrumentId, u32> = HashMap::new();
    let mut by_idx: HashMap<u32, InstrumentAny> = HashMap::new();
    let mut metas = Vec::with_capacity(instruments.len());

    for (idx, inst) in instruments.into_iter().enumerate() {
        let u_idx = (idx as u32) + 1;
        engine.add_instrument(&inst)?;
        idx_lookup.insert(inst.id(), u_idx);
        metas.push(instrument_to_meta(u_idx, &inst));
        by_idx.insert(u_idx, inst);
    }

    let mut registry = StrategyRegistry::default();
    let ema = crate::ema::EmaStrategy::new(by_idx.values().cloned().collect())?;
    registry.ema = Some(ema.state.clone());
    engine.add_strategy(ema)?;
    let _ = catalog_tx.send(metas);
    let _ = schemas_tx.send(registry.snapshot());

    // Регистрация подписок на MessageBus (внутри того же потока!)
    let (bus_tx, mut bus_rx) = mpsc::unbounded_channel::<KernelMsgBusEvent>();
    {
        let tx = bus_tx.clone();
        msgbus::subscribe_trades(
            MStr::<Pattern>::from("data.trades.*"),
            TypedHandler::from(move |t: &TradeTick| {
                let _ = tx.send(KernelMsgBusEvent::Trade(*t));
            }),
            None,
        );
    }
    {
        let tx = bus_tx.clone();
        msgbus::subscribe_quotes(
            MStr::<Pattern>::from("data.quotes.*"),
            TypedHandler::from(move |q: &QuoteTick| {
                let _ = tx.send(KernelMsgBusEvent::Quote(*q));
            }),
            None,
        );
    }
    {
        let tx = bus_tx.clone();
        msgbus::subscribe_book_deltas(
            MStr::<Pattern>::from("data.book.deltas.*"),
            TypedHandler::from(move |d: &OrderBookDeltas| {
                let _ = tx.send(KernelMsgBusEvent::BookDeltas(d.clone()));
            }),
            None,
        );
    }
    {
        let tx = bus_tx.clone();
        let order_cache = engine.kernel().cache.clone();
        msgbus::subscribe_order_events(
            MStr::<Pattern>::from("events.order.*"),
            TypedHandler::from(move |ev: &OrderEventAny| {
                if let Some(order) = order_cache.borrow().order_owned(&ev.client_order_id()) {
                    let _ = tx.send(KernelMsgBusEvent::Order(ev.clone(), order));
                }
            }),
            None,
        );
    }
    {
        let tx = bus_tx.clone();
        msgbus::subscribe_position_events(
            MStr::<Pattern>::from("events.position.*"),
            TypedHandler::from(move |ev: &PositionEvent| {
                let _ = tx.send(KernelMsgBusEvent::Position(ev.clone()));
            }),
            None,
        );
    }
    {
        let tx = bus_tx.clone();
        msgbus::subscribe_account_state(
            MStr::<Pattern>::from("events.account.*"),
            TypedHandler::from(move |acc: &AccountState| {
                let _ = tx.send(KernelMsgBusEvent::Account(acc.clone()));
            }),
            None,
        );
    }

    // Сигнал готовности
    let _ = ready_tx.send(Ok(()));

    let mut tick_interval = tokio::time::interval(Duration::from_millis(250));
    let mut sim_step: u64 = 0;
    let mut base_ts = unix_nanos_now().as_u64();
    let mut order_uid_map: HashMap<String, u64> = HashMap::new();
    let mut next_order_uid: u64 = 1;
    let mut last_book_snapshots: HashMap<u32, MarketDataUpdate> = HashMap::new();
    let is_simulated = mode != NodeMode::Live;

    loop {
        tokio::select! {
            _ = tick_interval.tick() => {
                sim_step += 1;
                base_ts += 250_000_000;
                let ts = UnixNanos::from(base_ts);

                // Детерминированный wave/random-walk для режима симуляции
                let wave = ((sim_step as f64) * 0.23).sin() * 14.5 + ((sim_step as f64) * 0.07).cos() * 6.0;
                let mid_btc = (96_500.0 + wave).max(1000.0);
                let mid_eth = (3_420.0 + wave * 0.08).max(50.0);

                let mut batch: Vec<Data> = Vec::with_capacity(6);
                let snap_seq = sim_step;

                for (&inst_idx, inst) in &by_idx {
                    let is_btc = inst.id().symbol.as_str().starts_with("BTC");
                    let mid = if is_btc { mid_btc } else { mid_eth };
                    let spread = if is_btc { 1.0 } else { 0.25 };
                    let pp = inst.price_precision();
                    let sp = inst.size_precision();

                    let mut deltas = Vec::with_capacity(7);
                    deltas.push(OrderBookDelta::new(
                        inst.id(),
                        BookAction::Clear,
                        BookOrder::new(OrderSide::Buy, Price::new(0.0, pp), Quantity::new(0.0, sp), 0),
                        RecordFlag::F_SNAPSHOT as u8,
                        snap_seq,
                        ts,
                        ts,
                    ));

                    for lvl in 0..3 {
                        let bid_px = sim_price(inst, mid - spread * (0.5 + lvl as f64));
                        let ask_px = sim_price(inst, mid + spread * (0.5 + lvl as f64));
                        let qty = inst.make_qty(0.25 + (lvl as f64) * 0.4, None);
                        deltas.push(OrderBookDelta::new(
                            inst.id(),
                            BookAction::Add,
                            BookOrder::new(OrderSide::Buy, bid_px, qty, (lvl as u64) + 1),
                            RecordFlag::F_SNAPSHOT as u8,
                            snap_seq,
                            ts,
                            ts,
                        ));
                        let is_last = lvl == 2;
                        let flags = if is_last {
                            (RecordFlag::F_SNAPSHOT as u8) | (RecordFlag::F_LAST as u8)
                        } else {
                            RecordFlag::F_SNAPSHOT as u8
                        };
                        deltas.push(OrderBookDelta::new(
                            inst.id(),
                            BookAction::Add,
                            BookOrder::new(OrderSide::Sell, ask_px, qty, (lvl as u64) + 101),
                            flags,
                            snap_seq,
                            ts,
                            ts,
                        ));
                    }

                    let ob_deltas = OrderBookDeltas::new(inst.id(), deltas);
                    last_book_snapshots.insert(inst_idx, book_deltas_to_wire(inst_idx, &ob_deltas, true));
                    batch.push(Data::from(ob_deltas));

                    let is_buy = sim_step % 2 == 0;
                    let trade_px = sim_price(inst, if is_buy { mid + spread * 0.5 } else { mid - spread * 0.5 });
                    let trade_qty = inst.make_qty(0.05 + ((sim_step % 5) as f64) * 0.02, None);
                    let trade = TradeTick::new(
                        inst.id(),
                        trade_px,
                        trade_qty,
                        if is_buy { AggressorSide::Buy } else { AggressorSide::Sell },
                        TradeId::from(format!("T{sim_step}-{inst_idx}").as_str()),
                        ts,
                        ts,
                    );
                    batch.push(Data::Trade(trade));

                }

                if let Err(e) = engine.add_data(batch, None, true, true) {
                    log::warn!("add_data failed: {e:#}");
                } else if let Err(e) = engine.run(Some(ts), Some(ts), None, true) {
                    log::warn!("streaming BacktestEngine step failed: {e:#}");
                }

                drain_msgbus_events(
                    &mut bus_rx,
                    &idx_lookup,
                    &mut order_uid_map,
                    &mut next_order_uid,
                    is_simulated,
                    &broadcast_tx,
                );
            }
            Some(task) = cmd_rx.recv() => {
                match task {
                    InboundBridgeTask::ExecuteCommand { cmd, ack_tx } => {
                        match cmd {
                            ManualTradingCommand::UpdateStrategyConfig { cmd_seq: _, strategy_id, json_patch } => {
                                let id = nautilus_model::identifiers::StrategyId::from(crate::ema::ID);
                                let exposed = {
                                    let cache = engine.kernel().cache.borrow();
                                    !cache.positions_open(None, None, Some(&id), None, None).is_empty()
                                        || !cache.orders_open(None, None, Some(&id), None, None).is_empty()
                                        || !cache.orders_inflight(None, None, Some(&id), None, None).is_empty()
                                };
                                let res = registry.update_config(&strategy_id, &json_patch, exposed);
                                match res {
                                    Ok(()) => {
                                        let snap = registry.snapshot();
                                        schemas_tx.send_replace(snap);
                                        let message = if strategy_id == crate::ema::ID {
                                            registry.ema.as_ref().expect("EMA зарегистрирована").borrow().applied_message()
                                        } else {
                                            format!("Параметры {strategy_id} обновлены")
                                        };
                                        let _ = ack_tx.send((true, message));
                                    }
                                    Err(e) => {
                                        let _ = ack_tx.send((false, format!("{e:#}")));
                                    }
                                }
                            }
                            ManualTradingCommand::SetStrategyRunning { cmd_seq: _, strategy_id, running } => {
                                match registry.set_running(&strategy_id, running) {
                                    Ok(()) => {
                                        let snap = registry.snapshot();
                                        schemas_tx.send_replace(snap);
                                        let _ = ack_tx.send((true, format!("{strategy_id} {}", if running { "запущена" } else { "остановлена" })));
                                    }
                                    Err(e) => {
                                        let _ = ack_tx.send((false, format!("{e:#}")));
                                    }
                                }
                            }
                            other => {
                                let inst_idx = match &other {
                                    ManualTradingCommand::SubmitOrder { instrument_idx, .. }
                                    | ManualTradingCommand::ModifyOrder { instrument_idx, .. }
                                    | ManualTradingCommand::CancelOrder { instrument_idx, .. }
                                    | ManualTradingCommand::CancelAllOrders { instrument_idx, .. } => *instrument_idx,
                                    _ => 0,
                                };
                                let Some(inst) = by_idx.get(&inst_idx) else {
                                    let _ = ack_tx.send((false, format!("unknown instrument_idx {inst_idx}")));
                                    continue;
                                };
                                let ts_now = engine.kernel().clock.borrow().timestamp_ns();
                                match build_trading_command(trader_id, inst, &other, ts_now) {
                                    Ok((trading_cmd, maybe_order)) => {
                                        if let Some(order) = maybe_order {
                                            if let Err(e) = engine
                                                .kernel()
                                                .cache
                                                .borrow_mut()
                                                .add_order(order, None, None, true)
                                            {
                                                let _ = ack_tx.send((
                                                    false,
                                                    format!("cache add_order failed: {e}"),
                                                ));
                                                continue;
                                            }
                                        }
                                        let endpoint = MessagingSwitchboard::risk_engine_queue_execute();
                                        msgbus::send_trading_command(endpoint, trading_cmd);
                                        // Продвигаем шаг в SimulatedExchange, чтобы команда немедленно исполнилась
                                        let step_ts = UnixNanos::from(base_ts + 1_000_000);
                                        base_ts = step_ts.as_u64();
                                        let _ = engine.run(Some(step_ts), Some(step_ts), None, true);
                                        drain_msgbus_events(
                                            &mut bus_rx,
                                            &idx_lookup,
                                            &mut order_uid_map,
                                            &mut next_order_uid,
                                            is_simulated,
                                            &broadcast_tx,
                                        );
                                        let _ = ack_tx.send((true, "dispatched to RiskEngine".into()));
                                    }
                                    Err(e) => {
                                        let _ = ack_tx.send((false, format!("{e:#}")));
                                    }
                                }
                            }
                        }
                    }
                    InboundBridgeTask::SubscribeInstrument { .. } => {}
                    InboundBridgeTask::RequestBars {
                        instrument_idx,
                        timeframe_secs,
                        limit,
                        reply_tx,
                    } => {
                        let base_price = if instrument_idx == 1 { 96_500.0_f64 } else { 3_250.0_f64 };
                        let tf_ms = (i64::from(timeframe_secs.max(60))) * 1_000;
                        let now_ms = (unix_nanos_now().as_u64() / 1_000_000) as i64;
                        let end_bucket = (now_ms / tf_ms) * tf_ms;
                        let count = limit.clamp(10, 500) as i64;
                        let mut bars = Vec::with_capacity(count as usize);
                        for i in (1..=count).rev() {
                            let t_open_ms = end_bucket - i * tf_ms;
                            let phase = (t_open_ms as f64) / 300_000.0;
                            let prev = base_price + (phase - 0.1).sin() * (base_price * 0.004);
                            let close = base_price + phase.sin() * (base_price * 0.004);
                            let mid = prev.max(close);
                            let lo = prev.min(close) - base_price * 0.0008;
                            let hi = mid + base_price * 0.0008;
                            let vol = (15.0 + (phase * 1.7).cos().abs() * 25.0) as f32;
                            bars.push(WireHistoryBar {
                                t_open_ms,
                                open: prev as f32,
                                high: hi as f32,
                                low: lo as f32,
                                close: close as f32,
                                volume: vol,
                                quote_volume: vol * (close as f32),
                            });
                        }
                        let _ = reply_tx.send(Some(MarketDataUpdate::BarsBatch {
                            instrument_idx,
                            timeframe_secs,
                            is_history: true,
                            bars,
                        }));
                    }
                    InboundBridgeTask::ResyncBook { instrument_idx, reply_tx } => {
                        let _ = reply_tx.send(last_book_snapshots.get(&instrument_idx).cloned());
                    }
                }
            }
        }
    }
}

fn drain_msgbus_events(
    bus_rx: &mut mpsc::UnboundedReceiver<KernelMsgBusEvent>,
    idx_lookup: &HashMap<InstrumentId, u32>,
    uid_lookup: &mut HashMap<String, u64>,
    next_uid: &mut u64,
    is_simulated: bool,
    broadcast_tx: &broadcast::Sender<BridgeServerMsg>,
) {
    let mut trade_batches: HashMap<u32, Vec<nautilus_moon_proto::WireTradeTick>> = HashMap::new();

    while let Ok(ev) = bus_rx.try_recv() {
        match ev {
            KernelMsgBusEvent::Trade(t) => {
                if let Some(&idx) = idx_lookup.get(&t.instrument_id) {
                    trade_batches.entry(idx).or_default().push(trade_to_wire(&t));
                }
            }
            KernelMsgBusEvent::Quote(q) => {
                if let Some(&idx) = idx_lookup.get(&q.instrument_id) {
                    let _ = broadcast_tx.send(BridgeServerMsg::MarketData(
                        MarketDataUpdate::Quote(quote_to_wire(idx, &q)),
                    ));
                }
            }
            KernelMsgBusEvent::BookDeltas(d) => {
                if let Some(&idx) = idx_lookup.get(&d.instrument_id) {
                    let is_snap = d
                        .deltas
                        .first()
                        .is_some_and(|x| x.action == BookAction::Clear);
                    let _ = broadcast_tx.send(BridgeServerMsg::MarketData(
                        book_deltas_to_wire(idx, &d, is_snap),
                    ));
                }
            }
            KernelMsgBusEvent::Order(o, order) => {
                if let Some(exec) =
                    order_event_to_wire(&o, &order, idx_lookup, uid_lookup, next_uid, is_simulated)
                {
                    let _ = broadcast_tx.send(BridgeServerMsg::Execution(exec));
                }
            }
            KernelMsgBusEvent::Position(p) => {
                let exec = position_event_to_wire(&p, idx_lookup);
                let _ = broadcast_tx.send(BridgeServerMsg::Execution(exec));
            }
            KernelMsgBusEvent::Account(a) => {
                let _ = broadcast_tx.send(BridgeServerMsg::Execution(account_state_to_wire(&a)));
            }
        }
    }

    for (instrument_idx, items) in trade_batches {
        if !items.is_empty() {
            let _ = broadcast_tx.send(BridgeServerMsg::MarketData(
                MarketDataUpdate::TradeBatch {
                    instrument_idx,
                    items,
                },
            ));
        }
    }
}
