use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u16 = 2;

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq,
)]
#[repr(u8)]
pub enum NodeMode {
    Simulation = 0,
    Sandbox = 1,
    Live = 2,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Hash,
)]
#[repr(u16)]
pub enum AdapterKind {
    Simulated = 0,
    Binance = 1,
    Bybit = 2,
    Okx = 3,
    Hyperliquid = 4,
    Dydx = 5,
    InteractiveBrokers = 6,
    Databento = 7,
    Polymarket = 8,
    Kalshi = 9,
    Deribit = 10,
    Kraken = 11,
    Coinbase = 12,
    Betfair = 13,
    Lighter = 14,
    Derive = 15,
    ArchitectAx = 16,
    Tardis = 17,
    CoinApi = 18,
    FinFeed = 19,
    Blockchain = 20,
    Sandbox = 21,
}

impl AdapterKind {
    pub const ALL: &'static [AdapterKind] = &[
        Self::Simulated,
        Self::Binance,
        Self::Bybit,
        Self::Okx,
        Self::Hyperliquid,
        Self::Dydx,
        Self::InteractiveBrokers,
        Self::Databento,
        Self::Polymarket,
        Self::Kalshi,
        Self::Deribit,
        Self::Kraken,
        Self::Coinbase,
        Self::Betfair,
        Self::Lighter,
        Self::Derive,
        Self::ArchitectAx,
        Self::Tardis,
        Self::CoinApi,
        Self::FinFeed,
        Self::Blockchain,
        Self::Sandbox,
    ];

    pub fn display_name(self) -> &'static str {
        match self {
            Self::Simulated => "SimulatedExchange (Backtest / What-If)",
            Self::Binance => "Binance (Spot / Futures)",
            Self::Bybit => "Bybit (Spot / Linear / Inverse)",
            Self::Okx => "OKX (Spot / Swap / Futures)",
            Self::Hyperliquid => "Hyperliquid (DEX Perps / Spot)",
            Self::Dydx => "dYdX v4 (DEX)",
            Self::InteractiveBrokers => "Interactive Brokers (IBKR)",
            Self::Databento => "Databento (Market Data)",
            Self::Polymarket => "Polymarket (Prediction DEX)",
            Self::Kalshi => "Kalshi (Prediction CEX)",
            Self::Deribit => "Deribit (Options / Futures)",
            Self::Kraken => "Kraken (Spot / Futures)",
            Self::Coinbase => "Coinbase Advanced",
            Self::Betfair => "Betfair Exchange",
            Self::Lighter => "Lighter DEX",
            Self::Derive => "Derive (Options)",
            Self::ArchitectAx => "Architect AX",
            Self::Tardis => "Tardis.dev (Historical)",
            Self::CoinApi => "CoinAPI",
            Self::FinFeed => "FinFeedAPI",
            Self::Blockchain => "On-Chain EVM / HyperSync",
            Self::Sandbox => "Sandbox (Live Feed Paper)",
        }
    }

    pub fn venue_code(self) -> &'static str {
        match self {
            Self::Simulated => "SIM",
            Self::Binance => "BINANCE",
            Self::Bybit => "BYBIT",
            Self::Okx => "OKX",
            Self::Hyperliquid => "HYPERLIQUID",
            Self::Dydx => "DYDX",
            Self::InteractiveBrokers => "INTERACTIVE_BROKERS",
            Self::Databento => "DATABENTO",
            Self::Polymarket => "POLYMARKET",
            Self::Kalshi => "KALSHI",
            Self::Deribit => "DERIBIT",
            Self::Kraken => "KRAKEN",
            Self::Coinbase => "COINBASE",
            Self::Betfair => "BETFAIR",
            Self::Lighter => "LIGHTER",
            Self::Derive => "DERIVE",
            Self::ArchitectAx => "ARCHITECT_AX",
            Self::Tardis => "TARDIS",
            Self::CoinApi => "COINAPI",
            Self::FinFeed => "FINFEED",
            Self::Blockchain => "BLOCKCHAIN",
            Self::Sandbox => "SANDBOX",
        }
    }

    pub fn required_credential_fields(self) -> &'static [&'static str] {
        match self {
            Self::Simulated | Self::Sandbox => &[],
            Self::Binance | Self::Bybit | Self::Deribit | Self::Kraken | Self::Coinbase => {
                &["api_key", "api_secret"]
            }
            Self::Okx | Self::Polymarket => &["api_key", "api_secret", "passphrase"],
            Self::Hyperliquid | Self::Dydx | Self::Derive | Self::Lighter => &["private_key"],
            Self::InteractiveBrokers => &["gateway_host", "gateway_port", "client_id"],
            Self::Databento | Self::Tardis | Self::CoinApi | Self::FinFeed | Self::Kalshi => {
                &["api_key"]
            }
            Self::Betfair => &["username", "password", "app_key"],
            Self::ArchitectAx => &["api_key", "api_secret"],
            Self::Blockchain => &["rpc_url", "hypersync_url"],
        }
    }
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, PartialEq, Eq,
)]
pub enum BridgeClientMsg {
    AuthHello {
        protocol_version: u16,
        auth_token: String,
        client_name: String,
    },
    SubscribeInstrument {
        instrument_idx: u32,
        include_book: bool,
        include_trades: bool,
        include_quotes: bool,
    },
    UnsubscribeInstrument {
        instrument_idx: u32,
    },
    RequestBookResync {
        instrument_idx: u32,
    },
    RequestBars {
        instrument_idx: u32,
        timeframe_secs: u32,
        limit: u32,
    },
    Command(ManualTradingCommand),
    Ping {
        client_ts_ns: u64,
    },
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone,
)]
pub enum BridgeServerMsg {
    AuthAck {
        protocol_version: u16,
        mode: NodeMode,
        trader_id: String,
        node_name: String,
        adapters: Vec<AdapterKind>,
    },
    AuthRejected {
        reason: String,
    },
    InstrumentCatalog(Vec<InstrumentMeta>),
    StrategySchemas(Vec<StrategySchemaMeta>),
    MarketData(MarketDataUpdate),
    Execution(ExecutionUpdate),
    CommandAck {
        cmd_seq: u64,
        accepted: bool,
        message: String,
    },
    Pong {
        client_ts_ns: u64,
        server_ts_ns: u64,
    },
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone,
)]
pub struct InstrumentMeta {
    pub instrument_idx: u32,
    pub instrument_id: String,
    pub symbol: String,
    pub venue: String,
    pub base_currency: String,
    pub quote_currency: String,
    pub price_precision: u8,
    pub size_precision: u8,
    pub price_increment: f64,
    pub size_increment: f64,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone,
)]
pub struct StrategySchemaMeta {
    pub strategy_id: String,
    pub kind: String,
    pub running: bool,
    pub json_schema: String,
    pub current_values_json: String,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy,
)]
pub struct WireTickerStats {
    pub instrument_idx: u32,
    pub last_price: f64,
    pub bid_price: f64,
    pub ask_price: f64,
    pub volume_24h_usd: f64,
    pub price_change_pct_24h: f64,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy,
)]
pub struct WireHistoryBar {
    pub t_open_ms: i64,
    pub open: f32,
    pub high: f32,
    pub low: f32,
    pub close: f32,
    pub volume: f32,
    pub quote_volume: f32,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone,
)]
pub enum MarketDataUpdate {
    TradeBatch {
        instrument_idx: u32,
        items: Vec<WireTradeTick>,
    },
    Quote(WireQuoteTick),
    BookDeltas {
        instrument_idx: u32,
        sequence: u64,
        is_snapshot: bool,
        ts_event_ns: u64,
        deltas: Vec<WireBookDelta>,
    },
    Bar(WireBar),
    BarsBatch {
        instrument_idx: u32,
        timeframe_secs: u32,
        is_history: bool,
        bars: Vec<WireHistoryBar>,
    },
    TickerSnapshot(Vec<WireTickerStats>),
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy,
)]
pub struct WireTradeTick {
    pub price_raw: i128,
    pub size_raw: u128,
    pub price_precision: u8,
    pub size_precision: u8,
    pub is_buyer_aggressor: bool,
    pub ts_event_ns: u64,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy,
)]
/// Обе цены закодированы в price_precision, оба количества — в size_precision.
pub struct WireQuoteTick {
    pub instrument_idx: u32,
    pub bid_raw: i128,
    pub ask_raw: i128,
    pub bid_size_raw: u128,
    pub ask_size_raw: u128,
    pub price_precision: u8,
    pub size_precision: u8,
    pub ts_event_ns: u64,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq,
)]
#[repr(u8)]
pub enum WireBookAction {
    Add = 1,
    Update = 2,
    Delete = 3,
    Clear = 4,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq,
)]
#[repr(u8)]
pub enum OrderSideWire {
    Buy = 1,
    Sell = 2,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq,
)]
#[repr(u8)]
pub enum OrderTypeWire {
    Market = 1,
    Limit = 2,
    StopMarket = 3,
    StopLimit = 4,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq,
)]
#[repr(u8)]
pub enum TimeInForceWire {
    Gtc = 1,
    Ioc = 2,
    Fok = 3,
    Day = 4,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy,
)]
pub struct WireBookDelta {
    pub action: WireBookAction,
    pub side: OrderSideWire,
    pub price_raw: i128,
    pub size_raw: u128,
    pub price_precision: u8,
    pub size_precision: u8,
    pub order_id: u64,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy,
)]
pub struct WireBar {
    pub instrument_idx: u32,
    pub tf_secs: u32,
    pub open_raw: i128,
    pub high_raw: i128,
    pub low_raw: i128,
    pub close_raw: i128,
    pub volume_raw: u128,
    pub price_precision: u8,
    pub size_precision: u8,
    /// Время закрытия интервала UTC в наносекундах.
    pub ts_event_ns: u64,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq,
)]
#[repr(u8)]
pub enum WireOrderStatus {
    Initialized = 0,
    Submitted = 1,
    Accepted = 2,
    PartiallyFilled = 3,
    Filled = 4,
    Canceled = 5,
    Rejected = 6,
    Denied = 7,
    Expired = 8,
    Emulated = 9,
    Released = 10,
    Triggered = 11,
    PendingUpdate = 12,
    PendingCancel = 13,
    Voided = 14,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone,
)]
pub struct WireOrderRow {
    pub uid: u64,
    pub client_order_id: String,
    pub instrument_idx: u32,
    pub instrument_id: String,
    pub strategy_id: String,
    pub side: OrderSideWire,
    pub order_type: OrderTypeWire,
    pub status: WireOrderStatus,
    pub price: f64,
    pub trigger_price: Option<f64>,
    pub qty: f64,
    pub filled_qty: f64,
    pub avg_px: Option<f64>,
    pub sl_price: Option<f64>,
    pub tp_price: Option<f64>,
    pub ts_event_ns: u64,
    pub is_simulated: bool,
    pub reason: String,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone,
)]
pub struct WireAccountBalance {
    pub currency: String,
    pub total: f64,
    pub free: f64,
    pub locked: f64,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone,
)]
pub struct WireAccountState {
    pub account_id: String,
    pub balances: Vec<WireAccountBalance>,
    pub ts_event_ns: u64,
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone,
)]
pub enum ExecutionUpdate {
    Order(WireOrderRow),
    Account(WireAccountState),
    PositionPnl {
        instrument_idx: u32,
        net_qty: f64,
        avg_px: f64,
        unrealized_pnl: f64,
        realized_pnl: f64,
        ts_event_ns: u64,
    },
}

#[derive(
    Archive, RkyvSerialize, RkyvDeserialize, Serialize, Deserialize, Debug, Clone, PartialEq, Eq,
)]
pub enum ManualTradingCommand {
    SubmitOrder {
        cmd_seq: u64,
        command_id: [u8; 16],
        instrument_idx: u32,
        strategy_id: String,
        client_order_id: String,
        side: OrderSideWire,
        order_type: OrderTypeWire,
        price_raw: Option<i128>,
        trigger_price_raw: Option<i128>,
        qty_raw: u128,
        time_in_force: TimeInForceWire,
        post_only: bool,
        reduce_only: bool,
        sl_price_raw: Option<i128>,
        tp_price_raw: Option<i128>,
    },
    ModifyOrder {
        cmd_seq: u64,
        command_id: [u8; 16],
        instrument_idx: u32,
        client_order_id: String,
        new_price_raw: Option<i128>,
        new_trigger_price_raw: Option<i128>,
        new_qty_raw: Option<u128>,
    },
    CancelOrder {
        cmd_seq: u64,
        command_id: [u8; 16],
        instrument_idx: u32,
        client_order_id: String,
    },
    CancelAllOrders {
        cmd_seq: u64,
        command_id: [u8; 16],
        instrument_idx: u32,
    },
    UpdateStrategyConfig {
        cmd_seq: u64,
        strategy_id: String,
        json_patch: String,
    },
    SetStrategyRunning {
        cmd_seq: u64,
        strategy_id: String,
        running: bool,
    },
}
