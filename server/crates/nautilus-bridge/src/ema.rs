use std::{cell::RefCell, rc::Rc};

use anyhow::{Context, ensure};
use nautilus_common::actor::DataActor;
use nautilus_indicators::{average::ema::ExponentialMovingAverage, indicator::Indicator};
use nautilus_model::{
    data::TradeTick,
    enums::OrderSide,
    identifiers::{InstrumentId, StrategyId},
    instruments::{Instrument, InstrumentAny},
    types::Quantity,
};
use nautilus_moon_proto::StrategySchemaMeta;
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use rust_decimal::prelude::ToPrimitive;
use schemars::{JsonSchema, schema_for};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use nautilus_moon_proto::EMA_STRATEGY_ID as ID;
pub type EmaHandle = Rc<RefCell<EmaState>>;

#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Params {
    instrument_id: String,
    #[schemars(range(min = 1, max = 16777216))]
    fast_ema_period: u32,
    #[schemars(range(min = 2, max = 16777216))]
    slow_ema_period: u32,
    #[schemars(with = "f64")]
    trade_size: serde_json::Number,
    #[schemars(range(min = 0, max = 100))]
    stop_loss_pct: f64,
    #[schemars(range(min = 0))]
    take_profit_pct: f64,
    #[schemars(range(min = 1))]
    max_open_orders: u32,
}

#[derive(Debug)]
pub struct EmaState {
    params: Params,
    instruments: Vec<InstrumentAny>,
    instrument_id: InstrumentId,
    quantity: Quantity,
    fast: ExponentialMovingAverage,
    slow: ExponentialMovingAverage,
    above: Option<bool>,
    running: bool,
}

impl EmaState {
    pub fn snapshot(&self) -> StrategySchemaMeta {
        let mut schema = serde_json::to_value(schema_for!(Params)).expect("Схема EMA");
        schema[nautilus_moon_proto::RUNTIME_SCHEMA_KEY] = Value::Bool(true);
        StrategySchemaMeta {
            strategy_id: ID.into(),
            kind: "EmaCross".into(),
            running: self.running,
            json_schema: schema.to_string(),
            current_values_json: serde_json::to_string(&self.params).expect("Параметры EMA"),
        }
    }

    pub fn applied_message(&self) -> String {
        format!(
            "Ядро применило параметры {ID}. Инструмент {}, периоды {}/{}, объём {}.",
            self.instrument_id, self.fast.period, self.slow.period, self.quantity
        )
    }

    pub fn set_running(&mut self, running: bool) {
        if running != self.running {
            self.fast.reset();
            self.slow.reset();
            self.above = None;
            self.running = running;
        }
    }

    pub fn update(&mut self, patch: &str, has_exposure: bool) -> anyhow::Result<()> {
        let fields: serde_json::Map<String, Value> =
            serde_json::from_str(patch).context("Ожидается объект с параметрами EMA")?;
        let mut values = serde_json::to_value(&self.params)?;
        values
            .as_object_mut()
            .expect("Параметры EMA")
            .extend(fields);
        let p: Params =
            serde_json::from_value(values).context("Неверное поле или тип параметра EMA")?;
        ensure!(
            p.fast_ema_period > 0
                && p.fast_ema_period < p.slow_ema_period
                && p.slow_ema_period <= 16_777_216,
            "Периоды EMA должны удовлетворять условию 0 < быстрый < медленный ≤ 16777216"
        );
        ensure!(
            (0.0..=100.0).contains(&p.stop_loss_pct)
                && p.take_profit_pct >= 0.0
                && p.max_open_orders > 0,
            "Проверьте проценты выхода и лимит открытых заявок"
        );
        let inst = self
            .instruments
            .iter()
            .find(|i| i.id().to_string() == p.instrument_id)
            .context("Инструмент отсутствует в каталоге ядра")?;
        let id = inst.id();
        ensure!(
            id == self.instrument_id || !has_exposure,
            "Сначала закройте позицию и заявки EMA"
        );
        let qty = p
            .trade_size
            .to_string()
            .parse::<Quantity>()
            .ok()
            .context("Недопустимый объём заявки")?;
        let qty = inst
            .try_normalize_qty(qty)
            .context("Объём должен соответствовать шагу инструмента")?;
        ensure!(
            qty.raw() > 0
                && inst.min_quantity().is_none_or(|q| qty >= q)
                && inst.max_quantity().is_none_or(|q| qty <= q),
            "Объём за пределами допустимого диапазона инструмента"
        );
        if id != self.instrument_id
            || p.fast_ema_period != self.params.fast_ema_period
            || p.slow_ema_period != self.params.slow_ema_period
        {
            self.fast = ExponentialMovingAverage::new(p.fast_ema_period as usize, None);
            self.slow = ExponentialMovingAverage::new(p.slow_ema_period as usize, None);
            self.above = None;
        }
        self.instrument_id = id;
        self.quantity = qty;
        self.params = p;
        Ok(())
    }
}

#[derive(Debug)]
pub struct EmaStrategy {
    core: StrategyCore,
    pub state: EmaHandle,
}
nautilus_strategy!(EmaStrategy);

impl EmaStrategy {
    pub fn new(instruments: Vec<InstrumentAny>) -> anyhow::Result<Self> {
        let id = InstrumentId::from("BTCUSDT-PERP.SIM");
        let params = Params {
            instrument_id: id.to_string(),
            fast_ema_period: 10,
            slow_ema_period: 21,
            trade_size: "0.01".parse()?,
            stop_loss_pct: 1.2,
            take_profit_pct: 2.5,
            max_open_orders: 2,
        };
        let mut state = EmaState {
            fast: ExponentialMovingAverage::new(params.fast_ema_period as usize, None),
            slow: ExponentialMovingAverage::new(params.slow_ema_period as usize, None),
            params,
            instruments,
            instrument_id: id,
            quantity: Quantity::from("0.01"),
            above: None,
            running: false,
        };
        state.update("{}", false)?;
        Ok(Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from(ID)),
                ..Default::default()
            }),
            state: Rc::new(RefCell::new(state)),
        })
    }
}

impl DataActor for EmaStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let ids: Vec<_> = self
            .state
            .borrow()
            .instruments
            .iter()
            .map(Instrument::id)
            .collect();
        for id in ids {
            self.subscribe_trades(id, None, None);
        }
        Ok(())
    }

    fn on_trade(&mut self, tick: &TradeTick) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        if !state.running || tick.instrument_id != state.instrument_id {
            return Ok(());
        }
        state.fast.handle_trade(tick);
        state.slow.handle_trade(tick);
        let crossing = if state.slow.initialized && state.fast.value != state.slow.value {
            let above = state.fast.value > state.slow.value;
            state
                .above
                .replace(above)
                .filter(|prev| *prev != above)
                .map(|_| above)
        } else {
            None
        };
        let id = state.instrument_id;
        let qty = state.quantity;
        let (sl, tp, limit) = (
            state.params.stop_loss_pct,
            state.params.take_profit_pct,
            state.params.max_open_orders,
        );
        drop(state);
        let strategy = StrategyId::from(ID);
        let cache = self.cache();
        let pending = cache.orders_inflight(None, Some(&id), Some(&strategy), None, None);
        if !pending.is_empty()
            || cache
                .orders_open(None, Some(&id), Some(&strategy), None, None)
                .len()
                >= limit as usize
        {
            return Ok(());
        }
        let positions = cache.positions_open(None, Some(&id), Some(&strategy), None, None);
        if let Some(position) = positions.first() {
            let entry = position
                .avg_px_open
                .to_f64()
                .context("Недопустимая цена входа EMA")?;
            let change = (tick.price.as_f64() / entry - 1.0) * 100.0;
            if crossing == Some(false) || (sl > 0.0 && change <= -sl) || (tp > 0.0 && change >= tp)
            {
                self.close_position(position, None, None, None, Some(true), None, None)?;
            }
        } else if crossing == Some(true) {
            let order = self.order().market(
                id,
                OrderSide::Buy,
                qty,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            );
            self.submit_order(order, None, None, None)?;
        }
        Ok(())
    }
}
