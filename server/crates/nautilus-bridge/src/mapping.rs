use std::collections::HashMap;

use rust_decimal::prelude::ToPrimitive;

use nautilus_common::messages::execution::{
    CancelAllOrders, CancelOrder, ModifyOrder, SubmitOrder, TradingCommand,
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::{OrderBookDeltas, QuoteTick, TradeTick},
    enums::{AggressorSide, BookAction, OrderSide, OrderType, TimeInForce},
    events::{AccountState, OrderEventAny, OrderInitialized, PositionEvent},
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId},
    instruments::{Instrument, InstrumentAny},
    orders::OrderAny,
    types::{Price, Quantity},
};
use nautilus_moon_proto::{
    ExecutionUpdate, InstrumentMeta, ManualTradingCommand, MarketDataUpdate, OrderSideWire,
    OrderTypeWire, TimeInForceWire, WireAccountBalance, WireAccountState, WireBookAction,
    WireBookDelta, WireOrderRow, WireOrderStatus, WireQuoteTick, WireTradeTick,
};

pub fn instrument_to_meta(instrument_idx: u32, inst: &InstrumentAny) -> InstrumentMeta {
    InstrumentMeta {
        instrument_idx,
        instrument_id: inst.id().to_string(),
        symbol: inst.id().symbol.as_str().to_string(),
        venue: inst.id().venue.as_str().to_string(),
        base_currency: inst
            .base_currency()
            .map(|c| c.code.as_str().to_string())
            .unwrap_or_default(),
        quote_currency: inst.quote_currency().code.as_str().to_string(),
        price_precision: inst.price_precision(),
        size_precision: inst.size_precision(),
        price_increment: inst.price_increment().as_f64(),
        size_increment: inst.size_increment().as_f64(),
    }
}

use nautilus_model::types::fixed::FIXED_PRECISION;

pub(crate) fn price_at_scale(price: Price, precision: u8) -> i128 {
    price.raw() / 10_i128.pow(u32::from(FIXED_PRECISION.saturating_sub(precision)))
}

pub(crate) fn qty_at_scale(qty: Quantity, precision: u8) -> u128 {
    qty.raw() / 10_u128.pow(u32::from(FIXED_PRECISION.saturating_sub(precision)))
}

pub fn price_from_wire(raw: i128, inst: &InstrumentAny) -> anyhow::Result<Price> {
    let precision = inst.price_precision();
    let scale = 10_i128.pow(u32::from(FIXED_PRECISION.saturating_sub(precision)));
    let value = raw
        .checked_mul(scale)
        .ok_or_else(|| anyhow::anyhow!("Цена вне диапазона"))?;
    Ok(Price::from_raw_checked(value, precision)?)
}

pub fn qty_from_wire(raw: u128, inst: &InstrumentAny) -> anyhow::Result<Quantity> {
    let precision = inst.size_precision();
    let scale = 10_u128.pow(u32::from(FIXED_PRECISION.saturating_sub(precision)));
    let value = raw
        .checked_mul(scale)
        .ok_or_else(|| anyhow::anyhow!("Количество вне диапазона"))?;
    Ok(Quantity::from_raw_checked(value, precision)?)
}

pub fn trade_to_wire(t: &TradeTick) -> WireTradeTick {
    WireTradeTick {
        price_raw: price_at_scale(t.price, t.price.precision),
        size_raw: qty_at_scale(t.size, t.size.precision),
        price_precision: t.price.precision,
        size_precision: t.size.precision,
        is_buyer_aggressor: t.aggressor_side == AggressorSide::Buy,
        ts_event_ns: t.ts_event.as_u64(),
    }
}

pub fn quote_to_wire(instrument_idx: u32, q: &QuoteTick) -> WireQuoteTick {
    let price_precision = q.bid_price.precision.max(q.ask_price.precision);
    let size_precision = q.bid_size.precision.max(q.ask_size.precision);
    WireQuoteTick {
        instrument_idx,
        bid_raw: price_at_scale(q.bid_price, price_precision),
        ask_raw: price_at_scale(q.ask_price, price_precision),
        bid_size_raw: qty_at_scale(q.bid_size, size_precision),
        ask_size_raw: qty_at_scale(q.ask_size, size_precision),
        price_precision,
        size_precision,
        ts_event_ns: q.ts_event.as_u64(),
    }
}

pub fn book_deltas_to_wire(
    instrument_idx: u32,
    deltas: &OrderBookDeltas,
    is_snapshot: bool,
) -> MarketDataUpdate {
    let items = deltas
        .deltas
        .iter()
        .map(|d| WireBookDelta {
            action: match d.action {
                BookAction::Add => WireBookAction::Add,
                BookAction::Update => WireBookAction::Update,
                BookAction::Delete => WireBookAction::Delete,
                BookAction::Clear => WireBookAction::Clear,
            },
            side: match d.order.side {
                Some(OrderSide::Sell) => OrderSideWire::Sell,
                _ => OrderSideWire::Buy,
            },
            price_raw: price_at_scale(d.order.price, d.order.price.precision),
            size_raw: qty_at_scale(d.order.size, d.order.size.precision),
            price_precision: d.order.price.precision,
            size_precision: d.order.size.precision,
            order_id: d.order.order_id,
        })
        .collect();

    MarketDataUpdate::BookDeltas {
        instrument_idx,
        sequence: deltas.sequence,
        is_snapshot,
        ts_event_ns: deltas.ts_event.as_u64(),
        deltas: items,
    }
}

pub fn order_event_to_wire(
    ev: &OrderEventAny,
    order: &OrderAny,
    idx_lookup: &HashMap<InstrumentId, u32>,
    uid_lookup: &mut HashMap<String, u64>,
    next_uid: &mut u64,
    is_simulated: bool,
) -> Option<ExecutionUpdate> {
    use nautilus_model::{enums::OrderStatus, orders::Order};
    let inst_id = order.instrument_id();
    let instrument_idx = *idx_lookup.get(&inst_id)?;
    let coid = order.client_order_id().to_string();
    let uid = *uid_lookup.entry(coid.clone()).or_insert_with(|| {
        let uid = *next_uid;
        *next_uid += 1;
        uid
    });
    let status = match order.status() {
        OrderStatus::Initialized => WireOrderStatus::Initialized,
        OrderStatus::Submitted => WireOrderStatus::Submitted,
        OrderStatus::Accepted => WireOrderStatus::Accepted,
        OrderStatus::PartiallyFilled => WireOrderStatus::PartiallyFilled,
        OrderStatus::Filled => WireOrderStatus::Filled,
        OrderStatus::Canceled => WireOrderStatus::Canceled,
        OrderStatus::Rejected => WireOrderStatus::Rejected,
        OrderStatus::Denied => WireOrderStatus::Denied,
        OrderStatus::Expired => WireOrderStatus::Expired,
        OrderStatus::Emulated => WireOrderStatus::Emulated,
        OrderStatus::Released => WireOrderStatus::Released,
        OrderStatus::Triggered => WireOrderStatus::Triggered,
        OrderStatus::PendingUpdate => WireOrderStatus::PendingUpdate,
        OrderStatus::PendingCancel => WireOrderStatus::PendingCancel,
        OrderStatus::Voided => WireOrderStatus::Voided,
    };
    let avg_px = order.avg_px().and_then(|p| p.to_f64());
    let row = WireOrderRow {
        uid,
        client_order_id: coid,
        instrument_idx,
        instrument_id: inst_id.to_string(),
        strategy_id: order.strategy_id().to_string(),
        side: if order.order_side() == OrderSide::Sell {
            OrderSideWire::Sell
        } else {
            OrderSideWire::Buy
        },
        order_type: map_order_type(order.order_type()),
        status,
        price: order
            .price()
            .map(|p| p.as_f64())
            .or(avg_px)
            .unwrap_or_default(),
        trigger_price: order.trigger_price().map(|p| p.as_f64()),
        qty: order.quantity().as_f64(),
        filled_qty: order.filled_qty().as_f64(),
        avg_px,
        sl_price: None,
        tp_price: None,
        ts_event_ns: ev.ts_event().as_u64(),
        is_simulated,
        reason: match ev {
            OrderEventAny::Denied(e) => e.reason.to_string(),
            OrderEventAny::Rejected(e) => e.reason.to_string(),
            _ => String::new(),
        },
    };
    Some(ExecutionUpdate::Order(row))
}

pub fn account_state_to_wire(acc: &AccountState) -> ExecutionUpdate {
    ExecutionUpdate::Account(WireAccountState {
        account_id: acc.account_id.to_string(),
        balances: acc
            .balances
            .iter()
            .map(|b| WireAccountBalance {
                currency: b.currency.code.as_str().to_string(),
                total: b.total.as_f64(),
                free: b.free.as_f64(),
                locked: b.locked.as_f64(),
            })
            .collect(),
        ts_event_ns: acc.ts_event.as_u64(),
    })
}

pub fn position_event_to_wire(
    ev: &PositionEvent,
    idx_lookup: &HashMap<InstrumentId, u32>,
) -> ExecutionUpdate {
    let (inst_id, qty, avg_px, u_pnl, r_pnl, ts) = match ev {
        PositionEvent::PositionOpened(p) => (
            p.instrument_id,
            p.signed_qty.to_f64().unwrap_or(0.0),
            p.avg_px_open.to_f64().unwrap_or(0.0),
            0.0,
            p.realized_pnl.map(|m| m.as_f64()).unwrap_or(0.0),
            p.ts_event.as_u64(),
        ),
        PositionEvent::PositionChanged(p) => (
            p.instrument_id,
            p.signed_qty.to_f64().unwrap_or(0.0),
            p.avg_px_open.to_f64().unwrap_or(0.0),
            0.0,
            p.realized_pnl.map(|m| m.as_f64()).unwrap_or(0.0),
            p.ts_event.as_u64(),
        ),
        PositionEvent::PositionClosed(p) => (
            p.instrument_id,
            0.0,
            p.avg_px_close.unwrap_or(p.avg_px_open).to_f64().unwrap_or(0.0),
            0.0,
            p.realized_pnl.map(|m| m.as_f64()).unwrap_or(0.0),
            p.ts_event.as_u64(),
        ),
        PositionEvent::PositionAdjusted(p) => (
            p.instrument_id,
            0.0,
            0.0,
            0.0,
            p.pnl_change.map(|m| m.as_f64()).unwrap_or(0.0),
            p.ts_event.as_u64(),
        ),
    };
    ExecutionUpdate::PositionPnl {
        instrument_idx: *idx_lookup.get(&inst_id).unwrap_or(&0),
        net_qty: qty,
        avg_px,
        unrealized_pnl: u_pnl,
        realized_pnl: r_pnl,
        ts_event_ns: ts,
    }
}

fn map_order_type(ot: OrderType) -> OrderTypeWire {
    match ot {
        OrderType::Market => OrderTypeWire::Market,
        OrderType::StopMarket => OrderTypeWire::StopMarket,
        OrderType::StopLimit => OrderTypeWire::StopLimit,
        _ => OrderTypeWire::Limit,
    }
}

pub fn build_trading_command(
    trader_id: TraderId,
    instrument: &InstrumentAny,
    cmd: &ManualTradingCommand,
    ts_now: UnixNanos,
) -> anyhow::Result<(TradingCommand, Option<OrderAny>)> {
    match cmd {
        ManualTradingCommand::SubmitOrder {
            command_id,
            strategy_id,
            client_order_id,
            side,
            order_type,
            price_raw,
            trigger_price_raw,
            qty_raw,
            time_in_force,
            post_only,
            reduce_only,
            ..
        } => {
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
            let tif = match time_in_force {
                TimeInForceWire::Gtc => TimeInForce::Gtc,
                TimeInForceWire::Ioc => TimeInForce::Ioc,
                TimeInForceWire::Fok => TimeInForce::Fok,
                TimeInForceWire::Day => TimeInForce::Day,
            };

            let price = price_raw.map(|raw| price_from_wire(raw, instrument)).transpose()?;
            let trigger_price = trigger_price_raw.map(|raw| price_from_wire(raw, instrument)).transpose()?;
            let qty = qty_from_wire(*qty_raw, instrument)?;

            let strat_id = StrategyId::from(strategy_id.as_str());
            let coid = ClientOrderId::new(client_order_id);
            let cmd_uuid = UUID4::from_bytes(*command_id);

            let init = OrderInitialized::new_checked(
                trader_id,
                strat_id,
                instrument.id(),
                coid,
                order_side,
                nautilus_ot,
                qty,
                tif,
                *post_only,
                *reduce_only,
                false, // quote_quantity
                false, // reconciliation
                cmd_uuid,
                ts_now,
                ts_now,
                price,
                None, // activation_price
                trigger_price,
                None, // trigger_type
                None, // limit_offset
                None, // trailing_offset
                None, // trailing_offset_type
                None, // expire_time
                None, // display_qty
                None, // emulation_trigger
                None, // trigger_instrument_id
                None, // contingency_type
                None, // order_list_id
                None, // linked_order_ids
                None, // parent_order_id
                None, // exec_algorithm_id
                None, // exec_algorithm_params
                None, // exec_spawn_id
                None, // tags
            )
            .map_err(|e| anyhow::anyhow!("OrderInitialized validation failed: {e}"))?;

            let order = OrderAny::try_from(init.clone())
                .map_err(|e| anyhow::anyhow!("OrderAny construction failed: {e}"))?;

            Ok((
                TradingCommand::SubmitOrder(SubmitOrder::new(
                    trader_id,
                    None,
                    strat_id,
                    instrument.id(),
                    coid,
                    init,
                    None,
                    None,
                    None,
                    cmd_uuid,
                    ts_now,
                    None,
                )),
                Some(order),
            ))
        }
        ManualTradingCommand::ModifyOrder {
            command_id,
            client_order_id,
            new_price_raw,
            new_trigger_price_raw,
            new_qty_raw,
            ..
        } => {
            let cmd_uuid = UUID4::from_bytes(*command_id);
            let coid = ClientOrderId::new(client_order_id);
            let strat_id = StrategyId::from("MANUAL-001");
            let price = new_price_raw.map(|raw| price_from_wire(raw, instrument)).transpose()?;
            let trigger_price = new_trigger_price_raw.map(|raw| price_from_wire(raw, instrument)).transpose()?;
            let qty = new_qty_raw.map(|raw| qty_from_wire(raw, instrument)).transpose()?;
            Ok((
                TradingCommand::ModifyOrder(ModifyOrder::new(
                    trader_id,
                    None,
                    strat_id,
                    instrument.id(),
                    coid,
                    None,
                    qty,
                    price,
                    trigger_price,
                    cmd_uuid,
                    ts_now,
                    None,
                    None,
                )),
                None,
            ))
        }
        ManualTradingCommand::CancelOrder {
            command_id,
            client_order_id,
            ..
        } => {
            let cmd_uuid = UUID4::from_bytes(*command_id);
            Ok((
                TradingCommand::CancelOrder(CancelOrder::new(
                    trader_id,
                    None,
                    StrategyId::from("MANUAL-001"),
                    instrument.id(),
                    ClientOrderId::new(client_order_id),
                    None,
                    cmd_uuid,
                    ts_now,
                    None,
                    None,
                )),
                None,
            ))
        }
        ManualTradingCommand::CancelAllOrders { command_id, .. } => {
            let cmd_uuid = UUID4::from_bytes(*command_id);
            Ok((
                TradingCommand::CancelAllOrders(CancelAllOrders::new(
                    trader_id,
                    None,
                    StrategyId::from("MANUAL-001"),
                    instrument.id(),
                    None,
                    cmd_uuid,
                    ts_now,
                    None,
                    None,
                )),
                None,
            ))
        }
        ManualTradingCommand::UpdateStrategyConfig { .. }
        | ManualTradingCommand::SetStrategyRunning { .. } => {
            anyhow::bail!("strategy commands are handled outside TradingCommand")
        }
    }
}

#[cfg(test)]
mod precision_tests {
    use super::*;

    #[test]
    fn quote_rescales_both_sides_without_float_rounding() {
        let quote = QuoteTick {
            instrument_id: InstrumentId::from("TEST.SIM"),
            bid_price: Price::from("900719925474.0993"),
            ask_price: Price::from("900719925475.0"),
            bid_size: Quantity::from("3.0"),
            ask_size: Quantity::from("4.25"),
            ts_event: UnixNanos::from(0),
            ts_init: UnixNanos::from(0),
        };
        let wire = quote_to_wire(7, &quote);
        assert_eq!((wire.price_precision, wire.size_precision), (4, 2));
        assert_eq!(
            (wire.bid_raw, wire.ask_raw),
            (9007199254740993, 9007199254750000)
        );
        assert_eq!((wire.bid_size_raw, wire.ask_size_raw), (300, 425));
    }
}
