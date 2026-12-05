"""Sample NautilusTrader v2 Python strategy managed remotely by MoonTerminal."""
from nautilus_trader.config import StrategyConfig
from nautilus_trader.indicators import ExponentialMovingAverage
from nautilus_trader.model import Bar, BarType, InstrumentId, OrderSide
from nautilus_trader.trading import Strategy


class EmaCrossBridgeConfig(StrategyConfig):
    def __init__(
        self,
        *,
        instrument_id: str = "BTCUSDT-PERP.SIM",
        bar_type: str = "BTCUSDT-PERP.SIM-1-MINUTE-LAST-EXTERNAL",
        fast_ema_period: int = 10,
        slow_ema_period: int = 21,
        trade_size: str = "0.01",
        **kwargs,
    ) -> None:
        super().__init__()
        self.instrument_id = InstrumentId.from_str(instrument_id)
        self.bar_type = BarType.from_str(bar_type)
        self.fast_ema_period = fast_ema_period
        self.slow_ema_period = slow_ema_period
        self.trade_size = trade_size


class EmaCrossBridgeStrategy(Strategy):
    def __init__(self, config: EmaCrossBridgeConfig) -> None:
        super().__init__(config)
        self.fast_ema = ExponentialMovingAverage(config.fast_ema_period)
        self.slow_ema = ExponentialMovingAverage(config.slow_ema_period)

    def on_start(self) -> None:
        self.register_indicator_for_bars(self.config.bar_type, self.fast_ema)
        self.register_indicator_for_bars(self.config.bar_type, self.slow_ema)
        self.subscribe_bars(self.config.bar_type)

    def on_bar(self, bar: Bar) -> None:
        if not self.fast_ema.initialized or not self.slow_ema.initialized:
            return
        if self.fast_ema.value > self.slow_ema.value:
            if self.portfolio.is_flat(self.config.instrument_id):
                order = self.order_factory.market(
                    instrument_id=self.config.instrument_id,
                    order_side=OrderSide.BUY,
                    quantity=self.cache.instrument(self.config.instrument_id).make_qty(self.config.trade_size),
                )
                self.submit_order(order)
        elif self.fast_ema.value < self.slow_ema.value:
            if self.portfolio.is_net_long(self.config.instrument_id):
                self.close_all_positions(self.config.instrument_id)
