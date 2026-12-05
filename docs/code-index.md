# Карта кода TermusGOI

Пути отсчитываются от корня репозитория. Номера строк указывают на определения в текущей версии. Ссылки на NautilusTrader закреплены на той же ревизии, что и `server/Cargo.lock`.

## 3.1. Архитектурная карта

```mermaid
flowchart LR
    A["GPUI: окна, панели, ввод"] <--> B["moon-core: feed и рыночный кэш"]
    B --> C["moon-chart и chartdx"]
    B <-->|"управление: двунаправленный поток QUIC"| D["nautilus-bridge"]
    D -->|"рынок и исполнение: поток QUIC от сервера"| B
    D <--> E["NautilusKernel: MsgBus, риск, исполнение"]
    E <--> F["BacktestEngine / LiveNode"]
    F <--> G["Симулированный рынок / биржа"]
```

- **Терминал.** GPUI строит интерфейс, chartdx рисует график и стакан через GPU. Расчёт их геометрии вынесен в `moon-chart`.
- **Рыночный адаптер клиента.** `moon-core` выбирает MoonBot или Nautilus, преобразует сообщения для интерфейса и поддерживает локальное состояние стакана, сделок и свечей.
- **Общий протокол.** `nautilus-moon-proto` задаёт сообщения, масштаб чисел, формат кадра и проверку последовательности стакана.
- **Торговый мост.** `nautilus-bridge` обслуживает подключения, переводит команды и события, запускает Nautilus в режиме симуляции или live.
- **Стратегии и история.** Мост исполняет Rust-стратегию EMA в симуляции. Служба `moon-station` обслуживает удалённую историю, а `moon-remote` и `moon-tg` предоставляют инструменты администрирования и Telegram.

| Модуль | Файл | Назначение |
|---|---|---|
| Подключение Nautilus | [feed/nautilus/mod.rs](../client/crates/moon-core/src/feed/nautilus/mod.rs) | QUIC, рукопожатие, подписки и передача событий |
| Кэш Nautilus | [market/nautilus_cache.rs](../client/crates/moon-core/src/market/nautilus_cache.rs) | Тики, свечи, стакан, цены и курсоры графика |
| GPU-график | [chartdx/mod.rs](../client/crates/moon-ui-gpui/src/chartdx/mod.rs) | Состояние GPU-рендерера, слои и обновления |
| Сообщения | [wire.rs](../proto/nautilus-moon-proto/src/wire.rs) | Сетевой контракт версии 2 |
| Приём соединений | [quic.rs](../server/crates/nautilus-bridge/src/quic.rs) | TLS, авторизация, потоки, фильтры подписки |
| Симуляция | [bridge.rs](../server/crates/nautilus-bridge/src/bridge.rs) | Поток ядра, BacktestEngine и публикация событий |
| Адаптеры live | [live_bridge.rs](../server/crates/nautilus-bridge/src/live_bridge.rs) | Построение LiveNode, биржевые адаптеры, свечи и тикеры |
| Пересчёт масштаба | [mapping.rs](../server/crates/nautilus-bridge/src/mapping.rs) | Преобразование сетевых чисел, событий и заявок |

## 3.2. Индекс крейтов и модулей

В колонке API указаны публичные точки входа или типы, доступные основным потребителям модуля. Внутренние обработчики сгруппированы по месту, где они подключаются.

### Клиент

| Крейт или модуль | Файл | Ключевые API | Зависимости и назначение |
|---|---|---|---|
| `moon-core` | [lib.rs](../client/crates/moon-core/src/lib.rs) | `feed`, `data`, `config`, `db`, `market`, `strat_db`, `station_api` | MoonProtoBeta, общий протокол, Tokio и SQLite. Источники, команды, данные и настройки терминала |
| `feed` | [feed/mod.rs](../client/crates/moon-core/src/feed/mod.rs) | `spawn`, `FeedHandle`, `FeedTx`, `FeedWakeTx` | `config`, `market`, `feed/types`, MoonProtoBeta. Запуск потока и маршрутизация команд по типу узла |
| `feed::nautilus` | [feed/nautilus/mod.rs](../client/crates/moon-core/src/feed/nautilus/mod.rs) | `probe_and_handshake`, `HandshakeSummary` | Quinn, rustls, общий протокол и `nautilus_cache`. Подключение, каталог, сделки, заявки и восстановление стакана |
| `feed::nautilus::strategies` | [strategies.rs](../client/crates/moon-core/src/feed/nautilus/strategies.rs) | `Strategies::snapshot`, `Strategies::ack` | `FeedTx`, `StrategySchemaMeta`, JSON Schema. Превращает описания параметров и подтверждения в события UI |
| `market` | [market/mod.rs](../client/crates/moon-core/src/market/mod.rs) | `MarketStore`, `MarketView`, `MarketDataMode` | `feed`, `market/source`, `market/candles`. Выбирает представление локальных и удалённых данных |
| `market::nautilus_cache` | [nautilus_cache.rs](../client/crates/moon-core/src/market/nautilus_cache.rs) | `push_ticks`, `set_book`, `on_bars_batch`, `read_chart_history` | `market/source`, `feed/types`, общий протокол. Обновляет хранилище и возвращает снимок или приращение |
| `strat_db` и `db::tuner` | [strat_db/mod.rs](../client/crates/moon-core/src/strat_db/mod.rs), [db/tuner/mod.rs](../client/crates/moon-core/src/db/tuner/mod.rs) | `StratSink`, `StratDump`, `variant_stats`, `suggest_field` | `db`, SQLite, отчёт о сделках. История настроек и подбор параметров |
| `moon-chart` | [lib.rs](../client/crates/moon-chart/src/lib.rs) | `build_figure_geometry`, `build_order_geometry`, `build_trade_geometry`, `VolumeStats` | `moon-core::data`. Геометрия осей, свечей, уровней, ордеров, сделок и объёмов |
| `moon-chart::auto_figures` | [auto_figures.rs](../client/crates/moon-chart/src/auto_figures.rs) | `detect`, `Detector`, `DetectCtx`, `Found` | Свечи `ChartCandle`, параметры детекторов. Расчёт фигур и уровней |
| `moon-ui-gpui` | [main.rs](../client/crates/moon-ui-gpui/src/main.rs) | Исполняемый файл `moonterminal` | MoonUI/GPUI, `moon-core`, `moon-chart`, `moon-remote`, `moon-tg`. Окна, вкладки и сессия терминала |
| `chartdx` | [chartdx/mod.rs](../client/crates/moon-ui-gpui/src/chartdx/mod.rs), [engine.rs](../client/crates/moon-ui-gpui/src/chartdx/engine.rs) | `ChartEngine`, `ChartDataHandle` | `moon-chart`, `moon-core::market`, Direct3D. Отрисовка слоёв, привязка входа и обновления истории |
| `workspace`, `panels`, `chart_tabs` | [workspace.rs](../client/crates/moon-ui-gpui/src/workspace.rs), [panels/](../client/crates/moon-ui-gpui/src/panels/), [chart_tabs/](../client/crates/moon-ui-gpui/src/chart_tabs/) | Точки подключения объявлены в `main.rs` | GPUI, `ui_session`, `settings`, chartdx. Компоновка интерфейса и маршрутизация событий |
| `moon-remote` | [lib.rs](../client/crates/moon-remote/src/lib.rs), [main.rs](../client/crates/moon-remote/src/main.rs) | `ssh`, `setup`, `keys`, `nautilus_provision` | russh и `moon-core`. Удалённые узлы, ключи и операции обслуживания |
| `moon-remote::nautilus_provision` | [nautilus_provision.rs](../client/crates/moon-remote/src/nautilus_provision.rs) | `provision_nautilus_vps`, `NautilusProvisionConfig` | `ssh`, встроенный сценарий мастера клиента. Установка из интерфейса терминала |
| `moon-station` | [main.rs](../client/crates/moon-station/src/main.rs), [pull.rs](../client/crates/moon-station/src/pull.rs) | Исполняемый файл `moon-station`, `pull::answer_directly` | `moon-core::station_api`, `storage`, `moon-tg`. Принимает запросы истории и обслуживает подключённые ядра |
| `moon-tg` | [lib.rs](../client/crates/moon-tg/src/lib.rs) | `TelegramState`, `TgHost`, `tick`, `issue_pairing` | Модули `dispatch`, `state`, `host` и `mini_app`. Общая диспетчеризация Telegram |

### Сервер и протокол

| Крейт или модуль | Файл | Ключевые API | Зависимости и назначение |
|---|---|---|---|
| `nautilus-bridge` | [main.rs](../server/crates/nautilus-bridge/src/main.rs) | CLI `serve`, `gen-token`, `init-tls`, `print-cert` | `config`, `tls`, `bridge`, `quic`. Инициализация процесса и выбор режима |
| `config` | [config.rs](../server/crates/nautilus-bridge/src/config.rs) | `Cli`, `Command`, `BridgeRuntimeConfig`, `resolve_token_digest` | Clap, типы протокола, файлы управляемого узла. Настройки, режимы и секреты |
| `tls` | [tls.rs](../server/crates/nautilus-bridge/src/tls.rs) | `ServerTlsMaterial`, `ensure_server_tls`, `build_quinn_server_config` | Quinn, rustls, rcgen, `proto::auth`. Ключ, сертификат, отпечаток и настройка TLS |
| `quic` | [quic.rs](../server/crates/nautilus-bridge/src/quic.rs) | `run_quic_server` | Tokio, Quinn, `BridgeControl`, кодек общего протокола. Каналы управления и доставки событий |
| `bridge` | [bridge.rs](../server/crates/nautilus-bridge/src/bridge.rs) | `BridgeControl`, `InboundBridgeTask`, `spawn_nautilus_kernel_thread_with_config` | Nautilus BacktestEngine, `mapping`, `schema`, `ema`. Точка переключения симуляции и live |
| `live_bridge` | [live_bridge.rs](../server/crates/nautilus-bridge/src/live_bridge.rs) | `run_live_kernel_loop` | `nautilus-live`, адаптеры Binance, Bybit, OKX и Hyperliquid, `mapping`. Обслуживает live-узел |
| `mapping` | [mapping.rs](../server/crates/nautilus-bridge/src/mapping.rs) | `instrument_to_meta`, `trade_to_wire`, `quote_to_wire`, `book_deltas_to_wire`, `build_trading_command` | `nautilus-model`, `nautilus-common`, типы протокола. Перевод рыночных событий, команд и точности |
| `schema` | [schema.rs](../server/crates/nautilus-bridge/src/schema.rs) | `StrategyRegistry`, `ManualTerminalParams` | Schemars, JSON, общий протокол. Публикация JSON Schema параметров |
| `ema` | [ema.rs](../server/crates/nautilus-bridge/src/ema.rs) | `EmaHandle`, `EmaState`, `EmaStrategy` | Nautilus Trading и Indicators, `schema`, `mapping`. Исполняемая EMA-стратегия симулятора |
| `strategies` | [sample_ema_strategy.py](../server/strategies/sample_ema_strategy.py) | `EmaCrossBridgeConfig`, `EmaCrossBridgeStrategy` | Python API NautilusTrader. Пример стратегии для отдельного узла |
| `nautilus-moon-proto` | [lib.rs](../proto/nautilus-moon-proto/src/lib.rs), [wire.rs](../proto/nautilus-moon-proto/src/wire.rs) | `encode_frame`, `decode_payload`, `BridgeClientMsg`, `BridgeServerMsg` | rkyv и serde. Сериализация, проверка и формат сетевых типов |
| `proto::book` и `proto::auth` | [book.rs](../proto/nautilus-moon-proto/src/book.rs), [auth.rs](../proto/nautilus-moon-proto/src/auth.rs) | `ClientBookReconstructor`, `generate_auth_token`, `verify_auth_token` | `wire`, BLAKE3 и SHA-256. Восстановление стакана, токены и отпечатки |

## 3.3. Индекс ключевых типов данных

| Тип | Определение | Поля или варианты | Где используется |
|---|---|---|---|
| `InstrumentId` | [upstream instrument_id.rs:52](https://github.com/nautechsystems/nautilus_trader/blob/f6a4b0647e10c973e11ca21c2938199518232b75/crates/model/src/identifiers/instrument_id.rs#L52) | Символ и площадка | Nautilus, `mapping`, симуляция и live |
| `OrderBookDeltas` | [upstream deltas.rs:45](https://github.com/nautechsystems/nautilus_trader/blob/f6a4b0647e10c973e11ca21c2938199518232b75/crates/model/src/data/deltas.rs#L45) | Инструмент, дельты, флаги, последовательность и время | Ядро, `mapping`, мост |
| `TradingCommand` | [upstream execution/mod.rs:89](https://github.com/nautechsystems/nautilus_trader/blob/f6a4b0647e10c973e11ca21c2938199518232b75/crates/common/src/messages/execution/mod.rs#L89) | Команды Nautilus для подачи, изменения, отмены и запросов | `mapping`, риск, исполнение |
| `InstrumentMeta` | [wire.rs:208](../proto/nautilus-moon-proto/src/wire.rs#L208) | Индекс и строковый ID, символ, площадка, валюты, точность и шаг | Каталог, `mapping`, клиентский кэш |
| `StrategySchemaMeta` | [wire.rs:224](../proto/nautilus-moon-proto/src/wire.rs#L224) | ID, вид, статус запуска, схема, актуальные параметры | Схемы моста, редактор стратегии |
| `WireTickerStats` | [wire.rs:235](../proto/nautilus-moon-proto/src/wire.rs#L235) | Индекс, последняя цена, bid/ask, оборот и изменение за сутки | Live, скринер |
| `WireHistoryBar` | [wire.rs:247](../proto/nautilus-moon-proto/src/wire.rs#L247) | Время открытия в мс, OHLC, базовый и котируемый объёмы | Пакеты истории, `nautilus_cache` |
| `MarketDataUpdate` | [wire.rs:260](../proto/nautilus-moon-proto/src/wire.rs#L260) | Сделки, котировка, стакан, свеча, серия свечей, снимок тикеров | QUIC, `feed::nautilus`, кэш |
| `WireTradeTick` | [wire.rs:286](../proto/nautilus-moon-proto/src/wire.rs#L286) | Цена, количество, их масштабы, сторона агрессора, время | `mapping`, лента, свечи |
| `WireQuoteTick` | [wire.rs:299](../proto/nautilus-moon-proto/src/wire.rs#L299) | Индекс, цены и объёмы bid/ask с общими масштабами, время | `mapping`, лучшие цены клиента |
| `WireBookDelta` | [wire.rs:355](../proto/nautilus-moon-proto/src/wire.rs#L355) | Действие, сторона, точные цена и объём, их масштабы, ID | `mapping`, `book`, восстановление стакана |
| `WireBar` | [wire.rs:368](../proto/nautilus-moon-proto/src/wire.rs#L368) | Индекс, интервал, целые OHLC и объём, масштабы, время закрытия | Рыночный поток, свечи |
| `WireOrderStatus` | [wire.rs:386](../proto/nautilus-moon-proto/src/wire.rs#L386) | Статусы жизненного цикла заявки | `mapping`, заявки в интерфейсе |
| `WireOrderRow` | [wire.rs:407](../proto/nautilus-moon-proto/src/wire.rs#L407) | ID заявки и стратегии, статус, цены, объём, исполнено, средняя цена, время | Кэш исполнения, панель заявок |
| `WireAccountBalance` | [wire.rs:431](../proto/nautilus-moon-proto/src/wire.rs#L431) | Валюта, общий, свободный и зарезервированный объёмы | Счёт и балансы |
| `WireAccountState` | [wire.rs:441](../proto/nautilus-moon-proto/src/wire.rs#L441) | ID счёта, балансы, время | `mapping`, снимок и обновления счёта |
| `ExecutionUpdate` | [wire.rs:450](../proto/nautilus-moon-proto/src/wire.rs#L450) | Заявка, счёт или PnL позиции | Мост, `feed::nautilus`, UI |
| `ManualTradingCommand` | [wire.rs:466](../proto/nautilus-moon-proto/src/wire.rs#L466) | `cmd_seq`, поля заявки или стратегии, для ордеров `command_id` | UI, QUIC, риск и исполнение |
| `ClientBookReconstructor` | [book.rs:22](../proto/nautilus-moon-proto/src/book.rs#L22) | Уровни сторон, точность, последняя последовательность | `feed::nautilus`, стакан |
| `BridgeControl` | [bridge.rs:34](../server/crates/nautilus-bridge/src/bridge.rs#L34) | Каналы команд и событий, каталог, схемы, баланс, площадки | Поток ядра и QUIC |
| `Tick`, `OrderBook`, `OrderRow` | [market_order.rs:62](../client/crates/moon-core/src/feed/types/market_order.rs#L62), [103](../client/crates/moon-core/src/feed/types/market_order.rs#L103), [130](../client/crates/moon-core/src/feed/types/market_order.rs#L130) | Одна сделка, уровни снимка, строка заявки для интерфейса | Потоки MoonBot и Nautilus, рыночное представление, chartdx |
| `ChartCandle` | [candles.rs:329](../client/crates/moon-core/src/market/candles.rs#L329) | Временной интервал, OHLC и объём | Свечной кэш, график и фигуры |
| `ChartHistoryCursor` | [history_state.rs:7](../client/crates/moon-core/src/market/source/history_state.rs#L7) | Позиции и ревизии прочитанной истории | `nautilus_cache`, синхронизация графика |
| `ChartEngine` | [chartdx/mod.rs:239](../client/crates/moon-ui-gpui/src/chartdx/mod.rs#L239) | Состояние представления, рендера, рыночных данных и слоёв | Панель графика, chartdx |

## 3.4. Индекс протокола связи

Версия 2. Каждый кадр содержит длину `u32` big-endian и до 16 МиБ двоичной нагрузки rkyv. JSON используется внутри полей схем и параметров стратегий. Потоки QUIC над TLS доставляют записанные байты надёжно и по порядку **внутри каждого потока**. Между потоками общего порядка нет.

| Направление | Поток | Сообщения верхнего уровня | Порядок и ограничения |
|---|---|---|---|
| Клиент → сервер | Двунаправленный управляющий | `AuthHello`, `SubscribeInstrument`, `UnsubscribeInstrument`, `RequestBookResync`, `RequestBars`, `Command`, `Ping` | Ordered в рамках соединения, первым ожидается `AuthHello` |
| Сервер → клиент | Тот же управляющий | `AuthAck`, `AuthRejected`, `InstrumentCatalog`, начальные `StrategySchemas`, `CommandAck`, `Pong` | Ordered, подтверждение команды связано с `cmd_seq` |
| Сервер → клиент | Однонаправленный поток данных | `MarketData`, `Execution`, последующие `StrategySchemas` | Ordered для отправленных кадров, при отставании ограниченная очередь broadcast может пропускать события |

`Command` включает `SubmitOrder`, `ModifyOrder`, `CancelOrder`, `CancelAllOrders`, `UpdateStrategyConfig` и `SetStrategyRunning`.

`MarketData` включает `TradeBatch`, `Quote`, `BookDeltas`, `Bar`, `BarsBatch` и `TickerSnapshot`. `Execution` включает `Order`, `Account` и `PositionPnl`.

При разрыве соединения неподтверждённая команда может уже быть принята ядром. Протокол не обещает прикладное exactly-once или at-least-once между соединениями. При разрыве последовательности стакана или новом подключении клиент восстанавливает состояние снимком. [Обработчик QUIC](../server/crates/nautilus-bridge/src/quic.rs#L80) и [кодек кадра](../proto/nautilus-moon-proto/src/lib.rs#L42) показывают порядок работы.

## 3.5. Точки входа

| Точка | Где смотреть |
|---|---|
| Запуск GUI | [moon-ui-gpui main.rs:771](../client/crates/moon-ui-gpui/src/main.rs#L771), затем `startup`, `shell` и `workspace` |
| Создание графика | [ChartEngine::new](../client/crates/moon-ui-gpui/src/chartdx/engine.rs#L19), состояние и компоновка в [chartdx/](../client/crates/moon-ui-gpui/src/chartdx/) |
| Выбор источника | [feed::spawn](../client/crates/moon-core/src/feed/mod.rs#L1233), подключение [feed::nautilus](../client/crates/moon-core/src/feed/nautilus/mod.rs) |
| Запуск моста | [server main.rs:21](../server/crates/nautilus-bridge/src/main.rs#L21), затем [создание потока ядра](../server/crates/nautilus-bridge/src/bridge.rs#L167) |
| Ядро симуляции и live | [BacktestEngine::new](../server/crates/nautilus-bridge/src/bridge.rs#L269), [LiveNode::builder](../server/crates/nautilus-bridge/src/live_bridge.rs#L641) |
| Шина событий | [MessageBus::new в NautilusKernel](https://github.com/nautechsystems/nautilus_trader/blob/f6a4b0647e10c973e11ca21c2938199518232b75/crates/system/src/kernel.rs#L392) |
| Риск-движок | [RiskEngine::new в NautilusKernel](https://github.com/nautechsystems/nautilus_trader/blob/f6a4b0647e10c973e11ca21c2938199518232b75/crates/system/src/kernel.rs#L412) |
| Утилита доступа и станция | [moon-remote main.rs:47](../client/crates/moon-remote/src/main.rs#L47), [moon-station main.rs:98](../client/crates/moon-station/src/main.rs#L98) |

## 3.6. Быстрый поиск

| Если нужно | Начните здесь |
|---|---|
| Подключить биржу | [live_bridge.rs](../server/crates/nautilus-bridge/src/live_bridge.rs) и [config.rs](../server/crates/nautilus-bridge/src/config.rs) |
| Изменить протокол | [wire.rs](../proto/nautilus-moon-proto/src/wire.rs), [quic.rs](../server/crates/nautilus-bridge/src/quic.rs), [feed/nautilus/](../client/crates/moon-core/src/feed/nautilus/) |
| Исправить стакан или округление | [mapping.rs](../server/crates/nautilus-bridge/src/mapping.rs), [book.rs](../proto/nautilus-moon-proto/src/book.rs) |
| Добавить тип графика или слой | [chartdx/](../client/crates/moon-ui-gpui/src/chartdx/) и [moon-chart/src/](../client/crates/moon-chart/src/) |
| Добавить автофигуру | [auto_figures.rs](../client/crates/moon-chart/src/auto_figures.rs) |
| Написать стратегию | [ema.rs](../server/crates/nautilus-bridge/src/ema.rs), [schema.rs](../server/crates/nautilus-bridge/src/schema.rs) или [server/strategies/](../server/strategies/) |
| Добавить параметр в редактор | [schema.rs](../server/crates/nautilus-bridge/src/schema.rs) и [strategies.rs](../client/crates/moon-core/src/feed/nautilus/strategies.rs) |
| Изменить панель или горячую клавишу | [panels/](../client/crates/moon-ui-gpui/src/panels/), [hotkeys/](../client/crates/moon-ui-gpui/src/hotkeys/), [locales/ru/](../client/locales/ru/) |
| Изменить выгрузку со станции | [pull.rs](../client/crates/moon-station/src/pull.rs) и [station_api/](../client/crates/moon-core/src/station_api/) |
| Проверить интеграцию end-to-end | [e2e_sim_quic.rs](../server/crates/nautilus-bridge/tests/e2e_sim_quic.rs) |
| Изменить установку на VPS | [deploy/](../deploy/) и [deployment.md](deployment.md) |
