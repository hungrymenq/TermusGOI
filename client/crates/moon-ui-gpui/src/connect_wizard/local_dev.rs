//! Card D ("Локальное ядро"): spawns or attaches to a local `nautilus-bridge`
//! process (`SimulatedExchange` or real `LiveNode` exchange adapter) on `127.0.0.1:7443`,
//! verifies QUIC handshake + first `OrderBookDeltas`/`TradeTick` arrival, and adds the node
//! to `Backend`.

use std::fs::File;
use std::net::UdpSocket;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use gpui::*;
use moon_core::config::servers::NautilusEndpoint;
use moon_core::feed::nautilus::{HandshakeSummary, find_bridge_binary, probe_and_handshake};
use moon_ui::{
    MoonButton, MoonCheckbox, MoonInput, MoonInputState, MoonPalette, h_flex, rgba_from, v_flex,
};

use super::ConnectWizardView;
use super::render::{Screen, note};
use crate::design;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LocalVenue {
    Sim,
    BinanceUsdm,
    BinanceSpot,
    Bybit,
    Okx,
    Hyperliquid,
}

impl LocalVenue {
    const ALL: &'static [Self] = &[
        Self::Sim,
        Self::BinanceUsdm,
        Self::BinanceSpot,
        Self::Bybit,
        Self::Okx,
        Self::Hyperliquid,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::Sim => "Sim (тест)",
            Self::BinanceUsdm => "Binance Fut",
            Self::BinanceSpot => "Binance Spot",
            Self::Bybit => "Bybit",
            Self::Okx => "OKX",
            Self::Hyperliquid => "Hyperliquid",
        }
    }

    fn cli_slug(self) -> &'static str {
        match self {
            Self::Sim => "sim",
            Self::BinanceUsdm => "binance-usdm",
            Self::BinanceSpot => "binance-spot",
            Self::Bybit => "bybit",
            Self::Okx => "okx",
            Self::Hyperliquid => "hyperliquid",
        }
    }

    fn adapter_code(self) -> &'static str {
        match self {
            Self::Sim => "SIM",
            Self::BinanceUsdm | Self::BinanceSpot => "BINANCE",
            Self::Bybit => "BYBIT",
            Self::Okx => "OKX",
            Self::Hyperliquid => "HYPERLIQUID",
        }
    }

    fn default_name(self) -> &'static str {
        match self {
            Self::Sim => "Nautilus Local Sim",
            Self::BinanceUsdm => "Binance Futures",
            Self::BinanceSpot => "Binance Spot",
            Self::Bybit => "Bybit Linear",
            Self::Okx => "OKX Swap",
            Self::Hyperliquid => "Hyperliquid",
        }
    }

    fn needs_passphrase(self) -> bool {
        matches!(self, Self::Okx)
    }

    fn is_pk_only(self) -> bool {
        matches!(self, Self::Hyperliquid)
    }
}

pub(super) struct LocalDevState {
    pub(super) venue: LocalVenue,
    pub(super) testnet: bool,
    pub(super) name: Entity<MoonInputState>,
    pub(super) bind_addr: Entity<MoonInputState>,
    pub(super) api_key: Entity<MoonInputState>,
    pub(super) api_secret: Entity<MoonInputState>,
    pub(super) api_passphrase: Entity<MoonInputState>,
    pub(super) running: bool,
    pub(super) child: Option<Child>,
    pub(super) summary: Option<HandshakeSummary>,
    pub(super) error: Option<String>,
}

fn free_local_quic_port() -> u16 {
    (7443..=7460)
        .find(|&p| UdpSocket::bind(("127.0.0.1", p)).is_ok())
        .unwrap_or(7443)
}

impl LocalDevState {
    pub(super) fn new(window: &mut Window, cx: &mut App) -> Self {
        let name = cx.new(|cx| MoonInputState::new(window, cx).default_value("Nautilus Local Sim"));
        let default_addr = format!("127.0.0.1:{}", free_local_quic_port());
        let bind_addr =
            cx.new(|cx| MoonInputState::new(window, cx).default_value(&default_addr));
        let api_key = cx.new(|cx| MoonInputState::new(window, cx).masked(true));
        let api_secret = cx.new(|cx| MoonInputState::new(window, cx).masked(true));
        let api_passphrase = cx.new(|cx| MoonInputState::new(window, cx).masked(true));
        Self {
            venue: LocalVenue::Sim,
            testnet: false,
            name,
            bind_addr,
            api_key,
            api_secret,
            api_passphrase,
            running: false,
            child: None,
            summary: None,
            error: None,
        }
    }
}

impl ConnectWizardView {
    pub(super) fn local_dev_screen(&mut self, cx: &mut Context<Self>) -> Screen {
        let p = MoonPalette::active(cx);
        let venue = self.local_dev.venue;
        let is_live = venue != LocalVenue::Sim;

        let mut venue_pills = h_flex().flex_wrap().gap(design::ui_px(cx, 6.0));
        for &v in LocalVenue::ALL {
            let active = v == venue;
            let btn = MoonButton::new(match v {
                LocalVenue::Sim => "cw-local-v-sim",
                LocalVenue::BinanceUsdm => "cw-local-v-binf",
                LocalVenue::BinanceSpot => "cw-local-v-bins",
                LocalVenue::Bybit => "cw-local-v-bybit",
                LocalVenue::Okx => "cw-local-v-okx",
                LocalVenue::Hyperliquid => "cw-local-v-hl",
            })
            .size(design::CONTROL_TIER)
            .label(v.label())
            .on_click(cx.listener(move |this, _, window, cx| {
                let prev_default = this.local_dev.venue.default_name();
                this.local_dev.venue = v;
                this.local_dev.summary = None;
                this.local_dev.error = None;
                let cur_name = this.local_dev.name.read(cx).value().trim().to_string();
                if cur_name.is_empty() || cur_name == prev_default {
                    this.local_dev
                        .name
                        .update(cx, |s, cx| s.set_value(v.default_name(), window, cx));
                }
                cx.notify();
            }));
            venue_pills = venue_pills.child(if active { btn.primary() } else { btn }.render());
        }

        let mut body = v_flex()
            .gap(design::ui_px(cx, 8.0))
            .child(note(
                if is_live {
                    "Подключает `nautilus-bridge` к реальной бирже через `LiveNode`. API-ключи опциональны: без ключей работают все пары, живой график и стакан; с ключами — реальные ордера и баланс. Ключи передаются только в локальный процесс ядра по env-переменным и не сохраняются на диск."
                } else {
                    "Запускает локальный `nautilus-bridge` в режиме `SimulatedExchange` (без API-ключей и без выхода в сеть) и подключает `chartdx` по QUIC."
                },
                cx,
            ))
            .child(
                v_flex()
                    .gap(design::ui_px(cx, 4.0))
                    .child(div().font_weight(FontWeight::SEMIBOLD).child("Биржа / режим"))
                    .child(venue_pills),
            )
            .child(
                h_flex()
                    .items_center()
                    .gap(design::ui_px(cx, 10.0))
                    .child(div().w(design::font_w_px(cx, 150.0)).child("Имя ядра"))
                    .child(
                        div()
                            .w(design::font_w_px(cx, 260.0))
                            .child(MoonInput::new("cw-local-name").state(&self.local_dev.name)),
                    ),
            )
            .child(
                h_flex()
                    .items_center()
                    .gap(design::ui_px(cx, 10.0))
                    .child(div().w(design::font_w_px(cx, 150.0)).child("QUIC адрес"))
                    .child(
                        div()
                            .w(design::font_w_px(cx, 260.0))
                            .child(MoonInput::new("cw-local-addr").state(&self.local_dev.bind_addr)),
                    ),
            );

        if is_live {
            body = body.child(
                MoonCheckbox::new("cw-local-testnet")
                    .checked(self.local_dev.testnet)
                    .label("Testnet / Demo режим биржи")
                    .on_change(cx.listener(|this, checked, _, cx| {
                        this.local_dev.testnet = *checked;
                        cx.notify();
                    })),
            );

            if !venue.is_pk_only() {
                body = body.child(
                    h_flex()
                        .items_center()
                        .gap(design::ui_px(cx, 10.0))
                        .child(
                            div()
                                .w(design::font_w_px(cx, 150.0))
                                .child("API Key (опц.)"),
                        )
                        .child(
                            div().w(design::font_w_px(cx, 280.0)).child(
                                MoonInput::new("cw-local-api-key")
                                    .state(&self.local_dev.api_key)
                                    .mask_toggle(),
                            ),
                        ),
                );
            }

            body = body.child(
                h_flex()
                    .items_center()
                    .gap(design::ui_px(cx, 10.0))
                    .child(div().w(design::font_w_px(cx, 150.0)).child(
                        if venue.is_pk_only() {
                            "Private Key (опц.)"
                        } else {
                            "API Secret (опц.)"
                        },
                    ))
                    .child(
                        div().w(design::font_w_px(cx, 280.0)).child(
                            MoonInput::new("cw-local-api-secret")
                                .state(&self.local_dev.api_secret)
                                .mask_toggle(),
                        ),
                    ),
            );

            if venue.needs_passphrase() {
                body = body.child(
                    h_flex()
                        .items_center()
                        .gap(design::ui_px(cx, 10.0))
                        .child(
                            div()
                                .w(design::font_w_px(cx, 150.0))
                                .child("Passphrase (OKX)"),
                        )
                        .child(
                            div().w(design::font_w_px(cx, 280.0)).child(
                                MoonInput::new("cw-local-api-pass")
                                    .state(&self.local_dev.api_passphrase)
                                    .mask_toggle(),
                            ),
                        ),
                );
            }
        }

        if let Some(summary) = &self.local_dev.summary {
            body = body.child(
                v_flex()
                    .gap(design::ui_px(cx, 4.0))
                    .p(design::ui_px(cx, 10.0))
                    .rounded(design::ui_px(cx, 6.0))
                    .bg(rgba_from(p.surface, 0.7))
                    .child(
                        div()
                            .text_color(rgba_from(p.green, 1.0))
                            .font_weight(FontWeight::SEMIBOLD)
                            .child(format!(
                                "Подключено: {} (RTT {:.2} мс, инструментов: {})",
                                summary.node_name, summary.rtt_ms, summary.instruments
                            )),
                    )
                    .child(note(
                        format!(
                            "Первый поток данных (`OrderBookDeltas`/`TradeTick` по {}): {}",
                            summary.first_market.as_deref().unwrap_or(venue.adapter_code()),
                            if summary.got_first_book_or_tick {
                                "получен и готов для chartdx"
                            } else {
                                "подключено (ожидание первого тика)"
                            }
                        ),
                        cx,
                    )),
            );
        }

        if let Some(err) = &self.local_dev.error {
            body = body.child(
                div()
                    .text_color(rgba_from(p.red_text, 1.0))
                    .child(err.clone()),
            );
        }

        let busy = self.local_dev.running;
        let done = self.local_dev.summary.is_some();

        let right_btn = if done {
            MoonButton::new("cw-local-finish")
                .primary()
                .size(design::CONTROL_TIER)
                .label("Готово")
                .on_click(cx.listener(|this, _, window, cx| this.close(window, cx)))
                .render()
        } else {
            MoonButton::new("cw-local-start")
                .primary()
                .size(design::CONTROL_TIER)
                .disabled(busy)
                .label(if busy {
                    "Запуск и загрузка пар..."
                } else {
                    "Запустить и подключить"
                })
                .on_click(cx.listener(|this, _, _, cx| this.start_local_dev(cx)))
                .render()
        };

        Screen::new("Локальное ядро NautilusTrader")
            .sub(if is_live {
                "LiveNode адаптер реальной биржи + QUIC bridge"
            } else {
                "SimulatedExchange + QUIC bridge на 127.0.0.1"
            })
            .child(body)
            .left(
                MoonButton::new("cw-local-back")
                    .size(design::CONTROL_TIER)
                    .label("Назад")
                    .on_click(cx.listener(|this, _, _, cx| this.back_to_start(cx)))
                    .render(),
            )
            .right(right_btn)
    }

    fn start_local_dev(&mut self, cx: &mut Context<Self>) {
        let name = self.local_dev.name.read(cx).value().trim().to_string();
        let addr = self.local_dev.bind_addr.read(cx).value().trim().to_string();
        let venue = self.local_dev.venue;
        let testnet = self.local_dev.testnet;
        let api_key = self.local_dev.api_key.read(cx).value().trim().to_string();
        let api_secret = self
            .local_dev
            .api_secret
            .read(cx)
            .value()
            .trim()
            .to_string();
        let api_pass = self
            .local_dev
            .api_passphrase
            .read(cx)
            .value()
            .trim()
            .to_string();

        let (host, port) = match addr.rsplit_once(':') {
            Some((h, p)) => match p.parse::<u16>() {
                Ok(port) => (h.to_string(), port),
                Err(_) => {
                    self.local_dev.error = Some("Некорректный порт в адресе".to_string());
                    cx.notify();
                    return;
                }
            },
            None => {
                self.local_dev.error = Some("Укажите адрес в формате host:port".to_string());
                cx.notify();
                return;
            }
        };

        let token = nautilus_moon_proto::generate_auth_token();
        let data_dir = moon_core::config::paths::data_dir()
            .join(format!("nautilus_{}", venue.cli_slug()));
        let _ = std::fs::create_dir_all(&data_dir);
        let log_path = data_dir.join("bridge.log");

        // Terminate prior spawned local bridge if reconfiguring venue or keys
        if let Some(mut prev) = self.local_dev.child.take() {
            let _ = prev.kill();
            let _ = prev.wait();
        }

        if let Some(bin) = find_bridge_binary() {
            let mut cmd = Command::new(&bin);
            let mode_str = if venue == LocalVenue::Sim {
                "sim"
            } else {
                "live"
            };
            cmd.arg("serve")
                .arg("--mode")
                .arg(mode_str)
                .arg("--venue")
                .arg(venue.cli_slug())
                .arg("--bind")
                .arg(&addr)
                .arg("--data-dir")
                .arg(&data_dir)
                .arg("--auth-token")
                .arg(&token);
            if testnet && venue != LocalVenue::Sim {
                cmd.arg("--testnet");
            }
            if !api_key.is_empty() {
                cmd.env("NAUTILUS_API_KEY", &api_key);
            }
            if !api_secret.is_empty() {
                cmd.env("NAUTILUS_API_SECRET", &api_secret);
            }
            if !api_pass.is_empty() {
                cmd.env("NAUTILUS_API_PASSPHRASE", &api_pass);
            }
            if let Ok(log_file) = File::create(&log_path) {
                let err_file = log_file.try_clone().ok();
                cmd.stdout(Stdio::from(log_file));
                if let Some(ef) = err_file {
                    cmd.stderr(Stdio::from(ef));
                } else {
                    cmd.stderr(Stdio::null());
                }
            } else {
                cmd.stdout(Stdio::null()).stderr(Stdio::null());
            }

            match cmd.spawn() {
                Ok(child) => self.local_dev.child = Some(child),
                Err(e) => {
                    self.local_dev.error = Some(format!("Не удалось запустить nautilus-bridge: {e}"));
                    cx.notify();
                    return;
                }
            }
        }

        self.local_dev.running = true;
        self.local_dev.error = None;
        cx.notify();

        let mode_label = if venue == LocalVenue::Sim {
            "sim"
        } else if testnet {
            "testnet"
        } else {
            "live"
        };

        let ep = NautilusEndpoint {
            host,
            port,
            auth_token: token,
            tls_fingerprint: String::new(), // loopback dev TOFU
            mode: mode_label.to_string(),
            adapter: venue.adapter_code().to_string(),
            local_venue: venue.cli_slug().to_string(),
            local_testnet: testnet,
            local_api_key: api_key,
            local_api_secret: api_secret,
            local_api_passphrase: api_pass,
        };
        let ep_probe = ep.clone();
        let label = if name.is_empty() {
            venue.default_name().to_string()
        } else {
            name
        };

        cx.spawn(async move |view, cx| {
            let log_read_path = log_path.clone();
            let res = cx
                .background_executor()
                .spawn(async move {
                    // Retry handshake while LiveNode fetches exchange instruments over REST
                    let deadline = std::time::Instant::now() + Duration::from_secs(20);
                    let mut last_err = anyhow::anyhow!("bridge startup timeout");
                    loop {
                        match probe_and_handshake(&ep_probe, Duration::from_secs(8)) {
                            Ok(s) => break Ok(s),
                            Err(e) => {
                                last_err = e;
                                if std::time::Instant::now() >= deadline {
                                    let tail = std::fs::read_to_string(&log_read_path)
                                        .ok()
                                        .map(|s| {
                                            s.lines()
                                                .rev()
                                                .take(5)
                                                .collect::<Vec<_>>()
                                                .into_iter()
                                                .rev()
                                                .collect::<Vec<_>>()
                                                .join(" | ")
                                        })
                                        .unwrap_or_default();
                                    if !tail.is_empty() {
                                        break Err(anyhow::anyhow!("{last_err:#} ({tail})"));
                                    }
                                    break Err(last_err);
                                }
                                std::thread::sleep(Duration::from_millis(500));
                            }
                        }
                    }
                })
                .await;

            let _ = view.update(cx, |this, cx| {
                this.local_dev.running = false;
                match res {
                    Ok(summary) => {
                        let key = ep.encode_secret();
                        if let Err(e) = this
                            .backend
                            .update(cx, |b, bcx| b.wizard_add_row(&label, &key, bcx))
                        {
                            this.local_dev.error = Some(format!("Ошибка сохранения: {e:#}"));
                        } else {
                            this.local_dev.summary = Some(summary);
                        }
                    }
                    Err(e) => {
                        this.local_dev.error = Some(format!("QUIC handshake ошибка: {e:#}"));
                    }
                }
                cx.notify();
            });
        })
        .detach();
    }
}
