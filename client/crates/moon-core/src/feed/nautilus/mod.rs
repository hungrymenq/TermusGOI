//! NautilusTrader v2 QUIC feed adapter (`nautilus-bridge` <-> `moon-core`).
//!
//! Runs inside a dedicated `feed-N` OS thread using a single-threaded Tokio runtime,
//! enforces `net_guard::check_egress` (default-deny outside configured VPS/localhost),
//! pins the bridge TLS certificate fingerprint (`CERT-B3:...`), updates `SharedMarketStore`
//! + `FeedWakeTx`, and translates `CoreCmd` manual trading actions into `ManualTradingCommand`.

mod strategies;

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};

use anyhow::Context;
use nautilus_moon_proto::book::{BookError, fixed_to_f64};
use nautilus_moon_proto::{
    BridgeClientMsg, BridgeServerMsg, ClientBookReconstructor, ExecutionUpdate, InstrumentMeta,
    ManualTradingCommand, MarketDataUpdate, OrderSideWire, OrderTypeWire, PROTOCOL_VERSION,
    StrategySchemaMeta, TimeInForceWire, WireAccountState, WireOrderRow, WireOrderStatus,
    decode_payload, encode_frame, rkyv, verify_spki_fingerprint,
};
use rustls::DigitallySignedStruct;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};

use super::{
    AssetRow, AssetsSnapshot, ConnStatus, CoreCmd, CoreFeatures, DetectRow, ExchangeId, FeedMsg,
    FeedTx, GlobalBalanceRow, Level, MarketDirty, MarketDirtyFlags, OrderBook, OrderRow,
    OrderRows, QueuedCmd, Side, StrategyRow, Tick,
};
use crate::config::ServerConfig;
use crate::config::servers::NautilusEndpoint;
use crate::market::SharedMarketStore;
use crate::net_guard::{EgressCategory, allow_vps_host, check_egress};

#[derive(Debug, Clone)]
pub struct HandshakeSummary {
    pub rtt_ms: f64,
    pub node_name: String,
    pub trader_id: String,
    pub instruments: usize,
    pub first_market: Option<String>,
    pub got_first_book_or_tick: bool,
}

#[derive(Debug)]
struct PinnedCertVerifier {
    expected_fingerprint: Option<String>,
}

impl ServerCertVerifier for PinnedCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if let Some(expected) = self.expected_fingerprint.as_deref().filter(|s| !s.is_empty()) {
            if !verify_spki_fingerprint(end_entity.as_ref(), expected) {
                return Err(rustls::Error::General(
                    "bridge TLS certificate fingerprint mismatch".to_string(),
                ));
            }
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ED25519,
            rustls::SignatureScheme::RSA_PSS_SHA256,
        ]
    }
}

fn build_quinn_client(fingerprint: Option<&str>) -> anyhow::Result<quinn::Endpoint> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let verifier = Arc::new(PinnedCertVerifier {
        expected_fingerprint: fingerprint.map(|s| s.to_string()),
    });
    let mut crypto = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    crypto.alpn_protocols = vec![b"nautilus-moon-v1".to_vec()];
    let quic_cfg = quinn::crypto::rustls::QuicClientConfig::try_from(crypto)
        .context("build Quinn client config")?;
    let mut endpoint = quinn::Endpoint::client("0.0.0.0:0".parse::<SocketAddr>()?)?;
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(quic_cfg)));
    Ok(endpoint)
}

async fn write_client_msg(send: &mut quinn::SendStream, msg: &BridgeClientMsg) -> anyhow::Result<()> {
    let bytes = encode_frame(msg)?;
    send.write_all(&bytes).await?;
    Ok(())
}

async fn read_server_msg(recv: &mut quinn::RecvStream) -> anyhow::Result<Option<BridgeServerMsg>> {
    read_rkyv_frame::<BridgeServerMsg>(recv).await
}

async fn read_rkyv_frame<T>(recv: &mut quinn::RecvStream) -> anyhow::Result<Option<T>>
where
    T: rkyv::Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        > + rkyv::Deserialize<T, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    let mut len_buf = [0_u8; 4];
    match recv.read_exact(&mut len_buf).await {
        Ok(()) => {}
        Err(quinn::ReadExactError::FinishedEarly(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    anyhow::ensure!(len <= nautilus_moon_proto::MAX_FRAME_BYTES, "frame too large: {len}");
    let mut buf = vec![0_u8; len];
    recv.read_exact(&mut buf).await?;
    Ok(Some(decode_payload::<T>(&buf)?))
}

/// Synchronous QUIC probe used by ConnectWizard Step 5 ("Готово") and E2E tests.
pub fn probe_and_handshake(ep: &NautilusEndpoint, timeout: Duration) -> anyhow::Result<HandshakeSummary> {
    allow_vps_host(&ep.host);
    check_egress(&ep.host, ep.port, EgressCategory::NautilusVps)?;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        tokio::time::timeout(timeout, async move {
            let addr: SocketAddr = format!("{}:{}", ep.host, ep.port)
                .parse()
                .context("invalid host:port SocketAddr")?;
            let client = build_quinn_client(Some(&ep.tls_fingerprint))?;
            let t0 = Instant::now();
            let conn = client.connect(addr, "localhost")?.await?;
            let (mut ctrl_send, mut ctrl_recv) = conn.open_bi().await?;
            write_client_msg(
                &mut ctrl_send,
                &BridgeClientMsg::AuthHello {
                    protocol_version: PROTOCOL_VERSION,
                    auth_token: ep.auth_token.clone(),
                    client_name: "MoonTerminal-Probe".to_string(),
                },
            )
            .await?;

            let Some(ack) = read_server_msg(&mut ctrl_recv).await? else {
                anyhow::bail!("bridge closed during auth");
            };
            let rtt_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let (node_name, trader_id) = match ack {
                BridgeServerMsg::AuthAck {
                    node_name,
                    trader_id,
                    ..
                } => (node_name, trader_id),
                BridgeServerMsg::AuthRejected { reason } => {
                    anyhow::bail!("auth rejected: {reason}");
                }
                other => anyhow::bail!("unexpected auth reply: {other:?}"),
            };

            let mut instruments = Vec::new();
            if let Some(BridgeServerMsg::InstrumentCatalog(list)) =
                read_server_msg(&mut ctrl_recv).await?
            {
                instruments = list;
            }
            let _ = read_server_msg(&mut ctrl_recv).await?; // StrategySchemas

            let mut data_recv = conn.accept_uni().await?;
            let first_market = instruments.first().map(|m| m.instrument_id.clone());
            if let Some(first) = instruments.first() {
                write_client_msg(
                    &mut ctrl_send,
                    &BridgeClientMsg::SubscribeInstrument {
                        instrument_idx: first.instrument_idx,
                        include_book: true,
                        include_trades: true,
                        include_quotes: true,
                    },
                )
                .await?;
            }

            let got_first_book_or_tick = matches!(
                read_server_msg(&mut data_recv).await?,
                Some(BridgeServerMsg::MarketData(_))
            );
            conn.close(0u32.into(), b"probe-done");

            Ok(HandshakeSummary {
                rtt_ms,
                node_name,
                trader_id,
                instruments: instruments.len(),
                first_market,
                got_first_book_or_tick,
            })
        })
        .await?
    })
}

pub fn find_bridge_binary() -> Option<PathBuf> {
    let exe_name = if cfg!(windows) {
        "nautilus-bridge.exe"
    } else {
        "nautilus-bridge"
    };
    let mut candidates = Vec::new();
    if let Ok(cur) = std::env::current_exe() {
        if let Some(dir) = cur.parent() {
            candidates.push(dir.join(exe_name));
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        candidates.push(cwd.join("server/target/release").join(exe_name));
        candidates.push(cwd.join("server/target/debug").join(exe_name));
        candidates.push(cwd.join("../server/target/release").join(exe_name));
        candidates.push(cwd.join("../server/target/debug").join(exe_name));
    }
    candidates.push(PathBuf::from(format!(
        "D:/termenal-mi/termusgoi/server/target/release/{exe_name}"
    )));
    candidates.push(PathBuf::from(format!(
        "D:/termenal-mi/termusgoi/server/target/debug/{exe_name}"
    )));
    candidates.into_iter().find(|p| p.is_file())
}

fn ensure_local_bridge_running(server: &ServerConfig, ep: &NautilusEndpoint) {
    if ep.local_venue.is_empty() || (ep.host != "127.0.0.1" && ep.host != "localhost") {
        return;
    }
    // If the UDP port is free, no bridge is currently listening on it.
    match UdpSocket::bind(("127.0.0.1", ep.port)) {
        Ok(sock) => drop(sock),
        Err(_) => return,
    }
    let Some(bin) = find_bridge_binary() else {
        return;
    };
    let data_dir = crate::config::paths::data_dir()
        .join(format!("nautilus_{}_{}", ep.local_venue, server.id));
    let _ = std::fs::create_dir_all(&data_dir);
    let log_path = data_dir.join("bridge.log");
    let mode_str = if ep.local_venue == "sim" {
        "sim"
    } else {
        "live"
    };
    let bind_addr = format!("127.0.0.1:{}", ep.port);
    let mut cmd = Command::new(bin);
    cmd.arg("serve")
        .arg("--mode")
        .arg(mode_str)
        .arg("--venue")
        .arg(&ep.local_venue)
        .arg("--bind")
        .arg(&bind_addr)
        .arg("--data-dir")
        .arg(&data_dir);
    if !ep.auth_token.is_empty() {
        cmd.arg("--auth-token").arg(&ep.auth_token);
    }
    if ep.local_testnet && ep.local_venue != "sim" {
        cmd.arg("--testnet");
    }
    if !ep.local_api_key.is_empty() {
        cmd.env("NAUTILUS_API_KEY", &ep.local_api_key);
    }
    if !ep.local_api_secret.is_empty() {
        cmd.env("NAUTILUS_API_SECRET", &ep.local_api_secret);
    }
    if !ep.local_api_passphrase.is_empty() {
        cmd.env("NAUTILUS_API_PASSPHRASE", &ep.local_api_passphrase);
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
        Ok(mut child) => {
            let deadline = Instant::now() + Duration::from_secs(15);
            while Instant::now() < deadline {
                if let Ok(Some(_)) = child.try_wait() {
                    break;
                }
                if UdpSocket::bind(("127.0.0.1", ep.port)).is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(250));
            }
        }
        Err(e) => log::warn!("auto-start local nautilus-bridge failed: {e}"),
    }
}

/// Main feed loop executed on `feed-N` when `ServerConfig::nautilus_endpoint()` is `Some`.
pub(crate) fn run(
    server: &ServerConfig,
    ep: &NautilusEndpoint,
    tx: &FeedTx,
    cmd_rx: &Receiver<QueuedCmd>,
    market: Option<&SharedMarketStore>,
) -> anyhow::Result<()> {
    allow_vps_host(&ep.host);
    check_egress(&ep.host, ep.port, EgressCategory::NautilusVps)?;
    ensure_local_bridge_running(server, ep);

    let _ = tx.send(FeedMsg::Status(ConnStatus::Connecting));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;

    let result = rt.block_on(async move {
        let addr: SocketAddr = format!("{}:{}", ep.host, ep.port)
            .parse()
            .context("invalid Nautilus bridge SocketAddr")?;
        let client = build_quinn_client(Some(&ep.tls_fingerprint))?;
        let conn = client.connect(addr, "localhost")?.await?;
        let (mut ctrl_send, mut ctrl_recv) = conn.open_bi().await?;

        write_client_msg(
            &mut ctrl_send,
            &BridgeClientMsg::AuthHello {
                protocol_version: PROTOCOL_VERSION,
                auth_token: ep.auth_token.clone(),
                client_name: format!("MoonTerminal-{}", server.uid),
            },
        )
        .await?;

        match read_server_msg(&mut ctrl_recv).await? {
            Some(BridgeServerMsg::AuthAck { .. }) => {}
            Some(BridgeServerMsg::AuthRejected { reason }) => {
                let _ = tx.send(FeedMsg::Status(ConnStatus::Failed(reason.clone())));
                anyhow::bail!("Nautilus bridge rejected auth: {reason}");
            }
            _ => anyhow::bail!("unexpected response during Nautilus handshake"),
        }

        let exchange_id = ExchangeId::with_dex(250, &ep.adapter);
        let exchange_key = format!("{}:{:08x}", exchange_id.code, exchange_id.dex);
        crate::market::nautilus_cache::set_exchange_key(server.id, &exchange_key);

        let _ = tx.send(FeedMsg::Status(ConnStatus::Ready));
        let _ = tx.send(FeedMsg::Identity {
            id: exchange_id,
            dex: ep.adapter.clone(),
            reported: format!("Nautilus ({})", ep.mode),
        });
        let _ = tx.send(FeedMsg::CoreBase {
            base: "USDT".to_string(),
        });
        let _ = tx.send(FeedMsg::CoreFeatures(CoreFeatures {
            exchange_buys_cancel: true,
            force_cancel: true,
        }));
        let mut strategies = strategies::Strategies::new(tx);
        let mut schema_ready = false;

        let mut catalog_by_idx: HashMap<u32, InstrumentMeta> = HashMap::new();
        let mut idx_by_market: HashMap<String, u32> = HashMap::new();
        let mut books: HashMap<u32, ClientBookReconstructor> = HashMap::new();
        let mut active_orders: HashMap<u64, WireOrderRow> = HashMap::new();
        let mut requested_bars: HashSet<u32> = HashSet::new();
        let mut last_account: Option<WireAccountState> = None;
        let mut positions: HashMap<u32, (f64, f64, f64)> = HashMap::new();
        let mut cmd_seq: u64 = 1;
        let mut initial_chart_opened = false;

        let mut cmd_poll = tokio::time::interval(Duration::from_millis(10));
        let mut ping_interval = tokio::time::interval(Duration::from_secs(5));

        // Quinn RecvStream::read_exact is NOT cancel-safe inside tokio::select!.
        // Read ctrl_recv and data_recv sequentially in dedicated tasks so large frames
        // (e.g. 800+ instrument catalogs) are never truncated mid-frame by 10ms cmd_poll ticks.
        let (ctrl_in_tx, mut ctrl_in_rx) =
            tokio::sync::mpsc::unbounded_channel::<anyhow::Result<Option<BridgeServerMsg>>>();
        // До первого каталога ограниченная очередь сохраняет порядок, затем QUIC применяет обратное давление.
        let (data_in_tx, mut data_in_rx) =
            tokio::sync::mpsc::channel::<anyhow::Result<Option<BridgeServerMsg>>>(8);
        let mut catalog_ready = false;

        let ctrl_reader = tokio::spawn(async move {
            let mut stream = ctrl_recv;
            loop {
                let res = read_server_msg(&mut stream).await;
                let stop = matches!(&res, Ok(None) | Err(_));
                if ctrl_in_tx.send(res).is_err() || stop {
                    break;
                }
            }
        });

        let data_conn = conn.clone();
        let data_reader = tokio::spawn(async move {
            let mut stream = match data_conn.accept_uni().await {
                Ok(stream) => stream,
                Err(error) => { let _ = data_in_tx.send(Err(error.into())).await; return; }
            };
            loop {
                let res = read_server_msg(&mut stream).await;
                let stop = matches!(&res, Ok(None) | Err(_));
                if data_in_tx.send(res).await.is_err() || stop {
                    break;
                }
            }
        });

        loop {
            tokio::select! {
                maybe_ctrl = ctrl_in_rx.recv() => {
                    let Some(res) = maybe_ctrl else { break };
                    match res? {
                        Some(BridgeServerMsg::InstrumentCatalog(list)) => {
                            crate::market::nautilus_cache::set_catalog(server.id, &list);
                            if let Some(store) = market {
                                if let Ok(mut guard) = store.write() {
                                    for meta in &list {
                                        if guard.view(server.id, &meta.instrument_id).is_none() {
                                            guard.reset(server.id, &meta.instrument_id);
                                        }
                                    }
                                }
                            }
                            for (pos, meta) in list.iter().enumerate() {
                                idx_by_market.insert(meta.instrument_id.clone(), meta.instrument_idx);
                                idx_by_market
                                    .entry(meta.symbol.clone())
                                    .or_insert(meta.instrument_idx);
                                catalog_by_idx.insert(meta.instrument_idx, meta.clone());
                                if pos < 2 {
                                    write_client_msg(
                                        &mut ctrl_send,
                                        &BridgeClientMsg::SubscribeInstrument {
                                            instrument_idx: meta.instrument_idx,
                                            include_book: true,
                                            include_trades: true,
                                            include_quotes: true,
                                        },
                                    )
                                    .await?;
                                    request_bars_if_needed(
                                        meta.instrument_idx,
                                        &mut requested_bars,
                                        &mut ctrl_send,
                                    )
                                    .await?;
                                } else if pos < 8 {
                                    request_bars_if_needed(
                                        meta.instrument_idx,
                                        &mut requested_bars,
                                        &mut ctrl_send,
                                    )
                                    .await?;
                                }
                            }
                            catalog_ready |= !list.is_empty();
                            if !initial_chart_opened {
                                if let Some(first) = list.first() {
                                    initial_chart_opened = true;
                                    let _ = tx.send(FeedMsg::Detects(vec![DetectRow {
                                        seq: 0,
                                        market: first.instrument_id.clone(),
                                        time_ms: crate::util::now_unix_ms(),
                                        sound_alert: false,
                                        keep_alert_secs: 0,
                                        add_to_chart: 1,
                                        keep_in_chart_secs: 0,
                                        sound_name: None,
                                        is_alert: false,
                                        kind: 0,
                                        is_short: false,
                                        msg: String::new(),
                                        strat_name: String::new(),
                                    }]));
                                }
                            }
                            let _ = tx.send(FeedMsg::MarketCatalogChanged);
                        }
                        Some(BridgeServerMsg::StrategySchemas(schemas)) => {
                            strategies.snapshot(schemas);
                            schema_ready = true;
                        }
                        Some(BridgeServerMsg::CommandAck { cmd_seq, accepted, message }) => {
                            strategies.ack(cmd_seq, accepted, message);
                        }
                        None => break,
                        _ => {}
                    }
                }
                maybe_data = data_in_rx.recv(), if catalog_ready && schema_ready => {
                    let Some(res) = maybe_data else { break };
                    match res? {
                        Some(BridgeServerMsg::MarketData(md)) => {
                            handle_market_data(
                                server.id,
                                &exchange_key,
                                md,
                                &catalog_by_idx,
                                &mut books,
                                tx,
                                market,
                                &mut ctrl_send,
                            ).await?;
                        }
                        Some(BridgeServerMsg::Execution(exec)) => {
                            match exec {
                                ExecutionUpdate::Order(row) => {
                                    let mapped = map_order_row(&row);
                                    if mapped.job_is_done {
                                        active_orders.remove(&mapped.uid);
                                    } else {
                                        active_orders.insert(mapped.uid, row);
                                    }
                                    let snapshot: Vec<OrderRow> = active_orders.values().map(map_order_row).collect();
                                    let _ = tx.send(FeedMsg::OrderLines(OrderRows {
                                        rows: snapshot.clone(),
                                        captured_turns: vec![vec![mapped]],
                                    }));
                                    let _ = tx.send(FeedMsg::Orders(OrderRows {
                                        rows: snapshot,
                                        captured_turns: Vec::new(),
                                    }));
                                }
                                ExecutionUpdate::Account(acc) => {
                                    last_account = Some(acc);
                                    if let Some(acc_ref) = &last_account {
                                        let snap = build_assets_snapshot(
                                            server.id,
                                            acc_ref,
                                            &positions,
                                            &catalog_by_idx,
                                        );
                                        let _ = tx.send(FeedMsg::Assets(snap));
                                    }
                                }
                                ExecutionUpdate::PositionPnl {
                                    instrument_idx,
                                    net_qty,
                                    avg_px,
                                    unrealized_pnl,
                                    ..
                                } => {
                                    if net_qty.abs() < 1e-12 {
                                        positions.remove(&instrument_idx);
                                    } else {
                                        positions.insert(
                                            instrument_idx,
                                            (net_qty, avg_px, unrealized_pnl),
                                        );
                                    }
                                    if let Some(acc_ref) = &last_account {
                                        let snap = build_assets_snapshot(
                                            server.id,
                                            acc_ref,
                                            &positions,
                                            &catalog_by_idx,
                                        );
                                        let _ = tx.send(FeedMsg::Assets(snap));
                                    }
                                }
                            }
                        }
                        Some(BridgeServerMsg::StrategySchemas(schemas)) => {
                            strategies.snapshot(schemas);
                        }
                        None => break,
                        _ => {}
                    }
                }
                _ = cmd_poll.tick() => {
                    while let Ok(queued) = cmd_rx.try_recv() {
                        cmd_seq += 1;
                        if matches!(queued.cmd, CoreCmd::EditStrategyFields { .. } | CoreCmd::StrategiesAction { .. }) {
                            strategies.dispatch(queued.cmd, cmd_seq, &mut ctrl_send).await?;
                            continue;
                        }
                        translate_and_send_cmd(
                            cmd_seq,
                            queued.cmd,
                            &idx_by_market,
                            &catalog_by_idx,
                            &active_orders,
                            &mut requested_bars,
                            &mut ctrl_send,
                        ).await?;
                    }
                }
                _ = ping_interval.tick() => {
                    for (&instrument_idx, book) in &books {
                        if book.awaiting_snapshot() {
                            write_client_msg(&mut ctrl_send, &BridgeClientMsg::RequestBookResync { instrument_idx }).await?;
                        }
                    }
                    write_client_msg(
                        &mut ctrl_send,
                        &BridgeClientMsg::Ping {
                            client_ts_ns: (crate::util::now_unix_ms() * 1_000_000.0) as u64,
                        },
                    )
                    .await?;
                }
            }
        }
        ctrl_reader.abort();
        data_reader.abort();
        Ok(())
    });
    crate::market::nautilus_cache::drop_provider(server.id);
    if let Some(store) = market {
        store.write().expect("market store lock").drop_provider(server.id);
    }
    result
}

async fn handle_market_data(
    core_uid: u64,
    exchange_key: &str,
    md: MarketDataUpdate,
    catalog: &HashMap<u32, InstrumentMeta>,
    books: &mut HashMap<u32, ClientBookReconstructor>,
    tx: &FeedTx,
    market_store: Option<&SharedMarketStore>,
    ctrl_send: &mut quinn::SendStream,
) -> anyhow::Result<()> {
    match md {
        MarketDataUpdate::TradeBatch {
            instrument_idx,
            items,
        } => {
            let Some(meta) = catalog.get(&instrument_idx) else {
                return Ok(());
            };
            let ticks: Vec<Tick> = items
                .iter()
                .map(|t| Tick {
                    time_ms: (t.ts_event_ns as f64) / 1_000_000.0,
                    price: fixed_to_f64(t.price_raw, t.price_precision) as f32,
                    qty: nautilus_moon_proto::book::unsigned_to_f64(t.size_raw, t.size_precision) as f32,
                    side: if t.is_buyer_aggressor {
                        Side::Buy
                    } else {
                        Side::Sell
                    },
                })
                .collect();
            crate::market::nautilus_cache::push_ticks(core_uid, &meta.instrument_id, &ticks);
            if let Some(store) = market_store {
                let mut guard = store.write().expect("market store lock");
                if guard.view(core_uid, &meta.instrument_id).is_none() {
                    guard.reset(core_uid, &meta.instrument_id);
                }
                guard.apply_ticks(core_uid, &meta.instrument_id, &ticks);
            }
            let _ = tx.send(FeedMsg::MarketDataChanged(vec![MarketDirty::new(
                &meta.instrument_id,
                MarketDirtyFlags::HISTORY,
            )]));
        }
        MarketDataUpdate::BookDeltas {
            instrument_idx,
            sequence,
            is_snapshot,
            deltas,
            ..
        } => {
            let Some(meta) = catalog.get(&instrument_idx) else {
                return Ok(());
            };
            let rec = books.entry(instrument_idx).or_insert_with(|| ClientBookReconstructor::with_precision(meta.price_precision));
            match rec.apply_batch(sequence, is_snapshot, &deltas, 200) {
                Ok(reconstructed) => {
                    let ob = OrderBook {
                        bids: reconstructed
                            .bids
                            .into_iter()
                            .map(|l| Level {
                                price: l.price,
                                qty: l.qty,
                            })
                            .collect(),
                        asks: reconstructed
                            .asks
                            .into_iter()
                            .map(|l| Level {
                                price: l.price,
                                qty: l.qty,
                            })
                            .collect(),
                    };
                    crate::market::nautilus_cache::set_book(core_uid, &meta.instrument_id, &ob);
                    if let Some(store) = market_store {
                        let mut guard = store.write().expect("market store lock");
                        if guard.view(core_uid, &meta.instrument_id).is_none() {
                            guard.reset(core_uid, &meta.instrument_id);
                        }
                        guard.apply_book(core_uid, &meta.instrument_id, &ob);
                    }
                    let _ = tx.send(FeedMsg::MarketDataChanged(vec![MarketDirty::new(
                        &meta.instrument_id,
                        MarketDirtyFlags::ORDERBOOK,
                    )]));
                }
                Err(BookError::Stale | BookError::AwaitingSnapshot) => {}
                Err(BookError::RequestSnapshot) => {
                    let empty = OrderBook::default();
                    crate::market::nautilus_cache::set_book(core_uid, &meta.instrument_id, &empty);
                    if let Some(store) = market_store {
                        store.write().expect("market store lock").apply_book(core_uid, &meta.instrument_id, &empty);
                    }
                    let _ = tx.send(FeedMsg::MarketDataChanged(vec![MarketDirty::new(
                        &meta.instrument_id, MarketDirtyFlags::ORDERBOOK,
                    )]));
                    write_client_msg(
                        ctrl_send,
                        &BridgeClientMsg::RequestBookResync { instrument_idx },
                    )
                    .await?;
                }
            }
        }
        MarketDataUpdate::Quote(q) => {
            if let Some(meta) = catalog.get(&q.instrument_idx) {
                let bid = fixed_to_f64(q.bid_raw, q.price_precision) as f32;
                let ask = fixed_to_f64(q.ask_raw, q.price_precision) as f32;
                crate::market::nautilus_cache::update_quote(core_uid, &meta.instrument_id, bid, ask);
                let _ = tx.send(FeedMsg::MarketDataChanged(vec![MarketDirty::new(
                    &meta.instrument_id,
                    MarketDirtyFlags::MARKET_META,
                )]));
            }
        }
        MarketDataUpdate::Bar(bar) => {
            if let Some(meta) = catalog.get(&bar.instrument_idx) {
                let Some(row) = history_bar(&bar) else { return Ok(()); };
                crate::market::nautilus_cache::on_bars_batch(core_uid, exchange_key,
                    &meta.instrument_id, bar.tf_secs, &[row]);
                let _ = tx.send(FeedMsg::MarketDataChanged(vec![MarketDirty::new(
                    &meta.instrument_id, MarketDirtyFlags::HISTORY,
                )]));
            }
        }
        MarketDataUpdate::BarsBatch {
            instrument_idx,
            timeframe_secs,
            bars,
            ..
        } => {
            if let Some(meta) = catalog.get(&instrument_idx) {
                crate::market::nautilus_cache::on_bars_batch(
                    core_uid,
                    exchange_key,
                    &meta.instrument_id,
                    timeframe_secs,
                    &bars,
                );
                let _ = tx.send(FeedMsg::MarketDataChanged(vec![MarketDirty::new(
                    &meta.instrument_id,
                    MarketDirtyFlags::HISTORY,
                )]));
                let _ = tx.send(FeedMsg::ChartArchiveAnswered {
                    market: meta.instrument_id.clone(),
                    epoch: 1,
                });
            }
        }
        MarketDataUpdate::TickerSnapshot(items) => {
            crate::market::nautilus_cache::on_ticker_snapshot(core_uid, catalog, &items);
            let _ = tx.send(FeedMsg::MarketCatalogChanged);
        }
    }
    Ok(())
}

fn history_bar(bar: &nautilus_moon_proto::WireBar) -> Option<nautilus_moon_proto::WireHistoryBar> {
    let span = u64::from(bar.tf_secs).checked_mul(1_000_000_000)?;
    let opening = bar.ts_event_ns.checked_sub(1)?.checked_div(span)? * span;
    let price = |raw| fixed_to_f64(raw, bar.price_precision) as f32;
    let close = price(bar.close_raw);
    let volume =
        nautilus_moon_proto::book::unsigned_to_f64(bar.volume_raw, bar.size_precision) as f32;
    Some(nautilus_moon_proto::WireHistoryBar {
        t_open_ms: (opening / 1_000_000) as i64,
        open: price(bar.open_raw),
        high: price(bar.high_raw),
        low: price(bar.low_raw),
        close,
        volume,
        quote_volume: crate::market::candles::estimate_quote_volume(
            volume,
            price(bar.open_raw),
            price(bar.high_raw),
            price(bar.low_raw),
            close,
        ),
    })
}

fn build_assets_snapshot(
    core_id: u64,
    acc: &WireAccountState,
    positions: &HashMap<u32, (f64, f64, f64)>,
    catalog: &HashMap<u32, InstrumentMeta>,
) -> AssetsSnapshot {
    let mut free_usdt = 0.0_f64;
    let mut locked_usdt = 0.0_f64;
    let mut total_usdt = 0.0_f64;
    let mut total_pnl = 0.0_f64;
    let mut rows = Vec::new();

    for &(_, _, upnl) in positions.values() {
        total_pnl += upnl;
    }

    let futures_account = catalog.values().any(|m| {
        m.instrument_id.contains("PERP")
            || m.instrument_id.contains("LINEAR")
            || m.instrument_id.contains("SWAP")
    });

    for b in &acc.balances {
        let cur = b.currency.to_ascii_uppercase();
        if matches!(cur.as_str(), "USDT" | "USDC" | "USD" | "FDUSD" | "BUSD") {
            free_usdt += b.free;
            locked_usdt += b.locked;
            total_usdt += b.total;
            rows.push(AssetRow {
                market: format!("{cur}USDT"),
                coin: b.currency.clone(),
                quote: "USDT".to_string(),
                listed: if futures_account { 2 } else { 1 },
                qty: b.free,
                qty_full: b.total,
                price: 1.0,
                value_usdt: b.total,
                min_lot_usd: 0.0,
                is_quote_asset: true,
                mark_price: 1.0,
                pos_size: 0.0,
                pos_price: 0.0,
                liq_price: 0.0,
                leverage: 20,
                pnl_usdt: 0.0,
                pnl_live: false,
            });
        } else if b.total.abs() > 0.0 {
            let px = crate::market::nautilus_cache::latest_price(core_id, &format!("{cur}USDT"))
                .map(f64::from)
                .unwrap_or(0.0);
            let val = b.total * px;
            free_usdt += b.free * px;
            locked_usdt += b.locked * px;
            total_usdt += val;
            rows.push(AssetRow {
                market: format!("{cur}USDT"),
                coin: b.currency.clone(),
                quote: "USDT".to_string(),
                listed: if futures_account { 2 } else { 1 },
                qty: b.free,
                qty_full: b.total,
                price: px,
                value_usdt: val,
                min_lot_usd: 0.0,
                is_quote_asset: false,
                mark_price: px,
                pos_size: 0.0,
                pos_price: 0.0,
                liq_price: 0.0,
                leverage: 20,
                pnl_usdt: 0.0,
                pnl_live: false,
            });
        }
    }

    for (&idx, &(net_qty, avg_px, upnl)) in positions {
        if let Some(meta) = catalog.get(&idx) {
            let mark = crate::market::nautilus_cache::latest_price(core_id, &meta.instrument_id)
                .map(f64::from)
                .unwrap_or(avg_px);
            rows.push(AssetRow {
                market: meta.instrument_id.clone(),
                coin: if meta.base_currency.is_empty() {
                    meta.symbol.clone()
                } else {
                    meta.base_currency.clone()
                },
                quote: meta.quote_currency.clone(),
                listed: if futures_account { 2 } else { 1 },
                qty: 0.0,
                qty_full: 0.0,
                price: mark,
                value_usdt: net_qty.abs() * mark,
                min_lot_usd: 0.0,
                is_quote_asset: false,
                mark_price: mark,
                pos_size: net_qty,
                pos_price: avg_px,
                liq_price: 0.0,
                leverage: 20,
                pnl_usdt: upnl,
                pnl_live: true,
            });
        }
    }

    let markets: HashSet<String> = catalog.values().map(|m| m.instrument_id.clone()).collect();
    AssetsSnapshot {
        rows,
        global: GlobalBalanceRow {
            btc_total: free_usdt,
            btc_locked: locked_usdt,
            btc_full: total_usdt,
            special_coin: free_usdt,
            total_pnl,
            free_usdt,
            total_usdt,
            pnl_usdt: total_pnl,
            usd_rate_known: true,
        },
        futures_account,
        base_currency: "USDT".to_string(),
        markets: Arc::new(markets),
        leverage: HashMap::new(),
    }
}

async fn request_bars_if_needed(
    instrument_idx: u32,
    requested_bars: &mut HashSet<u32>,
    ctrl_send: &mut quinn::SendStream,
) -> anyhow::Result<()> {
    if !requested_bars.insert(instrument_idx) {
        return Ok(());
    }
    for (timeframe_secs, limit) in [(60_u32, 1000_u32), (300, 1000), (3600, 500)] {
        write_client_msg(
            ctrl_send,
            &BridgeClientMsg::RequestBars {
                instrument_idx,
                timeframe_secs,
                limit,
            },
        )
        .await?;
    }
    Ok(())
}

async fn translate_and_send_cmd(
    cmd_seq: u64,
    cmd: CoreCmd,
    idx_by_market: &HashMap<String, u32>,
    catalog: &HashMap<u32, InstrumentMeta>,
    active_orders: &HashMap<u64, WireOrderRow>,
    requested_bars: &mut HashSet<u32>,
    ctrl_send: &mut quinn::SendStream,
) -> anyhow::Result<()> {
    let mut cmd_id = [0_u8; 16];
    let _ = getrandom::getrandom(&mut cmd_id);

    match cmd {
        CoreCmd::SetMarket { markets, .. } => {
            for m in markets {
                if let Some(&idx) = idx_by_market.get(&m) {
                    write_client_msg(
                        ctrl_send,
                        &BridgeClientMsg::SubscribeInstrument {
                            instrument_idx: idx,
                            include_book: true,
                            include_trades: true,
                            include_quotes: true,
                        },
                    )
                    .await?;
                    request_bars_if_needed(idx, requested_bars, ctrl_send).await?;
                }
            }
        }
        CoreCmd::PlaceOrder {
            market,
            short,
            price,
            size,
            ..
        } => {
            let Some(&instrument_idx) = idx_by_market.get(&market) else {
                return Ok(());
            };
            let Some(meta) = catalog.get(&instrument_idx) else {
                return Ok(());
            };
            let price_raw = (price * 10_f64.powi(i32::from(meta.price_precision))).round() as i128;
            let qty_raw = (size * 10_f64.powi(i32::from(meta.size_precision))).round().max(1.0) as u128;
            let wire_cmd = ManualTradingCommand::SubmitOrder {
                cmd_seq,
                command_id: cmd_id,
                instrument_idx,
                strategy_id: "MANUAL-001".to_string(),
                client_order_id: format!("MT-{cmd_seq}"),
                side: if short {
                    OrderSideWire::Sell
                } else {
                    OrderSideWire::Buy
                },
                order_type: if price > 0.0 {
                    OrderTypeWire::Limit
                } else {
                    OrderTypeWire::Market
                },
                price_raw: (price > 0.0).then_some(price_raw),
                trigger_price_raw: None,
                qty_raw,
                time_in_force: TimeInForceWire::Gtc,
                post_only: false,
                reduce_only: false,
                sl_price_raw: None,
                tp_price_raw: None,
            };
            write_client_msg(ctrl_send, &BridgeClientMsg::Command(wire_cmd)).await?;
        }
        CoreCmd::MoveOrder { uid, new_price } => {
            if let Some(row) = active_orders.get(&uid) {
                if let Some(&instrument_idx) = idx_by_market.get(&row.instrument_id) {
                    if let Some(meta) = catalog.get(&instrument_idx) {
                        let price_raw =
                            (new_price * 10_f64.powi(i32::from(meta.price_precision))).round()
                                as i128;
                        let wire_cmd = ManualTradingCommand::ModifyOrder {
                            cmd_seq,
                            command_id: cmd_id,
                            instrument_idx,
                            client_order_id: row.client_order_id.clone(),
                            new_price_raw: Some(price_raw),
                            new_trigger_price_raw: None,
                            new_qty_raw: None,
                        };
                        write_client_msg(ctrl_send, &BridgeClientMsg::Command(wire_cmd)).await?;
                    }
                }
            }
        }
        CoreCmd::CancelOrder { uid } | CoreCmd::ForceCancelOrder { uid } => {
            if let Some(row) = active_orders.get(&uid) {
                if let Some(&instrument_idx) = idx_by_market.get(&row.instrument_id) {
                    let wire_cmd = ManualTradingCommand::CancelOrder {
                        cmd_seq,
                        command_id: cmd_id,
                        instrument_idx,
                        client_order_id: row.client_order_id.clone(),
                    };
                    write_client_msg(ctrl_send, &BridgeClientMsg::Command(wire_cmd)).await?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn map_order_row(w: &WireOrderRow) -> OrderRow {
    let is_short = w.side == OrderSideWire::Sell;
    let done = matches!(
        w.status,
        WireOrderStatus::Filled
            | WireOrderStatus::Canceled
            | WireOrderStatus::Rejected
            | WireOrderStatus::Denied
            | WireOrderStatus::Voided
            | WireOrderStatus::Expired
    );
    let filled = w.status == WireOrderStatus::Filled;
    OrderRow {
        market: w.instrument_id.clone(),
        market_display: w.instrument_id.clone(),
        coin: w.instrument_id.split('.').next().unwrap_or(&w.instrument_id).to_string(),
        quote: "USDT".to_string(),
        is_short,
        size: w.qty,
        remaining_size: (w.qty - w.filled_qty).max(0.0),
        sl_on: w.sl_price.is_some(),
        ts_on: false,
        vstop_on: false,
        sl_fixed: true,
        ts_fixed: false,
        vstop_fixed: false,
        vstop_level: 0.0,
        vstop_vol: 0.0,
        buy_price: w.price,
        sell_price: w.avg_px.unwrap_or(0.0),
        create_time_ms: (w.ts_event_ns as f64) / 1_000_000.0,
        sell_create_time_ms: 0.0,
        entry_fill_time_ms: if filled {
            (w.ts_event_ns as f64) / 1_000_000.0
        } else {
            0.0
        },
        price: w.price as f32,
        fill_pct: if w.qty > 0.0 {
            ((w.filled_qty / w.qty) * 100.0) as f32
        } else {
            0.0
        },
        strat: w.strategy_id.clone(),
        strat_name: w.strategy_id.clone(),
        strat_id: 0,
        status: format!("{:?}", w.status),
        uid: w.uid,
        emulator: w.is_simulated,
        job_is_done: done,
        pending: !filled && !done,
        filled,
        stop_loss: w.sl_price,
        trailing: None,
        take_profit: w.tp_price,
        vstop: None,
        pending_cond: w.trigger_price,
        liq: None,
        panic_sell: false,
        is_moon_shot: false,
        corridor_price_down: 0.0,
        corridor_price_up: 0.0,
        buy_trace: None,
        sell_trace: None,
    }
}

fn map_strategy_row(id: u64, s: &StrategySchemaMeta) -> StrategyRow {
    let mut fields = Vec::new();
    if let Ok(serde_json::Value::Object(map)) = serde_json::from_str(&s.current_values_json) {
        for (k, v) in map {
            fields.push((k, v.as_str().map(str::to_owned).unwrap_or_else(|| v.to_string())));
        }
    }
    StrategyRow {
        id,
        name: s.strategy_id.clone(),
        kind: s.kind.clone(),
        kind_ordinal: 0,
        folder_path: "Nautilus".to_string(),
        checked: s.running,
        is_short: false,
        fields,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_moon_proto::WireBar;

    #[test]
    fn completed_bar_uses_utc_open_and_unsigned_volume() {
        let bar = WireBar {
            instrument_idx: 0, tf_secs: 60, open_raw: 1000, high_raw: 1250,
            low_raw: 950, close_raw: 1200, volume_raw: 125, price_precision: 2,
            size_precision: 1, ts_event_ns: 120_000_000_000,
        };
        let row = history_bar(&bar).unwrap();
        assert_eq!(row.t_open_ms, 60_000);
        assert_eq!((row.open, row.high, row.low, row.close, row.volume),
            (10.0, 12.5, 9.5, 12.0, 12.5));
        assert!(history_bar(&WireBar { tf_secs: 0, ..bar }).is_none());
    }
}
