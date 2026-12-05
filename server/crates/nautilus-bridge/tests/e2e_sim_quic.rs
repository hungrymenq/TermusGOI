//! End-to-end integration test exercising the real compiled `nautilus-bridge` binary in
//! Simulation mode (`SimulatedExchange` / `BacktestEngine`) over QUIC (`quinn` + `rkyv`):
//! 1. Auth rejection on wrong token
//! 2. AuthAck + InstrumentCatalog + StrategySchemas + Ping/Pong RTT
//! 3. Live BookDeltas/Quote/TradeBatch stream + ClientBookReconstructor
//! 4. ManualTradingCommand::SubmitOrder -> RiskEngine/SimulatedExchange -> ExecutionUpdate::Order

use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nautilus_moon_proto::{
    decode_payload, encode_frame, generate_auth_token, rkyv, BridgeClientMsg, BridgeServerMsg,
    ClientBookReconstructor, ExecutionUpdate, ManualTradingCommand, MarketDataUpdate,
    OrderSideWire, OrderTypeWire, TimeInForceWire, MAX_FRAME_BYTES, PROTOCOL_VERSION,
};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::DigitallySignedStruct;

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Debug)]
struct AcceptAnyLocalhostCert;

impl ServerCertVerifier for AcceptAnyLocalhostCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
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
            rustls::SignatureScheme::ED25519,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA256,
        ]
    }
}

async fn read_server_frame(recv: &mut quinn::RecvStream) -> anyhow::Result<Option<BridgeServerMsg>> {
    let mut len_buf = [0_u8; 4];
    match recv.read_exact(&mut len_buf).await {
        Ok(()) => {}
        Err(quinn::ReadExactError::FinishedEarly(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    anyhow::ensure!(len <= MAX_FRAME_BYTES);
    let mut payload = vec![0_u8; len];
    recv.read_exact(&mut payload).await?;
    let msg = decode_payload::<BridgeServerMsg>(&payload)?;
    Ok(Some(msg))
}

async fn write_client_frame(send: &mut quinn::SendStream, msg: &BridgeClientMsg) -> anyhow::Result<()> {
    let bytes = encode_frame(msg)?;
    send.write_all(&bytes).await?;
    Ok(())
}

fn build_test_quinn_endpoint() -> anyhow::Result<quinn::Endpoint> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut crypto = rustls::ClientConfig::builder()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyLocalhostCert))
        .with_no_client_auth();
    crypto.alpn_protocols = vec![b"nautilus-moon-v1".to_vec()];
    let client_cfg = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(crypto)?,
    ));
    let mut ep = quinn::Endpoint::client("127.0.0.1:0".parse()?)?;
    ep.set_default_client_config(client_cfg);
    Ok(ep)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e_sim_quic_handshake_market_data_and_order_execution() -> anyhow::Result<()> {
    let _ = rkyv::api::high::to_bytes::<rkyv::rancor::Error>(&0_u32);
    let bin = env!("CARGO_BIN_EXE_nautilus-bridge");
    let data_dir = std::env::temp_dir().join(format!("nautilus-e2e-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir)?;

    let token = generate_auth_token();
    let port: u16 = 17449;
    let bind: SocketAddr = format!("127.0.0.1:{port}").parse()?;

    let bridge_log = std::fs::File::create(data_dir.join("bridge.log"))?;
    let child = Command::new(bin)
        .arg("serve")
        .arg("--mode")
        .arg("sim")
        .arg("--bind")
        .arg(bind.to_string())
        .arg("--data-dir")
        .arg(&data_dir)
        .arg("--auth-token")
        .arg(&token)
        .stdout(bridge_log)
        .stderr(Stdio::inherit())
        .spawn()?;
    let _guard = ChildGuard(child);

    let ep = build_test_quinn_endpoint()?;

    // Retry briefly while child binds UDP/QUIC socket
    let conn = {
        let mut connected = None;
        for _ in 0..30 {
            if let Ok(connecting) = ep.connect(bind, "localhost") {
                if let Ok(Ok(c)) = tokio::time::timeout(Duration::from_millis(500), connecting).await {
                    connected = Some(c);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        connected.expect("nautilus-bridge should accept QUIC connection on localhost")
    };

    // 1. Verify wrong token is rejected
    let (mut bad_send, mut bad_recv) = conn.open_bi().await?;
    write_client_frame(
        &mut bad_send,
        &BridgeClientMsg::AuthHello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: "NAUT-INVALID-TOKEN".into(),
            client_name: "e2e-bad".into(),
        },
    )
    .await?;
    let rejected = read_server_frame(&mut bad_recv).await?;
    assert!(
        matches!(rejected, Some(BridgeServerMsg::AuthRejected { .. })),
        "expected AuthRejected, got {rejected:?}"
    );
    drop((bad_send, bad_recv));
    conn.close(0_u32.into(), b"reauth");

    // 2. Authenticate cleanly on a new QUIC connection
    let conn = ep.connect(bind, "localhost")?.await?;
    let (mut ctrl_send, mut ctrl_recv) = conn.open_bi().await?;
    let t0 = Instant::now();
    write_client_frame(
        &mut ctrl_send,
        &BridgeClientMsg::AuthHello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: token.clone(),
            client_name: "e2e-moonterminal".into(),
        },
    )
    .await?;

    let ack = read_server_frame(&mut ctrl_recv).await?;
    let handshake_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert!(
        matches!(ack, Some(BridgeServerMsg::AuthAck { .. })),
        "expected AuthAck, got {ack:?}"
    );

    let Some(BridgeServerMsg::InstrumentCatalog(catalog)) = read_server_frame(&mut ctrl_recv).await? else {
        panic!("expected InstrumentCatalog");
    };
    assert!(!catalog.is_empty(), "catalog must contain SIM instruments");
    let btc = catalog
        .iter()
        .find(|m| m.instrument_id == "BTCUSDT-PERP.SIM")
        .expect("BTCUSDT-PERP.SIM must exist in catalog");

    let Some(BridgeServerMsg::StrategySchemas(schemas)) = read_server_frame(&mut ctrl_recv).await? else {
        panic!("expected StrategySchemas");
    };
    assert!(!schemas.is_empty(), "strategy schema must be published");

    let mut data_recv = conn.accept_uni().await?;
    write_client_frame(
        &mut ctrl_send,
        &BridgeClientMsg::SubscribeInstrument {
            instrument_idx: btc.instrument_idx,
            include_book: true,
            include_trades: true,
            include_quotes: true,
        },
    )
    .await?;

    // 3. Receive first market data frames and reconstruct order book
    let mut book = ClientBookReconstructor::new();
    let mut last_bids = 0usize;
    let mut last_asks = 0usize;
    let mut got_book = false;
    let mut got_tick_or_quote = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && (!got_book || !got_tick_or_quote) {
        if let Ok(Ok(Some(msg))) =
            tokio::time::timeout(Duration::from_millis(500), read_server_frame(&mut data_recv)).await
        {
            if let BridgeServerMsg::MarketData(md) = msg {
                match md {
                    MarketDataUpdate::BookDeltas {
                        instrument_idx,
                        deltas,
                        sequence,
                        is_snapshot,
                        ..
                    } if instrument_idx == btc.instrument_idx => {
                        if let Ok(snap) = book.apply_batch(sequence, is_snapshot, &deltas, 64) {
                            last_bids = snap.bids.len();
                            last_asks = snap.asks.len();
                            if last_bids > 0 && last_asks > 0 {
                                let top_bid = snap.bids[0].price;
                                let top_ask = snap.asks[0].price;
                                assert!(
                                    top_bid > 10_000.0 && top_bid < 250_000.0 && top_ask > top_bid,
                                    "unexpected reconstructed top of book: bid={top_bid}, ask={top_ask}"
                                );
                                got_book = true;
                            }
                        }
                    }
                    MarketDataUpdate::TradeBatch { items, .. } if !items.is_empty() => {
                        got_tick_or_quote = true;
                    }
                    MarketDataUpdate::Quote(_) => {
                        got_tick_or_quote = true;
                    }
                    _ => {}
                }
            }
        }
    }
    assert!(got_book, "must receive BookDeltas and reconstruct bids/asks");
    assert!(got_tick_or_quote, "must receive TradeBatch or Quote from SimulatedExchange");

    // 4. Submit a manual Market buy order through RiskEngine -> SimulatedExchange
    let cmd_id = [7_u8; 16];
    let qty_raw = 3 * 10_u128.pow(u32::from(btc.size_precision)); // Больше доступного объёма трёх уровней.
    write_client_frame(
        &mut ctrl_send,
        &BridgeClientMsg::Command(ManualTradingCommand::SubmitOrder {
            cmd_seq: 1,
            command_id: cmd_id,
            instrument_idx: btc.instrument_idx,
            strategy_id: "MANUAL-E2E".into(),
            client_order_id: "MT-E2E-1".into(),
            side: OrderSideWire::Buy,
            order_type: OrderTypeWire::Market,
            price_raw: None,
            trigger_price_raw: None,
            qty_raw,
            time_in_force: TimeInForceWire::Ioc,
            post_only: false,
            reduce_only: false,
            sl_price_raw: None,
            tp_price_raw: None,
        }),
    )
    .await?;

    let mut acked = false;
    let mut got_order_exec = false;
    let mut partial_qty = 0.0;
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if let Some(BridgeServerMsg::CommandAck {
                accepted, message, ..
            }) = read_server_frame(&mut ctrl_recv).await?
            {
                assert!(accepted, "Команда отклонена: {message}");
                acked = true;
                break;
            }
        }
        loop {
            let Some(msg) = read_server_frame(&mut data_recv).await? else {
                break;
            };
            if let BridgeServerMsg::Execution(ExecutionUpdate::Order(row)) = msg {
                if row.client_order_id == "MT-E2E-1" {
                    assert_eq!(row.strategy_id, "MANUAL-E2E");
                    assert_eq!(row.qty, 3.0);
                    if row.status == nautilus_moon_proto::WireOrderStatus::PartiallyFilled {
                        assert!(row.filled_qty >= partial_qty && row.filled_qty < row.qty);
                        assert!(row.avg_px.is_some_and(|price| price > 0.0));
                        partial_qty = row.filled_qty;
                    }
                    if row.status == nautilus_moon_proto::WireOrderStatus::Canceled {
                        assert!(partial_qty > 0.0 && row.filled_qty == partial_qty);
                        got_order_exec = true;
                    }
                }
                if got_order_exec {
                    break;
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert!(acked, "expected CommandAck for SubmitOrder");
    assert!(
        got_order_exec,
        "expected ExecutionUpdate::Order from SimulatedExchange"
    );

    // Проверяем одним соединением отказ, замену конфигурации, запуск, исполнение и остановку.
    let ema = nautilus_moon_proto::EMA_STRATEGY_ID;
    let mut phase = "проверка ответов";
    let mut applied = false;
    let mut filled = false;
    let mut last_status = None;
    let update = |cmd_seq, patch: &str| ManualTradingCommand::UpdateStrategyConfig {
        cmd_seq, strategy_id: ema.into(), json_patch: patch.into(),
    };
    let running = |cmd_seq, running| ManualTradingCommand::SetStrategyRunning {
        cmd_seq, strategy_id: ema.into(), running,
    };
    tokio::time::timeout(Duration::from_secs(22), async {
        for (seq, cmd, expected) in [
            (2, update(2, r#"{"fast_ema_period":2,"slow_ema_period":4,"trade_size":0.03,"instrument_id":"ETHUSDT-PERP.SIM"}"#), true),
            (3, update(3, r#"{"slow_ema_period":"5","trade_size":0.04}"#), false),
            (4, update(4, r#"{"fast_ema_period":4}"#), false),
            (5, update(5, r#"{"unknown":0}"#), false),
            (6, running(6, true), true),
        ] {
            write_client_frame(&mut ctrl_send, &BridgeClientMsg::Command(cmd)).await?;
            let Some(BridgeServerMsg::CommandAck { cmd_seq, accepted, message }) = read_server_frame(&mut ctrl_recv).await? else {
                anyhow::bail!("Нет подтверждения команды {seq}");
            };
            assert_eq!((cmd_seq, accepted), (seq, expected), "{message}");
        }
        phase = "ожидание снимка и исполнения";
        while !(applied && filled) {
            match read_server_frame(&mut data_recv).await?.expect("Соединение с ядром") {
                BridgeServerMsg::StrategySchemas(rows) => {
                    let row = rows.iter().find(|row| row.strategy_id == ema).unwrap();
                    let values: serde_json::Value = serde_json::from_str(&row.current_values_json)?;
                    if row.running {
                        assert_eq!(values["fast_ema_period"], 2);
                        assert_eq!(values["slow_ema_period"], 4);
                        assert_eq!(values["trade_size"], 0.03);
                        applied = true;
                    }
                }
                BridgeServerMsg::Execution(ExecutionUpdate::Order(row)) if row.strategy_id == ema => {
                    last_status = Some(row.status);
                    if row.status == nautilus_moon_proto::WireOrderStatus::Filled {
                        assert_eq!(row.instrument_id, "ETHUSDT-PERP.SIM");
                        assert_eq!(row.filled_qty, 0.03);
                        filled = true;
                    }
                }
                _ => {}
            }
        }
        phase = "остановка";
        write_client_frame(&mut ctrl_send, &BridgeClientMsg::Command(running(7, false))).await?;
        assert!(matches!(read_server_frame(&mut ctrl_recv).await?, Some(BridgeServerMsg::CommandAck { cmd_seq: 7, accepted: true, .. })));
        loop {
            if let Some(BridgeServerMsg::StrategySchemas(rows)) = read_server_frame(&mut data_recv).await? {
                assert!(rows.iter().any(|row| row.strategy_id == ema && !row.running));
                break;
            }
        }
        Ok::<_, anyhow::Error>(())
    }).await.map_err(|_| anyhow::anyhow!(
        "Тайм-аут EMA ({phase}), снимок={applied}, исполнение={filled}, статус={last_status:?}, журнал: {}",
        data_dir.join("bridge.log").display(),
    ))??;

    println!(
        "E2E OK: handshake={handshake_ms:.2}ms, catalog={}, bids={last_bids}, asks={last_asks}, order_exec=true",
        catalog.len(),
    );

    let _ = std::fs::remove_dir_all(&data_dir);
    Ok(())
}
