use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use nautilus_moon_proto::{
    decode_payload, encode_frame, rkyv, verify_auth_token, BridgeClientMsg, BridgeServerMsg,
    MAX_FRAME_BYTES, PROTOCOL_VERSION,
};
use tokio::sync::{mpsc, oneshot};

use crate::bridge::{BridgeControl, InboundBridgeTask};

pub async fn run_quic_server(
    bind: SocketAddr,
    server_config: quinn::ServerConfig,
    token_digest: Option<String>,
    control: Arc<BridgeControl>,
) -> anyhow::Result<()> {
    let endpoint = quinn::Endpoint::server(server_config, bind)
        .with_context(|| format!("bind QUIC endpoint at {bind}"))?;
    log::info!(
        "nautilus-bridge QUIC listening on {bind} (mode={:?}, auth={})",
        control.mode,
        if token_digest.is_some() { "token-required" } else { "open-dev" }
    );

    while let Some(connecting) = endpoint.accept().await {
        let token_digest = token_digest.clone();
        let control = Arc::clone(&control);
        tokio::spawn(async move {
            match connecting.await {
                Ok(conn) => {
                    let remote = conn.remote_address();
                    if let Err(e) = handle_connection(conn, token_digest, control).await {
                        log::warn!("QUIC client {remote} ended: {e:#}");
                    }
                }
                Err(e) => log::warn!("QUIC handshake failed: {e:#}"),
            }
        });
    }
    Ok(())
}

async fn read_frame<T>(recv: &mut quinn::RecvStream) -> anyhow::Result<Option<T>>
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
    anyhow::ensure!(len <= MAX_FRAME_BYTES, "incoming frame too large: {len}");
    let mut payload = vec![0_u8; len];
    recv.read_exact(&mut payload).await?;
    let msg = decode_payload::<T>(&payload)?;
    Ok(Some(msg))
}

async fn write_msg(send: &mut quinn::SendStream, msg: &BridgeServerMsg) -> anyhow::Result<()> {
    let frame = encode_frame(msg)?;
    send.write_all(&frame).await?;
    Ok(())
}

async fn handle_connection(
    conn: quinn::Connection,
    token_digest: Option<String>,
    control: Arc<BridgeControl>,
) -> anyhow::Result<()> {
    let (mut ctrl_send, mut ctrl_recv) = conn
        .accept_bi()
        .await
        .context("accept control bidirectional stream")?;

    let Some(first) = read_frame::<BridgeClientMsg>(&mut ctrl_recv).await? else {
        anyhow::bail!("client closed before AuthHello");
    };
    let BridgeClientMsg::AuthHello {
        protocol_version,
        auth_token,
        client_name,
    } = first
    else {
        write_msg(
            &mut ctrl_send,
            &BridgeServerMsg::AuthRejected {
                reason: "expected AuthHello".into(),
            },
        )
        .await?;
        anyhow::bail!("expected AuthHello");
    };

    if protocol_version != PROTOCOL_VERSION {
        write_msg(
            &mut ctrl_send,
            &BridgeServerMsg::AuthRejected {
                reason: format!("protocol mismatch: client={protocol_version} server={PROTOCOL_VERSION}"),
            },
        )
        .await?;
        let _ = ctrl_send.finish();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        anyhow::bail!("protocol mismatch");
    }

    if let Some(expected_digest) = token_digest.as_deref()
        && !verify_auth_token(&auth_token, expected_digest)
    {
        write_msg(
            &mut ctrl_send,
            &BridgeServerMsg::AuthRejected {
                reason: "invalid auth token".into(),
            },
        )
        .await?;
        let _ = ctrl_send.finish();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        anyhow::bail!("invalid auth token from {client_name}");
    }

    write_msg(
        &mut ctrl_send,
        &BridgeServerMsg::AuthAck {
            protocol_version: PROTOCOL_VERSION,
            mode: control.mode,
            trader_id: control.trader_id.clone(),
            node_name: "nautilus-vps-01".to_string(),
            adapters: control.adapters.clone(),
        },
    )
    .await?;

    let catalog = control.catalog_rx.borrow().clone();
    write_msg(&mut ctrl_send, &BridgeServerMsg::InstrumentCatalog(catalog)).await?;
    let mut schema_updates = control.schemas_rx.clone();
    let schemas = schema_updates.borrow_and_update().clone();
    write_msg(&mut ctrl_send, &BridgeServerMsg::StrategySchemas(schemas)).await?;

    // Unidirectional stream for high-rate MarketData + Execution pushes
    let mut data_send = conn
        .open_uni()
        .await
        .context("open unidirectional market data stream")?;
    let initial_account = control.account_rx.borrow().clone();
    if let Some(acc) = initial_account {
        let _ = write_msg(&mut data_send, &BridgeServerMsg::Execution(acc)).await;
    }
    let initial_tickers = control.tickers_rx.borrow().clone();
    if !initial_tickers.is_empty() {
        let _ = write_msg(
            &mut data_send,
            &BridgeServerMsg::MarketData(nautilus_moon_proto::MarketDataUpdate::TickerSnapshot(
                initial_tickers,
            )),
        )
        .await;
    }
    let mut broadcast_rx = control.broadcast_tx.subscribe();
    let (direct_tx, mut direct_rx) = mpsc::unbounded_channel::<BridgeServerMsg>();
    let subscriptions = Arc::new(tokio::sync::RwLock::new(HashSet::<u32>::new()));

    let subs_writer = Arc::clone(&subscriptions);
    let writer_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                Ok(()) = schema_updates.changed() => {
                    let snapshot = schema_updates.borrow_and_update().clone();
                    if write_msg(&mut data_send, &BridgeServerMsg::StrategySchemas(snapshot)).await.is_err() {
                        break;
                    }
                }
                Some(msg) = direct_rx.recv() => {
                    if write_msg(&mut data_send, &msg).await.is_err() {
                        break;
                    }
                }
                res = broadcast_rx.recv() => {
                    match res {
                        Ok(msg) => {
                            let allow = match &msg {
                                BridgeServerMsg::MarketData(md) => {
                                    let idx_opt = match md {
                                        nautilus_moon_proto::MarketDataUpdate::TradeBatch { instrument_idx, .. }
                                        | nautilus_moon_proto::MarketDataUpdate::BookDeltas { instrument_idx, .. }
                                        | nautilus_moon_proto::MarketDataUpdate::BarsBatch { instrument_idx, .. } => Some(*instrument_idx),
                                        nautilus_moon_proto::MarketDataUpdate::Quote(q) => Some(q.instrument_idx),
                                        nautilus_moon_proto::MarketDataUpdate::Bar(b) => Some(b.instrument_idx),
                                        nautilus_moon_proto::MarketDataUpdate::TickerSnapshot(_) => None,
                                    };
                                    match idx_opt {
                                        Some(idx) => {
                                            let guard = subs_writer.read().await;
                                            guard.is_empty() || guard.contains(&idx)
                                        }
                                        None => true,
                                    }
                                }
                                _ => true,
                            };
                            if allow && write_msg(&mut data_send, &msg).await.is_err() {
                                break;
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            log::warn!("client data stream lagged by {n} messages");
                        }
                        Err(_) => break,
                    }
                }
            }
        }
    });

    while let Some(msg) = read_frame::<BridgeClientMsg>(&mut ctrl_recv).await? {
        match msg {
            BridgeClientMsg::SubscribeInstrument {
                instrument_idx,
                include_book,
                include_trades,
                include_quotes,
            } => {
                subscriptions.write().await.insert(instrument_idx);
                let _ = control.cmd_tx.send(InboundBridgeTask::SubscribeInstrument {
                    instrument_idx,
                    include_book,
                    include_trades,
                    include_quotes,
                });
                let (reply_tx, reply_rx) = oneshot::channel();
                let _ = control.cmd_tx.send(InboundBridgeTask::ResyncBook {
                    instrument_idx,
                    reply_tx,
                });
                if let Ok(Some(snap)) = reply_rx.await {
                    let _ = direct_tx.send(BridgeServerMsg::MarketData(snap));
                }
            }
            BridgeClientMsg::UnsubscribeInstrument { instrument_idx } => {
                subscriptions.write().await.remove(&instrument_idx);
            }
            BridgeClientMsg::RequestBookResync { instrument_idx } => {
                let (reply_tx, reply_rx) = oneshot::channel();
                let _ = control.cmd_tx.send(InboundBridgeTask::ResyncBook {
                    instrument_idx,
                    reply_tx,
                });
                if let Ok(Some(snap)) = reply_rx.await {
                    let _ = direct_tx.send(BridgeServerMsg::MarketData(snap));
                }
            }
            BridgeClientMsg::RequestBars {
                instrument_idx,
                timeframe_secs,
                limit,
            } => {
                let (reply_tx, reply_rx) = oneshot::channel();
                let _ = control.cmd_tx.send(InboundBridgeTask::RequestBars {
                    instrument_idx,
                    timeframe_secs,
                    limit,
                    reply_tx,
                });
                let direct_tx_clone = direct_tx.clone();
                tokio::spawn(async move {
                    if let Ok(Some(batch)) = reply_rx.await {
                        let _ = direct_tx_clone.send(BridgeServerMsg::MarketData(batch));
                    }
                });
            }
            BridgeClientMsg::Command(cmd) => {
                let cmd_seq = match &cmd {
                    nautilus_moon_proto::ManualTradingCommand::SubmitOrder { cmd_seq, .. }
                    | nautilus_moon_proto::ManualTradingCommand::ModifyOrder { cmd_seq, .. }
                    | nautilus_moon_proto::ManualTradingCommand::CancelOrder { cmd_seq, .. }
                    | nautilus_moon_proto::ManualTradingCommand::CancelAllOrders { cmd_seq, .. }
                    | nautilus_moon_proto::ManualTradingCommand::UpdateStrategyConfig { cmd_seq, .. }
                    | nautilus_moon_proto::ManualTradingCommand::SetStrategyRunning { cmd_seq, .. } => *cmd_seq,
                };
                let (ack_tx, ack_rx) = oneshot::channel();
                let _ = control
                    .cmd_tx
                    .send(InboundBridgeTask::ExecuteCommand { cmd, ack_tx });
                let (accepted, message) = ack_rx
                    .await
                    .unwrap_or((false, "kernel unavailable".to_string()));
                write_msg(
                    &mut ctrl_send,
                    &BridgeServerMsg::CommandAck {
                        cmd_seq,
                        accepted,
                        message,
                    },
                )
                .await?;
            }
            BridgeClientMsg::Ping { client_ts_ns } => {
                let server_ts_ns = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_nanos() as u64)
                    .unwrap_or(0);
                write_msg(
                    &mut ctrl_send,
                    &BridgeServerMsg::Pong {
                        client_ts_ns,
                        server_ts_ns,
                    },
                )
                .await?;
            }
            BridgeClientMsg::AuthHello { .. } => {}
        }
    }

    writer_task.abort();
    Ok(())
}
