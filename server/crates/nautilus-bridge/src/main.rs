mod bridge;
mod config;
mod ema;
mod live_bridge;
mod mapping;
mod quic;
mod schema;
mod tls;

use std::sync::Arc;

use clap::Parser;
use nautilus_moon_proto::{generate_auth_token, hash_auth_token, NodeMode};

use crate::config::{
    resolve_exchange_credentials, resolve_token_digest, BridgeRuntimeConfig, Cli, CliMode,
    Command, VenueArg,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Note: Do not pre-initialize env_logger before NautilusKernel, because BacktestEngine/LiveNode
    // registers the global Nautilus logger via log::set_logger().
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("failed to install rustls ring provider"))?;

    let cli = Cli::parse();
    match cli.command {
        Command::GenToken => {
            let token = generate_auth_token();
            let digest = hash_auth_token(&token);
            println!("AUTH_TOKEN={token}");
            println!("TOKEN_DIGEST={digest}");
            Ok(())
        }
        Command::InitTls { data_dir } => {
            let mat = tls::ensure_server_tls(&data_dir)?;
            println!("TLS initialized: {}", mat.fingerprint);
            Ok(())
        }
        Command::PrintCert { data_dir } => {
            let mat = tls::ensure_server_tls(&data_dir)?;
            println!("{}", mat.fingerprint);
            Ok(())
        }
        Command::Serve {
            mode,
            venue,
            testnet,
            read_only,
            bind,
            data_dir,
            creds_dir,
            auth_token,
            token_digest,
            api_key,
            api_secret,
            api_passphrase,
            trader_id,
        } => {
            let effective_venue = if venue == VenueArg::Sim && matches!(mode, CliMode::Live) {
                VenueArg::BinanceUsdm
            } else {
                venue
            };
            let node_mode: NodeMode = if effective_venue != VenueArg::Sim && matches!(mode, CliMode::Sim) {
                NodeMode::Live
            } else {
                mode.into()
            };
            let creds = resolve_exchange_credentials(
                effective_venue,
                creds_dir.as_deref(),
                api_key,
                api_secret,
                api_passphrase,
                read_only,
            )?;

            let tls_mat = tls::ensure_server_tls(&data_dir)?;
            log::info!("Bridge TLS fingerprint: {}", tls_mat.fingerprint);

            let digest = resolve_token_digest(
                auth_token.as_deref(),
                token_digest.as_deref(),
                creds_dir.as_ref(),
            )?;
            let server_cfg = tls::build_quinn_server_config(&tls_mat)?;
            let runtime_cfg = BridgeRuntimeConfig {
                mode: node_mode,
                venue: effective_venue,
                trader_id,
                testnet,
                read_only,
                creds,
            };
            let control = Arc::new(bridge::spawn_nautilus_kernel_thread_with_config(runtime_cfg)?);

            let server_fut = quic::run_quic_server(bind, server_cfg, digest, control);
            tokio::select! {
                res = server_fut => res?,
                _ = tokio::signal::ctrl_c() => {
                    log::info!("Shutting down nautilus-bridge...");
                }
            }
            Ok(())
        }
    }
}
