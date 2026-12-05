use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand, ValueEnum};
use nautilus_moon_proto::{hash_auth_token, AdapterKind, NodeMode};
use serde::Deserialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum CliMode {
    Sim,
    Sandbox,
    Live,
}

impl From<CliMode> for NodeMode {
    fn from(m: CliMode) -> Self {
        match m {
            CliMode::Sim => Self::Simulation,
            CliMode::Sandbox => Self::Sandbox,
            CliMode::Live => Self::Live,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum VenueArg {
    Sim,
    BinanceUsdm,
    BinanceSpot,
    BinanceCoinm,
    Bybit,
    BybitSpot,
    Okx,
    OkxSpot,
    Hyperliquid,
    HyperliquidSpot,
}

impl VenueArg {
    pub fn as_slug(self) -> &'static str {
        match self {
            Self::Sim => "sim",
            Self::BinanceUsdm => "binance-usdm",
            Self::BinanceSpot => "binance-spot",
            Self::BinanceCoinm => "binance-coinm",
            Self::Bybit => "bybit",
            Self::BybitSpot => "bybit-spot",
            Self::Okx => "okx",
            Self::OkxSpot => "okx-spot",
            Self::Hyperliquid => "hyperliquid",
            Self::HyperliquidSpot => "hyperliquid-spot",
        }
    }

    pub fn adapter_kind(self) -> AdapterKind {
        match self {
            Self::Sim => AdapterKind::Simulated,
            Self::BinanceUsdm | Self::BinanceSpot | Self::BinanceCoinm => AdapterKind::Binance,
            Self::Bybit | Self::BybitSpot => AdapterKind::Bybit,
            Self::Okx | Self::OkxSpot => AdapterKind::Okx,
            Self::Hyperliquid | Self::HyperliquidSpot => AdapterKind::Hyperliquid,
        }
    }
}

#[derive(Clone, Default, Deserialize)]
pub struct ExchangeCredentials {
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub api_secret: Option<String>,
    #[serde(default)]
    pub api_passphrase: Option<String>,
    #[serde(default)]
    pub private_key: Option<String>,
}

impl ExchangeCredentials {
    pub fn has_binance_or_bybit(&self) -> bool {
        self.api_key
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            && self
                .api_secret
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
    }

    pub fn has_okx(&self) -> bool {
        self.has_binance_or_bybit()
            && self
                .api_passphrase
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
    }

    pub fn has_hyperliquid(&self) -> bool {
        self.private_key
            .as_deref()
            .or(self.api_secret.as_deref())
            .is_some_and(|s| !s.trim().is_empty())
    }
}

#[derive(Clone)]
pub struct BridgeRuntimeConfig {
    pub mode: NodeMode,
    pub venue: VenueArg,
    pub trader_id: String,
    pub testnet: bool,
    #[allow(dead_code)]
    pub read_only: bool,
    pub creds: Option<ExchangeCredentials>,
}

#[derive(Parser, Debug)]
#[command(name = "nautilus-bridge", about = "NautilusTrader v2 QUIC bridge for MoonTerminal")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Run NautilusTrader kernel + QUIC bridge server.
    Serve {
        #[arg(long, value_enum, default_value_t = CliMode::Sim)]
        mode: CliMode,
        #[arg(long, value_enum, default_value_t = VenueArg::Sim, env = "NAUTILUS_VENUE")]
        venue: VenueArg,
        #[arg(long, env = "NAUTILUS_TESTNET", default_value_t = false)]
        testnet: bool,
        #[arg(long, default_value_t = false)]
        read_only: bool,
        #[arg(long, default_value = "127.0.0.1:7443")]
        bind: SocketAddr,
        #[arg(long, default_value = "./nautilus_data")]
        data_dir: PathBuf,
        #[arg(long)]
        creds_dir: Option<PathBuf>,
        #[arg(long, env = "NAUTILUS_BRIDGE_TOKEN")]
        auth_token: Option<String>,
        #[arg(long, env = "NAUTILUS_BRIDGE_TOKEN_DIGEST")]
        token_digest: Option<String>,
        #[arg(long, env = "NAUTILUS_API_KEY")]
        api_key: Option<String>,
        #[arg(long, env = "NAUTILUS_API_SECRET")]
        api_secret: Option<String>,
        #[arg(long, env = "NAUTILUS_API_PASSPHRASE")]
        api_passphrase: Option<String>,
        #[arg(long, default_value = "TRADER-001")]
        trader_id: String,
    },
    /// Generate self-signed TLS certificate in data_dir/tls.
    InitTls {
        #[arg(long, default_value = "./nautilus_data")]
        data_dir: PathBuf,
    },
    /// Print TLS certificate fingerprint (CERT-B3:...) for client pinning.
    PrintCert {
        #[arg(long, default_value = "./nautilus_data")]
        data_dir: PathBuf,
    },
    /// Generate a fresh bearer token and print token + BLAKE3 digest.
    GenToken,
}

fn non_empty(v: Option<String>) -> Option<String> {
    v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

pub fn resolve_exchange_credentials(
    venue: VenueArg,
    creds_dir: Option<&Path>,
    cli_api_key: Option<String>,
    cli_api_secret: Option<String>,
    cli_api_passphrase: Option<String>,
    read_only: bool,
) -> anyhow::Result<Option<ExchangeCredentials>> {
    if read_only || venue == VenueArg::Sim {
        return Ok(None);
    }

    let api_key = non_empty(cli_api_key);
    let api_secret = non_empty(cli_api_secret);
    let api_passphrase = non_empty(cli_api_passphrase);
    if api_key.is_some() || api_secret.is_some() || api_passphrase.is_some() {
        return Ok(Some(ExchangeCredentials {
            api_key,
            api_secret: api_secret.clone(),
            api_passphrase,
            private_key: api_secret,
        }));
    }

    if let Some(dir) = creds_dir {
        for name in [format!("{}.json", venue.as_slug()), "exchange.json".to_string()] {
            let p = dir.join(name);
            if p.is_file() {
                let raw = std::fs::read_to_string(&p)?;
                let parsed: ExchangeCredentials = serde_json::from_str(&raw)?;
                return Ok(Some(parsed));
            }
        }
    }

    let (env_key, env_sec, env_pass) = match venue.adapter_kind() {
        AdapterKind::Binance => ("BINANCE_API_KEY", "BINANCE_API_SECRET", ""),
        AdapterKind::Bybit => ("BYBIT_API_KEY", "BYBIT_API_SECRET", ""),
        AdapterKind::Okx => ("OKX_API_KEY", "OKX_API_SECRET", "OKX_API_PASSPHRASE"),
        AdapterKind::Hyperliquid => ("", "HYPERLIQUID_PK", ""),
        _ => ("", "", ""),
    };
    let k = if env_key.is_empty() { None } else { non_empty(std::env::var(env_key).ok()) };
    let s = if env_sec.is_empty() { None } else { non_empty(std::env::var(env_sec).ok()) };
    let p = if env_pass.is_empty() { None } else { non_empty(std::env::var(env_pass).ok()) };
    if k.is_some() || s.is_some() || p.is_some() {
        return Ok(Some(ExchangeCredentials {
            api_key: k,
            api_secret: s.clone(),
            api_passphrase: p,
            private_key: s,
        }));
    }

    Ok(None)
}

pub fn resolve_token_digest(
    auth_token: Option<&str>,
    token_digest: Option<&str>,
    creds_dir: Option<&PathBuf>,
) -> anyhow::Result<Option<String>> {
    if let Some(d) = token_digest.filter(|s| !s.trim().is_empty()) {
        return Ok(Some(d.trim().to_string()));
    }
    if let Some(t) = auth_token.filter(|s| !s.trim().is_empty()) {
        return Ok(Some(hash_auth_token(t.trim())));
    }
    if let Some(dir) = creds_dir {
        let cred_path = dir.join("bridge_token");
        if cred_path.is_file() {
            let raw = std::fs::read_to_string(&cred_path)?;
            return Ok(Some(hash_auth_token(raw.trim())));
        }
    }
    Ok(None)
}
