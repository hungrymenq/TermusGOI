//! Zero-vendor-telemetry SSH provisioner for NautilusTrader v2 + `nautilus-bridge`.
//!
//! Executes `remote/nautilus-provision.sh` over `russh` on Ubuntu 24.04+ / Debian 13+
//! (`systemd >= 250`), streams phase checklists (`PROGRESS:<phase>:<status>`), encrypts
//! exchange API credentials exclusively on the VPS via `systemd-creds encrypt`, and returns
//! the generated QUIC `auth_token` + TLS certificate fingerprint (`CERT-B3:...`).

use anyhow::Context;
use zeroize::Zeroizing;

use crate::ssh::{Auth, Conn, Target};

pub trait Say {
    fn line(&self, text: &str);
}

pub const NAUTILUS_PROVISION_SH: &str = include_str!("../remote/nautilus-provision.sh");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProvisionPhase {
    ProbeSystem,
    InstallSysDeps,
    DeployCoreAndVenv,
    SetupSystemd,
    SetupFirewall,
    GenerateAuthAndTls,
    StoreExchangeCreds,
    HealthCheckAndHandshake,
}

#[derive(Debug, Clone)]
pub struct NautilusProbe {
    pub os: String,
    pub arch: String,
    pub ram_mb: u64,
    pub systemd_ver: u32,
}

#[derive(Debug, Clone)]
pub struct NautilusProvisionResult {
    pub probe: NautilusProbe,
    pub auth_token: Zeroizing<String>,
    pub tls_fingerprint: String,
    pub bridge_port: u16,
}

pub struct NautilusProvisionConfig<'a> {
    pub target: &'a Target,
    pub user: &'a str,
    pub password: Option<&'a str>,
    pub private_key: Option<&'a russh::keys::PrivateKey>,
    pub install_dir: &'a str,
    pub data_dir: &'a str,
    pub bridge_port: u16,
    pub mode: &'a str, // "sim" | "sandbox" | "live"
}

fn open_conn(cfg: &NautilusProvisionConfig<'_>, pinned_fp: Option<&str>) -> anyhow::Result<Conn> {
    let auth = match (cfg.private_key, cfg.password) {
        (Some(key), _) => Auth::Key {
            user: cfg.user,
            key,
        },
        (None, Some(pw)) => Auth::Password {
            user: cfg.user,
            password: pw,
        },
        (None, None) => Auth::None { user: cfg.user },
    };
    Conn::open(cfg.target, &auth, pinned_fp.unwrap_or(""))
        .map_err(|e| anyhow::anyhow!("SSH open failed: {e:?}"))
}

fn run_phase(
    conn: &Conn,
    env_prefix: &str,
    phase: &str,
    arg: Option<&str>,
    stdin_bytes: &[u8],
    say: &dyn Say,
) -> anyhow::Result<String> {
    let extra = arg.map(|a| format!(" '{a}'")).unwrap_or_default();
    let cmd = format!(
        "{env_prefix} bash -s -- {phase}{extra} <<'__NAUTILUS_PROVISION_EOF__'\n{NAUTILUS_PROVISION_SH}\n__NAUTILUS_PROVISION_EOF__"
    );
    let out = conn
        .run(&cmd, stdin_bytes, std::time::Duration::from_secs(600))
        .with_context(|| format!("SSH phase `{phase}` failed"))?;
    let stdout = out.stdout_text();
    for line in stdout.lines() {
        say.line(line);
    }
    if !out.ok() {
        anyhow::bail!(
            "nautilus-provision `{phase}` exited with {:?}: {}",
            out.status,
            out.stderr_text()
        );
    }
    Ok(stdout)
}

/// Run the full 7-step SSH provisioning pipeline on the target Linux VPS.
pub fn provision_nautilus_vps(
    cfg: &NautilusProvisionConfig<'_>,
    pinned_fp: Option<&str>,
    say: &dyn Say,
) -> anyhow::Result<NautilusProvisionResult> {
    moon_core::net_guard::allow_vps_host(&cfg.target.host);
    moon_core::net_guard::check_egress(
        &cfg.target.host,
        cfg.target.port,
        moon_core::net_guard::EgressCategory::NautilusVps,
    )?;

    let conn = open_conn(cfg, pinned_fp)?;
    let env_prefix = format!(
        "NAUTILUS_DIR='{}' NAUTILUS_DATA_DIR='{}' NAUTILUS_BRIDGE_PORT='{}' NAUTILUS_SSH_PORT='{}' NAUTILUS_MODE='{}'",
        cfg.install_dir, cfg.data_dir, cfg.bridge_port, cfg.target.port, cfg.mode
    );

    let probe_out = run_phase(&conn, &env_prefix, "probe", None, &[], say)?;
    let probe = parse_probe(&probe_out)?;
    if probe.ram_mb < 3500 {
        say.line(&format!(
            "WARN: VPS RAM {} MiB < 4096 MiB recommended for Nautilus + Python + DataFusion",
            probe.ram_mb
        ));
    }

    run_phase(&conn, &env_prefix, "install-deps", None, &[], say)?;
    run_phase(&conn, &env_prefix, "deploy-core", None, &[], say)?;
    run_phase(&conn, &env_prefix, "setup-systemd", None, &[], say)?;
    run_phase(&conn, &env_prefix, "setup-firewall", None, &[], say)?;

    let auth_out = run_phase(&conn, &env_prefix, "generate-auth", None, &[], say)?;
    let mut auth_token = Zeroizing::new(String::new());
    let mut tls_fingerprint = String::new();
    for line in auth_out.lines() {
        if let Some(tok) = line.strip_prefix("AUTH_TOKEN=") {
            *auth_token = tok.trim().to_string();
        } else if let Some(fp) = line.strip_prefix("TLS_FINGERPRINT=") {
            tls_fingerprint = fp.trim().to_string();
        }
    }
    anyhow::ensure!(!auth_token.is_empty(), "VPS did not return AUTH_TOKEN");
    anyhow::ensure!(
        !tls_fingerprint.is_empty(),
        "VPS did not return TLS_FINGERPRINT"
    );

    run_phase(&conn, &env_prefix, "start-and-verify", None, &[], say)?;

    Ok(NautilusProvisionResult {
        probe,
        auth_token,
        tls_fingerprint,
        bridge_port: cfg.bridge_port,
    })
}

/// Push exchange API keys directly to VPS `systemd-creds encrypt` over SSH stdin.
/// Secrets are never written to local disk on the user's PC.
pub fn push_exchange_credentials_vps_only(
    cfg: &NautilusProvisionConfig<'_>,
    pinned_fp: Option<&str>,
    venue: &str,
    secret_json: Zeroizing<String>,
    say: &dyn Say,
) -> anyhow::Result<()> {
    let conn = open_conn(cfg, pinned_fp)?;
    let env_prefix = format!(
        "NAUTILUS_DIR='{}' NAUTILUS_DATA_DIR='{}' NAUTILUS_BRIDGE_PORT='{}' NAUTILUS_SSH_PORT='{}' NAUTILUS_MODE='{}'",
        cfg.install_dir, cfg.data_dir, cfg.bridge_port, cfg.target.port, cfg.mode
    );
    run_phase(
        &conn,
        &env_prefix,
        "store-exchange-cred",
        Some(venue),
        secret_json.as_bytes(),
        say,
    )?;
    Ok(())
}

fn parse_probe(stdout: &str) -> anyhow::Result<NautilusProbe> {
    let mut probe = NautilusProbe {
        os: String::new(),
        arch: String::new(),
        ram_mb: 0,
        systemd_ver: 0,
    };
    for line in stdout.lines() {
        if let Some(v) = line.strip_prefix("PROBE_OS=") {
            probe.os = v.trim().to_string();
        } else if let Some(v) = line.strip_prefix("PROBE_ARCH=") {
            probe.arch = v.trim().to_string();
        } else if let Some(v) = line.strip_prefix("PROBE_RAM_MB=") {
            probe.ram_mb = v.trim().parse().unwrap_or(0);
        } else if let Some(v) = line.strip_prefix("PROBE_SYSTEMD=") {
            probe.systemd_ver = v.trim().parse().unwrap_or(0);
        }
    }
    Ok(probe)
}
