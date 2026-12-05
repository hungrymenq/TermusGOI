//! Privacy / Egress-whitelist guard.
//!
//! Default policy is deny-all external connections except:
//! 1) Configured Nautilus VPS nodes (host:port for QUIC bridge and SSH provisioning)
//! 2) User-selected exchange public endpoints (only when explicitly enabled)
//! 3) Official package registries during VPS provisioning on the remote host (never from local UI)

use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::{OnceLock, RwLock};

use serde::{Deserialize, Serialize};

const AUDIT_CAP: usize = 200;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EgressCategory {
    NautilusVps,
    ExchangeApi,
    PackageRegistryProvisioning,
    BlockedTelemetryOrVendor,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EgressAuditEntry {
    pub host: String,
    pub port: u16,
    pub category: EgressCategory,
    pub allowed: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EgressPolicy {
    /// Default-deny everything outside the whitelist. Always `true` by default.
    pub strict_whitelist: bool,
    /// Allow public exchange REST endpoints directly from the desktop client (default: false;
    /// prefer routing through the VPS Nautilus node).
    pub allow_direct_exchange_rest: bool,
    /// Allowed VPS hosts (`host` or `ip` without port, plus loopback).
    pub allowed_vps_hosts: HashSet<String>,
    /// Allowed exchange API hosts when `allow_direct_exchange_rest` is enabled.
    pub allowed_exchange_hosts: HashSet<String>,
    /// Recent allow/block decisions for the Settings -> Privacy audit log.
    #[serde(skip)]
    pub audit_log: VecDeque<EgressAuditEntry>,
}

impl Default for EgressPolicy {
    fn default() -> Self {
        let mut allowed_vps_hosts = HashSet::new();
        allowed_vps_hosts.insert("127.0.0.1".to_string());
        allowed_vps_hosts.insert("::1".to_string());
        allowed_vps_hosts.insert("localhost".to_string());
        Self {
            strict_whitelist: true,
            allow_direct_exchange_rest: false,
            allowed_vps_hosts,
            allowed_exchange_hosts: HashSet::new(),
            audit_log: VecDeque::with_capacity(AUDIT_CAP),
        }
    }
}

static GLOBAL_POLICY: OnceLock<RwLock<EgressPolicy>> = OnceLock::new();

fn global() -> &'static RwLock<EgressPolicy> {
    GLOBAL_POLICY.get_or_init(|| RwLock::new(EgressPolicy::default()))
}

/// Register a configured VPS host (IP or hostname) in the runtime egress whitelist.
pub fn allow_vps_host(host: &str) {
    let clean = host.trim().to_ascii_lowercase();
    if clean.is_empty() {
        return;
    }
    if let Ok(mut guard) = global().write() {
        guard.allowed_vps_hosts.insert(clean);
    }
}

/// Register an exchange API host (only honored if `allow_direct_exchange_rest` is true).
pub fn allow_exchange_host(host: &str) {
    let clean = host.trim().to_ascii_lowercase();
    if clean.is_empty() {
        return;
    }
    if let Ok(mut guard) = global().write() {
        guard.allowed_exchange_hosts.insert(clean);
    }
}

pub fn set_direct_exchange_rest(allow: bool) {
    if let Ok(mut guard) = global().write() {
        guard.allow_direct_exchange_rest = allow;
    }
}

pub fn set_strict_whitelist(strict: bool) {
    if let Ok(mut guard) = global().write() {
        guard.strict_whitelist = strict;
    }
}

pub fn snapshot_policy() -> EgressPolicy {
    global()
        .read()
        .map(|g| g.clone())
        .unwrap_or_default()
}

/// Known vendor/telemetry domains that are unconditionally blocked under strict privacy.
pub fn is_blocked_vendor_host(host: &str) -> bool {
    let h = host.trim().to_ascii_lowercase();
    h == "moonbot.pro"
        || h.ends_with(".moonbot.pro")
        || h == "moonterminal.pro"
        || h == "moonterminal.eu"
        || h.ends_with("trycloudflare.com")
        || h == "api.openai.com"
}

/// Check and record an outbound connection attempt by host and port.
pub fn check_egress(host: &str, port: u16, category: EgressCategory) -> anyhow::Result<()> {
    let clean = host.trim().to_ascii_lowercase();
    let mut guard = global()
        .write()
        .map_err(|_| anyhow::anyhow!("egress policy lock poisoned"))?;

    let (allowed, reason) = if is_blocked_vendor_host(&clean) {
        (
            false,
            "blocked vendor/telemetry domain by privacy policy".to_string(),
        )
    } else if !guard.strict_whitelist {
        (true, "strict_whitelist disabled by user".to_string())
    } else {
        match category {
            EgressCategory::NautilusVps => {
                if guard.allowed_vps_hosts.contains(&clean) {
                    (true, "whitelisted VPS / loopback host".to_string())
                } else {
                    (false, "VPS host not registered in whitelist".to_string())
                }
            }
            EgressCategory::ExchangeApi => {
                if guard.allow_direct_exchange_rest && guard.allowed_exchange_hosts.contains(&clean)
                {
                    (true, "whitelisted exchange REST endpoint".to_string())
                } else {
                    (
                        false,
                        "direct exchange REST disabled or host not whitelisted".to_string(),
                    )
                }
            }
            EgressCategory::PackageRegistryProvisioning => (
                false,
                "package registries are allowed only on VPS during SSH step 3".to_string(),
            ),
            EgressCategory::BlockedTelemetryOrVendor => (
                false,
                "vendor/telemetry outbound traffic permanently blocked".to_string(),
            ),
        }
    };

    if guard.audit_log.len() >= AUDIT_CAP {
        guard.audit_log.pop_front();
    }
    guard.audit_log.push_back(EgressAuditEntry {
        host: clean.clone(),
        port,
        category,
        allowed,
        reason: reason.clone(),
    });

    if !allowed {
        log::warn!("Privacy EgressGuard BLOCKED {clean}:{port} ({reason})");
        anyhow::bail!("Egress blocked by privacy policy for {clean}:{port}: {reason}");
    }
    Ok(())
}

/// Check an outbound `SocketAddr` for QUIC/SSH connections.
pub fn check_egress_addr(addr: SocketAddr, category: EgressCategory) -> anyhow::Result<()> {
    check_egress(&addr.ip().to_string(), addr.port(), category)
}

/// Parse URL host and verify it against `EgressPolicy` before any HTTP call.
pub fn check_egress_url(url: &str, category: EgressCategory) -> anyhow::Result<()> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))
        .unwrap_or(url);
    let authority = rest.split('/').next().unwrap_or("");
    let (host, port) = if let Some((h, p)) = authority.rsplit_once(':') {
        (h, p.parse::<u16>().unwrap_or(443))
    } else {
        (authority, if url.starts_with("http://") { 80 } else { 443 })
    };
    check_egress(host, port, category)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_vendor_domains_and_allows_whitelisted_vps() {
        assert!(check_egress("gta.moonbot.pro", 443, EgressCategory::BlockedTelemetryOrVendor).is_err());
        assert!(check_egress("api.moonbot.pro", 443, EgressCategory::ExchangeApi).is_err());
        assert!(check_egress("api.github.com", 443, EgressCategory::BlockedTelemetryOrVendor).is_err());
        assert!(check_egress("127.0.0.1", 7443, EgressCategory::NautilusVps).is_ok());

        allow_vps_host("203.0.113.10");
        assert!(check_egress("203.0.113.10", 7443, EgressCategory::NautilusVps).is_ok());
        assert!(check_egress("198.51.100.99", 7443, EgressCategory::NautilusVps).is_err());
    }
}
