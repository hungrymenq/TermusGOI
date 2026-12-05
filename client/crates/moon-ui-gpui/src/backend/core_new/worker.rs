//! The threads of a new core's install: the host-key probe, and the install itself, which waits
//! for the user between its steps.

use std::net::Ipv4Addr;
use std::sync::mpsc;

use moon_core::config::servers::NautilusEndpoint;
use moon_core::diagnostics::CORE_MOVE_TARGET;
use moon_remote::core_move;
use moon_remote::core_new::{ApiKeys, CoreState, CoreStatus, Exchange};
use moon_remote::key_only::{self, Closed};
use moon_remote::nautilus_provision::{
    NautilusProvisionConfig, Say, provision_nautilus_vps, push_exchange_credentials_vps_only,
};
use moon_remote::script::Privilege;
use moon_remote::setup::{self, FirstAccess};
use moon_remote::ssh::{Conn, Target};
use nautilus_moon_proto::AdapterKind;
use rust_i18n::t;

use super::Event;

#[cfg(test)]
mod tests;

/// What the user's form gives an install.
pub(crate) struct NewForm {
    pub(crate) target: Target,
    /// The host key the user confirmed.
    pub(crate) pin: String,
    /// The provider's login: held in memory while the install lives — every step logs in
    /// again — and never stored.
    pub(crate) first: FirstAccess,
    /// The server's public address, the one the core is reached at.
    pub(crate) public_ip: Ipv4Addr,
    /// The instance folder on the server.
    pub(crate) dir: String,
    /// The core's MoonProto UDP port.
    pub(crate) proto_port: u16,
    /// Start the core on MoonBot's demo settings: it logs in to MoonBot's demo exchange account by
    /// itself, in the emulator, so the install goes on to the connection without asking for keys.
    pub(crate) demo: bool,
    /// Turn the server's password logins off once the core is installed. Behind a password login
    /// the terminal's own key is authorized and proven first ([`key_only::close_after_password`]).
    pub(crate) close_password: bool,
}

/// The progress line about the swap an install gave a small server, `None` when it needed none.
/// Shared by the new-core and the move runs: both install through the same script step, and
/// neither fails on swap — the line is how the user learns their server runs without it.
pub(crate) fn swap_line(swap: &core_move::Swap) -> Option<String> {
    let line = match swap {
        core_move::Swap::NotNeeded => return None,
        core_move::Swap::Made { mb } => t!("connect_wizard.line.swap_made", mb = mb),
        core_move::Swap::NoRoom { free_mb } => {
            t!("connect_wizard.line.swap_no_room", free = free_mb)
        }
        core_move::Swap::Failed(reason) => {
            t!("connect_wizard.line.swap_failed", reason = reason)
        }
    };
    Some(line.to_string())
}

/// What closing the password logins left a wizard run with.
pub(crate) struct PasswordClose {
    /// The outcome, worded as a progress line.
    pub(crate) line: String,
    /// The login every later step of this run uses instead of the provider's password, which the
    /// close made useless; `None` keeps the current one (a key login, or a key that never got in).
    pub(crate) relogin: Option<FirstAccess>,
}

/// Turn the server's password logins off behind the provider login `first`, and word the outcome
/// as a progress line. It never fails its caller: a server left open is said so, and the core
/// stays.
///
/// A key login keeps its own key as the way in. A password login has none, so the terminal's
/// app key is authorized and proven first, and the caller switches to it through
/// [`PasswordClose::relogin`].
pub(crate) fn close_password(
    conn: &Conn,
    privilege: &Privilege,
    target: &Target,
    first: &FirstAccess,
    pin: &str,
) -> PasswordClose {
    let (closed, relogin) = match first {
        FirstAccess::Key { user, key, .. } => (
            key_only::close(conn, privilege, target, user, key, pin),
            None,
        ),
        FirstAccess::Password { user, .. } => {
            let done = key_only::close_after_password(conn, privilege, target, user, pin);
            (done.closed, done.relogin)
        }
    };
    let line = match closed {
        Ok(Closed::Now) => t!("connect_wizard.line.password_closed"),
        Ok(Closed::Already) => t!("connect_wizard.line.password_already_closed"),
        Err(e) => t!(
            "connect_wizard.line.password_not_closed",
            reason = format!("{e:#}")
        ),
    };
    PasswordClose {
        line: line.to_string(),
        relogin,
    }
}

/// The user's next step.
pub(crate) enum NewCommand {
    /// Install the core and turn on its MoonProto server; `egress` binds its outgoing
    /// connections to that server address before its first start (`None`: the primary one).
    Install { egress: Option<std::net::Ipv4Addr> },
    /// Select `exchange` and give it `keys`; the core logs in.
    SetKeys { exchange: String, keys: ApiKeys },
    /// Log in again with the stored keys.
    Retry,
    /// Take the install out of the server again.
    Remove,
}

/// Read the server's host key and report it; sends no credential.
pub(super) fn probe(target: Target, tx: &mpsc::Sender<Event>) {
    let event = match setup::probe_host_key(target) {
        Ok(key) => Event::Probed {
            target: key.target,
            fingerprint: key.fingerprint,
        },
        Err(e) => {
            Event::Failed(t!("connect_wizard.probe_failed", reason = format!("{e:#}")).to_string())
        }
    };
    let _ = tx.send(event);
}

struct EventSay<'a>(&'a dyn Fn(Event));

impl Say for EventSay<'_> {
    fn line(&self, text: &str) {
        (self.0)(Event::Line(text.to_string()));
    }
}

fn nautilus_provision_cfg<'a>(
    form: &'a NewForm,
    install_dir: &'a str,
    data_dir: &'a str,
) -> NautilusProvisionConfig<'a> {
    let (user, password, private_key) = match &form.first {
        FirstAccess::Password { user, password } => (user.as_str(), Some(password.as_str()), None),
        FirstAccess::Key { user, key, .. } => (user.as_str(), None, Some(key)),
    };
    NautilusProvisionConfig {
        target: &form.target,
        user,
        password,
        private_key: private_key.map(|k| &**k),
        install_dir,
        data_dir,
        bridge_port: form.proto_port,
        mode: if form.demo { "sim" } else { "live" },
    }
}

fn nautilus_exchanges() -> Vec<Exchange> {
    AdapterKind::ALL
        .iter()
        .copied()
        .filter(|k| *k != AdapterKind::Simulated)
        .map(|kind| {
            let needs_pass = kind
                .required_credential_fields()
                .iter()
                .any(|f| f.contains("PASSPHRASE"));
            Exchange {
                id: kind.venue_code().to_string(),
                name: kind.display_name().to_string(),
                required_passphrase: if needs_pass {
                    "API Passphrase".to_string()
                } else {
                    String::new()
                },
                rsa_supported: false,
            }
        })
        .collect()
}

fn ready_nautilus_status(exchange: &str, sim: bool, has_keys: bool, port: u16) -> CoreStatus {
    CoreStatus {
        state: CoreState::Ready,
        exchange: exchange.to_string(),
        exchange_name: AdapterKind::ALL
            .iter()
            .find(|k| k.venue_code().eq_ignore_ascii_case(exchange))
            .map(|k| k.display_name().to_string())
            .unwrap_or_else(|| exchange.to_string()),
        has_api_keys: has_keys,
        login_error: String::new(),
        moonproto_enabled: true,
        moonproto_listening: true,
        moonproto_error: String::new(),
        moonproto_port: port,
        emulator: Some(sim),
    }
}

/// Check the server, then carry out the user's commands until the install is removed or the
/// backend drops it.
pub(super) fn run(
    mut form: NewForm,
    tx: &mpsc::Sender<Event>,
    commands: &mpsc::Receiver<NewCommand>,
) {
    let send = |event: Event| {
        let _ = tx.send(event);
    };
    match check(&form, &send) {
        Ok(found) => send(Event::Checked(found)),
        Err(e) => {
            send(Event::Failed(check_failure(&e, &form.first)));
            return;
        }
    }
    let mut dir: Option<String> = None;
    let mut endpoint: Option<NautilusEndpoint> = None;
    // A dropped channel is the backend forgetting the install: the login goes with this thread.
    while let Ok(command) = commands.recv() {
        let result = match (&command, dir.as_deref()) {
            (NewCommand::Install { egress }, None) => match install(&mut form, *egress, &send) {
                Ok((done, ep)) => {
                    endpoint = Some(ep.clone());
                    let connected = if form.demo {
                        connect_demo(&form, &ep, &send)
                    } else {
                        Ok(())
                    };
                    dir = Some(done);
                    connected
                }
                Err(Installing::Nothing(e)) => {
                    send(Event::Failed(
                        t!("connect_wizard.install_failed", reason = format!("{e:#}")).to_string(),
                    ));
                    return;
                }
                Err(Installing::Left(left, e)) => {
                    dir = Some(left);
                    Err(e)
                }
            },
            (NewCommand::SetKeys { exchange, keys }, Some(at)) => {
                if let Some(ref mut ep) = endpoint {
                    set_keys(&form, at, ep, exchange, keys, &send)
                } else {
                    Err(anyhow::anyhow!("Nautilus endpoint metadata missing after install"))
                }
            }
            (NewCommand::Retry, Some(_at)) => retry(&form, endpoint.as_ref(), &send),
            (NewCommand::Remove, Some(at)) => match remove(&form, at) {
                Ok(()) => {
                    send(Event::Removed);
                    return;
                }
                Err(e) => Err(e),
            },
            // A command for another stage: the backend never sends one.
            _ => Ok(()),
        };
        if let Err(e) = result {
            send(Event::StepFailed(format!("{e:#}")));
        }
    }
    log::info!(target: CORE_MOVE_TARGET, "core install: the wizard let go of the login");
}

/// Explain a refused password with the attempted login, retaining the existing check error path.
fn check_failure(error: &anyhow::Error, first: &FirstAccess) -> String {
    let reason = super::login_failure_text(error, first);
    t!("connect_wizard.check_failed", reason = reason).to_string()
}

/// What an install failure leaves behind.
enum Installing {
    /// Nothing on the server.
    Nothing(anyhow::Error),
    /// The core runs in this folder without its MoonProto key.
    Left(String, anyhow::Error),
}

/// Log in with the provider's login against the confirmed host key.
fn login(form: &NewForm) -> anyhow::Result<(Conn, Privilege)> {
    setup::provider_login(&form.target, &form.first, &form.pin)
}

/// Log in and check that the server can run the core on its port.
fn check(
    form: &NewForm,
    send: &dyn Fn(Event),
) -> anyhow::Result<moon_remote::core_move::ServerCheck> {
    let (conn, privilege) = login(form)?;
    send(Event::Line(
        t!("connect_wizard.line.logged_in", user = conn.user()).to_string(),
    ));
    core_move::check(&conn, &privilege, form.proto_port, &mut |_| {})
}

/// Install the package and the service, start the core, wait out its initialization and read its
/// exchanges. MoonProto waits for the exchange: MoonBot keeps its settings per exchange, so the key
/// handed out now would belong to the default exchange rather than the user's. A demo core starts
/// on MoonBot's demo settings, so its initialization is its login to the demo account as well.
///
/// Closing the password logins may swap `form`'s provider login for the terminal's key: every
/// later step logs in again, and the password no longer would.
fn install(
    form: &mut NewForm,
    _egress: Option<std::net::Ipv4Addr>,
    send: &dyn Fn(Event),
) -> Result<(String, NautilusEndpoint), Installing> {
    let public_ip = form.public_ip.to_string();
    moon_core::net_guard::allow_vps_host(&public_ip);
    send(Event::Line(if form.demo {
        "Provisioning NautilusTrader v2 core (Simulation mode via SimulatedExchange)...".to_string()
    } else {
        "Provisioning NautilusTrader v2 core (Live mode, zero vendor telemetry)...".to_string()
    }));

    let dir = if form.dir.trim().is_empty() {
        "/opt/nautilus-bridge".to_string()
    } else {
        form.dir.clone()
    };
    let data_dir = "/var/lib/nautilus";
    let cfg = nautilus_provision_cfg(form, &dir, data_dir);
    let say = EventSay(send);
    let res = provision_nautilus_vps(&cfg, Some(&form.pin), &say).map_err(Installing::Nothing)?;

    if form.close_password {
        if let Ok((conn, privilege)) = login(form) {
            let done = close_password(&conn, &privilege, &form.target, &form.first, &form.pin);
            send(Event::Line(done.line));
            if let Some(relogin) = done.relogin {
                form.first = relogin;
            }
        }
    }

    let endpoint = NautilusEndpoint {
        host: public_ip,
        port: res.bridge_port,
        auth_token: (*res.auth_token).clone(),
        tls_fingerprint: res.tls_fingerprint,
        mode: if form.demo { "sim" } else { "live" }.to_string(),
        adapter: if form.demo { "SIM" } else { "PENDING" }.to_string(),
        ..Default::default()
    };

    let exchanges = if form.demo {
        Vec::new()
    } else {
        nautilus_exchanges()
    };
    send(Event::Installed {
        dir: dir.clone(),
        exchanges,
    });
    Ok((dir, endpoint))
}

/// Connect a Simulation core (`SimulatedExchange`): no exchange keys leave the PC, QUIC connects directly.
fn connect_demo(form: &NewForm, ep: &NautilusEndpoint, send: &dyn Fn(Event)) -> anyhow::Result<()> {
    let secret = ep.encode_secret();
    send(Event::Line(
        t!(
            "connect_wizard.line.key",
            address = format!("{}:{}", form.public_ip, ep.port)
        )
        .to_string(),
    ));
    send(Event::Key(secret.into()));
    send(Event::Settled(ready_nautilus_status(
        "SIM",
        true,
        false,
        ep.port,
    )));
    Ok(())
}

/// Encrypt exchange API keys on the VPS via `systemd-creds encrypt` (never stored on local disk).
fn set_keys(
    form: &NewForm,
    dir: &str,
    ep: &mut NautilusEndpoint,
    exchange: &str,
    keys: &ApiKeys,
    send: &dyn Fn(Event),
) -> anyhow::Result<()> {
    let secret_json = match keys {
        ApiKeys::Pair {
            api_key,
            api_secret,
        } => zeroize::Zeroizing::new(
            serde_json::json!({
                "venue": exchange,
                "api_key": api_key.as_str(),
                "api_secret": api_secret.as_str(),
            })
            .to_string(),
        ),
        ApiKeys::Rsa { bundle } => zeroize::Zeroizing::new(
            serde_json::json!({
                "venue": exchange,
                "rsa_bundle": bundle.as_str(),
            })
            .to_string(),
        ),
    };
    let cfg = nautilus_provision_cfg(form, dir, "/var/lib/nautilus");
    let say = EventSay(send);
    push_exchange_credentials_vps_only(&cfg, Some(&form.pin), exchange, secret_json, &say)?;
    ep.adapter = exchange.to_string();
    let conn_secret = ep.encode_secret();
    send(Event::Line(
        t!(
            "connect_wizard.line.key",
            address = format!("{}:{}", form.public_ip, ep.port)
        )
        .to_string(),
    ));
    send(Event::Key(conn_secret.into()));
    send(Event::OwnKeys);
    send(Event::Line(
        t!("connect_wizard.line.keys_sent", exchange = exchange).to_string(),
    ));
    send(Event::Settled(ready_nautilus_status(
        exchange,
        false,
        true,
        ep.port,
    )));
    Ok(())
}

/// Retry connection using the provisioned QUIC endpoint.
fn retry(form: &NewForm, ep: Option<&NautilusEndpoint>, send: &dyn Fn(Event)) -> anyhow::Result<()> {
    let ep = ep.ok_or_else(|| anyhow::anyhow!("No provisioned Nautilus endpoint to retry"))?;
    send(Event::Exchanges(nautilus_exchanges()));
    let conn_secret = ep.encode_secret();
    send(Event::Key(conn_secret.into()));
    send(Event::Settled(ready_nautilus_status(
        &ep.adapter,
        form.demo,
        !form.demo,
        ep.port,
    )));
    Ok(())
}

/// Take the instance out of the server, with the firewall rule its install opened.
fn remove(form: &NewForm, dir: &str) -> anyhow::Result<()> {
    let (conn, privilege) = login(form)?;
    core_move::remove(&conn, &privilege, dir, &mut |_| {})
}
