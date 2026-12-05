use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use nautilus_moon_proto::format_spki_sha256;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

pub struct ServerTlsMaterial {
    pub cert_der: CertificateDer<'static>,
    pub key_der: PrivateKeyDer<'static>,
    pub fingerprint: String,
}

fn tls_paths(data_dir: &Path) -> (PathBuf, PathBuf) {
    let dir = data_dir.join("tls");
    (dir.join("bridge_cert.der"), dir.join("bridge_key.pkcs8.der"))
}

pub fn ensure_server_tls(data_dir: &Path) -> anyhow::Result<ServerTlsMaterial> {
    let (cert_path, key_path) = tls_paths(data_dir);
    if cert_path.is_file() && key_path.is_file() {
        let cert_bytes = std::fs::read(&cert_path).context("read bridge_cert.der")?;
        let key_bytes = std::fs::read(&key_path).context("read bridge_key.pkcs8.der")?;
        let fingerprint = format_spki_sha256(&cert_bytes);
        return Ok(ServerTlsMaterial {
            cert_der: CertificateDer::from(cert_bytes),
            key_der: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes)),
            fingerprint,
        });
    }

    std::fs::create_dir_all(cert_path.parent().expect("tls parent"))?;
    let subject_alt_names = vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "nautilus-bridge".to_string(),
    ];
    let certified = rcgen::generate_simple_self_signed(subject_alt_names)
        .context("generate self-signed bridge TLS cert")?;
    let cert_bytes = certified.cert.der().to_vec();
    let key_bytes = certified.key_pair.serialize_der();

    std::fs::write(&cert_path, &cert_bytes)?;
    std::fs::write(&key_path, &key_bytes)?;
    let fingerprint = format_spki_sha256(&cert_bytes);

    Ok(ServerTlsMaterial {
        cert_der: CertificateDer::from(cert_bytes),
        key_der: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes)),
        fingerprint,
    })
}

pub fn build_quinn_server_config(
    material: &ServerTlsMaterial,
) -> anyhow::Result<quinn::ServerConfig> {
    let mut server_crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![material.cert_der.clone()],
            material.key_der.clone_key(),
        )
        .context("build rustls ServerConfig")?;
    server_crypto.alpn_protocols = vec![b"nautilus-moon-v1".to_vec()];

    let quic_crypto = quinn::crypto::rustls::QuicServerConfig::try_from(server_crypto)
        .context("wrap rustls config into Quinn")?;
    Ok(quinn::ServerConfig::with_crypto(Arc::new(quic_crypto)))
}
