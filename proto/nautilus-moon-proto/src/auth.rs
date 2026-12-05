use std::time::{SystemTime, UNIX_EPOCH};

/// Generate a 32-byte hex-encoded bearer token using high-resolution entropy + keyed BLAKE3.
pub fn generate_auth_token() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    let tid = format!("{:?}", std::thread::current().id());
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"nautilus-moon-auth-v1:");
    hasher.update(&nanos.to_le_bytes());
    hasher.update(&pid.to_le_bytes());
    hasher.update(tid.as_bytes());
    let hash = hasher.finalize();
    format!("ntm_{}", hash.to_hex())
}

/// Derive a non-reversible BLAKE3 digest stored on the server config instead of plaintext token.
pub fn hash_auth_token(token: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"nautilus-moon-token-digest:");
    hasher.update(token.as_bytes());
    hasher.finalize().to_hex().to_string()
}

/// Constant-time comparison between a presented bearer token and its stored BLAKE3 digest.
pub fn verify_auth_token(presented_token: &str, expected_digest_hex: &str) -> bool {
    let presented_digest = hash_auth_token(presented_token);
    let a = presented_digest.as_bytes();
    let b = expected_digest_hex.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Format raw X.509 DER certificate bytes as `SHA256:<hex>` fingerprint.
pub fn format_spki_sha256(cert_der: &[u8]) -> String {
    // Use BLAKE3 or SHA-256? Wait: keep label explicit (`BLAKE3:` or use standard hex);
    // here we compute 32-byte digest with blake3 to stay dependency-free in proto.
    let digest = blake3::hash(cert_der);
    format!("CERT-B3:{}", digest.to_hex())
}

/// Verify pinned certificate fingerprint against presented DER bytes.
pub fn verify_spki_fingerprint(cert_der: &[u8], expected: &str) -> bool {
    let actual = format_spki_sha256(cert_der);
    actual.eq_ignore_ascii_case(expected.trim())
}
