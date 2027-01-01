// SPDX-License-Identifier: Apache-2.0
//! AWS Signature Version 4 for S3 requests without a query string (#4084).

use sha2::{Digest, Sha256};

use crate::itf_cache::domain::compute_sha256_hex;

#[cfg(test)]
#[path = "sigv4_test.rs"]
mod tests;

const BLOCK_BYTES: usize = 64;

/// An access key and its secret.
pub(super) struct Credentials {
  pub(super) access_key_id:     String,
  pub(super) secret_access_key: String,
}

/// The parts of a request that the signature covers.
pub(super) struct SignedRequest<'a> {
  pub(super) method:         &'a str,
  /// The absolute path, made of characters that need no percent-encoding.
  pub(super) path:           &'a str,
  /// Lowercase names with their values, in the order of the names.
  pub(super) headers:        &'a [(&'a str, &'a str)],
  pub(super) payload_sha256: &'a str,
  /// `YYYYMMDDTHHMMSSZ`.
  pub(super) timestamp:      &'a str,
}

/// HMAC-SHA256 of RFC 2104.
fn hmac(key: &[u8], message: &[u8]) -> [u8; 32] {
  let mut block = [0u8; BLOCK_BYTES];
  if key.len() > BLOCK_BYTES {
    block[..32].copy_from_slice(&Sha256::digest(key));
  } else {
    block[..key.len()].copy_from_slice(key);
  }
  let keyed = |pad: u8| Sha256::new_with_prefix(block.map(|byte| byte ^ pad));
  let inner = keyed(0x36).chain_update(message).finalize();
  keyed(0x5c).chain_update(inner).finalize().into()
}

/// The value of the `Authorization` header.
pub(super) fn authorization(request: &SignedRequest<'_>, credentials: &Credentials, region: &str) -> String {
  let day = request.timestamp.split('T').next().unwrap_or_default();
  let scope = format!("{day}/{region}/s3/aws4_request");
  let names = request.headers.iter().map(|(name, _)| *name).collect::<Vec<_>>().join(";");
  let headers: String = request.headers.iter().map(|(name, value)| format!("{name}:{value}\n")).collect();
  let canonical = format!("{}\n{}\n\n{headers}\n{names}\n{}", request.method, request.path, request.payload_sha256);
  let digest = compute_sha256_hex(canonical.as_bytes());
  let to_sign = format!("AWS4-HMAC-SHA256\n{}\n{scope}\n{digest}", request.timestamp);

  let secret = format!("AWS4{}", credentials.secret_access_key);
  let key = [day, region, "s3", "aws4_request"]
    .iter()
    .fold(secret.into_bytes(), |key, part| hmac(&key, part.as_bytes()).to_vec());
  let signature: String = hmac(&key, to_sign.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect();
  let access_key_id = &credentials.access_key_id;
  format!("AWS4-HMAC-SHA256 Credential={access_key_id}/{scope}, SignedHeaders={names}, Signature={signature}")
}
