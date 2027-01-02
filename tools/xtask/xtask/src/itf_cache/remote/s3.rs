// SPDX-License-Identifier: Apache-2.0
//! Signed requests to one bucket of an S3-compatible endpoint, in path style (#4084).

use std::{
  fs::File,
  io,
  path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};

use super::{
  curl::{send, send_batch, Patience, Request, Transfer, NULL_DEVICE},
  redact::Redactor,
  sigv4::{authorization, Credentials, SignedRequest},
};
use crate::{
  itf_cache::domain::compute_sha256_hex,
  merge_line::time::{format_utc_rfc3339, now_unix_secs},
};

#[cfg(test)]
#[path = "s3_test.rs"]
mod tests;

/// A bucket with the credentials for it.
pub(super) struct Bucket {
  endpoint:    String,
  /// The value of the `Host` header that curl sends.
  host:        String,
  name:        String,
  region:      String,
  credentials: Credentials,
  redactor:    Redactor,
}

/// The `Host` header for an endpoint `http[s]://<host>[:<port>]`.
fn host_of(endpoint: &str) -> Result<String, String> {
  let (authority, default_port) = match (endpoint.strip_prefix("http://"), endpoint.strip_prefix("https://")) {
    | (Some(rest), _) => (rest, ":80"),
    | (None, Some(rest)) => (rest, ":443"),
    | (None, None) => ("", ""),
  };
  let allowed = |c: char| c.is_ascii_alphanumeric() || "-.:[]".contains(c);
  if authority.is_empty() || !authority.chars().all(allowed) {
    return Err("the S3 endpoint must be `http[s]://<host>[:<port>]`; its value is not shown".to_owned());
  }
  Ok(authority.strip_suffix(default_port).unwrap_or(authority).to_owned())
}

/// The SHA-256 of a file, read in pieces.
fn file_sha256(path: &Path) -> Result<String, String> {
  let mut hasher = Sha256::new();
  let copied = File::open(path).and_then(|mut file| io::copy(&mut file, &mut hasher));
  copied.map_err(|err| format!("read {}: {err}", path.display()))?;
  Ok(hasher.finalize().iter().map(|byte| format!("{byte:02x}")).collect())
}

/// `YYYYMMDDTHHMMSSZ`, the current time.
fn timestamp() -> Result<String, String> {
  let now = format_utc_rfc3339(now_unix_secs()?);
  let digits: String = now.chars().take_while(|c| *c != '+').filter(|c| !matches!(c, '-' | ':')).collect();
  Ok(format!("{digits}Z"))
}

impl Bucket {
  pub(super) fn new(endpoint: &str, name: &str, region: &str, credentials: Credentials) -> Result<Self, String> {
    // curl sends the host as the URL spells it, and the signature covers that spelling. Servers may
    // compare it in lower case, so the URL and the signed header both start from lower case.
    let endpoint = endpoint.trim_end_matches('/').to_ascii_lowercase();
    let plain = |text: &str| !text.is_empty() && text.chars().all(|c| c.is_ascii_alphanumeric() || "-.".contains(c));
    if !plain(name) || !plain(region) {
      return Err(format!("invalid S3 bucket `{name}` or region `{region}`"));
    }
    let (host, redactor) = (host_of(&endpoint)?, Redactor::new(&endpoint, &credentials));
    Ok(Self { endpoint, host, name: name.to_owned(), region: region.to_owned(), credentials, redactor })
  }

  /// Sends `request`. Every error of a request to the bucket leaves through here, without the
  /// address and the credentials.
  fn send(&self, request: Request<'_>) -> Result<u16, String> {
    send(request).map_err(|err| self.redactor.redact(&err))
  }

  /// Asks the health probe of MinIO whether the endpoint can serve requests.
  pub(super) fn probe(&self) -> Result<(), String> {
    let url = format!("{}/minio/health/live", self.endpoint);
    // `GET`, as MinIO documents the probe. Its body is empty.
    let transfer = Transfer::Download(Path::new(NULL_DEVICE));
    let request =
      Request { url: url.clone(), headers: Vec::new(), transfer, patience: Patience::Probe, redirects: false };
    match self.send(request)? {
      | 200 => Ok(()),
      | status => Err(self.redactor.redact(&format!("{url}: status {status}"))),
    }
  }

  /// The request with its signature, which is valid for 15 minutes.
  fn signed<'a>(&self, method: &str, key: &str, transfer: Transfer<'a>) -> Result<Request<'a>, String> {
    let payload = match transfer {
      | Transfer::Upload(source) => file_sha256(source)?,
      | Transfer::Head | Transfer::Download(_) => compute_sha256_hex(b""),
    };
    let (path, timestamp) = (format!("/{}/{key}", self.name), timestamp()?);
    let covered = [("host", self.host.as_str()), ("x-amz-content-sha256", &payload), ("x-amz-date", &timestamp)];
    let signed =
      SignedRequest { method, path: &path, headers: &covered, payload_sha256: &payload, timestamp: &timestamp };
    let signature = authorization(&signed, &self.credentials, &self.region);
    let url = format!("{}{path}", self.endpoint);
    let headers = vec![("x-amz-content-sha256", payload), ("x-amz-date", timestamp), ("Authorization", signature)];
    Ok(Request { url, headers, transfer, patience: Patience::Transfer, redirects: false })
  }

  fn request(&self, method: &str, key: &str, transfer: Transfer<'_>) -> Result<u16, String> {
    self.send(self.signed(method, key, transfer)?)
  }

  /// Downloads `key` and returns the status. Only 200 leaves the object in `target`.
  pub(super) fn get(&self, key: &str, target: &Path) -> Result<u16, String> {
    self.request("GET", key, Transfer::Download(target))
  }

  /// Downloads each key into its target over one connection (#4258), and returns the results in the
  /// same order. Only `Ok(200)` leaves the object in the target.
  pub(super) fn get_batch(&self, objects: &[(String, PathBuf)]) -> Vec<Result<u16, String>> {
    let requests = objects.iter().map(|(key, target)| self.signed("GET", key, Transfer::Download(target)));
    let results = match requests.collect::<Result<Vec<_>, _>>() {
      | Ok(requests) => send_batch(&requests),
      | Err(err) => vec![Err(err); objects.len()],
    };
    results.into_iter().map(|result| result.map_err(|err| self.redactor.redact(&err))).collect()
  }

  /// Uploads `source` as `key` unless the bucket has it, and returns whether it did.
  pub(super) fn put_if_absent(
    &self,
    key: &str,
    source: impl FnOnce() -> Result<tempfile::NamedTempFile, String>,
  ) -> Result<bool, String> {
    match self.request("HEAD", key, Transfer::Head)? {
      | 200 => return Ok(false),
      | 404 => {},
      | status => return Err(format!("HEAD {key}: status {status}")),
    }
    let file = source()?;
    match self.request("PUT", key, Transfer::Upload(file.path()))? {
      | 200 => Ok(true),
      | status => Err(format!("PUT {key}: status {status}")),
    }
  }
}
