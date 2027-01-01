// SPDX-License-Identifier: Apache-2.0
use super::{Credentials, Redactor};

fn redactor(endpoint: &str) -> Redactor {
  let credentials =
    Credentials { access_key_id: "EXAMPLEKEYID".to_owned(), secret_access_key: "example/secret+key".to_owned() };
  Redactor::new(endpoint, &credentials)
}

/// What `curl` and this tool write about one failed request: the URL, the host with its port, the
/// host alone, and the address that the name resolved to.
#[test]
fn a_curl_error_names_neither_the_url_nor_the_bare_host() {
  let redactor = redactor("http://minio.private.example:9000");
  let message = "http://minio.private.example:9000/fraktor-itf-cache/v1/blobs/a.zst: curl: (7) Failed to connect to \
                 minio.private.example port 9000 after 2 ms: Could not connect to server; connect to \
                 MinIO.Private.Example:9000 (192.0.2.7:9000) failed, 192.0.2.7.";
  assert_eq!(
    redactor.redact(message),
    "<s3-endpoint>/fraktor-itf-cache/v1/blobs/a.zst: curl: (7) Failed to connect to <s3-endpoint> port 9000 after 2 \
     ms: Could not connect to server; connect to <s3-endpoint> (<s3-endpoint>) failed, <s3-endpoint>."
  );
}

#[test]
fn an_address_as_the_endpoint_is_hidden_in_every_spelling() {
  for (endpoint, message) in [
    ("http://192.0.2.7:9000", "http://192.0.2.7:9000/x: connect to 192.0.2.7 port 9000, 192.0.2.7:9000"),
    ("https://192.0.2.7", "https://192.0.2.7/x: connect to 192.0.2.7 port 443, 192.0.2.7:443"),
    ("http://[2001:db8::7]:9000", "http://[2001:db8::7]:9000/x: connect to 2001:db8::7 port 9000, [2001:DB8::7]"),
  ] {
    let redacted = redactor(endpoint).redact(message);
    assert!(redacted.starts_with("<s3-endpoint>/x: connect to <s3-endpoint> port "), "{redacted}");
    assert!(!redacted.contains("192.0.2") && !redacted.to_lowercase().contains("db8"), "{redacted}");
  }
}

#[test]
fn credentials_are_hidden() {
  let redacted =
    redactor("http://s3.example").redact("AWS4-HMAC-SHA256 Credential=EXAMPLEKEYID/day, key example/secret+key");
  assert_eq!(redacted, "AWS4-HMAC-SHA256 Credential=<s3-credential>/day, key <s3-credential>");
}

/// A short host must not eat the keys and the words that only contain it.
#[test]
fn the_rest_of_the_message_stays() {
  let message = "PUT v1/blobs/0a1b.itf.json.zst: status 403; quint-0.35.0, curl: (28) 12:30:05 s3x, my-s3, é";
  assert_eq!(redactor("http://s3:9000").redact(message), message);
}
