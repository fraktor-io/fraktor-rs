// SPDX-License-Identifier: Apache-2.0
//! A local HTTP server and a checkout with a manifest, for the tests of `xtask itf-cache fetch` and
//! `push` (#4084).

use std::{
  collections::BTreeMap,
  fs,
  io::{BufRead, BufReader, Read, Write},
  net::{TcpListener, TcpStream},
  path::Path,
  sync::Arc,
  thread,
};

use serde_json::json;
use sha2::{Digest, Sha256};

/// The read-only key and its secret.
pub const READER: (&str, &str) = ("reader", "reader-secret");

fn hex(bytes: &[u8]) -> String {
  bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn sha256(bytes: &[u8]) -> String {
  hex(&Sha256::digest(bytes))
}

fn hmac(key: &[u8], message: &str) -> Vec<u8> {
  let mut padded = if key.len() > 64 { Sha256::digest(key).to_vec() } else { key.to_vec() };
  padded.resize(64, 0);
  let inner: Vec<u8> = padded.iter().map(|b| b ^ 0x36).chain(message.bytes()).collect();
  let outer: Vec<u8> = padded.iter().map(|b| b ^ 0x5c).chain(Sha256::digest(inner)).collect();
  Sha256::digest(outer).to_vec()
}

pub struct Received {
  pub method: String,
  pub path:   String,
  headers:    BTreeMap<String, String>,
  pub body:   Vec<u8>,
}

impl Received {
  /// The next request on `stream`, or `None` when the client has closed it.
  pub fn read(stream: &TcpStream) -> Option<Self> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let mut words = line.split_whitespace().map(str::to_owned);
    let (method, path) = (words.next()?, words.next()?);
    let mut headers = BTreeMap::new();
    loop {
      let mut line = String::new();
      reader.read_line(&mut line).ok()?;
      let Some((name, value)) = line.trim_end().split_once(':') else { break };
      headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let length = headers.get("content-length").map_or(0, |length| length.parse().expect("content length"));
    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;
    Some(Self { method, path, headers, body })
  }

  /// Whether `key` signed exactly this request, as the S3 API reference describes it.
  pub fn is_signed_by(&self, (id, secret): (&str, &str)) -> bool {
    let header = |name: &str| self.headers.get(name).cloned().unwrap_or_default();
    let (date, payload) = (header("x-amz-date"), sha256(&self.body));
    let day = date.get(..8).unwrap_or_default();
    let signed = "host;x-amz-content-sha256;x-amz-date";
    let canonical = format!(
      "{}\n{}\n\nhost:{}\nx-amz-content-sha256:{payload}\nx-amz-date:{date}\n\n{signed}\n{payload}",
      self.method,
      self.path,
      header("host")
    );
    let scope = format!("{day}/us-east-1/s3/aws4_request");
    let text = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n{}", sha256(canonical.as_bytes()));
    let mut key = format!("AWS4{secret}").into_bytes();
    for part in [day, "us-east-1", "s3", "aws4_request"] {
      key = hmac(&key, part);
    }
    let signature = hex(&hmac(&key, &text));
    let expected = format!("AWS4-HMAC-SHA256 Credential={id}/{scope}, SignedHeaders={signed}, Signature={signature}");
    header("authorization") == expected && header("x-amz-content-sha256") == payload
  }
}

/// Answers every request with the status and the body that `respond` gives, and returns the
/// address.
pub fn serve(respond: impl Fn(&Received) -> (u16, Vec<u8>) + Send + Sync + 'static) -> String {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind server");
  let address = listener.local_addr().expect("server address").to_string();
  let respond = Arc::new(respond);
  thread::spawn(move || {
    for stream in listener.incoming().flatten() {
      let respond = Arc::clone(&respond);
      thread::spawn(move || {
        if let Some(request) = Received::read(&stream) {
          let (status, body) = respond(&request);
          let head = format!("HTTP/1.1 {status} -\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
          let body = if request.method == "HEAD" { &[][..] } else { &body };
          (&stream).write_all(&[head.as_bytes(), body].concat()).expect("write response");
        }
      });
    }
  });
  address
}

pub fn trace_path(name: &str) -> String {
  format!("itf-cache/traces/demo/{name}.itf.json")
}

/// Writes the manifest of `traces`, given as name and JSON, and the directory for them.
pub fn write_manifest(root: &Path, traces: &[(&str, String)]) {
  let entry = |(name, json): &(&str, String)| {
    let hash = sha256(json.as_bytes());
    let fields = json!({"spec": "specs/demo.qnt", "trace": trace_path(name), "kind": "run", "init": name,
      "step": "step", "seed": "0x1", "qnt_closure_hash": hash, "itf_json_hash": hash});
    (format!("demo/{name}"), fields)
  };
  let entries: serde_json::Map<_, _> = traces.iter().map(entry).collect();
  for dir in ["itf-cache/manifests", "itf-cache/traces/demo"] {
    fs::create_dir_all(root.join(dir)).expect("create cache directory");
  }
  let manifest = json!({"schema_version": 1, "entries": entries}).to_string();
  fs::write(root.join("itf-cache/manifests/demo.json"), manifest).expect("write manifest");
  let package = json!({"devDependencies": {"@informalsystems/quint": "0.35.0"}}).to_string();
  fs::write(root.join("package.json"), package).expect("write package.json");
}
