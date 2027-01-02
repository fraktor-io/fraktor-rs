// SPDX-License-Identifier: Apache-2.0
//! A local HTTP/1.1 server that keeps its connections open and counts them, as the bucket does
//! (#4258).

use std::{
  collections::BTreeMap,
  fs,
  io::Write,
  net::{Shutdown, TcpListener, TcpStream},
  path::Path,
  process::Command,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
};

use workflow_verify::xtask_cli;

use crate::server::{sha256, trace_path, Received, READER};

pub const HEALTH: &str = "/minio/health/live";

pub enum Reply {
  Full(u16, Vec<u8>),
  /// `200` with a length that the body does not reach, because the connection closes.
  CutOff(Vec<u8>),
  /// The connection closes without a response.
  HangUp,
  /// The whole server goes away: no open connection answers, and no new one is accepted.
  Vanish,
}

pub struct KeepAlive {
  pub port: u16,
  accepted: Arc<AtomicUsize>,
  log:      Arc<Mutex<Vec<String>>>,
}

impl KeepAlive {
  /// Answers every request for the health probe, and every other one with what `reply` gives for
  /// its path. A request for the bucket without the right signature gets 403.
  pub fn start(reply: impl Fn(&str) -> Reply + Send + Sync + 'static) -> Self {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind server");
    let port = listener.local_addr().expect("server address").port();
    let (accepted, log) = (Arc::new(AtomicUsize::new(0)), Arc::new(Mutex::new(Vec::new())));
    let gone = Arc::new(AtomicBool::new(false));
    let (reply, count, requests) = (Arc::new(reply), Arc::clone(&accepted), Arc::clone(&log));
    thread::spawn(move || {
      for stream in listener.incoming().flatten() {
        if gone.load(Ordering::SeqCst) {
          break;
        }
        count.fetch_add(1, Ordering::SeqCst);
        let (reply, requests, gone) = (Arc::clone(&reply), Arc::clone(&requests), Arc::clone(&gone));
        thread::spawn(move || {
          while let Some(request) = Received::read(&stream) {
            if gone.load(Ordering::SeqCst) {
              break;
            }
            requests.lock().expect("log").push(request.path.clone());
            let reply = match request.path.as_str() {
              | HEALTH => Reply::Full(200, Vec::new()),
              | path if path.starts_with("/fraktor-itf-cache/") && !request.is_signed_by(READER) => {
                Reply::Full(403, Vec::new())
              },
              | path => reply(path),
            };
            if !answer(&stream, reply, port, &gone) {
              break;
            }
          }
          // `curl` may have closed it first.
          drop(stream.shutdown(Shutdown::Both));
        });
      }
    });
    Self { port, accepted, log }
  }

  pub fn accepted_tcp_connections(&self) -> usize {
    self.accepted.load(Ordering::SeqCst)
  }

  pub fn take_log(&self) -> Vec<String> {
    std::mem::take(&mut self.log.lock().expect("log"))
  }

  /// `xtask itf-cache fetch` with the key of the reader, without an event of CI and without a
  /// mirror. The endpoint has the name of the host, which `curl` repeats in its messages.
  pub fn fetch(&self, root: &Path) -> Command {
    let mut command = xtask_cli();
    command
      .args(["itf-cache", "fetch", "--root"])
      .arg(root)
      .args(["--mirror-url", ""])
      .envs([("ITF_CACHE_S3_ACCESS_KEY_ID", READER.0), ("ITF_CACHE_S3_SECRET_ACCESS_KEY", READER.1)])
      .env("ITF_CACHE_S3_ENDPOINT", format!("http://LocalHost:{}", self.port))
      .env("NO_PROXY", "127.0.0.1,localhost");
    for variable in ["ITF_CACHE_S3_BUCKET", "ITF_CACHE_S3_REGION", "GITHUB_EVENT_NAME", "GITHUB_EVENT_PATH"] {
      command.env_remove(variable);
    }
    command
  }
}

/// Writes the response and returns whether the connection stays open.
fn answer(mut stream: &TcpStream, reply: Reply, port: u16, gone: &AtomicBool) -> bool {
  let head = |status: u16, length: usize| format!("HTTP/1.1 {status} -\r\nContent-Length: {length}\r\n\r\n");
  match reply {
    | Reply::Full(status, body) => {
      stream.write_all(&[head(status, body.len()).as_bytes(), &body].concat()).expect("write response");
      true
    },
    | Reply::CutOff(body) => {
      stream.write_all(&[head(200, body.len() + 1).as_bytes(), &body].concat()).expect("write response");
      false
    },
    | Reply::HangUp => false,
    | Reply::Vanish => {
      gone.store(true, Ordering::SeqCst);
      // The listener closes when it has accepted one more connection, and the port refuses then.
      while TcpStream::connect(("127.0.0.1", port)).is_ok() {
        thread::yield_now();
      }
      false
    },
  }
}

/// Runs the command and returns whether it passed, and its output. No message of it may show the
/// address of the bucket or its key.
pub fn outcome(command: &mut Command) -> (bool, String) {
  let output = command.output().expect("run xtask");
  let text = String::from_utf8_lossy(&[output.stdout, output.stderr].concat()).into_owned();
  for hidden in ["localhost", "127.0.0.1", "::1", READER.0, READER.1] {
    assert!(!text.to_ascii_lowercase().contains(hidden), "the output shows {hidden}: {text}");
  }
  (output.status.success(), text)
}

pub fn json(name: &str) -> String {
  format!("{{\"vars\":[\"x\"],\"states\":[{{\"x\":\"{name}\"}}]}}\n")
}

pub fn blob_path(name: &str) -> String {
  format!("/fraktor-itf-cache/v1/blobs/{}.itf.json.zst", sha256(json(name).as_bytes()))
}

/// The blobs of the traces by their paths.
pub fn blobs<'a>(names: impl IntoIterator<Item = &'a String>) -> BTreeMap<String, Vec<u8>> {
  let blob = |name: &'a String| (blob_path(name), zstd::encode_all(json(name).as_bytes(), 1).expect("compress"));
  names.into_iter().map(blob).collect()
}

/// The names of the traces that `root` has. Each must have its right content, and nothing else may
/// lie beside them.
pub fn stored(root: &Path, names: &[String]) -> Vec<String> {
  let is_stored = |name: &&String| match fs::read_to_string(root.join(trace_path(name))) {
    | Ok(text) => {
      assert_eq!(text, json(name), "{name}");
      true
    },
    | Err(_) => false,
  };
  let stored: Vec<String> = names.iter().filter(is_stored).cloned().collect();
  let files = fs::read_dir(root.join("itf-cache/traces/demo")).expect("list traces").count();
  assert_eq!(files, stored.len(), "a file is left that is no trace");
  stored
}
