// SPDX-License-Identifier: Apache-2.0
//! End-to-end CLI tests for `xtask itf-cache fetch` and `push` against a local HTTP server (#4084).
//!
//! The server keeps one bucket and one mirror. It computes the signature of every S3 request again
//! from what arrived on the socket, and only the read-write key may upload.

use std::{
  collections::BTreeMap,
  fs,
  net::TcpListener,
  path::Path,
  sync::{Arc, Mutex},
};

use tempfile::TempDir;
use workflow_verify::xtask_cli;

#[path = "itf_cache/server.rs"]
mod server;
use server::{serve, sha256, trace_path, write_manifest, Received, READER};

const WRITER: (&str, &str) = ("writer", "writer-secret-that-is-longer-than-one-block-of-sha-256-so-it-is-hashed-first");
const NAMES: [&str; 3] = ["init", "walk", "twin"];

#[derive(Default)]
struct State {
  objects: BTreeMap<String, Vec<u8>>,
  log:     Vec<String>,
  sick:    bool,
}

struct Server {
  address: String,
  state:   Arc<Mutex<State>>,
}

impl Server {
  fn start() -> Self {
    let state = Arc::new(Mutex::new(State::default()));
    let shared = Arc::clone(&state);
    let address = serve(move |request| respond(&mut shared.lock().expect("server state"), request));
    Self { address, state }
  }

  fn with<R>(&self, edit: impl FnOnce(&mut State) -> R) -> R {
    edit(&mut self.state.lock().expect("server state"))
  }

  fn take_log(&self) -> Vec<String> {
    self.with(|state| std::mem::take(&mut state.log))
  }

  fn mirror_url(&self) -> String {
    format!("http://{}/mirror/{{quint_version}}-{{manifests_sha256}}.tar.zst", self.address)
  }
}

fn respond(state: &mut State, request: &Received) -> (u16, Vec<u8>) {
  state.log.push(format!("{} {}", request.method, request.path));
  if request.path == "/minio/health/live" {
    return (if state.sick { 503 } else { 200 }, Vec::new());
  }
  let writes = request.method == "PUT";
  let is_mirror = request.path.starts_with("/mirror/") && !writes;
  let allowed = request.is_signed_by(WRITER) || (!writes && request.is_signed_by(READER));
  if !is_mirror && !allowed {
    return (403, Vec::new());
  }
  if writes {
    state.objects.insert(request.path.clone(), request.body.clone());
    return (200, Vec::new());
  }
  state.objects.get(&request.path).map_or((404, Vec::new()), |body| (200, body.clone()))
}

/// The JSON of a trace. `twin` has the content of `walk`, so both share one blob.
fn trace_json(name: &str) -> String {
  let state = if name == "init" { 0 } else { 1 };
  format!("{{\"vars\":[\"x\"],\"states\":[{{\"x\":{state}}}]}}\n").repeat(40)
}

fn blob_path(name: &str) -> String {
  format!("/fraktor-itf-cache/v1/blobs/{}.itf.json.zst", sha256(trace_json(name).as_bytes()))
}

/// A checkout with a manifest of three traces, which it has or lacks.
fn checkout(with_traces: bool) -> TempDir {
  let dir = TempDir::new().expect("create temp dir");
  let root = dir.path();
  write_manifest(root, &NAMES.map(|name| (name, trace_json(name))));
  if with_traces {
    for name in NAMES {
      fs::write(root.join(trace_path(name)), trace_json(name)).expect("write trace");
    }
  }
  dir
}

/// Runs `xtask itf-cache <args>` in `root` and returns whether it passed, and its output.
fn run(root: &Path, server: &Server, key: Option<(&str, &str)>, args: &[&str]) -> (bool, String) {
  run_at(&format!("http://{}", server.address), root, server, key, args)
}

/// Runs the command with `endpoint` in the environment, where an empty one counts as unset.
fn run_at(endpoint: &str, root: &Path, server: &Server, key: Option<(&str, &str)>, args: &[&str]) -> (bool, String) {
  let mut command = xtask_cli();
  command.arg("itf-cache").args(args).arg("--root").arg(root).env("NO_PROXY", "127.0.0.1,localhost");
  for variable in ["ITF_CACHE_S3_BUCKET", "ITF_CACHE_S3_REGION"] {
    command.env_remove(variable);
  }
  let (id, secret) = key.unwrap_or_default();
  let access = if args[0] == "push" { "ITF_CACHE_S3_RW" } else { "ITF_CACHE_S3" };
  command
    .env("ITF_CACHE_S3_ENDPOINT", endpoint)
    .env("ITF_CACHE_MIRROR_URL", server.mirror_url())
    .env(format!("{access}_ACCESS_KEY_ID"), id)
    .env(format!("{access}_SECRET_ACCESS_KEY"), secret);
  let output = command.output().expect("run xtask");
  let text = [output.stdout, output.stderr].concat();
  (output.status.success(), String::from_utf8_lossy(&text).into_owned())
}

fn assert_hydrated(root: &Path) {
  for name in NAMES {
    assert_eq!(fs::read_to_string(root.join(trace_path(name))).expect("read trace"), trace_json(name), "{name}");
  }
  let files = fs::read_dir(root.join("itf-cache/traces/demo")).expect("list traces").count();
  assert_eq!(files, NAMES.len(), "a temporary file is left");
}

/// Puts the snapshot of `root` on the mirror.
fn publish_mirror(root: &Path, server: &Server) -> String {
  let archive = root.join("snapshot.tar.zst");
  let (passed, output) = run(root, server, None, &["push", "--snapshot-out", archive.to_str().expect("UTF-8 path")]);
  assert!(passed, "{output}");
  assert!(server.take_log().is_empty(), "`--snapshot-out` alone stays local");
  let digest = output.split_once("v1/snapshots/quint-0.35.0/").expect("the key is printed").1;
  let path = format!("/mirror/0.35.0-{}", digest.trim());
  let body = fs::read(archive).expect("read snapshot");
  server.with(|state| state.objects.insert(path.clone(), body));
  path
}

#[test]
fn a_complete_cache_needs_no_request() {
  let (server, full) = (Server::start(), checkout(true));
  for args in [&["fetch"][..], &["fetch", "--offline"]] {
    let (passed, output) = run(full.path(), &server, Some(READER), args);
    assert!(passed && output.contains("ok (0 fetched, 3 already local)"), "{output}");
  }
  assert!(server.take_log().is_empty());
}

#[test]
fn a_push_and_a_fetch_give_the_same_traces() {
  let (server, full, empty) = (Server::start(), checkout(true), checkout(false));
  let (passed, output) = run(full.path(), &server, Some(WRITER), &["push", "--snapshot"]);
  assert!(passed && output.contains("2 blob(s) uploaded, 0 already there"), "{output}");
  let uploads = server.take_log().iter().filter(|line| line.starts_with("PUT ")).count();
  assert_eq!(uploads, 3, "two blobs and the snapshot");

  let (passed, output) = run(full.path(), &server, Some(WRITER), &["push", "--snapshot"]);
  assert!(passed && output.contains("0 blob(s) uploaded, 2 already there"), "{output}");
  assert!(server.take_log().iter().all(|line| !line.starts_with("PUT ")), "objects that exist are not sent again");

  let (passed, output) = run(empty.path(), &server, Some(READER), &["fetch"]);
  assert!(passed && output.contains("ok (3 fetched, 0 already local)"), "{output}");
  assert_hydrated(empty.path());
  assert!(server.take_log().iter().all(|line| !line.contains("/mirror/")), "the bucket had everything");
}

#[test]
fn the_shards_together_fetch_every_trace() {
  let (server, full, empty) = (Server::start(), checkout(true), checkout(false));
  assert!(run(full.path(), &server, Some(WRITER), &["push"]).0);
  for (shard, fetched) in [("1/2", 2), ("2/2", 1)] {
    let (passed, output) = run(empty.path(), &server, Some(READER), &["fetch", "--shard", shard]);
    assert!(passed && output.contains(&format!("ok ({fetched} fetched, 0 already local)")), "{shard}: {output}");
  }
  assert_hydrated(empty.path());
  for shard in ["0/2", "3/2", "1", "a/b"] {
    let (passed, output) = run(empty.path(), &server, Some(READER), &["fetch", "--shard", shard]);
    assert!(!passed && output.contains("1 <= K <= N"), "{shard}: {output}");
  }
}

#[test]
fn only_the_read_write_key_may_push() {
  let (server, full) = (Server::start(), checkout(true));
  let (passed, output) = run(full.path(), &server, Some(READER), &["push"]);
  assert!(!passed && output.contains("PUT v1/blobs/") && output.contains("status 403"), "{output}");
  let (passed, output) = run(full.path(), &server, None, &["push"]);
  assert!(!passed && output.contains("no credentials in `ITF_CACHE_S3_RW_ACCESS_KEY_ID`"), "{output}");
  assert!(server.with(|state| state.objects.is_empty()));
}

#[test]
fn a_push_refuses_a_trace_that_differs_from_its_manifest() {
  let (server, full) = (Server::start(), checkout(true));
  fs::write(full.path().join(trace_path("init")), "{}").expect("edit trace");
  let (passed, output) = run(full.path(), &server, Some(WRITER), &["push"]);
  assert!(!passed && output.contains(&format!("[NOT_LOCAL] `{}`", trace_path("init"))), "{output}");
  assert!(!server.with(|state| state.objects.contains_key(&blob_path("init"))));
}

/// The mirror replaces a bucket without credentials, one that is down, and one that is sick.
#[test]
fn the_mirror_replaces_a_bucket_that_is_not_available() {
  let (server, full) = (Server::start(), checkout(true));
  let mirror = publish_mirror(full.path(), &server);
  let closed = TcpListener::bind("127.0.0.1:0").and_then(|listener| listener.local_addr()).expect("free port");
  let down = format!("http://{closed}");
  for (case, key, args, reason) in [
    ("no credentials", None, &["fetch"][..], "no credentials in `ITF_CACHE_S3_ACCESS_KEY_ID`"),
    ("down", Some(READER), &["fetch", "--endpoint", &down], "S3 is not available: "),
    ("sick", Some(READER), &["fetch"], "/minio/health/live: status 503"),
  ] {
    server.with(|state| state.sick = case == "sick");
    let empty = checkout(false);
    let (passed, output) = run(empty.path(), &server, key, args);
    assert!(passed && output.contains(reason) && output.contains("ok (3 fetched"), "{case}: {output}");
    assert!(!output.contains(&closed.to_string()), "{case}: {output}");
    assert_hydrated(empty.path());
    let log = server.take_log();
    assert_eq!(log.last(), Some(&format!("GET {mirror}")), "{case}");
    assert!(log.iter().all(|line| !line.contains("/v1/")), "{case}: {log:?}");
  }
}

#[test]
fn the_mirror_fills_the_gaps_of_the_bucket() {
  let (server, full, empty) = (Server::start(), checkout(true), checkout(false));
  publish_mirror(full.path(), &server);
  assert!(run(full.path(), &server, Some(WRITER), &["push"]).0);
  server.with(|state| state.objects.remove(&blob_path("init")));
  let (passed, output) = run(empty.path(), &server, Some(READER), &["fetch"]);
  assert!(passed && output.contains("status 404"), "{output}");
  assert_hydrated(empty.path());
}

#[test]
fn traces_that_no_source_has_fail() {
  let (server, empty) = (Server::start(), checkout(false));
  let (passed, output) = run(empty.path(), &server, Some(READER), &["fetch"]);
  assert!(!passed && output.contains("3 of 3 trace(s) are missing: no source has them"), "{output}");
  assert!(output.contains(&format!("[MISSING_TRACE] `{}`", trace_path("walk"))), "{output}");
  server.take_log();
  let (passed, output) = run(empty.path(), &server, Some(READER), &["fetch", "--offline"]);
  assert!(!passed && output.contains("3 of 3 trace(s) are missing: `--offline` is set"), "{output}");
  assert!(server.take_log().is_empty(), "`--offline` sends nothing");
}

/// A valid blob or archive with the wrong trace in it is an error, not a reason to ask the mirror.
#[test]
fn tampered_objects_are_rejected_before_they_are_written() {
  let (server, full) = (Server::start(), checkout(true));
  let mirror = publish_mirror(full.path(), &server);
  assert!(run(full.path(), &server, Some(WRITER), &["push"]).0);
  let other = server.with(|state| state.objects[&blob_path("walk")].clone());
  for (body, fault) in [(other, "[HASH_MISMATCH] v1/blobs/"), (b"not zstd".to_vec(), "[DAMAGED_OBJECT] v1/blobs/")] {
    let empty = checkout(false);
    server.take_log();
    server.with(|state| state.objects.insert(blob_path("init"), body));
    let (passed, output) = run(empty.path(), &server, Some(READER), &["fetch"]);
    assert!(!passed && output.contains(fault), "{output}");
    assert!(!empty.path().join(trace_path("init")).exists());
    assert!(server.take_log().iter().all(|line| !line.contains("/mirror/")));
  }

  let empty = checkout(false);
  let (init, walk) = (sha256(trace_json("init").as_bytes()), sha256(trace_json("walk").as_bytes()));
  let mut archive = tar::Builder::new(Vec::new());
  for (name, content) in [(&walk, trace_json("walk")), (&init, trace_json("walk"))] {
    let mut header = tar::Header::new_gnu();
    header.set_size(content.len() as u64);
    archive.append_data(&mut header, format!("{name}.itf.json"), content.as_bytes()).expect("append member");
  }
  let forged = zstd::encode_all(archive.into_inner().expect("finish archive").as_slice(), 1).expect("compress");
  server.with(|state| state.objects.insert(mirror, forged));
  let (passed, output) = run(empty.path(), &server, None, &["fetch"]);
  assert!(!passed && output.contains("[HASH_MISMATCH] http://") && output.contains(&init), "{output}");
  assert!(!empty.path().join(trace_path("init")).exists());
}

/// The signature covers the host, so the URL and the signed header must spell it alike.
#[test]
fn an_endpoint_in_mixed_case_is_signed_as_it_is_sent() {
  let (server, full, empty) = (Server::start(), checkout(true), checkout(false));
  let port = server.address.rsplit_once(':').expect("a port").1;
  let endpoint = format!("http://LocalHost:{port}");
  for (root, key, args) in [(full.path(), WRITER, &["push"][..]), (empty.path(), READER, &["fetch"])] {
    let (passed, output) = run_at(&endpoint, root, &server, Some(key), args);
    assert!(passed && !output.contains("status 403"), "{output}");
  }
  assert_hydrated(empty.path());
  assert!(server.take_log().iter().all(|line| !line.contains("/mirror/")), "the bucket had everything");
}

/// The logs of CI are public, and `curl` names the host alone in its errors (#4112).
#[test]
fn no_message_names_the_bucket_or_its_key() {
  let (server, full) = (Server::start(), checkout(true));
  let closed = TcpListener::bind("127.0.0.1:0").and_then(|listener| listener.local_addr()).expect("free port");
  let port = server.address.rsplit_once(':').expect("a port").1;
  let (down, sick) = (format!("http://LocalHost:{}", closed.port()), format!("http://127.0.0.1:{port}"));
  let refused = format!("{sick}/path");
  server.with(|state| state.sick = true);
  for (case, endpoint, reason) in [
    ("down", &down, "<s3-endpoint>/minio/health/live: curl: ("),
    ("sick", &sick, "<s3-endpoint>/minio/health/live: status 503"),
    ("refused", &refused, "its value is not shown"),
  ] {
    for (root, key, args) in
      [(full.path(), WRITER, &["push"][..]), (checkout(false).path(), READER, &["fetch", "--mirror-url", ""])]
    {
      let (passed, output) = run_at(endpoint, root, &server, Some(key), args);
      assert!(!passed && output.contains(reason), "{case} {args:?}: {output}");
      for hidden in ["localhost", "127.0.0.1", "::1", key.0, key.1] {
        assert!(!output.to_ascii_lowercase().contains(hidden), "{case} {args:?} shows {hidden}: {output}");
      }
    }
  }
  let argument = format!("--endpoint={sick}");
  let (passed, output) = run_at("", full.path(), &server, None, &["push", &argument]);
  assert!(!passed && output.contains("unknown argument `--endpoint`") && !output.contains("127.0.0.1"), "{output}");
}

/// No endpoint is built in. Without one, `fetch` uses the mirror and `push` names what is missing.
#[test]
fn a_missing_endpoint_skips_the_bucket() {
  let (server, full, empty) = (Server::start(), checkout(true), checkout(false));
  let mirror = publish_mirror(full.path(), &server);
  let (passed, output) = run_at("", full.path(), &server, Some(READER), &["fetch"]);
  assert!(passed && output.contains("ok (0 fetched, 3 already local)"), "{output}");
  assert!(server.take_log().is_empty());

  let (passed, output) = run_at("", empty.path(), &server, Some(READER), &["fetch"]);
  assert!(passed && output.contains("S3 is not available: no S3 endpoint"), "{output}");
  assert_hydrated(empty.path());
  assert_eq!(server.take_log(), [format!("GET {mirror}")]);

  for args in [&["push"][..], &["push", "--snapshot"]] {
    let (passed, output) = run_at("", full.path(), &server, Some(WRITER), args);
    assert!(!passed && output.contains("set `ITF_CACHE_S3_ENDPOINT` or pass `--endpoint`"), "{output}");
  }
  let archive = full.path().join("local.tar.zst");
  let args = ["push", "--snapshot-out", archive.to_str().expect("UTF-8 path")];
  let (passed, output) = run_at("", full.path(), &server, None, &args);
  assert!(passed && archive.is_file(), "{output}");
  assert!(server.take_log().is_empty());

  let endpoint = format!("http://{}", server.address);
  let (passed, output) = run_at("", full.path(), &server, Some(WRITER), &["push", "--endpoint", &endpoint]);
  assert!(passed && output.contains("2 blob(s) uploaded"), "{output}");
}
