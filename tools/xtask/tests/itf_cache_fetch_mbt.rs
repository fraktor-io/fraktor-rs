// SPDX-License-Identifier: Apache-2.0
//! Replays `tools/xtask/specs/boundary/itf_cache_fetch_boundary.qnt` on `xtask itf-cache fetch`.
//!
//! `Begin` runs the real command against a local server that offers what the model says. The server
//! notes each request together with the traces that are local when it arrives. Every later step
//! takes the next part of what happened: one source that was asked, or the end of the command, once
//! every request has had its step. A command that asks another source, asks again, or ends early
//! therefore differs at that step. Quint is a script that reports its start to the same server and
//! writes the recorded bytes or other ones. `JudgeRows` runs `xtask itf-cache size-cap` in the
//! checkout that the command left. The newest base commit has no snapshot yet, so `AskBase` walks
//! back to the commit before it (#4258).
//!
//! The tests behind the replay cover what the model leaves out: the output for the next step of a
//! workflow, the base snapshot of the bucket, a round trip without traces in the checkout, and the
//! archive that the job with the write keys takes from another job (#4205).

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet, VecDeque},
  fs,
  os::unix::fs::PermissionsExt,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  sync::{Arc, Mutex},
};

use itf_cache_domain::{advance, source_verdict, SourceFacts, SourceVerdict, TRACE_CAP_BYTES};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use workflow_verify::xtask_cli;

#[path = "itf_cache/server.rs"]
mod server;
use server::{serve, sha256, trace_path, write_manifest, Received, READER};

const SPEC: &str = "specs/boundary/itf_cache_fetch_boundary.qnt";
const MAIN: &str = "itf_cache_fetch_boundary";
const SEED: &str = "0x4084";
const HEALTH: &str = "/minio/health/live";
const MANIFEST: &str = "itf-cache/manifests/demo.json";
const LOCK: &str = "docs/verification/itf-cache-size-cap.lock";
/// The version of Quint that the base commit pins, so that its snapshot has another name.
const BASE_QUINT: &str = "0.34.0";
/// The version that the commit after it pins, whose snapshot nobody has published yet (#4258).
const UNPUBLISHED_QUINT: &str = "0.34.1";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 16] = [
  ("alreadyLocalTest", 2),
  ("offlineTest", 3),
  ("alteredTest", 3),
  ("alteredBesideTest", 2),
  ("fullBucketTest", 5),
  ("partialBucketTest", 5),
  ("sickBucketTest", 4),
  ("refusingBucketTest", 5),
  ("noBucketTest", 3),
  ("exhaustedTest", 5),
  ("noSourceTest", 2),
  ("baseTest", 4),
  ("generatedTest", 5),
  ("offlineGeneratedTest", 3),
  ("rejectedTest", 5),
  ("strayRowTest", 3),
];

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Trace {
  First,
  Second,
}

impl Trace {
  const ALL: [Self; 2] = [Self::First, Self::Second];

  const fn name(self) -> &'static str {
    match self {
      | Self::First => "first",
      | Self::Second => "second",
    }
  }

  /// What `xtask itf-cache generate` makes of the output of Quint. The first trace is above the cap
  /// of `size-cap`, so it needs its row.
  fn json(self) -> String {
    let size = if self == Self::First { usize::try_from(TRACE_CAP_BYTES).expect("a size") } else { 0 };
    let state = format!("{}{}", self.name(), "-".repeat(size));
    format!("{{\"#meta\":{{\"format\":\"ITF\"}},\"states\":[{{\"x\":\"{state}\"}}],\"vars\":[\"x\"]}}\n")
  }

  /// What Quint writes: the same with the time of its run. An unfaithful one has another state.
  fn quint_output(self, is_faithful: bool) -> String {
    let mut trace: Value = serde_json::from_str(&self.json()).expect("read the trace");
    trace["#meta"]["timestamp"] = json!(1);
    trace["#meta"]["description"] = json!("Created by Quint on Sat Jan 02 2027");
    if !is_faithful {
      trace["states"][0]["x"] = json!("other");
    }
    trace.to_string()
  }

  /// The trace with another last byte. Its size stays, so `size-cap` judges it like the right one.
  fn altered(self) -> String {
    format!("{} ", self.json().trim_end())
  }

  fn hash(self) -> String {
    sha256(self.json().as_bytes())
  }
}

type Traces = BTreeSet<Trace>;

/// Reads the record of two flags that the model has for a set of traces.
fn traces<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<Traces, D::Error> {
  #[derive(Deserialize)]
  struct Flags {
    first:  bool,
    second: bool,
  }
  let Flags { first, second } = Flags::deserialize(from)?;
  Ok(Trace::ALL.into_iter().filter(|trace| if *trace == Trace::First { first } else { second }).collect())
}

/// Who was asked, in the order in which the command asks.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Request {
  Probe,
  Bucket,
  Mirror,
  Base,
  Quint,
}

/// Reads the record of flags that the model has for the requests. A replay compares it after every
/// request, so the order is compared as well.
fn requests<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<Vec<Request>, D::Error> {
  #[derive(Deserialize)]
  struct Flags {
    probe:  bool,
    bucket: bool,
    mirror: bool,
    base:   bool,
    quint:  bool,
  }
  let asked = Flags::deserialize(from)?;
  let flags = [
    (asked.probe, Request::Probe),
    (asked.bucket, Request::Bucket),
    (asked.mirror, Request::Mirror),
    (asked.base, Request::Base),
    (asked.quint, Request::Quint),
  ];
  Ok(flags.into_iter().filter(|(asked, _)| *asked).map(|(_, request)| request).collect())
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum BucketKind {
  NoBucket,
  Sick,
  Refusing,
  Serving(#[serde(deserialize_with = "traces")] Traces),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum MirrorKind {
  NoMirror,
  NoSnapshot,
  Snapshot(#[serde(deserialize_with = "traces")] Traces),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum BaseKind {
  NoBase,
  BaseSnapshot(#[serde(deserialize_with = "traces")] Traces),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum QuintKind {
  NotAllowed,
  Faithful,
  Unfaithful,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  Running,
  Complete,
  Missing,
  Rejected,
  Refused,
}

/// What `size-cap` says of the rows.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Gate {
  NotJudged,
  Passed,
  StaleRow,
}

#[derive(Clone, Debug, Deserialize)]
struct World {
  #[serde(deserialize_with = "traces")]
  before:    Traces,
  altered:   bool,
  offline:   bool,
  bucket:    BucketKind,
  mirror:    MirrorKind,
  base:      BaseKind,
  quint:     QuintKind,
  #[serde(rename = "strayRow")]
  stray_row: bool,
}

impl World {
  /// The trace that the checkout has with other bytes than its manifest says.
  fn altered_trace(&self) -> Option<Trace> {
    Trace::ALL.into_iter().find(|trace| self.altered && !self.before.contains(trace))
  }
}

/// What the user and the servers see. The model state also holds the world.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  #[serde(deserialize_with = "traces")]
  local:   Traces,
  #[serde(deserialize_with = "requests")]
  asked:   Vec<Request>,
  outcome: Outcome,
  gate:    Gate,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  seen: Seen,
}

/// A rule that the command under test does not have.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  MirrorSkipped,
  BaseSkipped,
  AncestorsSkipped,
  MissingAccepted,
  OtherBytesAccepted,
  StaleRowAccepted,
  OfflineIgnored,
  AlteredReplaced,
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

/// The traces that lie in the checkout with the right content.
fn local_traces(root: &Path) -> Traces {
  let is_local =
    |trace: &Trace| fs::read_to_string(root.join(trace_path(trace.name()))).is_ok_and(|t| t == trace.json());
  Trace::ALL.into_iter().filter(is_local).collect()
}

fn snapshot(traces: &Traces) -> Vec<u8> {
  let mut archive = tar::Builder::new(Vec::new());
  for trace in traces {
    let json = trace.json();
    let mut header = tar::Header::new_gnu();
    header.set_size(json.len() as u64);
    archive.append_data(&mut header, format!("{}.itf.json", trace.hash()), json.as_bytes()).expect("append member");
  }
  zstd::encode_all(archive.into_inner().expect("finish archive").as_slice(), 1).expect("compress")
}

/// The path of a snapshot on the mirror, whose name in this test is the version of Quint alone.
fn mirror_path(quint_version: &str) -> String {
  format!("/mirror/{quint_version}")
}

/// What the bucket and the mirror have, by path.
fn objects(world: &World) -> BTreeMap<String, Vec<u8>> {
  let mut objects = BTreeMap::new();
  // A bucket that refuses has the traces too. Only the key is wrong.
  let all = Traces::from(Trace::ALL);
  let blobs = match &world.bucket {
    | BucketKind::Serving(traces) => traces,
    | _ => &all,
  };
  for trace in blobs {
    let body = zstd::encode_all(trace.json().as_bytes(), 1).expect("compress");
    objects.insert(format!("/fraktor-itf-cache/v1/blobs/{}.itf.json.zst", trace.hash()), body);
  }
  if let MirrorKind::Snapshot(traces) = &world.mirror {
    objects.insert(mirror_path("0.35.0"), snapshot(traces));
  }
  if let BaseKind::BaseSnapshot(traces) = &world.base {
    objects.insert(mirror_path(BASE_QUINT), snapshot(traces));
  }
  objects
}

fn git(root: &Path, args: &[&str]) {
  let output = Command::new("git").arg("-C").arg(root).args(args).output().expect("run git");
  assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
}

/// Commits what `root` has twice, with older versions of Quint, and restores the version of today.
/// Only the first commit has a snapshot. Returns the second one, on which the checkout is based.
fn commit_base(root: &Path) -> String {
  let package = root.join("package.json");
  let today = fs::read_to_string(&package).expect("read package.json");
  git(root, &["init", "--quiet"]);
  for version in [BASE_QUINT, UNPUBLISHED_QUINT] {
    fs::write(&package, today.replace("0.35.0", version)).expect("write package.json");
    git(root, &["add", "--all"]);
    let identity = ["-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"];
    git(root, &[&identity[..], &["commit", "--quiet", "--no-verify", "-m", "base"]].concat());
  }
  fs::write(&package, today).expect("restore package.json");
  let head = Command::new("git").arg("-C").arg(root).args(["rev-parse", "HEAD"]).output().expect("run git");
  String::from_utf8(head.stdout).expect("UTF-8").trim().to_owned()
}

/// Writes the spec of the manifest and puts its hash there, so that Quint may run for it.
fn write_spec(root: &Path) {
  let spec = "module demo {\n  var x: str\n  action first = x' = \"first\"\n  action second = x' = \"second\"\n  \
              action step = x' = x\n}\n";
  fs::create_dir_all(root.join("specs")).expect("create the directory of the spec");
  fs::write(root.join("specs/demo.qnt"), spec).expect("write the spec");
  let output = xtask_cli().args(["itf-cache", "verify", "--root"]).arg(root).output().expect("run xtask");
  let text = String::from_utf8_lossy(&[output.stdout, output.stderr].concat()).into_owned();
  let mut hashes = text.split(|c: char| !c.is_ascii_hexdigit()).filter(|word| word.len() == 64);
  let recorded = Trace::ALL.map(Trace::hash);
  let actual = hashes.rfind(|hash| !recorded.iter().any(|other| other == hash));
  let actual = actual.unwrap_or_else(|| panic!("`verify` names the hash of the spec: {text}"));
  let manifest = fs::read_to_string(root.join(MANIFEST)).expect("read the manifest");
  let mut manifest: Value = serde_json::from_str(&manifest).expect("parse the manifest");
  for entry in manifest["entries"].as_object_mut().expect("entries").values_mut() {
    entry["qnt_closure_hash"] = json!(actual);
  }
  fs::write(root.join(MANIFEST), manifest.to_string()).expect("write the manifest");
}

/// A stand-in for Quint. It asks the server for `/quint/<trace>`, or for `/leak` when it can read a
/// variable of the bucket, and writes the trace that its `--init` names.
fn write_quint(dir: &Path, address: &str, is_faithful: bool) -> PathBuf {
  for trace in Trace::ALL {
    fs::write(dir.join(trace.name()), trace.quint_output(is_faithful)).expect("write the output of Quint");
  }
  let script = format!(
    r#"#!/bin/sh
while [ $# -gt 0 ]; do
  case "$1" in
    --init) init="$2" ;;
    --out-itf) out="$2" ;;
  esac
  shift
done
path="quint/$init"
if env | grep -q '^ITF_CACHE_S3_'; then path=leak; fi
curl --silent --output /dev/null "http://{address}/$path"
cp "{dir}/$init" "$(printf '%s' "$out" | sed 's/{{seq}}/0/')"
"#,
    dir = dir.display()
  );
  let quint = dir.join("quint");
  fs::write(&quint, script).expect("write the stand-in");
  fs::set_permissions(&quint, fs::Permissions::from_mode(0o755)).expect("make it executable");
  quint
}

/// Writes the lockfile of `size-cap`, with a row for the first trace and for each of `more`.
fn write_lock(root: &Path, more: &[&str]) {
  let size = Trace::First.json().len();
  let paths: BTreeSet<String> = [Trace::First.name()].iter().chain(more).map(|name| trace_path(name)).collect();
  let rows: String = paths.iter().map(|path| format!("{path} {size}\n")).collect();
  fs::create_dir_all(root.join("docs/verification")).expect("create the directory of the lockfile");
  fs::write(root.join(LOCK), rows).expect("write the lockfile");
}

/// Runs `xtask itf-cache size-cap` in `root` and returns whether it passed, and its output.
fn size_cap(root: &Path, more: &[&str]) -> (bool, String) {
  let mut command = xtask_cli();
  command.args(["itf-cache", "size-cap"]).args(more).arg("--root").arg(root);
  let output = command.output().expect("run xtask");
  (output.status.success(), String::from_utf8_lossy(&[output.stdout, output.stderr].concat()).into_owned())
}

fn judge_rows(root: &Path) -> Gate {
  let (passed, text) = size_cap(root, &["--no-base"]);
  let stale: Vec<&str> = text.lines().filter(|line| line.starts_with("[STALE_ROW] ")).collect();
  let stray = format!("[STALE_ROW] {}:", trace_path("stray"));
  match (passed, stale.as_slice()) {
    | (true, []) => Gate::Passed,
    | (false, [row]) if row.starts_with(&stray) => Gate::StaleRow,
    | _ => panic!("unexpected answer of size-cap: {text}"),
  }
}

/// A request path, and what was local when it arrived.
type Arrivals = Arc<Mutex<Vec<(String, Traces)>>>;

/// Joins the requests to one source, which arrive in parallel. A path that comes again is another
/// round.
fn rounds(arrivals: &[(String, Traces)]) -> Vec<(Request, Traces)> {
  let mut rounds: Vec<(Request, Traces)> = Vec::new();
  let mut paths = BTreeSet::new();
  for (path, local) in arrivals {
    let request = match path.as_str() {
      | HEALTH => Request::Probe,
      | "/mirror/0.35.0" => Request::Mirror,
      | path if [BASE_QUINT, UNPUBLISHED_QUINT].map(mirror_path).iter().any(|base| base == path) => Request::Base,
      | path if path.starts_with("/quint/") => Request::Quint,
      | path if path.starts_with("/fraktor-itf-cache/") => Request::Bucket,
      | other => panic!("unexpected request to `{other}`"),
    };
    let is_new_path = paths.insert(path);
    if !is_new_path || rounds.last().is_none_or(|(last, _)| *last != request) {
      rounds.push((request, local.clone()));
    }
  }
  rounds
}

/// The sources that the command asked, as the domain names them.
fn asked_sources(views: &VecDeque<View>) -> Vec<SourceVerdict> {
  let asked = views.back().map(|view| view.seen.asked.clone()).unwrap_or_default();
  asked
    .into_iter()
    .filter_map(|request| match request {
      | Request::Probe => None,
      | Request::Bucket => Some(SourceVerdict::FetchS3),
      | Request::Mirror => Some(SourceVerdict::FetchMirror),
      | Request::Base => Some(SourceVerdict::SeedMirror),
      | Request::Quint => Some(SourceVerdict::Generate),
    })
    .collect()
}

/// The verdicts of the domain from `facts` on, when each source gives what the command got from it.
fn verdicts(mut facts: SourceFacts, views: &VecDeque<View>) -> Vec<SourceVerdict> {
  let is_source = |view: &&View| view.seen.asked.last().is_some_and(|request| *request != Request::Probe);
  let mut verdicts = vec![source_verdict(facts)];
  for view in views.iter().filter(is_source) {
    facts = advance(facts, verdicts[verdicts.len() - 1], view.seen.local.len() == Trace::ALL.len());
    verdicts.push(source_verdict(facts));
  }
  verdicts
}

/// Runs `xtask itf-cache fetch` in `world` and returns its view after each source and at its end,
/// and then the one after `size-cap`.
fn fetch(world: &World, fault: Option<Fault>) -> VecDeque<View> {
  let dir = tempfile::tempdir().expect("create temp dir");
  let (root, tools) = (dir.path().join("checkout"), dir.path().join("tools"));
  for dir in [&root, &tools] {
    fs::create_dir(dir).expect("create directory");
  }
  write_manifest(&root, &Trace::ALL.map(|trace| (trace.name(), trace.json())));
  if world.quint != QuintKind::NotAllowed {
    write_spec(&root);
  }
  let has_base = matches!(world.base, BaseKind::BaseSnapshot(_)) && fault != Some(Fault::BaseSkipped);
  let base = has_base.then(|| commit_base(&root));
  for trace in &world.before {
    fs::write(root.join(trace_path(trace.name())), trace.json()).expect("write trace");
  }
  // A command that takes an altered trace for a missing one does what it does without the file.
  let altered = world.altered_trace().filter(|_| fault != Some(Fault::AlteredReplaced));
  let altered_file = altered.map(|trace| (root.join(trace_path(trace.name())), trace.altered()));
  if let Some((path, bytes)) = &altered_file {
    fs::write(path, bytes).expect("write the altered trace");
  }
  let has_stray_row = world.stray_row && fault != Some(Fault::StaleRowAccepted);
  write_lock(&root, if has_stray_row { &["stray"] } else { &[] });
  let manifest = fs::read(root.join(MANIFEST)).expect("read the manifest");

  let arrivals = Arrivals::default();
  let (seen, checkout, objects) = (Arc::clone(&arrivals), root.clone(), objects(world));
  let is_sick = matches!(world.bucket, BucketKind::Sick);
  let address = serve(move |request: &Received| {
    let mut seen = seen.lock().expect("arrivals");
    seen.push((request.path.clone(), local_traces(&checkout)));
    match request.path.as_str() {
      | HEALTH => (if is_sick { 503 } else { 200 }, Vec::new()),
      | path if path.starts_with("/fraktor-itf-cache/") && !request.is_signed_by(READER) => (403, Vec::new()),
      | path => objects.get(path).map_or((404, Vec::new()), |body| (200, body.clone())),
    }
  });

  let has_bucket = !matches!(world.bucket, BucketKind::NoBucket);
  let has_mirror = !matches!(world.mirror, MirrorKind::NoMirror) && fault != Some(Fault::MirrorSkipped);
  let url = |is_there: bool, path: &str| if is_there { format!("http://{address}{path}") } else { String::new() };
  let secret = if matches!(world.bucket, BucketKind::Refusing) { "another-secret" } else { READER.1 };
  let mut command = xtask_cli();
  // An empty option turns the mirror off. An empty variable would mean the default mirror.
  let mirror_url = url(has_mirror, "/mirror/{quint_version}");
  command.args(["itf-cache", "fetch", "--mirror-url", &mirror_url, "--root"]).arg(&root);
  let offline = world.offline && fault != Some(Fault::OfflineIgnored);
  if offline {
    command.arg("--offline");
  }
  command.env_remove("GITHUB_EVENT_NAME");
  if let Some(base) = &base {
    if fault == Some(Fault::AncestorsSkipped) {
      // The commit of this option stands for itself alone.
      command.args(["--seed-base", base]);
    }
    let event = tools.join("event.json");
    fs::write(&event, json!({"merge_group": {"base_sha": base}}).to_string()).expect("write the event");
    command.env("GITHUB_EVENT_NAME", "merge_group").env("GITHUB_EVENT_PATH", event);
  }
  if world.quint != QuintKind::NotAllowed {
    let is_faithful = world.quint == QuintKind::Faithful || fault == Some(Fault::OtherBytesAccepted);
    command.arg("--generate-missing").arg("--quint-bin").arg(write_quint(&tools, &address, is_faithful));
  }
  let output = command
    // Their defaults. The stand-in for Quint reports every variable of the bucket that it can read.
    .env("ITF_CACHE_S3_BUCKET", "fraktor-itf-cache")
    .env("ITF_CACHE_S3_REGION", "us-east-1")
    .env("NO_PROXY", "127.0.0.1")
    // A request to any other host arrives at the local server too, where no step of the model fits it.
    .env("https_proxy", format!("http://{address}"))
    .env("ITF_CACHE_S3_ENDPOINT", url(has_bucket, ""))
    .env("ITF_CACHE_S3_ACCESS_KEY_ID", READER.0)
    .env("ITF_CACHE_S3_SECRET_ACCESS_KEY", secret)
    .output()
    .expect("run xtask");
  let text = String::from_utf8_lossy(&output.stderr);
  let outcome = if output.status.success() {
    Outcome::Complete
  } else if text.contains("[HASH_MISMATCH] quint for `demo/") {
    Outcome::Rejected
  } else if let Some(trace) = altered.filter(|_| text.contains("[HASH_MISMATCH] `")) {
    assert!(text.contains(&trace_path(trace.name())) && text.contains(&trace.hash()), "{text}");
    Outcome::Refused
  } else {
    assert!(text.contains("trace(s) are missing: "), "{text}");
    Outcome::Missing
  };
  assert_eq!(fs::read(root.join(MANIFEST)).expect("read the manifest"), manifest, "a fetch changes no manifest");
  if let Some((path, bytes)) = &altered_file {
    assert!(fs::read_to_string(path).is_ok_and(|now| now == *bytes), "the altered trace stays as it was: {text}");
  }

  let rounds = rounds(&arrivals.lock().expect("arrivals"));
  // What a source stored is local when the next one is asked, or at the end.
  let stored = rounds.iter().skip(1).map(|(_, local)| local.clone()).chain([local_traces(&root)]);
  let seen =
    Seen { local: world.before.clone(), asked: Vec::new(), outcome: Outcome::Running, gate: Gate::NotJudged };
  let mut view = View { seen };
  let mut views = VecDeque::from([view.clone()]);
  for ((request, _), local) in rounds.iter().zip(stored) {
    view.seen.asked.push(*request);
    view.seen.local = local;
    views.push_back(view.clone());
  }
  let facts = SourceFacts {
    already_local: world.before.len() == Trace::ALL.len(),
    offline,
    s3_available: has_bucket && !is_sick,
    mirror_available: has_mirror,
    seed_available: has_mirror && has_base,
    may_generate: world.quint != QuintKind::NotAllowed,
  };
  // A refused checkout never gets to the choice of a source.
  if outcome != Outcome::Refused {
    let end = if outcome == Outcome::Complete { SourceVerdict::NoOp } else { SourceVerdict::FailMissing };
    assert_eq!(verdicts(facts, &views), [asked_sources(&views), vec![end]].concat(), "{text}");
  }
  view.seen.outcome = if fault == Some(Fault::MissingAccepted) { Outcome::Complete } else { outcome };
  views.push_back(view.clone());
  view.seen.gate = judge_rows(&root);
  views.push_back(view);
  views
}

struct Replay {
  fault: Option<Fault>,
  /// What the command still shows, after what the model has reached. Empty before the first run.
  views: VecDeque<View>,
  log:   Log,
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.views.front().expect("the command has run").clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    match step.action_taken.as_str() {
      | "Begin" => {
        let world = step.nondet_picks.get("world").cloned().expect("the world of `Begin`");
        self.views = fetch(&World::deserialize(world).expect("read the world"), self.fault);
      },
      | "AskProbe" | "AskBucket" | "AskMirror" | "AskBase" | "RunQuint" | "Finish" | "JudgeRows" => {
        // The last view stays, so a model that goes on alone differs from it.
        if self.views.len() > 1 {
          self.views.pop_front();
        }
      },
      | other => panic!("unknown action `{other}`"),
    }
    self.log.borrow_mut().push((step.action_taken.clone(), View::from_driver(self)?));
    Ok(())
  }
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (Result<()>, Vec<(String, View)>) {
  let log = Log::default();
  let driver = Replay { fault, views: VecDeque::new(), log: Rc::clone(&log) };
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = if name == "init" {
    let gen_config = RunConfig {
      spec,
      main,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(WALKS),
      max_steps: Some(WALK_STEPS),
      seed,
    };
    run_test(driver, Config { test_name, gen_config })
  } else {
    let gen_config = TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed };
    run_test(driver, Config { test_name, gen_config })
  };
  let log = log.borrow().clone();
  (result, log)
}

const WALKS: usize = 8;
const WALK_STEPS: usize = 30;

/// The step at which the replay of `run` stops under `fault`, with the views of the model and of
/// the command.
fn divergence(run: &str, fault: Fault) -> (usize, String, Seen, Seen) {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err:#}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a command without the rule must not match the model");
  assert!(error.to_string().contains("State invariant failed"), "{fault:?} on {run}: {error:#}");
  let step = log.len() - 1;
  (step, log[step].0.clone(), wanted[step].1.seen.clone(), log[step].1.seen.clone())
}

#[test]
fn replays_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
  }
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err:#}"));
  assert_eq!(log.len(), WALKS * (WALK_STEPS + 1));
  for action in ["Begin", "AskProbe", "AskBucket", "AskMirror", "AskBase", "RunQuint", "Finish", "JudgeRows"] {
    assert!(log.iter().any(|(taken, _)| taken == action), "the walks never take {action}");
  }
}

#[test]
fn skip_the_mirror_after_a_partial_bucket_diverges() {
  let (step, action, wanted, got) = divergence("partialBucketTest", Fault::MirrorSkipped);
  assert_eq!((step, action.as_str()), (3, "AskMirror"));
  assert_eq!(wanted.asked, [Request::Probe, Request::Bucket, Request::Mirror]);
  assert_eq!(got.asked, [Request::Probe, Request::Bucket]);
  assert_eq!((got.local, got.outcome), (Traces::from([Trace::First]), Outcome::Missing));

  let (step, action, wanted, got) = divergence("baseTest", Fault::BaseSkipped);
  assert_eq!((step, action.as_str()), (2, "AskBase"));
  assert_eq!(wanted.asked, [Request::Mirror, Request::Base]);
  assert_eq!(got.asked, [Request::Mirror, Request::Quint], "Quint repeats what the base has");

  // A command that gives up when the newest base has no snapshot gets nothing from the base.
  let (step, action, wanted, got) = divergence("baseTest", Fault::AncestorsSkipped);
  assert_eq!((step, action.as_str()), (2, "AskBase"));
  assert_eq!(
    (&wanted.asked, &got.asked),
    (&vec![Request::Mirror, Request::Base], &vec![Request::Mirror, Request::Base])
  );
  assert_eq!(got.local, Traces::new(), "the older snapshot is not asked");
  assert_ne!(wanted.local, got.local);
}

#[test]
fn accept_a_missing_trace_after_every_source_diverges() {
  let (step, action, wanted, got) = divergence("exhaustedTest", Fault::MissingAccepted);
  assert_eq!((step, action.as_str()), (4, "Finish"));
  assert_eq!((wanted.outcome, got.outcome), (Outcome::Missing, Outcome::Complete));

  // A command that stores whatever Quint writes has every trace at once.
  let (step, action, wanted, got) = divergence("rejectedTest", Fault::OtherBytesAccepted);
  assert_eq!((step, action.as_str()), (3, "RunQuint"));
  assert_eq!((wanted.local, got.local), (Traces::from([Trace::First]), Traces::from(Trace::ALL)));

  let (step, action, wanted, got) = divergence("strayRowTest", Fault::StaleRowAccepted);
  assert_eq!((step, action.as_str()), (2, "JudgeRows"));
  assert_eq!((wanted.gate, got.gate), (Gate::StaleRow, Gate::Passed));
}

#[test]
fn ask_a_source_offline_diverges() {
  let (step, action, wanted, got) = divergence("offlineTest", Fault::OfflineIgnored);
  assert_eq!((step, action.as_str()), (1, "Finish"));
  assert_eq!((wanted.asked.as_slice(), got.asked.as_slice()), (&[][..], &[Request::Probe][..]));

  // Neither may a source be asked in the place of an altered trace.
  let (step, action, wanted, got) = divergence("alteredTest", Fault::AlteredReplaced);
  assert_eq!((step, action.as_str()), (1, "Finish"));
  assert_eq!((wanted.outcome, wanted.asked.as_slice()), (Outcome::Refused, &[][..]));
  assert_eq!((got.outcome, got.asked.as_slice()), (Outcome::Running, &[Request::Probe][..]));
}

/// Runs `xtask itf-cache <args>` in `root` against the server at `address`, without an event of CI.
fn itf_cache(root: &Path, address: &str, args: &[&str]) -> (bool, String) {
  let output = xtask_cli()
    .arg("itf-cache")
    .args(args)
    .arg("--root")
    .arg(root)
    .env_remove("ITF_CACHE_S3_BUCKET")
    .env_remove("ITF_CACHE_S3_REGION")
    .env_remove("GITHUB_EVENT_NAME")
    .env("NO_PROXY", "127.0.0.1")
    .env("ITF_CACHE_S3_ENDPOINT", format!("http://{address}"))
    .env("ITF_CACHE_S3_ACCESS_KEY_ID", READER.0)
    .env("ITF_CACHE_S3_SECRET_ACCESS_KEY", READER.1)
    .env("ITF_CACHE_MIRROR_URL", format!("http://{address}/mirror/{{quint_version}}"))
    .output()
    .expect("run xtask");
  (output.status.success(), String::from_utf8_lossy(&[output.stdout, output.stderr].concat()).into_owned())
}

/// The fetch of a workflow passes with the number of missing traces. The next step, which has no
/// secret, generates them or fails.
#[test]
fn deferred_traces_are_generated_by_the_next_step() {
  let dir = tempfile::tempdir().expect("create temp dir");
  let (root, tools) = (dir.path().join("checkout"), dir.path().join("tools"));
  for dir in [&root, &tools] {
    fs::create_dir(dir).expect("create directory");
  }
  write_manifest(&root, &Trace::ALL.map(|trace| (trace.name(), trace.json())));
  write_spec(&root);
  let address = serve(|request| (if request.path == HEALTH { 200 } else { 404 }, Vec::new()));
  let outputs = dir.path().join("outputs");
  let defer = ["fetch", "--defer-missing", outputs.to_str().expect("UTF-8 path")];
  let (passed, text) = itf_cache(&root, &address, &defer);
  assert!(passed && text.contains("2 of 2 trace(s) are still missing"), "{text}");

  let generate = |is_faithful: bool| {
    let quint = write_quint(&tools, &address, is_faithful);
    itf_cache(&root, &address, &[
      "fetch",
      "--offline",
      "--generate-missing",
      "--quint-bin",
      quint.to_str().expect("UTF-8 path"),
    ])
  };
  let (passed, text) = generate(false);
  assert!(!passed && text.contains("[HASH_MISMATCH] quint for `demo/"), "{text}");
  assert!(local_traces(&root).is_empty() && !root.join(trace_path("first")).exists(), "nothing is written");
  let (passed, text) = generate(true);
  assert!(passed && text.contains("ok (2 fetched, 0 already local)"), "{text}");
  assert_eq!(local_traces(&root), Traces::from(Trace::ALL));

  // The traces have no time of their generation, and the check of the cache accepts them.
  let (passed, text) = itf_cache(&root, &address, &["verify"]);
  assert!(passed, "{text}");
  let (passed, text) = itf_cache(&root, &address, &defer);
  assert!(passed, "{text}");
  assert_eq!(fs::read_to_string(outputs).expect("read the outputs"), "missing=2\nmissing=0\n");

  // Another spec than the one of the manifest gives no trace, whatever Quint would write.
  fs::write(root.join("specs/demo.qnt"), "module demo { val x = 1 }\n").expect("edit the spec");
  fs::remove_file(root.join(trace_path("second"))).expect("remove a trace");
  let (passed, text) = generate(true);
  assert!(!passed && text.contains("[QNT_DRIFT] `demo/second`"), "{text}");
}

/// When many traces are missing, the bucket gives the snapshot of the base commit, and blobs only
/// for the traces that are newer.
#[test]
fn the_bucket_gives_the_base_snapshot_before_the_blobs() {
  let dir = tempfile::tempdir().expect("create temp dir");
  let (root, old) = (dir.path().join("checkout"), dir.path().join("old"));
  fs::create_dir(&root).expect("create directory");
  let names: Vec<String> = (0..300).map(|number| format!("trace{number}")).collect();
  let json = |name: &str| format!("{}\n", json!({"vars": ["x"], "states": [{"x": name}]}));
  let all: Vec<(&str, String)> = names.iter().map(|name| (name.as_str(), json(name))).collect();
  write_manifest(&root, &all[1..]);
  git(&root, &["init", "--quiet"]);
  git(&root, &["add", "--all"]);
  let identity = ["-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"];
  git(&root, &[&identity[..], &["commit", "--quiet", "--no-verify", "-m", "base"]].concat());

  fs::create_dir(&old).expect("create directory");
  write_manifest(&old, &all[1..]);
  for (name, json) in &all[1..] {
    fs::write(old.join(trace_path(name)), json).expect("write trace");
  }
  let archive = dir.path().join("base.tar.zst");
  let args = ["push", "--snapshot-out", archive.to_str().expect("UTF-8 path")];
  let (passed, text) = itf_cache(&old, "127.0.0.1:9", &args);
  assert!(passed, "{text}");
  let digest = text.split_once("v1/snapshots/quint-0.35.0/").expect("the key is printed").1.trim();
  let base_key = format!("/fraktor-itf-cache/v1/snapshots/quint-0.35.0/{digest}");

  write_manifest(&root, &all);
  let blob_key = format!("/fraktor-itf-cache/v1/blobs/{}.itf.json.zst", sha256(all[0].1.as_bytes()));
  let blob = zstd::encode_all(all[0].1.as_bytes(), 1).expect("compress");
  let objects = BTreeMap::from([
    (base_key.clone(), fs::read(&archive).expect("read snapshot")),
    (blob_key.clone(), blob),
    (HEALTH.to_owned(), Vec::new()),
  ]);
  let log = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&log);
  let address = serve(move |request: &Received| {
    seen.lock().expect("log").push(request.path.clone());
    objects.get(&request.path).map_or((404, Vec::new()), |body| (200, body.clone()))
  });
  let status = || Command::new("git").arg("-C").arg(&root).args(["status", "--porcelain"]).output().expect("run git");
  let before = status().stdout;
  let (passed, text) = itf_cache(&root, &address, &["fetch", "--seed-base", "HEAD"]);
  assert!(passed && text.contains("ok (300 fetched, 0 already local)"), "{text}");
  let log = log.lock().expect("log").clone();
  assert_eq!(log.len(), 4, "the probe, two snapshots, and one blob: {log:?}");
  assert_eq!((log[2].as_str(), log[3].as_str()), (base_key.as_str(), blob_key.as_str()));
  let changed = String::from_utf8(status().stdout).expect("UTF-8");
  assert!(changed.starts_with(std::str::from_utf8(&before).expect("UTF-8")), "{changed}");
  assert!(changed.lines().all(|line| line.ends_with("demo.json") || line.contains("itf-cache/traces/")), "{changed}");

  let (passed, text) = itf_cache(&root, &address, &["fetch", "--seed-base", "no-such-commit", "--shard", "1/300"]);
  assert!(passed, "a complete shard needs no base: {text}");
  fs::remove_file(root.join(trace_path(&names[5]))).expect("remove a trace");
  let (passed, text) = itf_cache(&root, &address, &["fetch", "--seed-base", "no-such-commit"]);
  assert!(!passed && text.contains("`--seed-base`: no commit `no-such-commit`"), "{text}");
}

/// The manifests are enough for a round trip, and a trace that the checkout has must still be
/// equal.
#[test]
fn a_round_trip_needs_no_trace_in_the_checkout() {
  let dir = tempfile::tempdir().expect("create temp dir");
  let root = dir.path();
  write_manifest(root, &Trace::ALL.map(|trace| (trace.name(), trace.json())));
  let body = snapshot(&Traces::from(Trace::ALL));
  let address = serve(move |request| match request.path.as_str() {
    | "/mirror/0.35.0" => (200, body.clone()),
    | _ => (404, Vec::new()),
  });
  let round_trip = ["round-trip", "--mode", "mirror"];
  let (passed, text) = itf_cache(root, &address, &round_trip);
  let expected = "ok (2 trace(s) fetched, each equal to its manifest, and 0 also to the checkout)";
  assert!(passed && text.contains(expected), "{text}");
  assert!(local_traces(root).is_empty(), "the checkout stays as it was");

  fs::write(root.join(trace_path("second")), "{}").expect("write trace");
  let (passed, text) = itf_cache(root, &address, &round_trip);
  let mismatch =
    format!("[ROUND_TRIP_MISMATCH] `{}`: the fetched bytes differ from the checkout", trace_path("second"));
  assert!(!passed && text.contains(&mismatch), "{text}");
}

/// A trace of the checkout that differs from its manifest must not get lost behind the right one of
/// a source. Every way to fetch refuses it, and only a file that is not there is fetched.
#[test]
fn an_altered_trace_is_refused_although_every_source_has_the_right_one() {
  let dir = tempfile::tempdir().expect("create temp dir");
  let root = dir.path();
  write_manifest(root, &Trace::ALL.map(|trace| (trace.name(), trace.json())));
  let all = snapshot(&Traces::from(Trace::ALL));
  let mut objects = BTreeMap::from([(mirror_path("0.35.0"), all)]);
  for trace in Trace::ALL {
    let body = zstd::encode_all(trace.json().as_bytes(), 1).expect("compress");
    objects.insert(format!("/fraktor-itf-cache/v1/blobs/{}.itf.json.zst", trace.hash()), body);
  }
  let log = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&log);
  let address = serve(move |request: &Received| {
    seen.lock().expect("log").push(request.path.clone());
    let found = if request.path == HEALTH { Some(Vec::new()) } else { objects.get(&request.path).cloned() };
    found.map_or((404, Vec::new()), |body| (200, body))
  });
  let [first, second] = Trace::ALL.map(|trace| root.join(trace_path(trace.name())));
  let output = root.join("output");
  let defer = ["fetch", "--defer-missing", output.to_str().expect("UTF-8 path")];

  let altered = Trace::First.altered();
  fs::write(&first, &altered).expect("write the altered trace");
  let found = sha256(altered.as_bytes());
  let unpack = ["fetch", "--offline", "--from-snapshot", "nowhere"];
  for args in [&["fetch"][..], &["fetch", "--offline"], &["fetch", "--generate-missing"], &defer, &unpack] {
    let (passed, text) = itf_cache(root, &address, args);
    let fault = format!("[HASH_MISMATCH] `{}`", trace_path("first"));
    for part in [&fault, &found, &Trace::First.hash(), "1 local trace(s) differ from their manifests"] {
      assert!(!passed && text.contains(part), "{args:?} must name {part}: {text}");
    }
    assert!(fs::read_to_string(&first).is_ok_and(|now| now == altered), "{args:?} leaves the file as it was");
    assert!(!second.exists() && !output.exists(), "{args:?} writes nothing");
  }
  fs::write(&second, "{}").expect("write the altered trace");
  let (passed, text) = itf_cache(root, &address, &["fetch"]);
  assert!(!passed && text.matches("[HASH_MISMATCH]").count() == 2, "every altered trace is named: {text}");
  fs::remove_file(&second).expect("remove trace");

  fs::remove_file(&first).expect("remove trace");
  std::os::unix::fs::symlink(root.join("nowhere"), &first).expect("link the trace");
  let (passed, text) = itf_cache(root, &address, &["fetch"]);
  assert!(!passed && text.contains(&format!("read `{}`: ", trace_path("first"))), "{text}");
  assert!(first.is_symlink(), "a link without its target stays as it was");
  assert_eq!(*log.lock().expect("log"), Vec::<String>::new(), "no source is asked");

  fs::remove_file(&first).expect("remove the link");
  let (passed, text) = itf_cache(root, &address, &["fetch"]);
  assert!(passed && text.contains("ok (2 fetched, 0 already local)"), "{text}");
  assert_eq!(local_traces(root), Traces::from(Trace::ALL));
}

/// The job with the write keys takes the archive of another job, which ran npm and Quint. Only the
/// bytes that the manifests of its own checkout name get in, and no source is asked.
#[test]
fn a_given_snapshot_brings_only_what_the_manifests_name() {
  let dir = tempfile::tempdir().expect("create temp dir");
  let (root, old, out) = (dir.path().join("checkout"), dir.path().join("old"), dir.path().join("snapshot"));
  for dir in [&root, &old, &out] {
    fs::create_dir(dir).expect("create directory");
  }
  for root in [&root, &old] {
    write_manifest(root, &Trace::ALL.map(|trace| (trace.name(), trace.json())));
  }
  for trace in Trace::ALL {
    fs::write(old.join(trace_path(trace.name())), trace.json()).expect("write trace");
  }
  let log = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&log);
  let address = serve(move |request: &Received| {
    seen.lock().expect("log").push(request.path.clone());
    (404, Vec::new())
  });
  let at = out.to_str().expect("UTF-8 path");
  let (passed, text) = itf_cache(&old, &address, &["push", "--snapshot-out", at]);
  assert!(passed, "{text}");
  let archive = fs::read_dir(&out).expect("read directory").next().expect("one file").expect("read entry").path();
  let valid = fs::read(&archive).expect("read snapshot");

  let unpack = |path: &Path| {
    for trace in Trace::ALL {
      drop(fs::remove_file(root.join(trace_path(trace.name()))));
    }
    itf_cache(&root, &address, &["fetch", "--offline", "--from-snapshot", path.to_str().expect("UTF-8 path")])
  };
  for path in [&out, &archive] {
    let (passed, text) = unpack(path);
    assert!(passed && text.contains("ok (2 fetched, 0 already local)"), "{text}");
    assert_eq!(local_traces(&root), Traces::from(Trace::ALL));
  }

  // An archive that lacks a trace, and one with other bytes under the hash of the manifest.
  fs::write(&archive, snapshot(&Traces::from([Trace::First]))).expect("write snapshot");
  let (passed, text) = unpack(&out);
  let missing = format!("[MISSING_TRACE] `{}`", trace_path("second"));
  assert!(!passed && text.contains(&missing) && text.contains("1 of 2 trace(s) are missing"), "{text}");
  let mut tampered = tar::Builder::new(Vec::new());
  let mut header = tar::Header::new_gnu();
  header.set_size(2);
  tampered.append_data(&mut header, format!("{}.itf.json", Trace::First.hash()), &b"{}"[..]).expect("append member");
  let tampered = tampered.into_inner().expect("finish archive");
  fs::write(&archive, zstd::encode_all(tampered.as_slice(), 1).expect("compress")).expect("write snapshot");
  let (passed, text) = unpack(&out);
  assert!(!passed && text.contains("[HASH_MISMATCH]"), "{text}");
  assert!(!root.join(trace_path("first")).exists(), "the other bytes are not written");
  fs::write(&archive, "no archive").expect("write snapshot");
  let (passed, text) = unpack(&out);
  assert!(!passed && text.contains("[DAMAGED_OBJECT]"), "{text}");

  // Other files than the snapshot of these manifests. Their names do not get into the public log.
  fs::write(&archive, &valid).expect("write snapshot");
  let refused = |reason: &str| {
    let (passed, text) = unpack(&out);
    assert!(!passed && text.contains("[UNEXPECTED_SNAPSHOT]") && text.contains(reason), "{text}");
    assert!(!text.contains("stranger") && local_traces(&root).is_empty(), "{text}");
  };
  let stranger = out.join("stranger");
  fs::write(&stranger, &valid).expect("write file");
  refused("found 2 entries");
  fs::remove_file(&archive).expect("remove snapshot");
  refused("found another name");
  fs::rename(&stranger, dir.path().join("elsewhere")).expect("move file");
  refused("found 0 entries");
  std::os::unix::fs::symlink(dir.path().join("elsewhere"), &archive).expect("link the snapshot");
  refused("found no regular file");

  for more in [&["--offline", "--generate-missing"][..], &["--offline", "--defer-missing", "x"], &[]] {
    let (passed, text) = itf_cache(&root, &address, &[&["fetch", "--from-snapshot", at], more].concat());
    assert!(!passed && text.contains("`--from-snapshot` needs `--offline`"), "{text}");
  }
  assert_eq!(*log.lock().expect("log"), Vec::<String>::new(), "no source is asked");
}

/// Without its traces a checkout still keeps the form of the lockfile and the size of every trace
/// that is there.
#[test]
fn a_checkout_without_traces_still_keeps_the_size_cap() {
  let dir = tempfile::tempdir().expect("create temp dir");
  let root = dir.path();
  write_manifest(root, &Trace::ALL.map(|trace| (trace.name(), trace.json())));
  write_lock(root, &[]);
  let judge = |more: &[&str]| size_cap(root, more);
  let (passed, text) = judge(&["--no-base"]);
  assert!(passed && text.contains("2 trace(s) are not fetched, so their sizes were not checked"), "{text}");
  assert!(text.contains(&format!("warning[itf-cache-size-cap]: {}", trace_path("first"))), "{text}");
  // The lockfile would lose the row of a trace whose size nobody knows.
  let (passed, text) = judge(&["--write-lock"]);
  assert!(!passed && text.contains("run `xtask itf-cache fetch` before `--write-lock`"), "{text}");

  let over = "x".repeat(Trace::First.json().len() + 1);
  for (name, code) in [("second", "[UNLOCKED_TRACE]"), ("first", "[CEILING_EXCEEDED]")] {
    fs::write(root.join(trace_path(name)), &over).expect("write trace");
    let (passed, text) = judge(&["--no-base"]);
    assert!(!passed && text.contains(&format!("{code} {}:", trace_path(name))), "{text}");
    fs::remove_file(root.join(trace_path(name))).expect("remove trace");
  }
  fs::write(root.join(trace_path("first")), "{}").expect("write trace");
  let (passed, text) = judge(&["--no-base"]);
  assert!(!passed && text.contains(&format!("[STALE_ROW] {}:", trace_path("first"))), "{text}");
  fs::remove_file(root.join(trace_path("first"))).expect("remove trace");
  fs::write(root.join(LOCK), format!("{} {TRACE_CAP_BYTES}\n", trace_path("first"))).expect("write the lockfile");
  let (passed, text) = judge(&["--no-base"]);
  assert!(!passed && text.contains(&format!("[NEEDLESS_ROW] {}:", trace_path("first"))), "{text}");
}
