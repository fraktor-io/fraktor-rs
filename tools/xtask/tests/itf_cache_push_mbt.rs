// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/specs/boundary/itf_cache_push_boundary.qnt` on the real `xtask itf-cache push`
//! command (#4084).
//!
//! A local server holds every request of the command until the model answers it, so the model
//! chooses the order in which parallel uploads end. After each answer the replay waits until the
//! command has sent what follows or has ended, and compares the waiting requests, the objects in
//! the bucket, and the end of the command. A negative control gives the command one wrong answer,
//! and names the step, the action and the fields at which the replay stops.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  io::Read,
  path::Path,
  rc::Rc,
  sync::{Arc, Condvar, Mutex},
  thread::{self, JoinHandle},
};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use serde_json::{Map, Value};
use tempfile::TempDir;
use workflow_verify::xtask_cli;

#[path = "itf_cache/server.rs"]
#[expect(dead_code, reason = "a push never uses the read-only key")]
mod server;
use server::{serve, sha256, trace_path, write_manifest, Received};

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "this spec has neither strings nor counters, the other replays use their readers")]
mod itf_cache_replay;
use itf_cache_replay::{replay_cached_entry, ReplayMode};

const SPEC: &str = "specs/boundary/itf_cache_push_boundary.qnt";
const MAIN: &str = "itf_cache_push_boundary";
const SEED: &str = "0x4084";
const WALKS: usize = 6;
const WALK_STEPS: usize = 14;
/// The read-write key and its secret.
const WRITER: (&str, &str) = ("writer", "writer-secret");
const HEALTH: &str = "/minio/health/live";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 8] = [
  ("emptyBucketTest", 8),
  ("withoutSnapshotTest", 6),
  ("existingBlobTest", 5),
  ("repeatedPushTest", 11),
  ("refusedUploadTest", 13),
  ("refusedHeadTest", 5),
  ("refusedProbeTest", 2),
  ("refusedSnapshotTest", 6),
];

/// A wrong answer, under which the command does what one without the rule would do.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  /// It does not learn that the bucket has a blob, and uploads it again.
  ExistingUploaded,
  /// It does not learn that a blob was refused, and goes on to the snapshot.
  SnapshotAfterRefusal,
  /// It does not learn that the snapshot was refused, and succeeds.
  RefusalAccepted,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Object {
  First,
  Second,
  Snapshot,
}

const BLOBS: [Object; 2] = [Object::First, Object::Second];
/// The traces of the checkout. Two of them share one blob.
const TRACES: [(&str, Object); 3] = [("first", Object::First), ("second", Object::Second), ("twin", Object::First)];

impl Object {
  fn json(self) -> String {
    format!("{{\"vars\":[\"x\"],\"states\":[{{\"x\":\"{self:?}\"}}]}}\n")
  }

  /// The object of a path in the bucket.
  fn at(path: &str) -> Self {
    let key = path.strip_prefix("/fraktor-itf-cache/v1/").unwrap_or_else(|| panic!("unexpected request to `{path}`"));
    if key.starts_with("snapshots/quint-0.35.0/") {
      return Self::Snapshot;
    }
    let holds = |blob: &Self| key == format!("blobs/{}.itf.json.zst", sha256(blob.json().as_bytes()));
    BLOBS.into_iter().find(holds).unwrap_or_else(|| panic!("no trace has the object `{key}`"))
  }

  /// Whether `body` is this object: one compressed trace, or the archive of both.
  fn is_in(self, body: &[u8]) -> bool {
    let Ok(content) = zstd::decode_all(body) else { return false };
    if self != Self::Snapshot {
      return content == self.json().as_bytes();
    }
    let mut members = BTreeMap::new();
    for member in tar::Archive::new(content.as_slice()).entries().expect("read the archive") {
      let (mut member, mut json) = (member.expect("read a member"), String::new());
      member.read_to_string(&mut json).expect("read a trace");
      members.insert(member.path().expect("the path of a member").display().to_string(), json);
    }
    members == BTreeMap::from(BLOBS.map(|blob| (format!("{}.itf.json", sha256(blob.json().as_bytes())), blob.json())))
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(try_from = "Constructor")]
enum Request {
  Probe,
  Head(Object),
  Put(Object),
}

/// A constructor of the model with its argument.
#[derive(Deserialize)]
struct Constructor {
  tag:   String,
  value: Value,
}

impl TryFrom<Constructor> for Request {
  type Error = String;

  fn try_from(Constructor { tag, value }: Constructor) -> std::result::Result<Self, String> {
    let object = || serde_json::from_value(value).map_err(|err| format!("read the object of `{tag}`: {err}"));
    match tag.as_str() {
      | "Probe" => Ok(Self::Probe),
      | "Head" => object().map(Self::Head),
      | "Put" => object().map(Self::Put),
      | other => Err(format!("unknown request `{other}`")),
    }
  }
}

impl Request {
  fn of(received: &Received) -> Self {
    match (received.method.as_str(), received.path.as_str()) {
      | ("GET", HEALTH) => Self::Probe,
      | ("HEAD", path) => Self::Head(Object::at(path)),
      | ("PUT", path) => Self::Put(Object::at(path)),
      | (method, path) => panic!("unexpected request `{method} {path}`"),
    }
  }

  /// Whether the request has the signature and the content that it needs.
  fn is_valid(self, received: &Received) -> bool {
    match self {
      | Self::Probe => true,
      | Self::Head(_) => received.is_signed_by(WRITER),
      | Self::Put(object) => received.is_signed_by(WRITER) && object.is_in(&received.body),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  Running,
  Published,
  Failed,
}

/// Reads a set, which a cached trace wraps in `#set`, in ascending order.
fn set<'de, D: Deserializer<'de>, T: DeserializeOwned + Ord>(from: D) -> std::result::Result<Vec<T>, D::Error> {
  let value = Value::deserialize(from)?;
  let items = value.get("#set").unwrap_or(&value).clone();
  serde_json::from_value(items).map(|items: BTreeSet<T>| items.into_iter().collect()).map_err(serde::de::Error::custom)
}

/// What the user and the server see. The model state also holds what a push began with and has
/// sent.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  /// The command may not send a request twice at a time, so this is a list and no set.
  #[serde(deserialize_with = "set")]
  waiting: Vec<Request>,
  #[serde(deserialize_with = "set")]
  bucket:  Vec<Object>,
  outcome: Outcome,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  seen: Seen,
}

impl View {
  fn fields(&self) -> [(&'static str, String); 3] {
    let Seen { waiting, bucket, outcome } = &self.seen;
    [("waiting", format!("{waiting:?}")), ("bucket", format!("{bucket:?}")), ("outcome", format!("{outcome:?}"))]
  }
}

#[derive(Deserialize)]
struct Begin {
  #[serde(deserialize_with = "set")]
  bucket:   Vec<Object>,
  snapshot: bool,
}

#[derive(Deserialize)]
struct Repeat {
  snapshot: bool,
}

#[derive(Deserialize)]
struct Answer {
  request: Request,
  refuse:  bool,
}

enum Call {
  Begin(Begin),
  Repeat(Repeat),
  Answer(Answer),
}

impl Call {
  fn of(action: &str, arguments: Map<String, Value>) -> std::result::Result<Self, String> {
    let arguments = Value::Object(arguments);
    let call = match action {
      | "Begin" => serde_json::from_value(arguments).map(Self::Begin),
      | "Repeat" => serde_json::from_value(arguments).map(Self::Repeat),
      | "Answer" => serde_json::from_value(arguments).map(Self::Answer),
      | other => return Err(format!("unknown action `{other}`")),
    };
    call.map_err(|err| format!("read the arguments of `{action}`: {err}"))
  }
}

/// What the server and the command share with the replay.
#[derive(Default)]
struct Desk {
  /// The requests without an answer, and whether each is valid.
  waiting: Vec<(Request, bool)>,
  answers: BTreeMap<Request, u16>,
  /// Whether the last command passed, and its output. `None` while it runs.
  end:     Option<(bool, String)>,
  /// The replay is over. Everything is refused, so that the command ends.
  closed:  bool,
}

#[derive(Default)]
struct Office {
  desk:    Mutex<Desk>,
  changed: Condvar,
}

impl Office {
  fn with<R>(&self, edit: impl FnOnce(&mut Desk) -> R) -> R {
    let result = edit(&mut self.desk.lock().expect("desk"));
    self.changed.notify_all();
    result
  }

  /// Waits until `is_ready`. There is no time limit: a running command always has a request open or
  /// sends one, and `curl` gives up on a request that gets no answer.
  fn wait_until<R>(&self, is_ready: impl Fn(&Desk) -> bool, take: impl FnOnce(&mut Desk) -> R) -> R {
    let desk = self.desk.lock().expect("desk");
    take(&mut self.changed.wait_while(desk, |desk| !is_ready(desk)).expect("desk"))
  }

  /// Holds a request until it has its answer.
  fn respond(&self, received: &Received) -> u16 {
    let request = Request::of(received);
    let is_valid = request.is_valid(received);
    self.with(|desk| desk.waiting.push((request, is_valid)));
    self.wait_until(
      |desk| desk.closed || desk.answers.contains_key(&request),
      |desk| desk.answers.remove(&request).unwrap_or(403),
    )
  }
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  fault:    Option<Fault>,
  checkout: TempDir,
  office:   Arc<Office>,
  address:  String,
  command:  Option<JoinHandle<()>>,
  bucket:   BTreeSet<Object>,
  log:      Log,
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    let checkout = TempDir::new().expect("create a checkout");
    write_manifest(checkout.path(), &TRACES.map(|(name, blob)| (name, blob.json())));
    for (name, blob) in TRACES {
      fs::write(checkout.path().join(trace_path(name)), blob.json()).expect("write a trace");
    }
    let office = Arc::new(Office::default());
    let served = Arc::clone(&office);
    let address = serve(move |received| (served.respond(received), Vec::new()));
    Self { fault, checkout, office, address, command: None, bucket: BTreeSet::new(), log: Rc::clone(log) }
  }

  /// Starts `xtask itf-cache push` and waits for its first request.
  fn push(&mut self, snapshot: bool) {
    self.office.with(|desk| desk.end = None);
    let mut command = xtask_cli();
    command.args(["itf-cache", "push", "--root"]).arg(self.checkout.path());
    if snapshot {
      command.arg("--snapshot");
    }
    command
      .env_remove("ITF_CACHE_S3_BUCKET")
      .env_remove("ITF_CACHE_S3_REGION")
      .env("NO_PROXY", "127.0.0.1")
      // A request to any other host arrives at the local server too, which knows no such request.
      .env("https_proxy", format!("http://{}", self.address))
      .env("ITF_CACHE_S3_ENDPOINT", format!("http://{}", self.address))
      .env("ITF_CACHE_S3_RW_ACCESS_KEY_ID", WRITER.0)
      .env("ITF_CACHE_S3_RW_SECRET_ACCESS_KEY", WRITER.1);
    let office = Arc::clone(&self.office);
    self.command = Some(thread::spawn(move || {
      let output = command.output().expect("run xtask");
      let text = String::from_utf8_lossy(&[output.stdout, output.stderr].concat()).into_owned();
      office.with(|desk| desk.end = Some((output.status.success(), text)));
    }));
    self.rest(1);
  }

  /// Waits until the command has sent `count` requests that have no answer yet, or has ended.
  fn rest(&self, count: usize) {
    self.office.wait_until(|desk| desk.end.is_some() || desk.waiting.len() >= count, |_| ());
  }

  /// The status that the server gives to a valid request.
  fn status(&self, request: Request, refuse: bool) -> u16 {
    match (request, self.fault) {
      | (Request::Put(Object::Snapshot), Some(Fault::RefusalAccepted)) => 200,
      | (Request::Put(Object::First | Object::Second), Some(Fault::SnapshotAfterRefusal)) => 200,
      | _ if refuse => 403,
      | (Request::Head(Object::First | Object::Second), Some(Fault::ExistingUploaded)) => 404,
      | (Request::Head(object), _) if !self.bucket.contains(&object) => 404,
      | _ => 200,
    }
  }

  fn answer(&mut self, request: Request, refuse: bool) {
    let position = self.office.with(|desk| desk.waiting.iter().position(|(waiting, _)| *waiting == request));
    let position = position.unwrap_or_else(|| panic!("the command has not sent {request:?}"));
    let (is_valid, open) = self.office.with(|desk| (desk.waiting.remove(position).1, desk.waiting.len()));
    let status = if is_valid { self.status(request, refuse) } else { 403 };
    if let (Request::Put(object), true) = (request, is_valid && !refuse) {
      self.bucket.insert(object);
    }
    self.office.with(|desk| desk.answers.insert(request, status));
    // A blob that is done stays silent while the other one is on its way.
    let next = match (request, status) {
      | (Request::Probe, 200) => BLOBS.len(),
      | (Request::Head(_), 404) => 1,
      | _ => usize::from(open == 0),
    };
    self.rest(open + next);
  }

  fn view(&self) -> View {
    let (mut waiting, outcome) = self.office.with(|desk| {
      let outcome = match &desk.end {
        | None => Outcome::Running,
        | Some((true, _)) => Outcome::Published,
        | Some((false, text)) if text.contains("status 403") => Outcome::Failed,
        | Some((false, text)) => panic!("the push failed without a refusal: {text}"),
      };
      (desk.waiting.iter().map(|(request, _)| *request).collect::<Vec<_>>(), outcome)
    });
    waiting.sort_unstable();
    View { seen: Seen { waiting, bucket: self.bucket.iter().copied().collect(), outcome } }
  }

  fn call(&mut self, action: &str, arguments: Map<String, Value>) -> std::result::Result<View, String> {
    match Call::of(action, arguments)? {
      | Call::Begin(Begin { bucket, snapshot }) => {
        self.close();
        *self = Self::new(self.fault, &self.log);
        self.bucket = bucket.into_iter().collect();
        self.push(snapshot);
      },
      | Call::Repeat(Repeat { snapshot }) => self.push(snapshot),
      | Call::Answer(Answer { request, refuse }) => self.answer(request, refuse),
    }
    let view = self.view();
    self.log.borrow_mut().push((action.to_owned(), view.clone()));
    Ok(view)
  }

  /// Ends the command, wherever the walk left it.
  fn close(&mut self) {
    self.office.with(|desk| desk.closed = true);
    if let Some(command) = self.command.take() {
      command.join().expect("the command has ended");
    }
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    self.close();
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let mut arguments = Map::new();
    for name in ["bucket", "snapshot", "request", "refuse"] {
      if let Some(value) = step.nondet_picks.get(name) {
        arguments.insert(name.to_owned(), Value::deserialize(value.clone()).expect("read an argument"));
      }
    }
    self.call(&step.action_taken, arguments).unwrap_or_else(|err| panic!("{err}"));
    Ok(())
  }
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (std::result::Result<(), String>, Vec<(String, View)>) {
  let log = Log::default();
  let mut driver = Replay::new(fault, &log);
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = match (ReplayMode::from_env().expect("read the replay mode"), name) {
    | (ReplayMode::Cache, _) => {
      let directory = Path::new(env!("CARGO_MANIFEST_DIR"));
      replay_cached_entry(directory, &format!("{MAIN}/{name}"), |action, fields| driver.call(action, fields.clone()))
    },
    | (ReplayMode::Live, "init") => {
      let gen_config = RunConfig {
        spec,
        main,
        init: Some("init".into()),
        step: Some("step".into()),
        max_samples: Some(WALKS),
        max_steps: Some(WALK_STEPS),
        seed,
      };
      run_test(driver, Config { test_name, gen_config }).map_err(|err| format!("{err:#}"))
    },
    | (ReplayMode::Live, _) => {
      let gen_config = TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed };
      run_test(driver, Config { test_name, gen_config }).map_err(|err| format!("{err:#}"))
    },
  };
  let log = log.borrow().clone();
  (result, log)
}

/// Where a replay stops: the step, the action, and each field as `(name, model, command)`.
#[derive(Debug, Eq, PartialEq)]
struct Divergence {
  step:   usize,
  action: String,
  fields: Vec<(&'static str, String, String)>,
}

fn divergence(run: &str, fault: Fault) -> Divergence {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a command without the rule must not match the model");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{fault:?} on {run}: {error}");
  let step = log.len() - 1;
  let pairs = wanted[step].1.fields().into_iter().zip(log[step].1.fields());
  let differing = pairs.filter(|((_, model), (_, command))| model != command);
  Divergence {
    step,
    action: log[step].0.clone(),
    fields: differing.map(|((name, model), (_, command))| (name, model, command)).collect(),
  }
}

fn answer_diverges(step: usize, fields: &[(&'static str, &str, &str)]) -> Divergence {
  let fields = fields.iter().map(|(name, model, command)| (*name, (*model).to_owned(), (*command).to_owned()));
  Divergence { step, action: "Answer".to_owned(), fields: fields.collect() }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
  }
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err}"));
  assert_eq!(log.len(), WALKS * (WALK_STEPS + 1));
  for action in ["Begin", "Repeat", "Answer"] {
    assert!(log.iter().any(|(taken, _)| taken == action), "the walks never take {action}");
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn upload_an_existing_blob_diverges() {
  let fields = [("waiting", "[]", "[Put(First)]"), ("outcome", "Published", "Running")];
  assert_eq!(divergence("existingBlobTest", Fault::ExistingUploaded), answer_diverges(4, &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn publish_the_snapshot_after_a_refused_blob_diverges() {
  let fields = [("waiting", "[]", "[Head(Snapshot)]"), ("outcome", "Failed", "Running")];
  assert_eq!(divergence("refusedUploadTest", Fault::SnapshotAfterRefusal), answer_diverges(5, &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn succeed_after_a_refused_snapshot_diverges() {
  let fields = [("outcome", "Failed", "Published")];
  assert_eq!(divergence("refusedSnapshotTest", Fault::RefusalAccepted), answer_diverges(5, &fields));
}
