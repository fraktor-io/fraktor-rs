// SPDX-License-Identifier: Apache-2.0
//! Replays `tools/xtask/specs/boundary/itf_cache_fetch_boundary.qnt` on `xtask itf-cache fetch`.
//!
//! `Begin` runs the real command against a local server that offers what the model says. The server
//! notes each request together with the traces that are local when it arrives. Every later step
//! takes the next part of what happened: one source that was asked, or the end of the command, once
//! every request has had its step. A
//! command that asks another source, asks again, or ends early therefore differs at that step.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet, VecDeque},
  fs,
  path::Path,
  rc::Rc,
  sync::{Arc, Mutex},
};

use itf_cache_domain::{advance, source_verdict, SourceFacts, SourceVerdict};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use workflow_verify::xtask_cli;

#[path = "itf_cache/server.rs"]
mod server;
use server::{serve, sha256, trace_path, write_manifest, Received, READER};

const SPEC: &str = "specs/boundary/itf_cache_fetch_boundary.qnt";
const MAIN: &str = "itf_cache_fetch_boundary";
const SEED: &str = "0x4084";
const HEALTH: &str = "/minio/health/live";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 9] = [
  ("alreadyLocalTest", 2),
  ("offlineTest", 2),
  ("fullBucketTest", 4),
  ("partialBucketTest", 5),
  ("sickBucketTest", 4),
  ("refusingBucketTest", 5),
  ("noBucketTest", 3),
  ("exhaustedTest", 5),
  ("noSourceTest", 2),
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

  fn json(self) -> String {
    format!("{{\"vars\":[\"x\"],\"states\":[{{\"x\":\"{}\"}}]}}\n", self.name())
  }

  fn hash(self) -> String {
    sha256(self.json().as_bytes())
  }
}

type Traces = BTreeSet<Trace>;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Request {
  Probe,
  Bucket,
  Mirror,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum BucketKind {
  NoBucket,
  Sick,
  Refusing,
  Serving(Traces),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum MirrorKind {
  NoMirror,
  NoSnapshot,
  Snapshot(Traces),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  Running,
  Complete,
  Missing,
}

#[derive(Clone, Debug, Deserialize)]
struct World {
  before:  Traces,
  offline: bool,
  bucket:  BucketKind,
  mirror:  MirrorKind,
}

/// What the user and the servers see. The model state also holds the world.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  local:   Traces,
  asked:   Vec<Request>,
  outcome: Outcome,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  seen: Seen,
}

/// A rule that the command under test does not have.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  MirrorSkipped,
  MissingAccepted,
  OfflineIgnored,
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
    objects.insert("/mirror".to_owned(), snapshot(traces));
  }
  objects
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
      | "/mirror" => Request::Mirror,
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

/// Runs `xtask itf-cache fetch` in `world` and returns its view after each source and at its end.
fn fetch(world: &World, fault: Option<Fault>) -> VecDeque<View> {
  let dir = tempfile::tempdir().expect("create temp dir");
  let root = dir.path().to_owned();
  write_manifest(&root, &Trace::ALL.map(|trace| (trace.name(), trace.json())));
  for trace in &world.before {
    fs::write(root.join(trace_path(trace.name())), trace.json()).expect("write trace");
  }
  let arrivals = Arrivals::default();
  let (seen, checkout, objects) = (Arc::clone(&arrivals), root.clone(), objects(world));
  let is_sick = matches!(world.bucket, BucketKind::Sick);
  let address = serve(move |request: &Received| {
    let mut seen = seen.lock().expect("arrivals");
    seen.push((request.path.clone(), local_traces(&checkout)));
    match request.path.as_str() {
      | HEALTH => (if is_sick { 503 } else { 200 }, Vec::new()),
      | path if path != "/mirror" && !request.is_signed_by(READER) => (403, Vec::new()),
      | path => objects.get(path).map_or((404, Vec::new()), |body| (200, body.clone())),
    }
  });

  let has_bucket = !matches!(world.bucket, BucketKind::NoBucket);
  let has_mirror = !matches!(world.mirror, MirrorKind::NoMirror) && fault != Some(Fault::MirrorSkipped);
  let url = |is_there: bool, path: &str| if is_there { format!("http://{address}{path}") } else { String::new() };
  let secret = if matches!(world.bucket, BucketKind::Refusing) { "another-secret" } else { READER.1 };
  let mut command = xtask_cli();
  // An empty option turns the mirror off. An empty variable would mean the default mirror.
  let mirror_url = url(has_mirror, "/mirror");
  command.args(["itf-cache", "fetch", "--mirror-url", &mirror_url, "--root"]).arg(&root);
  let offline = world.offline && fault != Some(Fault::OfflineIgnored);
  if offline {
    command.arg("--offline");
  }
  let output = command
    .env_remove("ITF_CACHE_S3_BUCKET")
    .env_remove("ITF_CACHE_S3_REGION")
    .env("NO_PROXY", "127.0.0.1")
    // A request to any other host arrives at the local server too, where no step of the model fits it.
    .env("https_proxy", format!("http://{address}"))
    .env("ITF_CACHE_S3_ENDPOINT", url(has_bucket, ""))
    .env("ITF_CACHE_S3_ACCESS_KEY_ID", READER.0)
    .env("ITF_CACHE_S3_SECRET_ACCESS_KEY", secret)
    .output()
    .expect("run xtask");
  let text = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.success(), !text.contains("trace(s) are missing: "), "{text}");

  let rounds = rounds(&arrivals.lock().expect("arrivals"));
  // What a source stored is local when the next one is asked, or at the end.
  let stored = rounds.iter().skip(1).map(|(_, local)| local.clone()).chain([local_traces(&root)]);
  let mut view = View { seen: Seen { local: world.before.clone(), asked: Vec::new(), outcome: Outcome::Running } };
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
  };
  let end = if output.status.success() { SourceVerdict::NoOp } else { SourceVerdict::FailMissing };
  assert_eq!(verdicts(facts, &views), [asked_sources(&views), vec![end]].concat(), "{text}");
  let passed = output.status.success() || fault == Some(Fault::MissingAccepted);
  view.seen.outcome = if passed { Outcome::Complete } else { Outcome::Missing };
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
      | "AskProbe" | "AskBucket" | "AskMirror" | "Finish" => {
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

const WALKS: usize = 4;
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
  for action in ["Begin", "AskProbe", "AskBucket", "AskMirror", "Finish"] {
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
}

#[test]
fn accept_a_missing_trace_after_every_source_diverges() {
  let (step, action, wanted, got) = divergence("exhaustedTest", Fault::MissingAccepted);
  assert_eq!((step, action.as_str()), (4, "Finish"));
  assert_eq!((wanted.outcome, got.outcome), (Outcome::Missing, Outcome::Complete));
}

#[test]
fn ask_a_source_offline_diverges() {
  let (step, action, wanted, got) = divergence("offlineTest", Fault::OfflineIgnored);
  assert_eq!((step, action.as_str()), (1, "Finish"));
  assert_eq!((wanted.asked.as_slice(), got.asked.as_slice()), (&[][..], &[Request::Probe][..]));
}
