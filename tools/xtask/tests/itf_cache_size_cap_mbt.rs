// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/specs/boundary/itf_cache_size_cap_boundary.qnt` on the real
//! `xtask itf-cache size-cap` command (#4084).
//!
//! Each walk has its own Git repository. The steps change its traces and its lockfile, run the
//! command, and commit a tree that it passed to `main`. What is compared are the files of the work
//! tree and the faults that the command prints. A negative control hides one fault from the
//! command and names the step, the action and the fields at which the replay stops.

use std::{cell::RefCell, collections::BTreeMap, fs, path::Path, process::Command, rc::Rc};

use itf_cache_domain::TRACE_CAP_BYTES;
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use serde_json::{Map, Value};
use tempfile::TempDir;
use workflow_verify::xtask_cli;

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "this spec has neither strings nor counters, the other replays use their readers")]
mod itf_cache_replay;
use itf_cache_replay::{replay_cached_entry, ReplayMode};

const SPEC: &str = "specs/boundary/itf_cache_size_cap_boundary.qnt";
const MAIN: &str = "itf_cache_size_cap_boundary";
const SEED: &str = "0x4084";
const WALKS: usize = 6;
const WALK_STEPS: usize = 12;
const LOCK: &str = "docs/verification/itf-cache-size-cap.lock";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 7] = [
  ("newRowTest", 9),
  ("raisedCeilingTest", 5),
  ("staleRowTest", 13),
  ("loweredCeilingTest", 9),
  ("firstLockTest", 9),
  ("removedLockTest", 10),
  ("twoFaultsTest", 5),
];

/// A rule that the command under test does not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// A row that `main` does not have is taken.
  NewRowAccepted,
  /// A ceiling above the one of `main` is taken.
  RaisedCeilingAccepted,
  /// A row whose trace is gone or within the cap may stay.
  StaleRowRetained,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Trace {
  First,
  Second,
}

impl Trace {
  const ALL: [Self; 2] = [Self::First, Self::Second];

  const fn path(self) -> &'static str {
    match self {
      | Self::First => "itf-cache/traces/demo/first.itf.json",
      | Self::Second => "itf-cache/traces/demo/second.itf.json",
    }
  }
}

/// The size of a trace or the ceiling of its row, in ascending order.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Level {
  Absent,
  AtCap,
  OneOver,
  TwoOver,
}

impl Level {
  const fn bytes(self) -> Option<u64> {
    match self {
      | Self::Absent => None,
      | Self::AtCap => Some(TRACE_CAP_BYTES),
      | Self::OneOver => Some(TRACE_CAP_BYTES + 1),
      | Self::TwoOver => Some(TRACE_CAP_BYTES + 2),
    }
  }

  fn of(bytes: Option<u64>) -> Self {
    let levels = [Self::Absent, Self::AtCap, Self::OneOver, Self::TwoOver];
    levels.into_iter().find(|level| level.bytes() == bytes).unwrap_or_else(|| panic!("no level has {bytes:?} bytes"))
  }

  fn is_above_cap(self) -> bool {
    self > Self::AtCap
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Levels {
  first:  Level,
  second: Level,
}

impl Levels {
  fn of(level: impl Fn(Trace) -> Level) -> Self {
    Self { first: level(Trace::First), second: level(Trace::Second) }
  }

  const fn at(&self, trace: Trace) -> Level {
    match trace {
      | Trace::First => self.first,
      | Trace::Second => self.second,
    }
  }

  fn with(self, trace: Trace, level: Level) -> Self {
    Self::of(|other| if other == trace { level } else { self.at(other) })
  }

  /// The levels above the cap. These are the rows that traces of these sizes need.
  fn above_cap(self) -> Self {
    Self::of(|trace| if self.at(trace).is_above_cap() { self.at(trace) } else { Level::Absent })
  }
}

const NOTHING: Levels = Levels { first: Level::Absent, second: Level::Absent };

/// The files of a commit or of the work tree. `lock` is `None` without a lockfile.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Tree {
  traces: Levels,
  #[serde(deserialize_with = "lock")]
  lock:   Option<Levels>,
}

impl Tree {
  fn rows(&self) -> Levels {
    self.lock.unwrap_or(NOTHING)
  }

  /// The ceilings that this tree allows as `main`.
  fn allowed(&self) -> Levels {
    self.lock.unwrap_or(self.traces.above_cap())
  }
}

/// A constructor, with its argument when it has one.
#[derive(Deserialize)]
struct Constructor {
  tag:   String,
  value: Value,
}

fn lock<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<Option<Levels>, D::Error> {
  let Constructor { tag, value } = Constructor::deserialize(from)?;
  if tag == "NoLock" {
    return Ok(None);
  }
  serde_json::from_value(value).map(Some).map_err(serde::de::Error::custom)
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum SizeFault {
  Fitting,
  UnlockedTrace,
  CeilingExceeded,
  StaleRow,
  NeedlessRow,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum RatchetFault {
  Held,
  RowAdded,
  CeilingRaised,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Report {
  size:    SizeFault,
  ratchet: RatchetFault,
}

const CLEAN: Report = Report { size: SizeFault::Fitting, ratchet: RatchetFault::Held };

impl Report {
  /// Notes the code of one printed fault.
  fn note(&mut self, code: &str) {
    match code {
      | "UNLOCKED_TRACE" => self.size = SizeFault::UnlockedTrace,
      | "CEILING_EXCEEDED" => self.size = SizeFault::CeilingExceeded,
      | "STALE_ROW" => self.size = SizeFault::StaleRow,
      | "NEEDLESS_ROW" => self.size = SizeFault::NeedlessRow,
      | "ROW_ADDED" => self.ratchet = RatchetFault::RowAdded,
      | "CEILING_RAISED" => self.ratchet = RatchetFault::CeilingRaised,
      | other => panic!("the model does not know the fault `{other}`"),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Idle,
  Accepted,
  Refused,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Seen {
  answer: Answer,
  first:  Report,
  second: Report,
}

const UNJUDGED: Seen = Seen { answer: Answer::Idle, first: CLEAN, second: CLEAN };

/// What a caller can see. The model state also holds `main` and what it allowed at the beginning.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  work: Tree,
  seen: Seen,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct View {
  seen: Observed,
}

impl View {
  fn fields(&self) -> BTreeMap<&'static str, String> {
    let Observed { work, seen } = self.seen;
    BTreeMap::from([
      ("traces", format!("{:?}", work.traces)),
      ("lock", format!("{:?}", work.lock)),
      ("answer", format!("{:?}", seen.answer)),
      ("first.size", format!("{:?}", seen.first.size)),
      ("first.ratchet", format!("{:?}", seen.first.ratchet)),
      ("second.size", format!("{:?}", seen.second.size)),
      ("second.ratchet", format!("{:?}", seen.second.ratchet)),
    ])
  }
}

enum Call {
  Begin { traces: Levels, locked: bool },
  Resize { trace: Trace, level: Level },
  EditRow { trace: Trace, level: Level },
  RemoveLock,
  WriteLock,
  RunGate,
  Merge,
}

impl Call {
  /// `argument` reads an argument of the action.
  fn of(
    action: &str,
    argument: impl Fn(&str) -> std::result::Result<Value, String>,
  ) -> std::result::Result<Self, String> {
    fn read<T: DeserializeOwned>(value: Value) -> std::result::Result<T, String> {
      serde_json::from_value(value).map_err(|err| format!("read an argument: {err}"))
    }
    Ok(match action {
      | "Begin" => Self::Begin {
        traces: Levels { first: read(argument("first")?)?, second: read(argument("second")?)? },
        locked: read(argument("locked")?)?,
      },
      | "Resize" => Self::Resize { trace: read(argument("trace")?)?, level: read(argument("level")?)? },
      | "EditRow" => Self::EditRow { trace: read(argument("trace")?)?, level: read(argument("level")?)? },
      | "RemoveLock" => Self::RemoveLock,
      | "WriteLock" => Self::WriteLock,
      | "RunGate" => Self::RunGate,
      | "Merge" => Self::Merge,
      | other => return Err(format!("unknown action `{other}`")),
    })
  }
}

/// The Git repository of one walk. Its branch is `main`, which is also the base of the command.
struct Repo {
  dir: TempDir,
}

impl Repo {
  fn new() -> Self {
    let repo = Self { dir: TempDir::new().expect("create a repository") };
    for path in [Trace::First.path(), LOCK] {
      let file = repo.root().join(path);
      fs::create_dir_all(file.parent().expect("a parent directory")).expect("create a directory");
    }
    repo.git(&["init", "-q", "-b", "main"]);
    repo
  }

  fn root(&self) -> &Path {
    self.dir.path()
  }

  fn git(&self, args: &[&str]) -> String {
    let identity = ["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"];
    let output = Command::new("git").arg("-C").arg(self.root()).args(identity).args(args).output().expect("run git");
    assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).expect("UTF-8 from git").trim().to_owned()
  }

  /// Writes a sparse trace. The command reads only its size.
  fn put_trace(&self, trace: Trace, level: Level) {
    let path = self.root().join(trace.path());
    match level.bytes() {
      | Some(bytes) => fs::File::create(path).and_then(|file| file.set_len(bytes)).expect("write a trace"),
      | None if path.exists() => fs::remove_file(path).expect("delete a trace"),
      | None => {},
    }
  }

  fn put_lock(&self, lock: Option<Levels>) {
    let path = self.root().join(LOCK);
    let Some(rows) = lock else {
      if path.exists() {
        fs::remove_file(path).expect("delete the lockfile");
      }
      return;
    };
    let row = |trace: Trace| rows.at(trace).bytes().map(|bytes| format!("{} {bytes}\n", trace.path()));
    fs::write(path, format!("# rows\n{}", Trace::ALL.into_iter().filter_map(row).collect::<String>()))
      .expect("write the lockfile");
  }

  /// What the work tree holds.
  fn tree(&self) -> Tree {
    let length = |trace: Trace| fs::metadata(self.root().join(trace.path())).ok().map(|file| file.len());
    let lock = fs::read_to_string(self.root().join(LOCK)).ok().map(|text| {
      let rows: BTreeMap<&str, u64> = text
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| line.split_once(' ').expect("a path and a ceiling"))
        .map(|(path, ceiling)| (path, ceiling.parse().expect("a number of bytes")))
        .collect();
      Levels::of(|trace| Level::of(rows.get(trace.path()).copied()))
    });
    Tree { traces: Levels::of(|trace| Level::of(length(trace))), lock }
  }

  fn commit(&self, path: &str) {
    self.git(&["add", "-A", path]);
    self.git(&["commit", "-q", "--allow-empty", "-m", "change"]);
  }

  /// A commit that is `main` with the rows `rows`. The work tree and `main` stay as they are.
  fn commit_with_rows(&self, rows: Levels) -> String {
    let lock = self.tree().lock;
    self.put_lock(Some(rows));
    self.commit(LOCK);
    let commit = self.git(&["rev-parse", "HEAD"]);
    self.git(&["reset", "-q", "HEAD~1"]);
    self.put_lock(lock);
    commit
  }

  /// Runs `xtask itf-cache size-cap` and returns whether it passed, with its stderr.
  fn size_cap(&self, args: &[&str]) -> (bool, String) {
    let output = xtask_cli()
      .args(["itf-cache", "size-cap", "--root"])
      .arg(self.root())
      .args(args)
      .env_remove("MBT_BASE_SHA")
      .env_remove("GITHUB_EVENT_NAME")
      .env("GITHUB_ACTIONS", "true")
      .output()
      .expect("run xtask");
    (output.status.success(), String::from_utf8_lossy(&output.stderr).into_owned())
  }

  /// Runs the gate and reads its answer and its faults.
  fn gate(&self, args: &[&str]) -> Seen {
    let (passed, stderr) = self.size_cap(args);
    let mut seen = Seen { answer: if passed { Answer::Accepted } else { Answer::Refused }, ..UNJUDGED };
    let mut count = 0;
    for line in stderr.lines() {
      let Some((code, rest)) = line.strip_prefix('[').and_then(|line| line.split_once("] ")) else { continue };
      let path = rest.split_once(':').map_or(rest, |(path, _)| path);
      let trace = Trace::ALL.into_iter().find(|trace| trace.path() == path);
      match trace.unwrap_or_else(|| panic!("a fault of another path: {line}")) {
        | Trace::First => seen.first.note(code),
        | Trace::Second => seen.second.note(code),
      }
      count += 1;
    }
    assert!(passed || stderr.contains(&format!("itf-cache size-cap: {count} fault(s)")), "{stderr}");
    seen
  }
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  fault: Option<Fault>,
  repo:  Repo,
  main:  Tree,
  seen:  Seen,
  log:   Log,
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    let main = Tree { traces: NOTHING, lock: None };
    Self { fault, repo: Repo::new(), main, seen: UNJUDGED, log: Rc::clone(log) }
  }

  fn view(&self) -> View {
    View { seen: Observed { work: self.repo.tree(), seen: self.seen } }
  }

  fn call(&mut self, action: &str, call: &Call) -> View {
    self.seen = UNJUDGED;
    match *call {
      | Call::Begin { traces, locked } => {
        self.repo = Repo::new();
        for trace in Trace::ALL {
          self.repo.put_trace(trace, traces.at(trace));
        }
        self.repo.put_lock(locked.then(|| traces.above_cap()));
        self.merge();
      },
      | Call::Resize { trace, level } => self.repo.put_trace(trace, level),
      | Call::EditRow { trace, level } => self.repo.put_lock(Some(self.repo.tree().rows().with(trace, level))),
      | Call::RemoveLock => self.repo.put_lock(None),
      | Call::WriteLock => {
        let (written, stderr) = self.repo.size_cap(&["--write-lock"]);
        assert!(written, "{stderr}");
      },
      | Call::RunGate => self.seen = self.run_gate(),
      | Call::Merge => self.merge(),
    }
    let view = self.view();
    self.log.borrow_mut().push((action.to_owned(), view));
    view
  }

  fn merge(&mut self) {
    self.repo.commit(".");
    self.main = self.repo.tree();
  }

  /// Runs the gate on inputs in which it cannot see what the missing rule would report.
  fn run_gate(&self) -> Seen {
    let work = self.repo.tree();
    let (rows, allowed) = (work.rows(), self.main.allowed());
    let gate_with = |base: Levels| self.repo.gate(&["--base", &self.repo.commit_with_rows(base)]);
    match self.fault {
      | None => self.repo.gate(&[]),
      | Some(Fault::NewRowAccepted) => gate_with(Levels::of(|trace| match allowed.at(trace) {
        | Level::Absent => rows.at(trace),
        | ceiling => ceiling,
      })),
      | Some(Fault::RaisedCeilingAccepted) => gate_with(Levels::of(|trace| match allowed.at(trace) {
        | Level::Absent => Level::Absent,
        | ceiling => ceiling.max(rows.at(trace)),
      })),
      | Some(Fault::StaleRowRetained) => {
        let is_stale = |trace| rows.at(trace).is_above_cap() && !work.traces.at(trace).is_above_cap();
        self.repo.put_lock(Some(Levels::of(|trace| if is_stale(trace) { Level::Absent } else { rows.at(trace) })));
        let seen = self.repo.gate(&[]);
        self.repo.put_lock(work.lock);
        seen
      },
    }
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
    let call = Call::of(&step.action_taken, |name| {
      let value = step.nondet_picks.get(name).cloned().ok_or_else(|| format!("no argument `{name}`"))?;
      Value::deserialize(value).map_err(|err| format!("{name}: {err}"))
    });
    self.call(&step.action_taken, &call.unwrap_or_else(|err| panic!("{}: {err}", step.action_taken)));
    Ok(())
  }
}

fn call_json(replay: &mut Replay, action: &str, fields: &Map<String, Value>) -> std::result::Result<View, String> {
  let call = Call::of(action, |name| fields.get(name).cloned().ok_or_else(|| format!("no argument `{name}`")))?;
  Ok(replay.call(action, &call))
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
      replay_cached_entry(directory, &format!("{MAIN}/{name}"), |action, fields| call_json(&mut driver, action, fields))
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
#[derive(Debug, PartialEq, Eq)]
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
  let (action, got) = &log[step];
  let got = got.fields();
  let fields = wanted[step].1.fields().into_iter().filter(|(name, value)| got[name] != *value);
  Divergence {
    step,
    action: action.clone(),
    fields: fields.map(|(name, value)| (name, value, got[name].clone())).collect(),
  }
}

fn gate_diverges(step: usize, fields: [(&'static str, &str, &str); 2]) -> Divergence {
  let fields = fields.map(|(name, model, command)| (name, model.to_owned(), command.to_owned()));
  Divergence { step, action: "RunGate".to_owned(), fields: fields.to_vec() }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_every_run_and_random_walks() {
  let mut codes = Vec::new();
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
    for (_, View { seen: Observed { seen, .. } }) in log {
      codes.extend([seen.first, seen.second].map(|report| format!("{:?}", report.size)));
      codes.extend([seen.first, seen.second].map(|report| format!("{:?}", report.ratchet)));
    }
  }
  codes.sort_unstable();
  codes.dedup();
  assert_eq!(codes.len(), 8, "a fault is never replayed: {codes:?}");

  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err}"));
  assert_eq!(log.len(), WALKS * (WALK_STEPS + 1));
  for action in ["Begin", "Resize", "EditRow", "RemoveLock", "WriteLock", "RunGate", "Merge"] {
    assert!(log.iter().any(|(taken, _)| taken == action), "the walks never take {action}");
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_a_new_row_diverges() {
  let fields = [("answer", "Refused", "Accepted"), ("first.ratchet", "RowAdded", "Held")];
  assert_eq!(divergence("newRowTest", Fault::NewRowAccepted), gate_diverges(5, fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_a_raised_ceiling_diverges() {
  let fields = [("answer", "Refused", "Accepted"), ("second.ratchet", "CeilingRaised", "Held")];
  assert_eq!(divergence("raisedCeilingTest", Fault::RaisedCeilingAccepted), gate_diverges(4, fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn retain_a_stale_row_diverges() {
  let fields = [("answer", "Refused", "Accepted"), ("second.size", "StaleRow", "Fitting")];
  assert_eq!(divergence("staleRowTest", Fault::StaleRowRetained), gate_diverges(2, fields));
}
