// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/specs/boundary/qnt_spec_lint_version_boundary.qnt` on the command
//! `xtask qnt-spec-lint` (#3000).
//!
//! At each step the driver writes the spec, the lockfile and the base commit of the call to a git
//! repository, runs the command on it, and reads the answer from what the command prints. A
//! negative control writes a tree on which the command answers as one without the rule would, and
//! names the step, the call and the fields at which the replay stops.

use std::{cell::RefCell, collections::BTreeMap, path::Path, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "this spec has no counters, so `json_u32` serves the other replays only")]
mod itf_cache_replay;
use itf_cache_replay::{json_bool, json_str, replay_cached_entry, ReplayMode};

#[path = "spec_kind/qnt_spec_lint_tree.rs"]
mod qnt_spec_lint_tree;
use qnt_spec_lint_tree::{RowFacts, Tree};

const SPEC: &str = "specs/boundary/qnt_spec_lint_version_boundary.qnt";
const MAIN: &str = "qnt_spec_lint_version_boundary";
const SEED: &str = "0x3000";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 4] = [("faultsTest", 8), ("gateTest", 11), ("rowTest", 4), ("moveTest", 6)];
/// A row that the base has, as in the first state of the model.
const PLAIN_ROW: RowFacts = RowFacts {
  on_disk:       true,
  base_has_lock: true,
  in_base:       true,
  claims_move:   false,
  source_listed: false,
  source_gone:   false,
  unchanged:     false,
  only_claim:    false,
};

/// A rule that the command under test does not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// Zeros in front of a number are skipped.
  LeadingZero,
  /// The row of a `0.2.x` spec is not seen.
  StaleRow,
  /// Every older spec counts as listed.
  UnlistedLegacy,
  /// The rows of the base are not compared.
  AddedRow,
  /// The text of a moved spec is not compared.
  EditedMove,
}

/// The name of a constructor without arguments.
fn tag<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  #[derive(Deserialize)]
  struct Constructor {
    tag: String,
  }
  Constructor::deserialize(from).map(|constructor| constructor.tag)
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Version {
  major: u32,
  minor: u32,
  patch: u32,
}

/// What the command answers. The model state also holds what they were asked.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Answer {
  #[serde(deserialize_with = "tag")]
  fault:   String,
  version: Version,
  #[serde(deserialize_with = "tag")]
  gate:    String,
  #[serde(deserialize_with = "tag")]
  verdict: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  seen: Answer,
}

impl View {
  fn fields(&self) -> BTreeMap<&'static str, String> {
    let Answer { fault, version: Version { major, minor, patch }, gate, verdict } = &self.seen;
    BTreeMap::from([
      ("fault", fault.clone()),
      ("version", format!("{major}.{minor}.{patch}")),
      ("gate", gate.clone()),
      ("verdict", verdict.clone()),
    ])
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Call {
  Init,
  ReadText { text: String, listed: bool },
  ReadNone { listed: bool },
  ReadTwo { listed: bool },
  JudgeRow(RowFacts),
}

impl Call {
  /// `text` and `flag` read an argument of the action by its name.
  fn of(
    action: &str,
    text: impl Fn(&str) -> std::result::Result<String, String>,
    flag: impl Fn(&str) -> std::result::Result<bool, String>,
  ) -> std::result::Result<Self, String> {
    Ok(match action {
      | "Init" => Self::Init,
      | "ReadText" => Self::ReadText { text: text("text")?, listed: flag("listed")? },
      | "ReadNone" => Self::ReadNone { listed: flag("listed")? },
      | "ReadTwo" => Self::ReadTwo { listed: flag("listed")? },
      | "JudgeRow" => Self::JudgeRow(RowFacts {
        on_disk:       flag("onDisk")?,
        base_has_lock: flag("baseHasLock")?,
        in_base:       flag("inBase")?,
        claims_move:   flag("claimsMove")?,
        source_listed: flag("sourceListed")?,
        source_gone:   flag("sourceGone")?,
        unchanged:     flag("unchanged")?,
        only_claim:    flag("onlyClaim")?,
      }),
      | other => return Err(format!("unknown action `{other}`")),
    })
  }
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  fault: Option<Fault>,
  tree:  Tree,
  view:  View,
  log:   Log,
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    Self {
      fault,
      tree: Tree::new(workflow_verify::xtask_cli),
      view: View { seen: Answer::unasked() },
      log: Rc::clone(log),
    }
  }

  fn read_header(&mut self, versions: &[&str], listed: bool) {
    let is_strict = versions.iter().any(|version| version.starts_with("0.2."));
    let listed = match self.fault {
      | Some(Fault::StaleRow) => listed && !is_strict,
      | Some(Fault::UnlistedLegacy) => listed || !is_strict,
      | _ => listed,
    };
    let answer = self.tree.read_header(versions, listed);
    let mut numbers = answer.version.split('.').map(|number| number.parse().unwrap());
    let mut number = || numbers.next().unwrap();
    self.view.seen.version = Version { major: number(), minor: number(), patch: number() };
    self.view.seen.fault = answer.fault.to_owned();
    self.view.seen.gate = answer.gate.to_owned();
  }

  fn judge_row(&mut self, mut facts: RowFacts) {
    facts.unchanged |= self.fault == Some(Fault::EditedMove);
    facts.base_has_lock &= self.fault != Some(Fault::AddedRow);
    self.view.seen.verdict = self.tree.judge_row(facts).to_owned();
  }

  fn call(&mut self, action: &str, call: Call) -> View {
    match call {
      | Call::Init => {
        self.read_header(&[], false);
        self.judge_row(PLAIN_ROW);
      },
      | Call::ReadNone { listed } => self.read_header(&[], listed),
      | Call::ReadTwo { listed } => self.read_header(&["0.2.0", "0.2.0"], listed),
      | Call::ReadText { text, listed } => {
        let text = if self.fault == Some(Fault::LeadingZero) { without_leading_zeros(&text) } else { text };
        self.read_header(&[&text], listed);
      },
      | Call::JudgeRow(facts) => self.judge_row(facts),
    }
    self.log.borrow_mut().push((action.to_owned(), self.view.clone()));
    self.view.clone()
  }
}

impl Answer {
  fn unasked() -> Self {
    Self { fault: String::new(), version: Version::default(), gate: String::new(), verdict: String::new() }
  }
}

fn without_leading_zeros(text: &str) -> String {
  let part = |part: &str| match part.trim_start_matches('0') {
    | "" if !part.is_empty() => "0".to_owned(),
    | rest => rest.to_owned(),
  };
  text.split('.').map(part).collect::<Vec<_>>().join(".")
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| step.nondet_picks.get(name).cloned().ok_or_else(|| format!("no argument `{name}`"));
    let call = Call::of(
      &step.action_taken,
      |name| String::deserialize(pick(name)?).map_err(|err| format!("{name}: {err}")),
      |name| bool::deserialize(pick(name)?).map_err(|err| format!("{name}: {err}")),
    );
    self.call(&step.action_taken, call.unwrap_or_else(|err| panic!("{}: {err}", step.action_taken)));
    Ok(())
  }
}

fn call_json(replay: &mut Replay, action: &str, fields: &Map<String, Value>) -> std::result::Result<View, String> {
  let call = Call::of(action, |name| json_str(fields, name), |name| json_bool(fields, name))?;
  Ok(replay.call(action, call))
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (std::result::Result<(), String>, Vec<(String, View)>) {
  let log = Log::default();
  let mut driver = Replay::new(fault, &log);
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = match (ReplayMode::from_env().unwrap(), name) {
    | (ReplayMode::Cache, _) => {
      let directory = Path::new(env!("CARGO_MANIFEST_DIR"));
      replay_cached_entry(directory, &format!("{MAIN}/{name}"), |action, fields| call_json(&mut driver, action, fields))
    },
    | (ReplayMode::Live, "init") => run_test(driver, Config {
      test_name,
      gen_config: RunConfig {
        spec,
        main,
        init: Some("init".into()),
        step: Some("step".into()),
        max_samples: Some(40),
        max_steps: Some(12),
        seed,
      },
    })
    .map_err(|err| format!("{err:#}")),
    | (ReplayMode::Live, _) => run_test(driver, Config {
      test_name,
      gen_config: TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed },
    })
    .map_err(|err| format!("{err:#}")),
  };
  let log = log.borrow().clone();
  (result, log)
}

/// Where a replay stops: the step, the call, and each field as `(name, model, command)`.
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

fn diverges(step: usize, action: &str, fields: &[(&'static str, &str, &str)]) -> Divergence {
  let fields = fields.iter().map(|(name, model, command)| (*name, (*model).into(), (*command).into())).collect();
  Divergence { step, action: action.into(), fields }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_every_run_and_random_walks() {
  let mut answers: BTreeMap<&str, Vec<String>> = BTreeMap::new();
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
    for (name, value) in log.iter().flat_map(|(_, view)| view.fields()) {
      let seen = answers.entry(name).or_default();
      if !seen.contains(&value) {
        seen.push(value);
      }
    }
  }
  let count = |name: &str| answers[name].len();
  assert_eq!((count("fault"), count("gate"), count("verdict")), (7, 7, 5), "an answer is never replayed: {answers:?}");
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err}"));
  assert!(log.len() >= 200, "the walks have {} states", log.len());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_leading_zero_diverges() {
  let fields = [("fault", "LeadingZero", "NoFault"), ("gate", "Malformed", "Strict"), ("version", "0.0.0", "0.2.0")];
  assert_eq!(divergence("faultsTest", Fault::LeadingZero), diverges(3, "ReadText", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_stale_row_diverges() {
  let fields = [("gate", "StaleRow", "Strict")];
  assert_eq!(divergence("gateTest", Fault::StaleRow), diverges(2, "ReadText", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_unlisted_legacy_diverges() {
  let fields = [("gate", "UnlistedLegacy", "Legacy")];
  assert_eq!(divergence("gateTest", Fault::UnlistedLegacy), diverges(0, "Init", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_added_row_diverges() {
  let fields = [("verdict", "Added", "Kept")];
  assert_eq!(divergence("rowTest", Fault::AddedRow), diverges(2, "JudgeRow", &fields));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_edited_move_diverges() {
  let fields = [("verdict", "ImpureMove", "Moved")];
  assert_eq!(divergence("moveTest", Fault::EditedMove), diverges(2, "JudgeRow", &fields));
}
