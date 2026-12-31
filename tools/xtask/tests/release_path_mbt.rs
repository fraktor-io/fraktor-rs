// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` and hash-verified `FRAKTOR_MBT_MODE=cache` replay of
//! `tools/xtask/specs/boundary/release_path_boundary.qnt` on `lib-release.yml` (#280, #3295).
//!
//! `observe.py` evaluates the job conditions of the workflow, runs the scripts of its steps, and
//! plays the gate, the seal and the publish loop with its tokens, without GitHub, crates.io or
//! Cargo. A negative control breaks one of them, and names the step, the action and the fields at
//! which the replay stops. The publish loop uploads in one fixed order, so the named runs are
//! replayed and no random walks.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  io::{BufRead, BufReader, Write},
  path::Path,
  process::{Child, ChildStdin, ChildStdout, Stdio},
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::Error, Deserialize, Deserializer};
use serde_json::{json, Map, Value};
use workflow_verify::release_path;

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "the fields are read with serde here, so the `json_*` readers serve other replays")]
mod itf_cache_replay;
use itf_cache_replay::{replay_cached_entry, ReplayMode};

const SPEC: &str = "specs/boundary/release_path_boundary.qnt";
const MAIN: &str = "release_path_boundary";
const SEED: &str = "0x3295";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 14] = [
  ("tagOnlyTest", 5),
  ("tagOnlyFromOneTest", 5),
  ("fullReleaseTest", 12),
  ("slowReleaseTest", 15),
  ("crashAndRerunTest", 16),
  ("retriedRevocationTest", 15),
  ("refusedReplacementTest", 18),
  ("refusedReplacementAndCleanupTest", 9),
  ("rerunBesideLeftoverTest", 17),
  ("refusedCleanupTest", 13),
  ("allOffTest", 5),
  ("cratesIoAloneTest", 5),
  ("wrongTagTest", 5),
  ("tamperedTest", 5),
];
const SWITCHES: [&str; 5] = ["pushTag", "cratesIo", "matches", "beforeOne", "tampered"];

/// A constructor without arguments: a string from `observe.py`, and a record with a tag in a trace.
fn tag<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  let value = Value::deserialize(from)?;
  let name = value.as_str().or_else(|| value.get("tag")?.as_str());
  name.map(str::to_owned).ok_or_else(|| D::Error::custom(format!("no constructor: {value}")))
}

/// A set: a sequence, and `{"#set": [...]}` in the JSON of a cached trace.
fn set<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<BTreeSet<String>, D::Error> {
  let value = Value::deserialize(from)?;
  serde_json::from_value(value.get("#set").unwrap_or(&value).clone()).map_err(D::Error::custom)
}

/// What a run of the workflow shows, without the switches and the tag that it got.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Contract {
  sealed:    bool,
  #[serde(deserialize_with = "tag")]
  token:     String,
  accepted:  i64,
  leftover:  i64,
  denied:    i64,
  #[serde(deserialize_with = "tag")]
  cleanup:   String,
  #[serde(deserialize_with = "tag")]
  package:   String,
  #[serde(deserialize_with = "tag")]
  publish:   String,
  #[serde(deserialize_with = "tag")]
  confirm:   String,
  #[serde(deserialize_with = "tag")]
  release:   String,
  #[serde(deserialize_with = "set")]
  uploaded:  BTreeSet<String>,
  #[serde(deserialize_with = "set")]
  confirmed: BTreeSet<String>,
  #[serde(deserialize_with = "set")]
  repeated:  BTreeSet<String>,
  #[serde(deserialize_with = "set")]
  refused:   BTreeSet<String>,
}

impl Contract {
  fn fields(&self) -> [(&'static str, String); 14] {
    let names = |crates: &BTreeSet<String>| crates.iter().map(String::as_str).collect::<Vec<_>>().join(" ");
    [
      ("sealed", self.sealed.to_string()),
      ("token", self.token.clone()),
      ("accepted", self.accepted.to_string()),
      ("leftover", self.leftover.to_string()),
      ("denied", self.denied.to_string()),
      ("cleanup", self.cleanup.clone()),
      ("package", self.package.clone()),
      ("publish", self.publish.clone()),
      ("confirm", self.confirm.clone()),
      ("release", self.release.clone()),
      ("uploaded", names(&self.uploaded)),
      ("confirmed", names(&self.confirmed)),
      ("repeated", names(&self.repeated)),
      ("refused", names(&self.refused)),
    ]
  }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct View {
  run_: Contract,
}

/// The process of `observe.py`, which answers each step with what the workflow then shows.
struct Workflow {
  child:   Child,
  steps:   ChildStdin,
  answers: BufReader<ChildStdout>,
}

impl Workflow {
  fn start(fault: &str) -> Self {
    let mut child = release_path(fault).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().expect("start observe.py");
    let (steps, answers) = (child.stdin.take().unwrap(), BufReader::new(child.stdout.take().unwrap()));
    Self { child, steps, answers }
  }

  fn play(&mut self, step: &Value) -> std::result::Result<View, String> {
    writeln!(self.steps, "{step}").map_err(|err| format!("{step}: {err}"))?;
    let mut answer = String::new();
    self.answers.read_line(&mut answer).map_err(|err| format!("{step}: {err}"))?;
    serde_json::from_str(&answer).map(|run_| View { run_ }).map_err(|err| format!("{step}: {err} in `{answer}`"))
  }
}

impl Drop for Workflow {
  fn drop(&mut self) {
    // The process may have ended by itself.
    self.child.kill().ok();
    self.child.wait().ok();
  }
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  workflow: Workflow,
  view:     View,
  log:      Log,
}

/// The arguments of a call, by their names.
type Arguments<'a> = &'a dyn Fn(&str) -> std::result::Result<Value, String>;

impl Replay {
  fn call(&mut self, action: &str, arguments: Arguments) -> std::result::Result<View, String> {
    let mut step = json!({ "action": action });
    if action == "Init" {
      for name in SWITCHES {
        step["setup"][name] = arguments(name)?;
      }
    } else if action == "RefuseRevocations" {
      step["count"] = arguments("count")?;
    }
    self.view = self.workflow.play(&step)?;
    self.log.borrow_mut().push((action.to_owned(), self.view.clone()));
    Ok(self.view.clone())
  }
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
    let arguments = |name: &str| {
      let pick = step.nondet_picks.get(name).ok_or_else(|| format!("no argument `{name}`"))?;
      serde_json::to_value(pick).map_err(|err| format!("{name}: {err}"))
    };
    self.call(&step.action_taken, &arguments).unwrap_or_else(|err| panic!("{}: {err}", step.action_taken));
    Ok(())
  }
}

fn call_json(replay: &mut Replay, action: &str, fields: &Map<String, Value>) -> std::result::Result<View, String> {
  replay.call(action, &|name| fields.get(name).cloned().ok_or_else(|| format!("no argument `{name}`")))
}

/// Replays one named run on a workflow with this fault, or on the real one for an empty name.
fn replay(name: &str, fault: &str) -> (std::result::Result<(), String>, Vec<(String, View)>) {
  let log = Log::default();
  let mut driver = Replay { workflow: Workflow::start(fault), view: View::default(), log: Rc::clone(&log) };
  let result = match ReplayMode::from_env().unwrap() {
    | ReplayMode::Cache => {
      let directory = Path::new(env!("CARGO_MANIFEST_DIR"));
      replay_cached_entry(directory, &format!("{MAIN}/{name}"), |action, fields| call_json(&mut driver, action, fields))
    },
    | ReplayMode::Live => run_test(driver, Config {
      test_name:  format!("{MAIN} {name} {fault}"),
      gen_config: TestConfig {
        spec:        SPEC.to_owned(),
        main:        Some(MAIN.to_owned()),
        test:        name.into(),
        max_samples: Some(1),
        seed:        SEED.to_owned(),
      },
    })
    .map_err(|err| format!("{err:#}")),
  };
  let log = log.borrow().clone();
  (result, log)
}

/// Where a replay stops: the step, its action, and each field with the values of the model and of
/// the workflow.
type Divergence = (usize, String, Vec<(&'static str, String, String)>);

fn divergence(run: &str, fault: &str) -> Divergence {
  let (clean, wanted) = replay(run, "");
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err}"));
  let (result, log) = replay(run, fault);
  let error = result.expect_err("a workflow with the fault must not match the model");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{fault} on {run}: {error}");
  let step = log.len() - 1;
  let (action, got) = log[step].clone();
  let fields = wanted[step].1.run_.fields().into_iter().zip(got.run_.fields());
  let differing = fields.filter(|(model, real)| model != real).map(|((name, model), (_, real))| (name, model, real));
  (step, action, differing.collect())
}

fn at(step: usize, action: &str, fields: &[(&'static str, &str, &str)]) -> Divergence {
  let fields = fields.iter().map(|(name, model, real)| (*name, (*model).to_owned(), (*real).to_owned()));
  (step, action.to_owned(), fields.collect())
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_both_switches() {
  let mut releases = BTreeSet::new();
  for (run, states) in RUNS {
    let (result, log) = replay(run, "");
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
    releases.extend(log.into_iter().map(|(_, view)| view.run_.release));
  }
  assert_eq!(releases, ["FullRelease", "Prerelease", "Refused", "Undecided"].map(str::to_owned).into());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn publishing_without_the_switch_diverges() {
  let expected = at(2, "StartPublish", &[("publish", "Skipped", "Running")]);
  assert_eq!(divergence("tagOnlyTest", "publishes_without_switch"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn releasing_before_confirm_diverges() {
  let expected = at(8, "CreateRelease", &[("release", "Refused", "Prerelease")]);
  assert_eq!(divergence("crashAndRerunTest", "releases_before_confirm"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn always_waiting_for_confirm_diverges() {
  let expected = at(4, "CreateRelease", &[("release", "Prerelease", "Refused")]);
  assert_eq!(divergence("tagOnlyTest", "always_waits_for_confirm"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignoring_the_tag_switch_diverges() {
  let expected = at(1, "Package", &[("sealed", "false", "true")]);
  assert_eq!(divergence("allOffTest", "ignores_tag_switch"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn releasing_zero_as_full_diverges() {
  let expected = at(4, "CreateRelease", &[("release", "Prerelease", "FullRelease")]);
  assert_eq!(divergence("tagOnlyTest", "releases_zero_as_full"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accepting_another_version_diverges() {
  let expected = at(1, "Package", &[("sealed", "false", "true"), ("package", "Failed", "Succeeded")]);
  assert_eq!(divergence("wrongTagTest", "accepts_another_version"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accepting_a_changed_archive_diverges() {
  let expected = at(1, "Package", &[("sealed", "false", "true"), ("package", "Failed", "Succeeded")]);
  assert_eq!(divergence("tamperedTest", "accepts_changed_archive"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignoring_dependencies_diverges() {
  let expected = at(3, "UploadCrate", &[("uploaded", "left", "dependent")]);
  assert_eq!(divergence("fullReleaseTest", "ignores_dependencies"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn republishing_diverges() {
  let expected = at(10, "ConfirmCrate", &[
    ("token", "NoToken", "Fresh"),
    ("accepted", "0", "1"),
    ("confirmed", "left right", "left"),
    ("repeated", "", "left"),
  ]);
  assert_eq!(divergence("crashAndRerunTest", "republishes"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn keeping_an_old_token_diverges() {
  let expected = at(7, "UploadCrate", &[
    ("token", "Fresh", "Revoked"),
    ("accepted", "1", "0"),
    ("cleanup", "NoCleanup", "Cleaned"),
    ("publish", "Running", "Failed"),
    ("uploaded", "left right", "left"),
    ("refused", "", "right"),
  ]);
  assert_eq!(divergence("slowReleaseTest", "keeps_old_token"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn forgetting_a_replaced_token_diverges() {
  let expected = at(10, "UploadCrate", &[("accepted", "1", "2")]);
  assert_eq!(divergence("slowReleaseTest", "forgets_replaced_token"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn leaving_a_token_after_a_failure_diverges() {
  let expected = at(6, "CrashPublish", &[
    ("token", "Revoked", "Fresh"),
    ("accepted", "0", "1"),
    ("cleanup", "Cleaned", "NoCleanup"),
  ]);
  assert_eq!(divergence("crashAndRerunTest", "leaves_token"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn getting_a_second_token_after_a_refused_revocation_diverges() {
  let expected = at(7, "UploadCrate", &[
    ("token", "Revoked", "Fresh"),
    ("accepted", "0", "2"),
    ("cleanup", "Cleaned", "NoCleanup"),
    ("publish", "Failed", "Running"),
    ("uploaded", "left", "left right"),
  ]);
  assert_eq!(divergence("refusedReplacementTest", "gets_second_token"), expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn giving_up_at_the_first_refusal_diverges() {
  let expected = at(7, "UploadCrate", &[
    ("token", "Fresh", "Due"),
    ("denied", "3", "2"),
    ("cleanup", "NoCleanup", "Unconfirmed"),
    ("publish", "Running", "Failed"),
    ("uploaded", "left right", "left"),
  ]);
  assert_eq!(divergence("retriedRevocationTest", "gives_up_at_first_refusal"), expected);
  let last_step = at(10, "FinishPublish", &[("denied", "4", "1")]);
  assert_eq!(divergence("refusedCleanupTest", "gives_up_at_first_refusal"), last_step);
}
