// SPDX-License-Identifier: Apache-2.0
//! Dual-mode (live `quint-connect` + hash-verified `FRAKTOR_MBT_MODE=cache`) replay of
//! `tools/xtask/specs/quint_pr_checks.qnt` (#2879).
//!
//! Every step classifies a concrete path and folds it through `tools_check_domain`, and gives the
//! same event, target branch, and paths to `scripts/select_pr_ci_jobs.py`. The two selectors must
//! agree with each other and with the spec.
//!
//! The negative controls replay runs of broken selectors that the spec itself defines
//! (`*MutantTest`) against the same unchanged selectors.

use std::{cell::RefCell, collections::BTreeMap, path::Path, process::Command, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tools_check_domain::{
  classify_quint_pr_path, combine_quint_pr_path, path_requires_quint_pr_checks, should_run_quint_pr_checks, EventKind,
  QuintPrChecksInput, QuintPrDiffState, QuintPrPathKind,
};

#[path = "spec_kind/itf_cache_replay.rs"]
#[expect(dead_code, reason = "the shared replayer also reads integers, which this spec does not have")]
mod itf_cache_replay;
use itf_cache_replay::{json_bool, json_str, replay_cached_entry, ReplayMode};

const SPEC: &str = "specs/quint_pr_checks.qnt";
const NAMED_RUNS: [&str; 4] = ["eventsTest", "pathKindsTest", "foldTest", "docsOnlyTest"];

const SELECTOR: &str = r#"
import json, sys
sys.path.insert(0, "scripts")
import select_pr_ci_jobs as jobs
event, base_ref, paths, folded = json.loads(sys.argv[1])
print(json.dumps({
    "pathRequires": bool(paths) and all(
        jobs._is_quint_pr_check_path(jobs._normalize_path(path)) for path in paths[-folded:]
    ),
    "docsOnly": jobs.docs_only(event, paths, base_ref=base_ref),
    "runs": jobs.needs_quint_pr_checks(event, paths, base_ref=base_ref),
}))
"#;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", from = "SpecState")]
struct StateView {
  docs_only:     bool,
  diff:          String,
  path_requires: bool,
  runs:          bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecState {
  docs_only:     bool,
  diff:          String,
  path_requires: bool,
  runs:          bool,
}

thread_local! {
  /// The spec state that the replay compared last, which its error does not name.
  static LAST_SPEC_STATE: RefCell<Option<StateView>> = const { RefCell::new(None) };
}

impl From<SpecState> for StateView {
  fn from(state: SpecState) -> Self {
    let view = Self {
      docs_only:     state.docs_only,
      diff:          state.diff,
      path_requires: state.path_requires,
      runs:          state.runs,
    };
    LAST_SPEC_STATE.with_borrow_mut(|last| *last = Some(view.clone()));
    view
  }
}

impl StateView {
  fn fields(&self) -> BTreeMap<&'static str, String> {
    BTreeMap::from([
      ("docsOnly", self.docs_only.to_string()),
      ("diff", self.diff.clone()),
      ("pathRequires", self.path_requires.to_string()),
      ("runs", self.runs.to_string()),
    ])
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectorAnswer {
  path_requires: bool,
  docs_only:     bool,
  runs:          bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observation {
  event: String,
  view:  StateView,
}

type Log = Rc<RefCell<Vec<Observation>>>;

struct Replay {
  ci_event: String,
  source:   String,
  paths:    Vec<&'static str>,
  /// How many of `paths` the last fold added.
  folded:   usize,
  diff:     QuintPrDiffState,
  view:     StateView,
  log:      Log,
}

fn event_kind(raw: &str) -> EventKind {
  match raw {
    | "pull_request" => EventKind::PullRequest,
    | "merge_group" => EventKind::MergeGroup,
    | "schedule" => EventKind::Schedule,
    | "workflow_dispatch" => EventKind::WorkflowDispatch,
    | "other" => EventKind::Other,
    | unknown => panic!("unknown CI event `{unknown}`"),
  }
}

fn diff_label(diff: QuintPrDiffState) -> &'static str {
  match diff {
    | QuintPrDiffState::Unavailable => "unavailable",
    | QuintPrDiffState::Empty => "empty",
    | QuintPrDiffState::NoQuintCheckPath => "no_quint_check_path",
    | QuintPrDiffState::HasQuintCheckPath => "has_quint_check_path",
  }
}

/// The shared xtask modules that find the product crates for `quint-pr-specs` (#3021).
const XTASK_DISCOVERY_PATHS: [&str; 2] = ["tools/xtask/xtask/src/workspace_crates.rs", "tools/xtask/src/lib.rs"];

/// The paths of the kind that the spec names, inside or outside the documentation.
fn paths_of(kind: &str, documentation: bool) -> (&'static [&'static str], QuintPrPathKind) {
  match (kind, documentation) {
    | ("invalid_path", false) => (&["crates/../lib.rs"], QuintPrPathKind::InvalidPath),
    | ("quint_spec", false) => (&["tools/xtask/specs/quint_pr_checks.qnt"], QuintPrPathKind::QuintSpec),
    | ("quint_fixture", false) => (&["quint-fixtures/tools_check.json"], QuintPrPathKind::QuintFixture),
    | ("quint_fixture", true) => (&["quint-fixtures/README.md"], QuintPrPathKind::QuintFixture),
    | ("quint_verify", false) => (&["quint-verify/quint_pr_checks.json"], QuintPrPathKind::QuintVerify),
    | ("quint_verify", true) => (&["quint-verify/README.md"], QuintPrPathKind::QuintVerify),
    | ("mbt_replay", false) => (&["mbt-replays/quint-pr-checks.json"], QuintPrPathKind::MbtReplay),
    | ("mbt_replay", true) => (&["mbt-replays/README.md"], QuintPrPathKind::MbtReplay),
    | ("quint_tooling", false) => (&["scripts/select_pr_ci_jobs.py"], QuintPrPathKind::QuintTooling),
    | ("quint_tooling", true) => (&["patches/README.md"], QuintPrPathKind::QuintTooling),
    | ("xtask_discovery", false) => (&XTASK_DISCOVERY_PATHS, QuintPrPathKind::XtaskDiscovery),
    | ("trace_json", false) => (&["tools/xtask/tests/spec_kind_traces.json"], QuintPrPathKind::TraceJson),
    | ("trace_json", true) => (&["website/a_traces.json"], QuintPrPathKind::TraceJson),
    | ("scoped_json", false) => (&["tools/xtask/tests/workflows.json"], QuintPrPathKind::ScopedJson),
    | ("scoped_json", true) => (&["tools/doc-semantic-verify/package.json"], QuintPrPathKind::ScopedJson),
    | ("other", false) => (&["crates/actor/kernel/src/lib.rs"], QuintPrPathKind::Other),
    | ("other", true) => (&["README.md"], QuintPrPathKind::Other),
    | unknown => panic!("the spec folds no path {unknown:?}"),
  }
}

impl Replay {
  fn new() -> (Self, Log) {
    let log = Log::default();
    let driver = Self {
      ci_event: String::new(),
      source:   String::new(),
      paths:    Vec::new(),
      folded:   0,
      diff:     QuintPrDiffState::Empty,
      view:     StateView {
        docs_only:     false,
        diff:          String::new(),
        path_requires: false,
        runs:          false,
      },
      log:      Rc::clone(&log),
    };
    (driver, log)
  }

  /// `scripts/select_pr_ci_jobs.py` on the diff that the driver has built up.
  fn ask_selector(&self) -> SelectorAnswer {
    let base_ref = if self.source == "other_base" { "feat/stacked" } else { "main" };
    let paths = (self.source != "diff_failed").then_some(&self.paths);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(2).expect("repository root");
    let output = Command::new("python3")
      .current_dir(root)
      .args(["-B", "-c", SELECTOR, &json!([self.ci_event, base_ref, paths, self.folded]).to_string()])
      .output()
      .expect("start python3");
    assert!(output.status.success(), "select_pr_ci_jobs.py: {}", String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice(&output.stdout).expect("an answer of the selector")
  }

  fn open(&mut self, ci_event: &str, source: &str) -> bool {
    ci_event.clone_into(&mut self.ci_event);
    source.clone_into(&mut self.source);
    self.paths.clear();
    self.folded = 0;
    self.diff = if source == "listed" { QuintPrDiffState::Empty } else { QuintPrDiffState::Unavailable };
    false
  }

  fn fold(&mut self, kind: &str, documentation: bool) -> bool {
    let (paths, expected) = paths_of(kind, documentation);
    for path in paths {
      let classified = classify_quint_pr_path(path);
      assert_eq!(classified, expected, "{path}");
      self.paths.push(path);
      self.diff = combine_quint_pr_path(self.diff, classified);
    }
    self.folded = paths.len();
    path_requires_quint_pr_checks(expected)
  }

  /// Decides with both selectors and records the answer.
  fn decide(&mut self, tag: &str, path_requires: bool) {
    let selector = self.ask_selector();
    let runs = should_run_quint_pr_checks(QuintPrChecksInput {
      event:     event_kind(&self.ci_event),
      docs_only: selector.docs_only,
      diff:      self.diff,
    });
    let step = self.log.borrow().len();
    assert_eq!(runs, selector.runs, "step {step} ({tag}), runs: (domain, Python) on {:?}", self.paths);
    if self.source != "diff_failed" {
      assert_eq!(
        path_requires, selector.path_requires,
        "step {step} ({tag}), pathRequires: (domain, Python) on {:?}",
        self.paths
      );
    }
    self.view =
      StateView { docs_only: selector.docs_only, diff: diff_label(self.diff).to_owned(), path_requires, runs };
    self.log.borrow_mut().push(Observation { event: tag.to_owned(), view: self.view.clone() });
  }

  fn apply_json_step(&mut self, tag: &str, obj: &Map<String, Value>) -> std::result::Result<StateView, String> {
    let path_requires = match tag {
      | "Started" => self.open("pull_request", "listed"),
      | "OpenDiff" => self.open(&json_str(obj, "ci")?, &json_str(obj, "source")?),
      | "FoldPath" => self.fold(&json_str(obj, "kind")?, json_bool(obj, "documentation")?),
      | other => return Err(format!("unknown quint_pr_checks event `{other}`")),
    };
    self.decide(tag, path_requires);
    Ok(self.view.clone())
  }
}

impl State<Replay> for StateView {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view.clone())
  }
}

impl Driver for Replay {
  type State = StateView;

  fn config() -> quint_connect::Config {
    quint_connect::Config { nondet: &["event"], ..Default::default() }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| step.nondet_picks.get(name).unwrap_or_else(|| panic!("event missing `{name}`")).clone();
    let path_requires = match step.action_taken.as_str() {
      | "Started" => self.open("pull_request", "listed"),
      | "OpenDiff" => self.open(&String::deserialize(pick("ci"))?, &String::deserialize(pick("source"))?),
      | "FoldPath" => self.fold(&String::deserialize(pick("kind"))?, bool::deserialize(pick("documentation"))?),
      | other => panic!("unknown quint_pr_checks event `{other}`"),
    };
    self.decide(&step.action_taken, path_requires);
    Ok(())
  }
}

fn replay_cached(entry: &str) -> (std::result::Result<(), String>, Vec<Observation>) {
  let (mut driver, log) = Replay::new();
  let result =
    replay_cached_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("quint_pr_checks/{entry}"), |tag, obj| {
      driver.apply_json_step(tag, obj)
    });
  let entries = log.borrow().clone();
  (result, entries)
}

fn replay_named(run: &str) -> (std::result::Result<(), String>, Vec<Observation>) {
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    return replay_cached(run);
  }
  let (driver, log) = Replay::new();
  let result = run_test(driver, Config {
    test_name:  format!("quint_pr_checks {run}"),
    gen_config: TestConfig {
      spec:        SPEC.into(),
      main:        Some("quint_pr_checks".into()),
      test:        run.into(),
      max_samples: Some(1),
      seed:        "0x2879".into(),
    },
  });
  let entries = log.borrow().clone();
  (result.map_err(|error| format!("{error:#}")), entries)
}

fn replay_random() -> (std::result::Result<(), String>, Vec<Observation>) {
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    return replay_cached("init");
  }
  let (driver, log) = Replay::new();
  let result = run_test(driver, Config {
    test_name:  "quint_pr_checks random simulation".into(),
    gen_config: RunConfig {
      spec:        SPEC.into(),
      main:        Some("quint_pr_checks".into()),
      init:        Some("init".into()),
      step:        Some("step".into()),
      max_samples: Some(10),
      max_steps:   Some(12),
      seed:        "0x2879".into(),
    },
  });
  let entries = log.borrow().clone();
  (result.map_err(|error| format!("{error:#}")), entries)
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:   usize,
  event:  String,
  /// Name, value of the broken spec run, value of the real selectors.
  fields: Vec<(&'static str, String, String)>,
}

/// Where the real selectors leave the run of a broken selector.
fn divergence(run: &str) -> Divergence {
  LAST_SPEC_STATE.with_borrow_mut(|last| *last = None);
  let (result, log) = replay_named(run);
  let error = result.expect_err("the real selectors must not follow a broken one");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{run}: {error}");
  let spec = LAST_SPEC_STATE.with_borrow(Clone::clone).expect("a compared spec state").fields();
  let last = log.last().expect("a replayed step");
  let fields = last.view.fields().into_iter().filter(|(name, actual)| spec[name] != *actual);
  Divergence {
    step:   log.len() - 1,
    event:  last.event.clone(),
    fields: fields.map(|(name, actual)| (name, spec[name].clone(), actual)).collect(),
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_quint_pr_checks_traces() {
  for run in NAMED_RUNS {
    let (result, log) = replay_named(run);
    result.unwrap_or_else(|error| panic!("{run} replay failed: {error}"));
    assert!(log.len() > 1, "{run} replayed only its first state");
  }
  let (result, log) = replay_random();
  result.expect("random quint_pr_checks simulation must match both selectors");
  assert!(log.len() >= 100, "random simulation covered only {} steps", log.len());
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn skip_empty_diff_diverges() {
  assert_eq!(divergence("skipEmptyDiffMutantTest"), Divergence {
    step:   2,
    event:  "OpenDiff".into(),
    fields: vec![("runs", "false".into(), "true".into())],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn skip_failed_diff_diverges() {
  assert_eq!(divergence("skipFailedDiffMutantTest"), Divergence {
    step:   2,
    event:  "OpenDiff".into(),
    fields: vec![("runs", "false".into(), "true".into())],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignore_invalid_path_diverges() {
  assert_eq!(divergence("ignoreInvalidPathMutantTest"), Divergence {
    step:   2,
    event:  "FoldPath".into(),
    fields: vec![
      ("diff", "no_quint_check_path".into(), "has_quint_check_path".into()),
      ("pathRequires", "false".into(), "true".into()),
      ("runs", "false".into(), "true".into()),
    ],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn ignore_xtask_discovery_diverges() {
  assert_eq!(divergence("ignoreXtaskDiscoveryMutantTest"), Divergence {
    step:   2,
    event:  "FoldPath".into(),
    fields: vec![
      ("diff", "no_quint_check_path".into(), "has_quint_check_path".into()),
      ("pathRequires", "false".into(), "true".into()),
      ("runs", "false".into(), "true".into()),
    ],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn run_merge_group_diverges() {
  assert_eq!(divergence("runMergeGroupMutantTest"), Divergence {
    step:   1,
    event:  "OpenDiff".into(),
    fields: vec![("runs", "true".into(), "false".into())],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn run_docs_only_diverges() {
  assert_eq!(divergence("runDocsOnlyMutantTest"), Divergence {
    step:   1,
    event:  "FoldPath".into(),
    fields: vec![("runs", "true".into(), "false".into())],
  });
}
