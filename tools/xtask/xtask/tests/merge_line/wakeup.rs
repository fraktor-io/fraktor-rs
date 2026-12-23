// SPDX-License-Identifier: Apache-2.0
//! Replay #2248 through the Merge Line CLI using the subscriptions from workflow YAML.
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{base_mock, head_sha, pr_node};

const PUBLISHER: &str = "CI Success";

pub(crate) fn workspace() -> &'static Path {
  let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
  if manifest.join("specs").is_dir() {
    manifest
  } else {
    manifest.parent().unwrap()
  }
}

fn workflows_dir() -> PathBuf {
  workspace().join("../../.github/workflows")
}

fn workflow(path: &Path) -> Value {
  pr_signal_yaml::parse(&fs::read(path).unwrap()).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn workflow_run_sources(doc: &Value) -> BTreeSet<String> {
  let on = &doc["on"];
  assert!(
    on != "workflow_run" && !on.as_array().is_some_and(|events| events.iter().any(|event| event == "workflow_run")),
    "{} must enumerate its workflow_run sources",
    doc["name"]
  );
  let Some(trigger) = on.get("workflow_run") else { return BTreeSet::new() };
  let names = trigger["workflows"].as_array().expect("workflow_run.workflows must be an explicit list");
  let sources: BTreeSet<_> = names.iter().map(|name| name.as_str().unwrap().to_owned()).collect();
  assert_eq!(sources.len(), names.len(), "duplicate workflow_run sources in {}", doc["name"]);
  assert!(!sources.is_empty(), "empty workflow_run sources in {}", doc["name"]);
  sources
}

fn completion_sources(doc: &Value) -> BTreeSet<String> {
  let trigger = &doc["on"]["workflow_run"];
  assert_eq!(
    *trigger,
    json!({ "workflows": trigger["workflows"], "types": ["completed"] }),
    "{} must subscribe to completions on all branches",
    doc["name"]
  );
  workflow_run_sources(doc)
}

pub(crate) fn pull_with_status(green: bool, labels: &[&str]) -> Value {
  let status = json!({
    "__typename": "StatusContext", "context": PUBLISHER,
    "state": if green { "SUCCESS" } else { "PENDING" }, "createdAt": "2026-12-15T01:00:00Z"
  });
  pr_node(1, vec![status], labels, &[], None)
}

pub(crate) fn read_line(pr: Value) -> Value {
  let head = pr["headRefOid"].clone();
  let mut mock = base_mock(pr);
  mock.route_json("list", "pullRequests(states:OPEN", &json!({
    "data": { "repository": { "pullRequests": {
      "pageInfo": { "hasNextPage": false },
      "nodes": [{ "number": 1, "headRefOid": head, "isDraft": false, "isCrossRepository": false, "isInMergeQueue": false }]
    } } }
  }));
  mock.route_json("classic", "repos/o/r/branches/main", &json!([PUBLISHER]));
  mock.route_json("main", "repos/o/r/commits/main", &json!({ "sha": head_sha(99) }));
  mock.route_json("compare", "repos/o/r/compare/", &json!({ "behind_by": 0 }));
  mock.run_cli("2026-12-15T03:00:00Z").expect("read the real merge-line decision")
}

pub(crate) fn arm_head(report: &Value) -> Option<&str> {
  report["actions"].as_array().unwrap().iter().find(|action| action["kind"] == "arm")?.get("head")?.as_str()
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  line_sources:  BTreeSet<String>,
  sweep_sources: BTreeSet<String>,
  green:         bool,
  armed:         bool,
}

#[derive(Default)]
struct Observations {
  reads:  Vec<(bool, bool)>,
  states: Vec<(String, bool)>,
}

struct Replay {
  view:                    View,
  suppress_publisher_wake: bool,
  active:                  bool,
  pending:                 bool,
  read_arm:                bool,
  observed:                Rc<RefCell<Observations>>,
}

impl Replay {
  fn notify(&mut self, source: &str) {
    if self.view.line_sources.contains(source) && !(self.suppress_publisher_wake && source == PUBLISHER) {
      self.pending = self.active;
      self.active = true;
    }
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
    quint_connect::Config { state: &["world"], nondet: &["event"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    match step.action_taken.as_str() {
      | "Start" | "NoChange" => {},
      | "WorkflowCompleted" => {
        let source = String::deserialize(step.nondet_picks.get("source").unwrap().clone())?;
        self.notify(&source);
      },
      | "Published" => {
        self.view.green = bool::deserialize(step.nondet_picks.get("green").unwrap().clone())?;
      },
      | "PublisherCompleted" => self.notify(PUBLISHER),
      | "LineReads" if self.active => {
        let report = read_line(pull_with_status(self.view.green, &[]));
        self.read_arm = arm_head(&report) == Some(head_sha(1).as_str());
        self.observed.borrow_mut().reads.push((self.view.green, self.read_arm));
      },
      | "LineReads" => {},
      | "LineActs" => {
        self.view.armed |= self.read_arm;
        self.active = self.pending;
        self.pending = false;
        self.read_arm = false;
      },
      | other => panic!("unexpected merge-line wakeup event {other}"),
    }
    self.observed.borrow_mut().states.push((step.action_taken.clone(), self.view.armed));
    Ok(())
  }
}

fn replay(suppress_publisher_wake: bool) -> (Result<()>, Rc<RefCell<Observations>>) {
  let line = workflow(&workflows_dir().join("merge-line.yml"));
  let job = &line["jobs"]["line"];
  let command = job["steps"].as_array().unwrap().last().unwrap();
  assert!(job.get("if").is_none() && command.get("if").is_none(), "all completions must run the merge-line decision");
  let publisher = workflow(&workflows_dir().join("ci-success.yml"));
  assert_eq!(publisher["name"], PUBLISHER);
  let view = View {
    line_sources:  completion_sources(&line),
    sweep_sources: completion_sources(&publisher),
    green:         false,
    armed:         false,
  };
  let observed = Rc::new(RefCell::new(Observations::default()));
  let driver = Replay {
    view,
    suppress_publisher_wake,
    active: false,
    pending: false,
    read_arm: false,
    observed: Rc::clone(&observed),
  };
  let result = run_test(driver, Config {
    test_name:  "merge-line wake after CI Success publishes green".into(),
    gen_config: TestConfig {
      spec:        workspace().join("specs/merge_line_wakeup.qnt").to_str().unwrap().to_owned(),
      main:        None,
      test:        "wakesAfterPublishTest".into(),
      max_samples: Some(1),
      seed:        "0x2248".into(),
    },
  });
  (result, observed)
}

#[test]
fn publisher_completion_replays_the_merge_line_decision() {
  let (result, observed) = replay(false);
  result.unwrap();
  assert_eq!(observed.borrow().reads, [(false, false), (false, false), (true, true)]);
}

#[test]
fn dropping_the_publisher_wake_loses_the_arm() {
  let (result, observed) = replay(true);
  let error = result.expect_err("step 18 LineActs must detect that armed stayed false");
  assert!(error.to_string().contains("State invariant failed"), "step 18 LineActs, armed must diverge: {error:#}");
  let observed = observed.borrow();
  assert_eq!(observed.states.len(), 19, "first divergence must be step 18 LineActs (armed)");
  assert_eq!(observed.states[18], ("LineActs".into(), false), "step 18 LineActs left armed false instead of true");
  assert_eq!(observed.reads, [(false, false), (false, false)], "step 17 LineReads lost the read of the green status");
}

#[test]
fn workflow_run_chains_are_acyclic_and_at_most_three_levels() {
  // GitHub does not deliver check_suite from GitHub Actions-created suites, so that trigger
  // contributes no edges. Treat every workflow_run subscription as an edge even with filters.
  // Queue entry events can start merge_group CI in a separate chain. For fixed heads without
  // manual removals, an armed or queued head stays ineligible, a merged PR closes, and a failed
  // head stays ejected until a push.
  let mut graph = BTreeMap::new();
  for file in fs::read_dir(workflows_dir()).unwrap() {
    let path = file.unwrap().path();
    if !matches!(path.extension().and_then(|ext| ext.to_str()), Some("yml" | "yaml")) {
      continue;
    }
    let doc = workflow(&path);
    let name = doc["name"].as_str().unwrap();
    assert!(graph.insert(name.to_owned(), workflow_run_sources(&doc)).is_none(), "duplicate workflow name {name}");
  }
  let max_depth = 3;
  // The initial executions occupy depth zero. Each removal round advances one workflow_run level.
  let mut depth = 0;
  let mut over_limit = BTreeMap::new();
  while !graph.is_empty() {
    let roots: BTreeSet<_> =
      graph.iter().filter(|(_, sources)| sources.is_empty()).map(|(name, _)| name.clone()).collect();
    assert!(!roots.is_empty(), "workflow_run cycle or unknown source: {graph:?}");
    graph.retain(|name, sources| {
      sources.retain(|source| !roots.contains(source));
      !roots.contains(name)
    });
    if depth > max_depth {
      over_limit.insert(depth, roots);
    }
    depth += 1;
  }
  assert!(
    over_limit.is_empty(),
    "workflow_run exceeds GitHub's limit of {max_depth} levels after the initial run (depth: workflows): {over_limit:?}"
  );
}

#[test]
fn green_status_cannot_rearm_an_ejected_head_until_a_push() {
  let old_head = head_sha(1);
  let new_head = head_sha(2);
  let mut pr = pull_with_status(true, &["queue:ejected"]);
  let suites = |at: &str| json!({ "totalCount": 1, "nodes": [{ "createdAt": at }] });
  pr["commits"]["nodes"][0]["commit"]["checkSuites"] = suites("2026-12-15T00:30:00Z");
  pr["queueRemovals"]["nodes"] = json!([{ "reason": "failed_checks", "createdAt": "2026-12-15T00:40:00Z" }]);
  let ejected = read_line(pr.clone());
  assert_eq!(arm_head(&ejected), None, "republished CI Success must not rearm the failed head");
  assert!(
    ejected["waits"].as_array().unwrap().iter().any(|wait| wait.as_str().unwrap().contains("waits for a new push")),
    "green head {old_head} must wait because of the queue failure: {ejected}"
  );

  pr["headRefOid"] = json!(new_head);
  pr["commits"]["nodes"][0]["commit"]["oid"] = json!(new_head);
  pr["commits"]["nodes"][0]["commit"]["checkSuites"] = suites("2026-12-15T00:50:00Z");
  let pushed = read_line(pr);
  assert_eq!(arm_head(&pushed), Some(new_head.as_str()), "only the new green head can arm after a push");
}
