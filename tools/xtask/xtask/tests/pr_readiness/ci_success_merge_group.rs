// SPDX-License-Identifier: Apache-2.0
// Replays ci_success_merge_group.qnt through the real `pr-readiness ci-success` (#2082).
// Exercises active GitHub Merge Queue (`merge_group`) commits alongside their queued PR head,
// covering the two-stage fail-fast pipeline, docs-only shape, terminal gate jobs, review/conflict/
// Draft invariants, recovery, event/file filtering, and suite isolation.
use std::{
  cell::RefCell,
  collections::BTreeMap,
  fs,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex, OnceLock,
  },
  thread,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  *,
};
use serde_json::{json, Value};

use super::{CORE, CREATED, READY};
use crate::{block, graph, pr, sha, with_merge_queue, Run};

const SPEC: &str = "../specs/ci_success_merge_group.qnt";
const GROUP_SHA_ID: usize = 777;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  AllPassed,
  SingleJobMissing,
  SingleJobRunning,
  AcceptPullRequestEvent,
  AcceptForeignFile,
  IgnorePrBlocker,
  IgnoreDraft,
  PoisonPrHead,
  UnknownBlocksMergeGroup,
  UnknownPassesPrHead,
}

#[derive(Clone, Copy)]
struct GroupSuite {
  wf:    &'static str,
  ev:    bool,
  file:  bool,
  state: &'static str,
  gate:  &'static str,
  jobs:  &'static str,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
struct StateView {
  phase:        usize,
  #[serde(rename = "prStatus")]
  pr_status:    String,
  #[serde(rename = "groupStatus")]
  group_status: String,
}

#[derive(Default)]
struct Replay {
  state:           StateView,
  draft:           bool,
  threads:         bool,
  mergeable:       &'static str,
  readable:        bool,
  published_pr:    Option<(String, String)>,
  published_group: Option<(String, String)>,
  mutant:          Option<(usize, Mutant)>,
  observed:        Rc<RefCell<(StateView, &'static str)>>,
}

fn suite(wf: &'static str, state: &'static str, gate: &'static str, jobs: &'static str) -> GroupSuite {
  GroupSuite { wf, ev: true, file: true, state, gate, jobs }
}

fn all_passed(main_jobs: &'static str) -> Vec<GroupSuite> {
  vec![
    suite("Main PR CI", "success", "success", main_jobs),
    suite("Lean Verify", "success", "success", "none"),
    suite("PR readiness tests", "success", "success", "none"),
  ]
}

fn wf_path(wf: &str) -> &'static str {
  match wf {
    | "Main PR CI" => ".github/workflows/main-pr-ci.yml",
    | "Lean Verify" => ".github/workflows/lean-verify.yml",
    | _ => ".github/workflows/pr-readiness-tests.yml",
  }
}

fn check_run(name: &str, token: &str) -> Value {
  match token {
    | "QUEUED" | "IN_PROGRESS" => json!({"name": name, "status": token, "conclusion": Value::Null}),
    | conclusion => json!({"name": name, "status": "COMPLETED", "conclusion": conclusion}),
  }
}

fn gate_token(gate: &str) -> Option<&'static str> {
  match gate {
    | "missing" => None,
    | "running" => Some("IN_PROGRESS"),
    | "success" => Some("SUCCESS"),
    | "skipped" => Some("SKIPPED"),
    | _ => Some("FAILURE"),
  }
}

fn main_group_check_runs(jobs: &str, gate: &str) -> Vec<Value> {
  let mut runs = Vec::new();
  match jobs {
    | "none" => {},
    | "running" => {
      runs.push(check_run("Run CI / fast-gates", "IN_PROGRESS"));
      runs.push(check_run("Run CI / merge-group-preflight", "IN_PROGRESS"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "shard2running" => {
      runs.push(check_run("Run CI / fast-gates", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-preflight", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-tests (1)", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-tests (2)", "IN_PROGRESS"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "shard2missing" => {
      runs.push(check_run("Run CI / fast-gates", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-preflight", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-tests (1)", "SUCCESS"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "singlepassed" => {
      runs.push(check_run("Run CI / fast-gates", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-preflight", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-tests", "SUCCESS"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "singlemissing" => {
      runs.push(check_run("Run CI / fast-gates", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-preflight", "SUCCESS"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "singlerunning" => {
      runs.push(check_run("Run CI / fast-gates", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-preflight", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-tests", "IN_PROGRESS"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "passed" => {
      runs.push(check_run("Run CI / fast-gates", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-preflight", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-tests (1)", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-tests (2)", "SUCCESS"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "docs" => {
      runs.push(check_run("Run CI / fast-gates", "SKIPPED"));
      runs.push(check_run("Run CI / merge-group-preflight", "SKIPPED"));
      runs.push(check_run("Run CI / merge-group-tests", "SKIPPED"));
      runs.push(check_run("Run CI / docs-check", "SUCCESS"));
    },
    | "failed" => {
      runs.push(check_run("Run CI / fast-gates", "CANCELLED"));
      runs.push(check_run("Run CI / merge-group-preflight", "FAILURE"));
      runs.push(check_run("Run CI / merge-group-tests", "CANCELLED"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "testsskipped" => {
      runs.push(check_run("Run CI / fast-gates", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-preflight", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-tests", "SKIPPED"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "allskipped" => {
      runs.push(check_run("Run CI / fast-gates", "SKIPPED"));
      runs.push(check_run("Run CI / merge-group-preflight", "SKIPPED"));
      runs.push(check_run("Run CI / merge-group-tests", "SKIPPED"));
      runs.push(check_run("Run CI / docs-check", "SKIPPED"));
    },
    | "docswithfast" => {
      runs.push(check_run("Run CI / fast-gates", "SUCCESS"));
      runs.push(check_run("Run CI / merge-group-preflight", "SKIPPED"));
      runs.push(check_run("Run CI / merge-group-tests", "SKIPPED"));
      runs.push(check_run("Run CI / docs-check", "SUCCESS"));
    },
    | other => panic!("unexpected merge_group jobs shape {other}"),
  }
  if let Some(token) = gate_token(gate) {
    runs.push(check_run("Fraktor CI Gate", token));
  }
  runs
}

fn group_suite_check_runs(s: &GroupSuite) -> Value {
  if s.wf == "Main PR CI" {
    return json!(main_group_check_runs(s.jobs, s.gate));
  }
  let mut runs = vec![check_run("CI Success tag #${{ github.event.pull_request.number }}", "SKIPPED")];
  let gate_name = if s.wf == "Lean Verify" { "Lean Verify Gate" } else { "readiness-tests" };
  if let Some(token) = gate_token(s.gate) {
    runs.push(check_run(gate_name, token));
  }
  json!(runs)
}

fn status_json(prior: &Option<(String, String)>) -> Value {
  prior.as_ref().map_or(Value::Null, |(state, description)| {
    json!({"contexts":[{"context":"CI Success","state":state.to_ascii_uppercase(),"description":description}]})
  })
}

fn pr_green_suites() -> (Vec<Value>, String) {
  let pr_suite = |id: usize, path: &str| {
    json!({
      "id": format!("S{id}"),
      "databaseId": id,
      "status": "COMPLETED",
      "conclusion": "SUCCESS",
      "workflowRun": {"databaseId": id, "event": "pull_request", "createdAt": READY, "file": {"path": path}}
    })
  };
  let mut main_runs = CORE
    .iter()
    .zip(["SUCCESS", "SUCCESS", "SUCCESS", "SUCCESS", "SKIPPED"])
    .map(|(name, c)| check_run(name, c))
    .collect::<Vec<_>>();
  main_runs.push(check_run("Fraktor CI Gate", "SUCCESS"));
  let tag = json!([check_run("CI Success tag #1", "SUCCESS")]);
  let lines = format!("S1 {}\nS2 {}\nS3 {}\n", json!(main_runs), tag, tag);
  let nodes = vec![
    pr_suite(1, ".github/workflows/main-pr-ci.yml"),
    pr_suite(2, ".github/workflows/lean-verify.yml"),
    pr_suite(3, ".github/workflows/pr-readiness-tests.yml"),
  ];
  (nodes, lines)
}

fn extract_write(accepted: &str, head: &str) -> Option<(String, String)> {
  let prefix = format!("api repos/o/r/statuses/{head} -f context=CI Success -f state=");
  let matching = accepted.lines().filter(|l| l.starts_with(&prefix)).collect::<Vec<_>>();
  assert!(matching.len() <= 1, "expected at most one write for {head}: {accepted}");
  let line = matching.first()?;
  let rest = line.strip_prefix(&prefix)?;
  let (state, tail) = rest.split_once(" -f description=")?;
  let (desc, _) = tail.split_once(" -f target_url=")?;
  Some((state.to_owned(), desc.to_owned()))
}

fn run_sweep(
  replay: &Replay,
  world: &[GroupSuite],
  draft: bool,
  threads: bool,
  mergeable: &str,
  readable: bool,
  poison_pr: bool,
) -> ((String, String), (String, String)) {
  let r = Run::new(1);
  let mut g = graph(1);
  let (pr_nodes, mut lines) = pr_green_suites();
  let row = pr(&mut g, 1);
  row["isDraft"] = json!(draft);
  row["createdAt"] = json!(CREATED);
  row["ready"] = json!({"nodes": [{"createdAt": READY}]});
  row["pushed"] = json!({"nodes": []});
  row["mergeable"] = json!(mergeable);
  let pr_commit = &mut row["commits"]["nodes"][0]["commit"];
  pr_commit["status"] = status_json(&replay.published_pr);
  let pr_total = if poison_pr { 101 } else { pr_nodes.len() };
  pr_commit["checkSuites"] = json!({"totalCount": pr_total, "pageInfo": {"hasNextPage": false}, "nodes": pr_nodes});
  if threads {
    block(&mut g, 1);
  }

  let group_nodes = world
    .iter()
    .enumerate()
    .map(|(idx, s)| {
      let id = 100 + idx;
      lines.push_str(&format!("S{id} {}\n", group_suite_check_runs(s)));
      let (status, conclusion) = match s.state {
        | "queued" => ("QUEUED", Value::Null),
        | "running" => ("IN_PROGRESS", Value::Null),
        | "success" => ("COMPLETED", json!("SUCCESS")),
        | "cancelled" => ("COMPLETED", json!("CANCELLED")),
        | _ => ("COMPLETED", json!("FAILURE")),
      };
      let event = if s.ev { "merge_group" } else { "pull_request" };
      let file = if s.file { wf_path(s.wf) } else { ".github/workflows/foreign.yml" };
      json!({
        "id": format!("S{id}"),
        "databaseId": id,
        "status": status,
        "conclusion": conclusion,
        "workflowRun": {"databaseId": id, "event": event, "createdAt": READY, "file": {"path": file}}
      })
    })
    .collect::<Vec<_>>();
  let group_total = if readable { group_nodes.len() } else { 101 };
  with_merge_queue(
    &mut g,
    json!([{
      "headCommit": {
        "oid": sha(GROUP_SHA_ID),
        "status": status_json(&replay.published_group),
        "checkSuites": {"totalCount": group_total, "pageInfo": {"hasNextPage": false}, "nodes": group_nodes}
      },
      "pullRequest": {"number": 1}
    }]),
  );
  r.set("graph-default", g);
  fs::write(r.0.join("checks"), lines).unwrap();
  assert!(r.ci_sweep(), "{}", r.log("stderr"));
  let accepted = r.log("accepted");
  assert_eq!(r.log("post"), accepted, "attempted writes must equal accepted writes");
  let pr_written = extract_write(&accepted, &sha(1))
    .or_else(|| replay.published_pr.clone())
    .expect("PR head needs a published status");
  let group_written = extract_write(&accepted, &sha(GROUP_SHA_ID))
    .or_else(|| replay.published_group.clone())
    .expect("merge_group head needs a published status");
  (pr_written, group_written)
}

type GroupStepOutcome = ((String, String), (String, String));

fn unmutated_cache() -> &'static Mutex<BTreeMap<(usize, &'static str), GroupStepOutcome>> {
  static CACHE: OnceLock<Mutex<BTreeMap<(usize, &'static str), GroupStepOutcome>>> = OnceLock::new();
  CACHE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn run_parallel<T: Sync>(items: &[T], f: impl Fn(&T) + Sync) {
  let next = AtomicUsize::new(0);
  let workers = thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 8)).min(items.len().max(1));
  thread::scope(|scope| {
    for _ in 0..workers {
      scope.spawn(|| loop {
        let idx = next.fetch_add(1, Ordering::Relaxed);
        let Some(item) = items.get(idx) else {
          break;
        };
        f(item);
      });
    }
  });
}

impl Replay {
  fn advance(&mut self, action: &'static str, suites: Vec<GroupSuite>) {
    if matches!(
      action,
      "enterQueue"
        | "mainPassedLeanWaiting"
        | "docsOnlyPasses"
        | "preflightFails"
        | "testsSkippedOutsideDocs"
        | "allJobsSkipped"
        | "docsWithFast"
        | "leanGateSkipped"
        | "readinessTestsSkipped"
        | "pullRequestEventIgnored"
        | "foreignFileIgnored"
        | "unreadableGroupSuites"
        | "unknownMergeablePasses"
        | "unknownMergeableBlockedByDraft"
        | "unknownMergeableWaitingOnCi"
        | "unknownMergeableFailedCi"
    ) {
      self.published_group = None;
    }
    if matches!(action, "unknownMergeableBlockedByDraft") {
      self.published_pr = None;
    }
    let phase = self.state.phase + 1;
    let mutant = self.mutant.filter(|(at, _)| *at == phase).map(|(_, m)| m);
    let mut world = suites;
    let mut draft = self.draft;
    let mut threads = self.threads;
    let mut mergeable = self.mergeable;
    let mut poison_pr = false;
    match mutant {
      | Some(Mutant::AllPassed) => world = all_passed("passed"),
      | Some(Mutant::SingleJobMissing) => world = all_passed("singlemissing"),
      | Some(Mutant::SingleJobRunning) => world = all_passed("singlerunning"),
      | Some(Mutant::AcceptPullRequestEvent) => {
        for s in &mut world {
          s.ev = true;
        }
      },
      | Some(Mutant::AcceptForeignFile) => {
        for s in &mut world {
          s.file = true;
        }
      },
      | Some(Mutant::IgnorePrBlocker) => {
        threads = false;
        if mergeable == "CONFLICTING" {
          mergeable = "MERGEABLE";
        }
      },
      | Some(Mutant::IgnoreDraft) => draft = false,
      | Some(Mutant::PoisonPrHead) => poison_pr = true,
      | Some(Mutant::UnknownPassesPrHead) => mergeable = "MERGEABLE",
      | Some(Mutant::UnknownBlocksMergeGroup) | None => {},
    }
    let key = (phase, action);
    let (pr_written, mut group_written) = if self.mutant.is_some() && mutant.is_none() {
      let cached = unmutated_cache().lock().unwrap().get(&key).cloned();
      match cached {
        | Some(outcome) => outcome,
        | None => {
          let outcome = run_sweep(self, &world, draft, threads, mergeable, self.readable, poison_pr);
          unmutated_cache().lock().unwrap().insert(key, outcome.clone());
          outcome
        },
      }
    } else {
      let outcome = run_sweep(self, &world, draft, threads, mergeable, self.readable, poison_pr);
      if self.mutant.is_none() {
        unmutated_cache().lock().unwrap().insert(key, outcome.clone());
      }
      outcome
    };
    if matches!(mutant, Some(Mutant::UnknownBlocksMergeGroup)) && mergeable == "UNKNOWN" {
      group_written = ("pending".into(), "#1 Mergeability pending (recalculating), 0 unresolved review threads".into());
    }
    self.state = StateView { phase, pr_status: pr_written.0.clone(), group_status: group_written.0.clone() };
    *self.observed.borrow_mut() = (self.state.clone(), action);
    self.published_pr = Some(pr_written);
    self.published_group = Some(group_written);
  }
}

impl State<Replay> for StateView {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.state.clone())
  }
}

impl Driver for Replay {
  type State = StateView;

  fn step(&mut self, step: &Step) -> Result {
    switch!(step {
      init => {
        *self = Replay {
          state: StateView { phase: 0, pr_status: "success".into(), group_status: "unpublished".into() },
          mergeable: "MERGEABLE",
          readable: true,
          published_pr: Some(("success".into(), "#1 No conflict, 0 unresolved review threads".into())),
          mutant: self.mutant,
          observed: Rc::clone(&self.observed),
          ..Replay::default()
        };
      },
      enterQueue => self.advance("enterQueue", vec![
        suite("Main PR CI", "queued", "missing", "none"),
        suite("Lean Verify", "queued", "missing", "none"),
        suite("PR readiness tests", "queued", "missing", "none"),
      ]),
      stage1Running => self.advance("stage1Running", vec![
        suite("Main PR CI", "running", "missing", "running"),
        suite("Lean Verify", "running", "running", "none"),
        suite("PR readiness tests", "running", "running", "none"),
      ]),
      shard1DoneShard2Running => self.advance("shard1DoneShard2Running", vec![
        suite("Main PR CI", "success", "success", "shard2running"),
        suite("Lean Verify", "success", "success", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      shard2Missing => self.advance("shard2Missing", vec![
        suite("Main PR CI", "success", "success", "shard2missing"),
        suite("Lean Verify", "success", "success", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      singleJobTestsSucceeded => self.advance("singleJobTestsSucceeded", vec![
        suite("Main PR CI", "success", "success", "singlepassed"),
        suite("Lean Verify", "success", "success", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      mainPassedLeanWaiting => self.advance("mainPassedLeanWaiting", vec![
        suite("Main PR CI", "success", "success", "passed"),
        suite("Lean Verify", "running", "missing", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      leanGateMissing => self.advance("leanGateMissing", vec![
        suite("Main PR CI", "success", "success", "passed"),
        suite("Lean Verify", "success", "missing", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      testsWaiting => self.advance("testsWaiting", vec![
        suite("Main PR CI", "success", "success", "passed"),
        suite("Lean Verify", "success", "success", "none"),
        suite("PR readiness tests", "running", "running", "none"),
      ]),
      allGreen => self.advance("allGreen", all_passed("passed")),
      reviewThreadOpens => { self.threads = true; self.advance("reviewThreadOpens", all_passed("passed")) },
      reviewThreadResolved => { self.threads = false; self.advance("reviewThreadResolved", all_passed("passed")) },
      conflictAppears => { self.mergeable = "CONFLICTING"; self.advance("conflictAppears", all_passed("passed")) },
      conflictResolved => { self.mergeable = "MERGEABLE"; self.advance("conflictResolved", all_passed("passed")) },
      prBecomesDraft => { self.draft = true; self.advance("prBecomesDraft", all_passed("passed")) },
      prReadyAgain => { self.draft = false; self.advance("prReadyAgain", all_passed("passed")) },
      docsOnlyPasses => self.advance("docsOnlyPasses", all_passed("docs")),
      preflightFails => self.advance("preflightFails", vec![
        suite("Main PR CI", "cancelled", "failure", "failed"),
        suite("Lean Verify", "success", "success", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      rerunRunning => self.advance("rerunRunning", vec![
        suite("Main PR CI", "running", "missing", "running"),
        suite("Lean Verify", "success", "success", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      rerunPasses => self.advance("rerunPasses", all_passed("passed")),
      testsSkippedOutsideDocs => self.advance("testsSkippedOutsideDocs", all_passed("testsskipped")),
      allJobsSkipped => self.advance("allJobsSkipped", all_passed("allskipped")),
      docsWithFast => self.advance("docsWithFast", all_passed("docswithfast")),
      leanGateSkipped => self.advance("leanGateSkipped", vec![
        suite("Main PR CI", "success", "success", "passed"),
        suite("Lean Verify", "success", "skipped", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      readinessTestsSkipped => self.advance("readinessTestsSkipped", vec![
        suite("Main PR CI", "success", "success", "passed"),
        suite("Lean Verify", "success", "success", "none"),
        suite("PR readiness tests", "success", "skipped", "none"),
      ]),
      pullRequestEventIgnored => self.advance("pullRequestEventIgnored", vec![
        GroupSuite { wf: "Main PR CI", ev: false, file: true, state: "success", gate: "success", jobs: "passed" },
        suite("Lean Verify", "success", "success", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      foreignFileIgnored => self.advance("foreignFileIgnored", vec![
        GroupSuite { wf: "Main PR CI", ev: true, file: false, state: "success", gate: "success", jobs: "passed" },
        suite("Lean Verify", "success", "success", "none"),
        suite("PR readiness tests", "success", "success", "none"),
      ]),
      unreadableGroupSuites => { self.readable = false; self.advance("unreadableGroupSuites", all_passed("passed")) },
      unknownMergeablePasses => {
        self.readable = true;
        self.draft = false;
        self.threads = false;
        self.mergeable = "UNKNOWN";
        self.advance("unknownMergeablePasses", all_passed("passed"))
      },
      unknownMergeableBlockedByThread => {
        self.threads = true;
        self.advance("unknownMergeableBlockedByThread", all_passed("passed"))
      },
      unknownMergeableBlockedByDraft => {
        self.threads = false;
        self.draft = true;
        self.advance("unknownMergeableBlockedByDraft", all_passed("passed"))
      },
      unknownMergeableWaitingOnCi => {
        self.draft = false;
        self.advance("unknownMergeableWaitingOnCi", vec![
          suite("Main PR CI", "success", "success", "passed"),
          suite("Lean Verify", "running", "missing", "none"),
          suite("PR readiness tests", "success", "success", "none"),
        ])
      },
      unknownMergeableFailedCi => {
        self.advance("unknownMergeableFailedCi", vec![
          suite("Main PR CI", "failure", "failure", "failed"),
          suite("Lean Verify", "success", "success", "none"),
          suite("PR readiness tests", "success", "success", "none"),
        ])
      },
    })
  }
}

fn config(name: &str, max_steps: usize) -> Config<RunConfig> {
  Config {
    test_name:  name.into(),
    gen_config: RunConfig {
      spec:        SPEC.into(),
      main:        None,
      init:        None,
      step:        Some("mbtStep".into()),
      max_samples: Some(1),
      max_steps:   Some(max_steps),
      seed:        "0x2082".into(),
    },
  }
}

fn diverges(phase: usize, action: &'static str, mutant: Mutant, expected_pr: &str, expected_group: &str) {
  let driver = Replay { mutant: Some((phase, mutant)), ..Replay::default() };
  let observed = Rc::clone(&driver.observed);
  let err = run_test(driver, config(&format!("{mutant:?} at {action}"), phase)).expect_err("mutant survived");
  assert!(err.to_string().contains("State invariant failed"), "{mutant:?} must diverge on status: {err:#}");
  let expected = StateView { phase, pr_status: expected_pr.into(), group_status: expected_group.into() };
  assert_eq!(
    *observed.borrow(),
    (expected, action),
    "{mutant:?} must diverge at step {phase} ({action}) with pr={expected_pr}, group={expected_group}"
  );
}

#[test]
fn replays_ci_success_on_merge_group_commits() {
  let driver = Replay::default();
  let observed = Rc::clone(&driver.observed);
  run_test(driver, config("ci_success merge_group", 32)).unwrap_or_else(|err| panic!("{err}: {:?}", observed.borrow()));
  assert_eq!(observed.borrow().0.phase, 32, "all 32 merge_group scenes must run");
}

#[test]
fn rejects_merge_group_success_while_required_checks_wait_or_missing() {
  let cases = [
    (1, "enterQueue", Mutant::AllPassed, "success", "success"),
    (3, "shard1DoneShard2Running", Mutant::AllPassed, "success", "success"),
    (4, "shard2Missing", Mutant::AllPassed, "success", "success"),
    (5, "singleJobTestsSucceeded", Mutant::SingleJobMissing, "success", "pending"),
    (5, "singleJobTestsSucceeded", Mutant::SingleJobRunning, "success", "pending"),
    (7, "leanGateMissing", Mutant::AllPassed, "success", "success"),
  ];
  run_parallel(&cases, |&(phase, action, mutant, pr_st, group_st)| diverges(phase, action, mutant, pr_st, group_st));
}

#[test]
fn rejects_merge_group_success_on_invalid_shapes_or_foreign_runs() {
  let cases = [
    (20, "testsSkippedOutsideDocs", Mutant::AllPassed, "success", "success"),
    (21, "allJobsSkipped", Mutant::AllPassed, "success", "success"),
    (23, "leanGateSkipped", Mutant::AllPassed, "success", "success"),
    (24, "readinessTestsSkipped", Mutant::AllPassed, "success", "success"),
    (25, "pullRequestEventIgnored", Mutant::AcceptPullRequestEvent, "success", "success"),
    (26, "foreignFileIgnored", Mutant::AcceptForeignFile, "success", "success"),
  ];
  run_parallel(&cases, |&(phase, action, mutant, pr_st, group_st)| diverges(phase, action, mutant, pr_st, group_st));
}

#[test]
fn rejects_merge_group_success_when_pr_blocked_draft_or_unreadable() {
  let cases = [
    (10, "reviewThreadOpens", Mutant::IgnorePrBlocker, "success", "success"),
    (12, "conflictAppears", Mutant::IgnorePrBlocker, "success", "success"),
    (14, "prBecomesDraft", Mutant::IgnoreDraft, "success", "success"),
    (27, "unreadableGroupSuites", Mutant::PoisonPrHead, "pending", "pending"),
    (28, "unknownMergeablePasses", Mutant::UnknownBlocksMergeGroup, "pending", "pending"),
    (28, "unknownMergeablePasses", Mutant::UnknownPassesPrHead, "success", "success"),
    (29, "unknownMergeableBlockedByThread", Mutant::IgnorePrBlocker, "pending", "success"),
    (30, "unknownMergeableBlockedByDraft", Mutant::IgnoreDraft, "pending", "success"),
    (31, "unknownMergeableWaitingOnCi", Mutant::AllPassed, "pending", "success"),
    (32, "unknownMergeableFailedCi", Mutant::AllPassed, "pending", "success"),
  ];
  run_parallel(&cases, |&(phase, action, mutant, pr_st, group_st)| diverges(phase, action, mutant, pr_st, group_st));
}

#[test]
fn merge_group_suites_paginate_and_survive_first_batch_failure() {
  // Paged checkSuites on merge_group head commit (>100 suites) resolve via object(oid:$oid).
  let r = Run::new(1);
  let mut g = graph(1);
  let (pr_nodes, mut lines) = pr_green_suites();
  let row = pr(&mut g, 1);
  row["isDraft"] = json!(false);
  row["createdAt"] = json!(CREATED);
  row["ready"] = json!({"nodes": [{"createdAt": READY}]});
  row["pushed"] = json!({"nodes": []});
  row["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  row["commits"]["nodes"][0]["commit"]["checkSuites"] =
    json!({"totalCount": pr_nodes.len(), "pageInfo": {"hasNextPage": false}, "nodes": pr_nodes});

  let mg_suite = |id: usize, path: &str| {
    json!({
      "id": format!("S{id}"),
      "databaseId": id,
      "status": "COMPLETED",
      "conclusion": "SUCCESS",
      "workflowRun": {"databaseId": id, "event": "merge_group", "createdAt": READY, "file": {"path": path}}
    })
  };
  let mut page1 =
    vec![mg_suite(101, ".github/workflows/lean-verify.yml"), mg_suite(102, ".github/workflows/pr-readiness-tests.yml")];
  for i in 0..98 {
    page1.push(mg_suite(2000 + i, ".github/workflows/other.yml"));
  }
  with_merge_queue(
    &mut g,
    json!([{
      "headCommit": {
        "oid": sha(GROUP_SHA_ID),
        "status": Value::Null,
        "checkSuites": {"totalCount": 101, "pageInfo": {"hasNextPage": true, "endCursor": "mg-c1"}, "nodes": page1}
      },
      "pullRequest": {"number": 1}
    }]),
  );
  let page2 = json!({
    "data": {
      "repository": {
        "object": {
          "oid": sha(GROUP_SHA_ID),
          "checkSuites": {
            "totalCount": 101,
            "pageInfo": {"hasNextPage": false},
            "nodes": [mg_suite(103, ".github/workflows/main-pr-ci.yml")]
          }
        }
      }
    }
  });
  lines.push_str(&format!(
    "S101 {}\nS102 {}\nS103 {}\n",
    group_suite_check_runs(&suite("Lean Verify", "success", "success", "none")),
    group_suite_check_runs(&suite("PR readiness tests", "success", "success", "none")),
    group_suite_check_runs(&suite("Main PR CI", "success", "success", "docs")),
  ));
  fs::write(r.0.join("checks"), lines).unwrap();
  fs::write(r.0.join("suite-page-mg-c1"), page2.to_string()).unwrap();
  r.set("graph-default", g);
  assert!(r.ci_sweep(), "{}", r.log("stderr"));
  let accepted = r.log("accepted");
  assert_eq!(
    extract_write(&accepted, &sha(GROUP_SHA_ID)).map(|(s, _)| s),
    Some("success".into()),
    "paged merge_group suites must publish CI Success=success: {accepted}"
  );

  // Batch 0 fails transiently: standalone mergeQueue fallback still prevents stale success on group
  // head.
  let r = Run::new(1);
  let mut queue_only = json!({"data": {"repository": {}}});
  with_merge_queue(
    &mut queue_only,
    json!([{
      "headCommit": {
        "oid": sha(GROUP_SHA_ID),
        "status": {"contexts": [{"context": "CI Success", "state": "SUCCESS", "description": "#1 CI complete"}]},
        "checkSuites": {"totalCount": 0, "pageInfo": {"hasNextPage": false}, "nodes": []}
      },
      "pullRequest": {"number": 1}
    }]),
  );
  let mut blocked = graph(1);
  let pr_row = pr(&mut blocked, 1);
  pr_row["isDraft"] = json!(false);
  pr_row["createdAt"] = json!(CREATED);
  pr_row["ready"] = json!({"nodes": [{"createdAt": READY}]});
  pr_row["pushed"] = json!({"nodes": []});
  pr_row["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  pr_row["commits"]["nodes"][0]["commit"]["checkSuites"] =
    json!({"totalCount": 0, "pageInfo": {"hasNextPage": false}, "nodes": []});
  block(&mut blocked, 1);
  with_merge_queue(&mut blocked, queue_only["data"]["repository"]["mergeQueue"]["entries"]["nodes"].clone());
  r.set("graph0", json!({"errors": [{"message": "batch 0 transient failure"}]}));
  r.set("graph1", queue_only);
  r.set("graph-default", blocked);
  assert!(r.ci_sweep(), "{}", r.log("stderr"));
  let accepted = r.log("accepted");
  assert!(
    accepted.contains(&format!("/statuses/{} -f context=CI Success -f state=failure", sha(GROUP_SHA_ID))),
    "standalone mergeQueue fallback in ci-success must replace stale success on group head: {accepted}"
  );
}
