// SPDX-License-Identifier: Apache-2.0
// Replays ci_success.qnt through the real `pr-readiness ci-success` (#1269). Each step rebuilds the
// PR as the stubbed GitHub reports it (Draft state, Ready and force-push times, review threads, the
// head's suites and their Main PR CI core jobs, the status already published) and reads the write.
use std::{cell::RefCell, fs, rc::Rc};

use quint_connect::{
  runner::{run_test, Config as ReplayConfig, RunConfig},
  *,
};
use serde_json::json;

use crate::{block, graph, pr, Run, Value};

#[path = "ci_success_recovery.rs"]
mod recovery;

const SPEC: &str = "../specs/ci_success.qnt";
const CREATED: &str = "2026-12-18T10:00:00Z";
const READY: &str = "2026-12-18T12:00:00Z";
const STALE: &str = "2026-12-18T11:00:00Z";
const FORCED: &str = "2026-12-18T12:30:00Z";

/// A world in which the stub disagrees with the trace on purpose.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Mutant {
  /// What branch protection reads: the Draft-time runs as if they were Ready-time ones, with their
  /// skipped core jobs counted as passed.
  BranchProtectionView,
  /// The queued Ready-time runs are reported finished and green before their jobs exist.
  QueuedReportedGreen,
  /// The running Ready-time Main PR CI run is reported finished and green.
  MainDone,
  /// The suites of the previous head are reported for the new head.
  PreviousHead,
  /// The rerun Main PR CI run is still reported cancelled.
  StillCancelled,
  /// The resolved review thread is still reported open.
  ThreadStillOpen,
  /// The failed Ready-time Main PR CI run is hidden, so only the late Draft-time run shows.
  HideReadyTimeMain,
  /// The Main PR CI check job is reported passed while it has no check run yet or still runs.
  CheckReportedDone,
  /// The core job that failed while its run still goes is reported as still running.
  FailedJobStillRunning,
}

#[derive(Clone, Copy, PartialEq)]
struct Suite {
  wf:    &'static str,
  fresh: bool,
  file:  bool,
  pr:    bool,
  late:  bool,
  state: &'static str,
  jobs:  &'static str,
}

const WORKFLOWS: [&str; 1] = ["Main PR CI"];

/// A run of this PR. A late one is a Draft-time run that GitHub created after the Ready event.
fn ran(wf: &'static str, file: bool, pr: bool, late: bool, state: &'static str, jobs: &'static str) -> Suite {
  Suite { wf, fresh: true, file, pr, late, state, jobs: if wf == "Main PR CI" { jobs } else { "none" } }
}

fn suite(wf: &'static str, late: bool, state: &'static str, jobs: &'static str) -> Suite {
  ran(wf, true, true, late, state, jobs)
}

#[derive(Default, Clone, Debug, Eq, PartialEq, serde::Deserialize)]
struct StateView {
  phase:  usize,
  status: String,
}

#[derive(Default)]
struct Cli {
  state:     StateView,
  suites:    Vec<Suite>,
  draft:     bool,
  promoted:  bool,
  forced:    bool,
  threads:   bool,
  published: Option<(String, String)>,
  mutant:    Option<(usize, Mutant)>,
  observed:  Rc<RefCell<(usize, &'static str)>>,
}

fn created(state: &'static str, jobs: &'static str) -> Vec<Suite> {
  WORKFLOWS.map(|wf| suite(wf, false, state, jobs)).to_vec()
}

/// Updates the newest run of `wf` this PR started from its own files, not a late Draft-time one,
/// as the model does.
fn update(mut suites: Vec<Suite>, wf: &str, state: &'static str, jobs: &'static str) -> Vec<Suite> {
  let i = suites.iter().rposition(|s| s.wf == wf && s.file && s.pr && !s.late).unwrap();
  suites[i].state = state;
  suites[i].jobs = if wf == "Main PR CI" { jobs } else { "none" };
  suites
}

fn update_all(suites: Vec<Suite>, state: &'static str, jobs: &'static str) -> Vec<Suite> {
  WORKFLOWS.iter().fold(suites, |s, wf| update(s, wf, state, jobs))
}

const MAIN_PR_CI: &str = ".github/workflows/main-pr-ci.yml";

fn stale(suites: Vec<Suite>) -> Vec<Suite> {
  suites.into_iter().map(|s| Suite { fresh: false, ..s }).collect()
}

/// The conclusions of check-tests, check-lints, fast-gates, check and docs-check.
fn jobs(kind: &str) -> [&'static str; 5] {
  match kind {
    | "none" => ["none", "none", "none", "none", "none"],
    | "running" => ["IN_PROGRESS", "IN_PROGRESS", "IN_PROGRESS", "none", "SKIPPED"],
    | "passed" => ["SUCCESS", "SUCCESS", "SUCCESS", "SUCCESS", "SKIPPED"],
    | "docs" => ["SKIPPED", "SKIPPED", "SKIPPED", "SKIPPED", "SUCCESS"],
    | "skipped" => ["SKIPPED", "SKIPPED", "SUCCESS", "SKIPPED", "SKIPPED"],
    | "nocheck" => ["SUCCESS", "SUCCESS", "SUCCESS", "none", "SKIPPED"],
    | "checkrunning" => ["SUCCESS", "SUCCESS", "SUCCESS", "IN_PROGRESS", "SKIPPED"],
    | _ => ["FAILURE", "CANCELLED", "SUCCESS", "SKIPPED", "SKIPPED"],
  }
}

const CORE: [&str; 5] = ["Run CI / check-tests", "Run CI / check-lints", "Run CI / fast-gates", "Run CI / check", "Run CI / docs-check"];

/// The latest check runs of one suite: the core jobs of a Main PR CI run.
fn check_runs(s: &Suite, kind: &str) -> Value {
  let run = |name: String, token: &str| match token {
    | "QUEUED" | "IN_PROGRESS" => json!({"name": name, "status": token, "conclusion": Value::Null}),
    | conclusion => json!({"name": name, "status": "COMPLETED", "conclusion": conclusion}),
  };
  let mut runs = Vec::new();
  if s.wf == "Main PR CI" {
    for (name, token) in CORE.iter().zip(jobs(kind)).filter(|(_, t)| *t != "none") {
      runs.push(run((*name).to_owned(), token));
    }
  }
  json!(runs)
}

/// Publishes CI Success for one PR and returns the status on its head afterwards.
fn publish(cli: &Cli, world: &[Suite], open: bool, skipped_passes: bool) -> (String, String) {
  let r = Run::new(1);
  let mut g = graph(1);
  let mut lines = String::new();
  let nodes = world
    .iter()
    .enumerate()
    .map(|(i, s)| {
      let id = i + 1;
      let kind = if skipped_passes && s.jobs == "skipped" { "passed" } else { s.jobs };
      lines.push_str(&format!("S{id} {}\n", check_runs(s, kind)));
      let (status, conclusion) = match s.state {
        | "queued" => ("QUEUED", Value::Null),
        | "running" => ("IN_PROGRESS", Value::Null),
        | "success" => ("COMPLETED", json!("SUCCESS")),
        | "cancelled" => ("COMPLETED", json!("CANCELLED")),
        | _ => ("COMPLETED", json!("FAILURE")),
      };
      // A fresh Ready-time run shares the Ready event's second; a late Draft-time run follows the
      // Ready-time runs; after a force-push, a stale run is newer than Ready but older than the push.
      let at = match (s.fresh, s.late, s.wf) {
        | (false, ..) if cli.forced => "2026-12-18T12:00:07Z",
        | (false, ..) => STALE,
        | (true, ..) if cli.forced => "2026-12-18T12:40:00Z",
        | (true, true, _) => "2026-12-18T12:00:20Z",
        | (true, false, _) if cli.promoted => READY,
        | (true, false, _) => "2026-12-18T12:00:07Z",
      };
      let file = if s.file { MAIN_PR_CI } else { ".github/workflows/foreign.yml" };
      let event = if s.pr { "pull_request" } else { "workflow_dispatch" };
      json!({"id":format!("S{id}"),"databaseId":id,"status":status,"conclusion":conclusion,
        "workflowRun":{"databaseId":id,"event":event,"createdAt":at,"file":{"path":file}}})
    })
    .collect::<Vec<_>>();
  let p = pr(&mut g, 1);
  p["isDraft"] = json!(cli.draft);
  p["createdAt"] = json!(CREATED);
  p["ready"] = json!({"nodes": if cli.promoted { json!([{"createdAt": READY}]) } else { json!([]) }});
  p["pushed"] = json!({"nodes": if cli.forced { json!([{"createdAt": FORCED}]) } else { json!([]) }});
  let commit = &mut p["commits"]["nodes"][0]["commit"];
  commit["status"] = cli.published.as_ref().map_or(Value::Null, |(state, description)| {
    json!({"contexts":[{"context":"CI Success","state":state.to_ascii_uppercase(),"description":description}]})
  });
  commit["checkSuites"] = json!({"totalCount":nodes.len(),"nodes":nodes});
  if open {
    block(&mut g, 1);
  }
  r.set("graph-default", g);
  fs::write(r.0.join("checks"), lines).unwrap();
  assert!(r.ci_sweep(), "{}", r.log("stderr"));
  let post = r.log("post");
  let Some(write) = post.lines().last() else {
    return cli.published.clone().expect("a head without a published status gets a write");
  };
  assert_eq!(post.lines().count(), 1, "at most one CI Success write per head");
  assert!(write.contains("context=CI Success"), "{write}");
  let state = write.split_whitespace().find_map(|field| field.strip_prefix("state=")).unwrap();
  let description = write.split_once("description=").unwrap().1.split(" -f ").next().unwrap();
  (state.to_owned(), description.to_owned())
}

impl Cli {
  fn advance(&mut self, action: &'static str, suites: Vec<Suite>) {
    // These actions put the PR on a head that carries no published status yet.
    if matches!(
      action,
      "init"
        | "openDraft"
        | "push"
        | "pushDocs"
        | "pushDraft"
        | "pushDraftPasses"
        | "pushDispatchMain"
        | "pushForeignFileMain"
        | "pushCheckMissing"
        | "pushDraftAgain"
        | "pushOwnRuns"
    ) {
      self.published = None;
    }
    let phase = if action == "init" { 0 } else { self.state.phase + 1 };
    *self.observed.borrow_mut() = (phase, action);
    let mutant = self.mutant.filter(|(at, _)| *at == phase).map(|(_, m)| m);
    let mut world = suites.clone();
    match mutant {
      | Some(Mutant::BranchProtectionView) => {
        world = world.into_iter().map(|s| Suite { fresh: true, ..s }).collect()
      },
      | Some(Mutant::QueuedReportedGreen) => {
        world = world.into_iter().map(|s| if s.fresh { Suite { state: "success", jobs: "passed", ..s } } else { s }).collect()
      },
      | Some(Mutant::MainDone) => world = update(world, "Main PR CI", "success", "passed"),
      | Some(Mutant::PreviousHead) => world = self.suites.clone(),
      | Some(Mutant::HideReadyTimeMain) => {
        let i = world.iter().rposition(|s| s.wf == "Main PR CI" && !s.late).unwrap();
        world.remove(i);
      },
      | Some(Mutant::CheckReportedDone) => world = update(world, "Main PR CI", "success", "passed"),
      | Some(Mutant::FailedJobStillRunning) => world = update(world, "Main PR CI", "running", "running"),
      | Some(Mutant::StillCancelled) => world = update(world, "Main PR CI", "cancelled", "failed"),
      | Some(Mutant::ThreadStillOpen) | None => {},
    }
    let open = self.threads || mutant == Some(Mutant::ThreadStillOpen);
    let published = publish(self, &world, open, mutant == Some(Mutant::BranchProtectionView));
    self.state = StateView { phase, status: published.0.clone() };
    self.published = Some(published);
    self.suites = suites;
  }

  fn ready(&mut self, draft: bool) {
    self.draft = draft;
    self.promoted |= !draft;
  }
}

impl State<Cli> for StateView {
  fn from_driver(driver: &Cli) -> Result<Self> {
    Ok(driver.state.clone())
  }
}

impl Driver for Cli {
  type State = StateView;

  fn step(&mut self, step: &Step) -> Result {
    let s = self.suites.clone();
    switch!(step{
    init=>{
      *self = Cli { mutant: self.mutant, observed: Rc::clone(&self.observed), ..Cli::default() };
      self.ready(true);
      self.advance("init", Vec::new())
    },
    openDraft=>{ self.ready(true); self.advance("openDraft", created("queued", "none")) },
    draftRunPasses=>self.advance("draftRunPasses", update_all(s, "success", "skipped")),
    promote=>{ self.ready(false); self.advance("promote", stale(s)) },
    readyQueued=>self.advance("readyQueued", [s, created("queued", "none")].concat()),
    readyRunning=>self.advance("readyRunning", update_all(s, "running", "running")),
    mainPasses=>self.advance("mainPasses", update(s, "Main PR CI", "success", "passed")),
    rerunMain=>self.advance("rerunMain", update(s, "Main PR CI", "running", "running")),
    rerunFails=>self.advance("rerunFails", update(s, "Main PR CI", "failure", "failed")),
    rerunPasses=>self.advance("rerunPasses", update(s, "Main PR CI", "success", "passed")),
    push=>self.advance("push", created("queued", "none")),
    pushPasses=>self.advance("pushPasses", update_all(s, "success", "passed")),
    pushDocs=>self.advance("pushDocs", created("queued", "none")),
    docsPass=>self.advance("docsPass", update_all(s, "success", "docs")),
    pushDraft=>{ self.ready(true); self.advance("pushDraft", created("queued", "none")) },
    readyAgain=>{ self.ready(false); self.advance("readyAgain", stale(s)) },
    readyRunsPass=>self.advance("readyRunsPass", [s, created("success", "passed")].concat()),
    convertedToDraft=>{ self.ready(true); self.advance("convertedToDraft", s) },
    readyOnceMore=>{ self.ready(false); self.advance("readyOnceMore", stale(s)) },
    readyRunsQueued=>self.advance("readyRunsQueued", [s, created("queued", "none")].concat()),
    lateDraftRuns=>self.advance("lateDraftRuns", [s, vec![suite("Main PR CI", true, "success", "skipped")]].concat()),
    readyMainFails=>self.advance("readyMainFails", update(s, "Main PR CI", "failure", "failed")),
    readyMainRerunPasses=>self.advance("readyMainRerunPasses", update(s, "Main PR CI", "success", "passed")),
    toDraft=>{ self.ready(true); self.advance("toDraft", s) },
    pushDraftPasses=>self.advance("pushDraftPasses", created("success", "skipped")),
    readyLateMainOnly=>{
      self.ready(false);
      self.advance("readyLateMainOnly", [stale(s), vec![suite("Main PR CI", true, "success", "skipped")]].concat())
    },
    readyMainArrives=>self.advance("readyMainArrives", [s, vec![suite("Main PR CI", false, "success", "passed")]].concat()),
    mainCancelled=>self.advance("mainCancelled", update(s, "Main PR CI", "cancelled", "failed")),
    mainRerunPasses=>self.advance("mainRerunPasses", update(s, "Main PR CI", "success", "passed")),
    pushDispatchMain=>self.advance("pushDispatchMain", vec![ran("Main PR CI", true, false, false, "success", "passed")]),
    pushForeignFileMain=>self.advance("pushForeignFileMain", vec![ran("Main PR CI", false, true, false, "success", "passed")]),
    mainArrives=>self.advance("mainArrives", [s, vec![suite("Main PR CI", false, "success", "passed")]].concat()),
    forcePushBack=>{ self.forced = true; self.advance("forcePushBack", stale(s)) },
    pushOwnRuns=>{ self.forced = false; self.advance("pushOwnRuns", created("success", "passed")) },
    mainFailsAgain=>self.advance("mainFailsAgain", [s, vec![suite("Main PR CI", false, "failure", "failed")]].concat()),
    mainReopened=>self.advance("mainReopened", [s, vec![suite("Main PR CI", false, "success", "passed")]].concat()),
    pushCheckMissing=>self.advance("pushCheckMissing", created("success", "nocheck")),
    checkRuns=>self.advance("checkRuns", update(s, "Main PR CI", "success", "checkrunning")),
    checkPasses=>self.advance("checkPasses", update(s, "Main PR CI", "success", "passed")),
    mainRunAgain=>self.advance("mainRunAgain", [s, vec![suite("Main PR CI", false, "running", "running")]].concat()),
    mainJobFailsEarly=>self.advance("mainJobFailsEarly", update(s, "Main PR CI", "running", "failed")),
    pushDraftAgain=>{ self.ready(true); self.advance("pushDraftAgain", created("queued", "none")) },
    draftRunCancelled=>self.advance("draftRunCancelled", update(update_all(s, "success", "skipped"), "Main PR CI", "cancelled", "failed")),
    draftRerun=>self.advance("draftRerun", update(s, "Main PR CI", "running", "running")),
    draftRerunPasses=>self.advance("draftRerunPasses", update(s, "Main PR CI", "success", "skipped")),
    threadOpens=>{ self.threads = true; self.advance("threadOpens", s) },
    threadResolved=>{ self.threads = false; self.advance("threadResolved", s) }
    })
  }
}

#[quint_run(spec = "../specs/ci_success.qnt", max_samples = 1, max_steps = 46)]
fn draft_ready_rerun_push_docs_and_recovery() -> impl Driver {
  Cli::default()
}

fn diverges(phase: usize, action: &'static str, mutant: Mutant) {
  let driver = Cli { mutant: Some((phase, mutant)), ..Default::default() };
  let observed = Rc::clone(&driver.observed);
  let config = ReplayConfig {
    test_name:  format!("{mutant:?}"),
    gen_config: RunConfig {
      spec:        SPEC.into(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(phase),
      seed:        "0x1269".into(),
    },
  };
  let err = run_test(driver, config).expect_err("mutant survived");
  assert!(err.to_string().contains("State invariant failed"), "{mutant:?} must diverge on status: {err}");
  assert_eq!(*observed.borrow(), (phase, action), "{mutant:?} must diverge at step {phase} ({action})");
}

#[test]
fn rejects_success_from_draft_time_runs_only() {
  diverges(3, "promote", Mutant::BranchProtectionView);
}

#[test]
fn rejects_success_while_the_ready_time_run_is_queued() {
  diverges(4, "readyQueued", Mutant::QueuedReportedGreen);
}

#[test]
fn rejects_stale_or_early_ci_evidence() {
  diverges(5, "readyRunning", Mutant::MainDone);
  diverges(10, "push", Mutant::PreviousHead);
}

#[test]
fn rejects_success_from_a_late_draft_time_run() {
  diverges(21, "readyMainFails", Mutant::HideReadyTimeMain);
}

#[test]
fn rejects_a_core_job_reported_in_a_state_it_is_not_in() {
  diverges(36, "pushCheckMissing", Mutant::CheckReportedDone);
  diverges(37, "checkRuns", Mutant::CheckReportedDone);
  diverges(40, "mainJobFailsEarly", Mutant::FailedJobStillRunning);
}

#[test]
fn rejects_a_failure_that_outlives_its_rerun_or_its_blocker() {
  diverges(43, "draftRerun", Mutant::StillCancelled);
  diverges(46, "threadResolved", Mutant::ThreadStillOpen);
}
