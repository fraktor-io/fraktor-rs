// SPDX-License-Identifier: Apache-2.0
// Replays ci_success.qnt and ci_success_tag.qnt through the real `pr-readiness ci-success` (#1269).
// Each step rebuilds the PR as the stubbed GitHub reports it: Draft state, Ready and force-push
// times, review threads, the head's suites with their event and workflow file, the latest check
// runs of each suite (the Main PR CI core jobs and the "CI Success tag #<PR>" job), and the status
// already published. It reads the write. Each model leaves the other's workflows out, so the replay
// adds them as passed runs on every head: Lean Verify and PR readiness tests to ci_success.qnt,
// Main PR CI to ci_success_tag.qnt.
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
  runner::{run_test, Config as ReplayConfig, RunConfig},
  *,
};
use serde_json::json;

use crate::{block, graph, pr, sha, Run, Value};

#[path = "ci_success_merge_group.rs"]
mod merge_group;
#[path = "ci_success_recovery.rs"]
mod recovery;
#[path = "ci_success_suite_isolation.rs"]
mod suite_isolation;

const SPEC: &str = "../specs/ci_success.qnt";
const TAG_SPEC: &str = "../specs/ci_success_tag.qnt";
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
  /// The previous sweep's suites are reported again.
  PreviousHead,
  /// The rerun Main PR CI run is still reported cancelled.
  StillCancelled,
  /// The resolved review thread is still reported open.
  ThreadStillOpen,
  /// The failed Ready-time Main PR CI run is hidden, so only the late Draft-time run shows.
  HideReadyTimeMain,
  /// The Main PR CI check job is reported passed while it has no check run yet or still runs.
  CheckReportedDone,
  GateReportedDone,
  /// The core job that failed while its run still goes is reported as still running.
  FailedJobStillRunning,
  /// The newest Lean Verify run is reported successful while it still runs.
  LeanDone,
  /// The failed Ready-time Lean Verify run is hidden, so only the late Draft-time run shows.
  HideReadyTimeLean,
  /// The failed PR readiness tests run is reported green.
  TestsGreen,
  /// The runs of another PR on the same commit carry this PR's tag.
  OtherTagged,
  /// A late Draft-time run carries this PR's tag.
  LateDraftTagged,
  /// A finished tag job is mistaken for a finished suite.
  SuiteDone,
  /// The rule before #1864: a run whose tag job did not succeed is ignored like a Draft-time run.
  TagIgnored,
  /// A non-passing core job shape is reported as passed or docs-only.
  ShapeReportedPassed,
}

/// Which model a replay follows.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Kind {
  /// ci_success.qnt: the Main PR CI runs and their core jobs, Draft, review threads and recovery.
  #[default]
  Counting,
  /// ci_success_tag.qnt: the Lean Verify and PR readiness tests runs, counted by their tag.
  Tag,
}

impl Kind {
  fn spec(self) -> &'static str {
    match self {
      | Kind::Counting => SPEC,
      | Kind::Tag => TAG_SPEC,
    }
  }

  /// The workflows whose runs the model describes.
  fn workflows(self) -> &'static [&'static str] {
    match self {
      | Kind::Counting => &["Main PR CI"],
      | Kind::Tag => &["Lean Verify", "PR readiness tests"],
    }
  }

  /// The other model's workflows, as passed runs of this PR on every head.
  fn passed(self) -> Vec<Suite> {
    match self {
      | Kind::Counting => {
        vec![suite("Lean Verify", false, "success", "none"), suite("PR readiness tests", false, "success", "none")]
      },
      | Kind::Tag => vec![suite("Main PR CI", false, "success", "passed")],
    }
  }
}

#[derive(Clone, Copy, PartialEq)]
struct Suite {
  wf:    &'static str,
  fresh: bool,
  /// mine, draft (skipped), failed, cancelled, other (another PR's number) or none (not finished yet).
  tag:   &'static str,
  file:  bool,
  pr:    bool,
  late:  bool,
  state: &'static str,
  jobs:  &'static str,
}

fn tagged(wf: &'static str, tag: &'static str, file: bool, pr: bool, late: bool, state: &'static str) -> Suite {
  Suite { wf, fresh: true, tag, file, pr, late, state, jobs: "none" }
}

/// A run of this PR. A late one is a Draft-time run that GitHub created after the Ready event, so
/// its tag job was skipped.
fn ran(wf: &'static str, file: bool, pr: bool, late: bool, state: &'static str, jobs: &'static str) -> Suite {
  let run = tagged(wf, if late { "draft" } else { "mine" }, file, pr, late, state);
  Suite { jobs: if wf == "Main PR CI" { jobs } else { "none" }, ..run }
}

fn suite(wf: &'static str, late: bool, state: &'static str, jobs: &'static str) -> Suite {
  ran(wf, true, true, late, state, jobs)
}

/// A run of another PR on the same commit: its tag names that PR.
fn foreign(wf: &'static str, state: &'static str) -> Suite {
  tagged(wf, "other", true, true, false, state)
}

fn finish_suite(suite: &mut Suite) {
  suite.state = if suite.tag == "failed" { "failure" } else { "success" };
  if suite.tag == "none" {
    suite.tag = "mine";
  }
}

#[derive(Default, Clone, Debug, Eq, PartialEq, serde::Deserialize)]
struct StateView {
  phase:  usize,
  status: String,
}

#[derive(Default)]
struct Cli {
  kind:      Kind,
  state:     StateView,
  suites:    Vec<Suite>,
  draft:     bool,
  promoted:  bool,
  forced:    bool,
  threads:   bool,
  published: Option<(String, String)>,
  mutant:    Option<(usize, Mutant)>,
  observed:  Rc<RefCell<(StateView, &'static str)>>,
}

fn created(k: Kind, state: &'static str, jobs: &'static str) -> Vec<Suite> {
  k.workflows().iter().map(|wf| suite(wf, false, state, jobs)).collect()
}

/// Runs started while the PR is a Draft: their tag job is skipped.
fn created_draft(k: Kind, state: &'static str, jobs: &'static str) -> Vec<Suite> {
  created(k, state, jobs).into_iter().map(|s| Suite { tag: "draft", ..s }).collect()
}

/// Updates the newest run of `wf` this PR started from its own files, not a late Draft-time one,
/// as the model does.
fn update(mut suites: Vec<Suite>, wf: &str, state: &'static str, jobs: &'static str) -> Vec<Suite> {
  let i = suites.iter().rposition(|s| s.wf == wf && s.tag != "other" && s.file && s.pr && !s.late).unwrap();
  suites[i].state = state;
  suites[i].jobs = if wf == "Main PR CI" { jobs } else { "none" };
  suites
}

fn update_all(k: Kind, suites: Vec<Suite>, state: &'static str, jobs: &'static str) -> Vec<Suite> {
  k.workflows().iter().fold(suites, |s, wf| update(s, wf, state, jobs))
}

/// A second Lean Verify run of this PR next to green runs on the same head.
fn beside_green(k: Kind, tag: &'static str, state: &'static str) -> Vec<Suite> {
  [created(k, "success", "none"), vec![tagged("Lean Verify", tag, true, true, false, state)]].concat()
}

fn path(wf: &str) -> &'static str {
  match wf {
    | "Main PR CI" => ".github/workflows/main-pr-ci.yml",
    | "Lean Verify" => ".github/workflows/lean-verify.yml",
    | _ => ".github/workflows/pr-readiness-tests.yml",
  }
}

fn stale(suites: Vec<Suite>) -> Vec<Suite> {
  suites.into_iter().map(|s| Suite { fresh: false, ..s }).collect()
}

/// The conclusions of check-tests, check-lints, fast-gates, check and docs-check.
fn jobs(kind: &str) -> [&'static str; 5] {
  match kind {
    | "none" => ["none", "none", "none", "none", "none"],
    | "running" => ["IN_PROGRESS", "IN_PROGRESS", "IN_PROGRESS", "none", "SKIPPED"],
    | "passed" | "nogate" | "gaterunning" | "gatecancelled" | "gateskipped" => {
      ["SUCCESS", "SUCCESS", "SUCCESS", "SUCCESS", "SKIPPED"]
    },
    | "docs" => ["SKIPPED", "SKIPPED", "SKIPPED", "SKIPPED", "SUCCESS"],
    // A Draft-time run skips the caller of ci.yml, so GitHub lists none of its jobs.
    | "skipped" => ["none", "none", "none", "none", "none"],
    | "nocheck" => ["SUCCESS", "SUCCESS", "SUCCESS", "none", "SKIPPED"],
    | "checkrunning" => ["SUCCESS", "SUCCESS", "SUCCESS", "IN_PROGRESS", "SKIPPED"],
    | "fastskipped" => ["SUCCESS", "SUCCESS", "SKIPPED", "SUCCESS", "SKIPPED"],
    | "mixedtrio" => ["SUCCESS", "SKIPPED", "SUCCESS", "SUCCESS", "SKIPPED"],
    | "docswithfast" => ["SKIPPED", "SKIPPED", "SUCCESS", "SKIPPED", "SUCCESS"],
    | _ => ["FAILURE", "CANCELLED", "SUCCESS", "SKIPPED", "SKIPPED"],
  }
}

const CORE: [&str; 5] =
  ["Run CI / check-tests", "Run CI / check-lints", "Run CI / fast-gates", "Run CI / check", "Run CI / docs-check"];

/// The latest check runs of one suite: the core jobs of a Main PR CI run, and the tag job of any
/// run once it has started.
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
    match kind {
      | "none" | "nogate" => {},
      | "skipped" => {
        runs.push(run("Run CI".into(), "SKIPPED"));
        runs.push(run("Fraktor CI Gate".into(), "SKIPPED"));
      },
      | "gaterunning" => runs.push(run("Fraktor CI Gate".into(), "IN_PROGRESS")),
      | "gatecancelled" => runs.push(run("Fraktor CI Gate".into(), "CANCELLED")),
      | "gateskipped" => runs.push(run("Fraktor CI Gate".into(), "SKIPPED")),
      | _ => runs.push(run("Fraktor CI Gate".into(), "SUCCESS")),
    }
  }
  if s.state != "queued" {
    runs.push(match s.tag {
      | "mine" => run("CI Success tag #1".into(), "SUCCESS"),
      | "draft" => run("CI Success tag #1".into(), "SKIPPED"),
      | "failed" => run("CI Success tag #1".into(), "FAILURE"),
      | "cancelled" => run("CI Success tag #1".into(), "CANCELLED"),
      | "none" => run("CI Success tag #1".into(), "IN_PROGRESS"),
      | _ => run("CI Success tag #2".into(), "SUCCESS"),
    });
  }
  json!(runs)
}

/// Every required workflow passed on both heads. Without readable evidence the check runs cannot be
/// listed.
pub(super) fn passed_runs(run: &Run, g: &mut Value, readable: bool) {
  let mut lines = String::new();
  for number in 1..=2 {
    let suites = ["Main PR CI", "Lean Verify", "PR readiness tests"].map(|wf| suite(wf, false, "success", "passed"));
    let nodes = suites.iter().enumerate().map(|(i, s)| {
      let id = number * 10 + i;
      let checks = check_runs(s, "passed").to_string();
      lines.push_str(&format!("S{id} {}\n", checks.replace("tag #1", &format!("tag #{number}"))));
      json!({"id":format!("S{id}"),"databaseId":id,"status":"COMPLETED","conclusion":"SUCCESS",
        "workflowRun":{"databaseId":id,"event":"pull_request","createdAt":CREATED,"file":{"path":path(s.wf)}}})
    });
    let nodes = nodes.collect::<Vec<_>>();
    let row = pr(g, number);
    row["isDraft"] = json!(false);
    row["createdAt"] = json!(CREATED);
    row["ready"] = json!({"nodes":[]});
    row["pushed"] = json!({"nodes":[]});
    row["commits"]["nodes"][0]["commit"]["checkSuites"] =
      json!({"totalCount":nodes.len(),"pageInfo":{"hasNextPage":false},"nodes":nodes});
  }
  fs::write(run.0.join("checks"), lines).unwrap();
  if !readable {
    fs::write(run.0.join("suites-fail"), "").unwrap();
  }
}

/// Publishes CI Success for one PR and returns the status on its head afterwards.
fn publish(cli: &Cli, world: &[Suite], open: bool, skipped_passes: bool) -> (String, String) {
  let r = Run::new(1);
  let mut g = graph(1);
  let mut lines = String::new();
  let nodes = world
    .iter()
    .chain(&cli.kind.passed())
    .enumerate()
    .map(|(i, s)| {
      let id = i + 1;
      let kind = if skipped_passes && s.jobs == "skipped" { "passed" } else { s.jobs };
      lines.push_str(&format!("S{id} {}\n", check_runs(s, kind)));
      let (status, conclusion) = match s.state {
        | "queued" => ("QUEUED", Value::Null),
        | "running" => ("IN_PROGRESS", Value::Null),
        | "success" if kind == "skipped" => ("COMPLETED", json!("SKIPPED")),
        | "success" => ("COMPLETED", json!("SUCCESS")),
        | "cancelled" => ("COMPLETED", json!("CANCELLED")),
        | _ => ("COMPLETED", json!("FAILURE")),
      };
      // A fresh Ready-time run shares the Ready event's second; a late Draft-time run follows the
      // Ready-time runs; after a force-push, a stale run is newer than Ready but older than the
      // push.
      let at = match (s.fresh, s.late, s.wf) {
        | (false, ..) if cli.forced => "2026-12-18T12:00:07Z",
        | (false, ..) => STALE,
        | (true, ..) if cli.forced => "2026-12-18T12:40:00Z",
        | (true, true, _) => "2026-12-18T12:00:20Z",
        | (true, false, _) if cli.promoted => READY,
        | (true, false, _) => "2026-12-18T12:00:07Z",
      };
      let file = if s.file { path(s.wf) } else { ".github/workflows/foreign.yml" };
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
  commit["checkSuites"] = json!({"totalCount":nodes.len(),"pageInfo":{"hasNextPage":false},"nodes":nodes});
  if open {
    block(&mut g, 1);
  }
  r.set("graph-default", g);
  fs::write(r.0.join("checks"), lines).unwrap();
  assert!(r.ci_sweep(), "{}", r.log("stderr"));
  let accepted = r.log("accepted");
  let write = accepted_status(&r.log("post"), &accepted).unwrap_or_else(|reason| panic!("{reason}: {accepted}"));
  write.or_else(|| cli.published.clone()).expect("a head without a published status needs an accepted write")
}

fn accepted_status(attempt: &str, accepted: &str) -> std::result::Result<Option<(String, String)>, &'static str> {
  if attempt != accepted {
    return Err("accepted status differs from the attempted write");
  }
  if accepted.is_empty() {
    return Ok(None);
  }
  if accepted.lines().count() != 1 {
    return Err("expected one accepted write per head");
  }
  let fields =
    accepted.strip_prefix(&format!("api repos/o/r/statuses/{} -f ", sha(1))).ok_or("wrong status destination")?;
  let fields = fields.strip_prefix("context=CI Success -f state=").ok_or("wrong status context")?;
  let (status, rest) = fields.split_once(" -f description=").ok_or("missing description")?;
  let (description, _) = rest.split_once(" -f target_url=").ok_or("missing target URL")?;
  Ok(Some((status.to_owned(), description.to_owned())))
}

#[test]
fn checks_the_accepted_state_context_and_destination() {
  let write = format!(
    "api repos/o/r/statuses/{} -f context=CI Success -f state=pending -f description=waiting -f target_url=url\n",
    sha(1)
  );
  let wrong_head = write.replace(&sha(1), &sha(2));
  let wrong_context = write.replace("CI Success", "CI Success extra");
  assert_eq!(accepted_status(&write, &write), Ok(Some(("pending".into(), "waiting".into()))));
  assert_eq!(accepted_status(&wrong_head, &wrong_head), Err("wrong status destination"));
  assert_eq!(accepted_status(&wrong_context, &wrong_context), Err("wrong status context"));
  assert_eq!(
    accepted_status(&write, &write.replace("pending", "failure")),
    Err("accepted status differs from the attempted write")
  );
  assert_eq!(accepted_status(&write, ""), Err("accepted status differs from the attempted write"));
  assert_eq!(accepted_status("", ""), Ok(None));
}

type StepKey = (bool, usize, &'static str);
type PublishedStatus = (String, String);

fn unmutated_cache() -> &'static Mutex<BTreeMap<StepKey, PublishedStatus>> {
  static CACHE: OnceLock<Mutex<BTreeMap<StepKey, PublishedStatus>>> = OnceLock::new();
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
        | "pushDispatchLean"
        | "pushForeignFileTests"
        | "pushWithForeign"
        | "pushDraftRuns"
        | "pushOtherPrLean"
        | "pushGreen"
        | "fastSkipped"
        | "mixedTrio"
        | "docsWithFast"
    ) {
      self.published = None;
    }
    let phase = if action == "init" { 0 } else { self.state.phase + 1 };
    let mutant = self.mutant.filter(|(at, _)| *at == phase).map(|(_, m)| m);
    let mut world = suites.clone();
    match mutant {
      | Some(Mutant::BranchProtectionView) => {
        world = world.into_iter().map(|s| Suite { fresh: true, tag: "mine", ..s }).collect()
      },
      | Some(Mutant::QueuedReportedGreen) => {
        world =
          world.into_iter().map(|s| if s.fresh { Suite { state: "success", jobs: "passed", ..s } } else { s }).collect()
      },
      | Some(Mutant::MainDone) => world = update(world, "Main PR CI", "success", "passed"),
      | Some(Mutant::PreviousHead) => world = self.suites.clone(),
      | Some(Mutant::HideReadyTimeMain) => {
        let i = world.iter().rposition(|s| s.wf == "Main PR CI" && !s.late).unwrap();
        world.remove(i);
      },
      | Some(Mutant::CheckReportedDone | Mutant::GateReportedDone) => {
        world = update(world, "Main PR CI", "success", "passed")
      },
      | Some(Mutant::FailedJobStillRunning) => world = update(world, "Main PR CI", "running", "running"),
      | Some(Mutant::StillCancelled) => world = update(world, "Main PR CI", "cancelled", "failed"),
      | Some(Mutant::LeanDone) => world = update(world, "Lean Verify", "success", "none"),
      | Some(Mutant::HideReadyTimeLean) => {
        let i = world.iter().rposition(|s| s.wf == "Lean Verify" && s.tag == "mine" && !s.late).unwrap();
        world.remove(i);
      },
      | Some(Mutant::TestsGreen) => world = update(world, "PR readiness tests", "success", "none"),
      | Some(Mutant::OtherTagged) => {
        world = world.into_iter().map(|s| if s.tag == "other" { Suite { tag: "mine", ..s } } else { s }).collect()
      },
      | Some(Mutant::LateDraftTagged) => {
        world = world.into_iter().map(|s| if s.late { Suite { tag: "mine", ..s } } else { s }).collect()
      },
      | Some(Mutant::SuiteDone) => finish_suite(world.last_mut().unwrap()),
      | Some(Mutant::TagIgnored) => world.last_mut().unwrap().tag = "draft",
      | Some(Mutant::ShapeReportedPassed) => {
        let replacement = if action == "docsWithFast" { "docs" } else { "passed" };
        world = update(world, "Main PR CI", "success", replacement);
      },
      | Some(Mutant::ThreadStillOpen) | None => {},
    }
    let open = self.threads || mutant == Some(Mutant::ThreadStillOpen);
    let key = (self.kind == Kind::Tag, phase, action);
    let published = if self.mutant.is_some() && mutant.is_none() {
      let cached = unmutated_cache().lock().unwrap().get(&key).cloned();
      match cached {
        | Some(status) => status,
        | None => {
          let status = publish(self, &world, open, false);
          unmutated_cache().lock().unwrap().insert(key, status.clone());
          status
        },
      }
    } else {
      let status = publish(self, &world, open, mutant == Some(Mutant::BranchProtectionView));
      if self.mutant.is_none() {
        unmutated_cache().lock().unwrap().insert(key, status.clone());
      }
      status
    };
    self.state = StateView { phase, status: published.0.clone() };
    *self.observed.borrow_mut() = (self.state.clone(), action);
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
    let k = self.kind;
    switch!(step{
    init=>{
      *self = Cli { kind: k, mutant: self.mutant, observed: Rc::clone(&self.observed), ..Cli::default() };
      self.ready(true);
      self.advance("init", Vec::new())
    },
    openDraft=>{ self.ready(true); self.advance("openDraft", created_draft(k, "queued", "none")) },
    draftRunPasses=>self.advance("draftRunPasses", update_all(k, s, "success", "skipped")),
    promote=>{ self.ready(false); self.advance("promote", stale(s)) },
    readyQueued=>self.advance("readyQueued", [s, created(k, "queued", "none")].concat()),
    readyRunning=>self.advance("readyRunning", update_all(k, s, "running", "running")),
    mainPasses=>self.advance("mainPasses", update(s, "Main PR CI", "success", "passed")),
    rerunMain=>self.advance("rerunMain", update(s, "Main PR CI", "running", "running")),
    rerunFails=>self.advance("rerunFails", update(s, "Main PR CI", "failure", "failed")),
    rerunPasses=>self.advance("rerunPasses", update(s, "Main PR CI", "success", "passed")),
    push=>self.advance("push", created(k, "queued", "none")),
    pushPasses=>self.advance("pushPasses", update_all(k, s, "success", "passed")),
    pushDocs=>self.advance("pushDocs", created(k, "queued", "none")),
    docsPass=>self.advance("docsPass", update_all(k, s, "success", "docs")),
    pushDraft=>{ self.ready(true); self.advance("pushDraft", created_draft(k, "queued", "none")) },
    readyAgain=>{ self.ready(false); self.advance("readyAgain", stale(s)) },
    readyRunsPass=>self.advance("readyRunsPass", [s, created(k, "success", "passed")].concat()),
    convertedToDraft=>{ self.ready(true); self.advance("convertedToDraft", s) },
    readyOnceMore=>{ self.ready(false); self.advance("readyOnceMore", stale(s)) },
    readyRunsQueued=>self.advance("readyRunsQueued", [s, created(k, "queued", "none")].concat()),
    lateDraftRuns=>self.advance("lateDraftRuns", [s, k.workflows().iter().map(|wf| suite(wf, true, "success", "skipped")).collect()].concat()),
    readyMainFails=>self.advance("readyMainFails", update(s, "Main PR CI", "failure", "failed")),
    readyMainRerunPasses=>self.advance("readyMainRerunPasses", update(s, "Main PR CI", "success", "passed")),
    toDraft=>{ self.ready(true); self.advance("toDraft", s) },
    pushDraftPasses=>self.advance("pushDraftPasses", created(k, "success", "skipped")),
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
    pushOwnRuns=>{ self.forced = false; self.advance("pushOwnRuns", created(k, "success", "passed")) },
    mainFailsAgain=>self.advance("mainFailsAgain", [s, vec![suite("Main PR CI", false, "failure", "failed")]].concat()),
    mainReopened=>self.advance("mainReopened", [s, vec![suite("Main PR CI", false, "success", "passed")]].concat()),
    pushCheckMissing=>self.advance("pushCheckMissing", created(k, "success", "nocheck")),
    checkRuns=>self.advance("checkRuns", update(s, "Main PR CI", "success", "checkrunning")),
    checkPasses=>self.advance("checkPasses", update(s, "Main PR CI", "success", "passed")),
    mainRunAgain=>self.advance("mainRunAgain", [s, vec![suite("Main PR CI", false, "running", "running")]].concat()),
    mainJobFailsEarly=>self.advance("mainJobFailsEarly", update(s, "Main PR CI", "running", "failed")),
    pushDraftAgain=>{ self.ready(true); self.advance("pushDraftAgain", created_draft(k, "queued", "none")) },
    draftRunCancelled=>self.advance("draftRunCancelled", update(update_all(k, s, "success", "skipped"), "Main PR CI", "cancelled", "failed")),
    draftRerun=>self.advance("draftRerun", update(s, "Main PR CI", "running", "running")),
    draftRerunPasses=>self.advance("draftRerunPasses", update(s, "Main PR CI", "success", "skipped")),
    threadOpens=>{ self.threads = true; self.advance("threadOpens", s) },
    threadResolved=>{ self.threads = false; self.advance("threadResolved", s) },
    gateAbsent=>{ self.ready(false); self.advance("gateAbsent", [stale(s), created(k, "success", "nogate")].concat()) },
    gateInProgress=>self.advance("gateInProgress", update_all(k, s, "success", "gaterunning")),
    gateCancelled=>self.advance("gateCancelled", update_all(k, s, "success", "gatecancelled")),
    gateSkipped=>self.advance("gateSkipped", update_all(k, s, "success", "gateskipped")),
    gatePassed=>self.advance("gatePassed", update_all(k, s, "success", "passed")),
    fastSkipped=>self.advance("fastSkipped", created(k, "success", "fastskipped")),
    mixedTrio=>self.advance("mixedTrio", created(k, "success", "mixedtrio")),
    docsWithFast=>self.advance("docsWithFast", created(k, "success", "docswithfast")),
    leanLags=>self.advance("leanLags", update(s, "PR readiness tests", "success", "none")),
    leanPasses=>self.advance("leanPasses", update(s, "Lean Verify", "success", "none")),
    readyLeanFails=>self.advance("readyLeanFails", update(update(s, "PR readiness tests", "success", "none"), "Lean Verify", "failure", "none")),
    readyLeanRerunPasses=>self.advance("readyLeanRerunPasses", update(s, "Lean Verify", "success", "none")),
    testsFail=>self.advance("testsFail", update(s, "PR readiness tests", "failure", "none")),
    testsRerunPasses=>self.advance("testsRerunPasses", update(s, "PR readiness tests", "success", "none")),
    leanCancelled=>self.advance("leanCancelled", update(s, "Lean Verify", "cancelled", "none")),
    leanRerunPasses=>self.advance("leanRerunPasses", update(s, "Lean Verify", "success", "none")),
    pushDispatchLean=>self.advance("pushDispatchLean", vec![
      suite("PR readiness tests", false, "success", "none"),
      ran("Lean Verify", true, false, false, "success", "none"),
    ]),
    pushForeignFileTests=>self.advance("pushForeignFileTests", vec![
      suite("Lean Verify", false, "success", "none"),
      ran("PR readiness tests", false, true, false, "success", "none"),
    ]),
    testsArrives=>self.advance("testsArrives", [s, vec![suite("PR readiness tests", false, "success", "none")]].concat()),
    leanFailsAgain=>self.advance("leanFailsAgain", [s, vec![suite("Lean Verify", false, "failure", "none")]].concat()),
    leanReopened=>self.advance("leanReopened", [s, vec![suite("Lean Verify", false, "success", "none")]].concat()),
    pushWithForeign=>self.advance("pushWithForeign", vec![suite("PR readiness tests", false, "success", "none"), foreign("Lean Verify", "success")]),
    ownVerifyArrives=>self.advance("ownVerifyArrives", [s, vec![suite("Lean Verify", false, "success", "none")]].concat()),
    foreignFailure=>self.advance("foreignFailure", [s, vec![foreign("Lean Verify", "failure")]].concat()),
    toDraftAgain=>{ self.ready(true); self.advance("toDraftAgain", s) },
    pushDraftRuns=>self.advance("pushDraftRuns", created_draft(k, "success", "none")),
    readyLateDraftLeanOnly=>{
      self.ready(false);
      self.advance("readyLateDraftLeanOnly", [stale(s), vec![
        suite("PR readiness tests", false, "success", "none"),
        suite("Lean Verify", true, "success", "none"),
      ]].concat())
    },
    readyLeanArrives=>self.advance("readyLeanArrives", [s, vec![suite("Lean Verify", false, "success", "none")]].concat()),
    pushOtherPrLean=>self.advance("pushOtherPrLean", vec![suite("PR readiness tests", false, "success", "none"), foreign("Lean Verify", "success")]),
    ownLeanFails=>self.advance("ownLeanFails", [s, vec![suite("Lean Verify", false, "failure", "none")]].concat()),
    ownLeanDeleted=>self.advance("ownLeanDeleted", s.into_iter().filter(|x| !(x.wf == "Lean Verify" && x.tag == "mine")).collect()),
    ownLeanRerun=>self.advance("ownLeanRerun", [s, vec![suite("Lean Verify", false, "success", "none")]].concat()),
    pushGreen=>self.advance("pushGreen", created(k, "success", "none")),
    leanSecondRun=>self.advance("leanSecondRun", [s, vec![tagged("Lean Verify", "none", true, true, false, "running")]].concat()),
    leanTagFailed=>{
      let mut next = s;
      next.last_mut().unwrap().tag = "failed";
      self.advance("leanTagFailed", next)
    },
    leanSuiteFinished=>self.advance("leanSuiteFinished", update(s, "Lean Verify", "failure", "none")),
    leanTagRerun=>self.advance("leanTagRerun", beside_green(k, "none", "running")),
    leanTagRerunPasses=>self.advance("leanTagRerunPasses", beside_green(k, "mine", "success")),
    leanCancelledBeforeTag=>self.advance("leanCancelledBeforeTag", beside_green(k, "none", "cancelled")),
    leanTagCancelled=>self.advance("leanTagCancelled", beside_green(k, "cancelled", "cancelled")),
    leanSupersededRerunPasses=>self.advance("leanSupersededRerunPasses", beside_green(k, "mine", "success")),
    testsTagSkipped=>self.advance("testsTagSkipped", [s, vec![suite("PR readiness tests", true, "running", "none")]].concat()),
    testsSuiteFinished=>{
      let mut next = s;
      next.last_mut().unwrap().state = "success";
      self.advance("testsSuiteFinished", next)
    }
    })
  }
}

#[quint_run(spec = "../specs/ci_success.qnt", step = "mbtStep", max_samples = 1, max_steps = 54)]
fn draft_ready_rerun_push_docs_and_recovery() -> impl Driver {
  Cli::default()
}

#[quint_run(spec = "../specs/ci_success_tag.qnt", max_samples = 1, max_steps = 42)]
fn lean_verify_and_readiness_tests_counted_by_their_tag() -> impl Driver {
  Cli { kind: Kind::Tag, ..Cli::default() }
}

#[test]
fn ready_gate_must_finish_even_when_the_suite_passed() {
  let cli = Cli { promoted: true, ..Cli::default() };
  let observed = ["nogate", "gaterunning", "gatecancelled", "gateskipped", "passed"].map(|jobs| {
    let mut world = stale(created_draft(Kind::Counting, "success", "skipped"));
    world.push(suite("Main PR CI", false, "success", jobs));
    publish(&cli, &world, false, false).0
  });
  assert_eq!(
    observed,
    ["pending", "pending", "failure", "failure", "success"],
    "missing, running, cancelled, skipped, passed"
  );
}

#[test]
fn completed_tags_on_running_suites() {
  // Observe the entire suffix even if the first wrong status would stop the Quint replay.
  let mut cli = Cli { kind: Kind::Tag, promoted: true, ..Cli::default() };
  let mut world = created(Kind::Tag, "success", "none");
  let mut observe = |suites: &[Suite]| {
    let status = publish(&cli, suites, false, false);
    cli.published = Some(status.clone());
    status.0
  };
  assert_eq!(observe(&world), "success", "32 pushGreen");
  world.push(tagged("Lean Verify", "none", true, true, false, "running"));
  assert_eq!(observe(&world), "pending", "33 leanSecondRun");
  world.last_mut().unwrap().tag = "failed";
  let failed = observe(&world);
  world.last_mut().unwrap().state = "failure";
  let lean_done = observe(&world);
  world.pop();
  world.push(suite("Lean Verify", false, "success", "none"));
  world.push(suite("PR readiness tests", true, "running", "none"));
  let skipped = observe(&world);
  world.last_mut().unwrap().state = "success";
  let tests_done = observe(&world);
  assert_eq!([failed, skipped], ["pending", "pending"], "34 leanTagFailed, 41 testsTagSkipped");
  assert_eq!([lean_done, tests_done], ["failure", "success"], "35 leanSuiteFinished, 42 testsSuiteFinished");
}

#[test]
fn a_finished_run_without_its_own_passed_tag_never_passes() {
  let cli = Cli { kind: Kind::Tag, promoted: true, ..Cli::default() };
  let mut observed = Vec::new();
  for &wf in Kind::Tag.workflows() {
    for tag in ["failed", "cancelled", "none", "draft", "other"] {
      for state in ["failure", "cancelled", "success"] {
        let mut world = created(Kind::Tag, "success", "none");
        world.push(tagged(wf, tag, true, true, false, state));
        observed.push((wf, tag, state, publish(&cli, &world, false, false).0));
      }
    }
  }
  for (wf, tag, state, status) in observed {
    let expected = match (tag, state) {
      | ("draft" | "other", _) => "success",
      | ("none", "success") => "pending",
      | _ => "failure",
    };
    assert_eq!(status, expected, "{wf} tag={tag} state={state}");
  }
}

#[test]
fn unfinished_suites_hold_prior_successes() {
  let cli = Cli { kind: Kind::Tag, promoted: true, ..Cli::default() };
  for &wf in Kind::Tag.workflows() {
    for extra in [
      suite(wf, false, "queued", "none"),
      foreign(wf, "running"),
      tagged(wf, "none", true, true, false, "running"),
      suite(wf, false, "running", "none"),
      suite(wf, true, "running", "none"),
      tagged(wf, "failed", true, true, false, "running"),
    ] {
      let mut world = created(Kind::Tag, "success", "none");
      world.push(extra);
      assert_eq!(publish(&cli, &world, false, false).0, "pending", "{wf} {} {}", extra.state, extra.tag);
      finish_suite(world.last_mut().unwrap());
      let expected = if extra.tag == "failed" { "failure" } else { "success" };
      assert_eq!(publish(&cli, &world, false, false).0, expected, "{wf} completed {}", extra.tag);
    }
  }
}

fn diverges(phase: usize, action: &'static str, mutant: Mutant, expected: &str) {
  diverges_in(Kind::Counting, phase, action, mutant, expected)
}

fn diverges_in(kind: Kind, phase: usize, action: &'static str, mutant: Mutant, expected: &str) {
  let driver = Cli { kind, mutant: Some((phase, mutant)), ..Default::default() };
  let observed = Rc::clone(&driver.observed);
  let config = ReplayConfig {
    test_name:  format!("{kind:?} {mutant:?}"),
    gen_config: RunConfig {
      spec:        kind.spec().into(),
      main:        None,
      init:        None,
      step:        matches!(kind, Kind::Counting).then(|| "mbtStep".into()),
      max_samples: Some(1),
      max_steps:   Some(phase),
      seed:        "0x1269".into(),
    },
  };
  let err = run_test(driver, config).expect_err("mutant survived");
  assert!(err.to_string().contains("State invariant failed"), "{mutant:?} must diverge on status: {err:#}");
  let state = StateView { phase, status: expected.into() };
  assert_eq!(
    *observed.borrow(),
    (state, action),
    "{mutant:?} must produce {expected} at step {phase} ({action}) of {kind:?}"
  );
}

#[test]
fn rejects_success_from_draft_time_runs_only() {
  diverges(3, "promote", Mutant::BranchProtectionView, "success");
}

#[test]
fn rejects_success_while_the_ready_time_run_is_queued() {
  diverges(4, "readyQueued", Mutant::QueuedReportedGreen, "success");
}

#[test]
fn rejects_stale_or_early_ci_evidence() {
  run_parallel(&[(5, "readyRunning", Mutant::MainDone, "success"), (10, "push", Mutant::PreviousHead, "success")], |&(phase, action, mutant, expected)| {
    diverges(phase, action, mutant, expected);
  });
}

#[test]
fn rejects_success_from_a_late_draft_time_run() {
  diverges(21, "readyMainFails", Mutant::HideReadyTimeMain, "pending");
}

#[test]
fn rejects_a_core_job_reported_in_a_state_it_is_not_in() {
  let cases = [
    (36, "pushCheckMissing", Mutant::CheckReportedDone, "success"),
    (37, "checkRuns", Mutant::CheckReportedDone, "success"),
    (40, "mainJobFailsEarly", Mutant::FailedJobStillRunning, "pending"),
    (47, "gateAbsent", Mutant::GateReportedDone, "success"),
    (48, "gateInProgress", Mutant::GateReportedDone, "success"),
    (49, "gateCancelled", Mutant::GateReportedDone, "success"),
    (50, "gateSkipped", Mutant::GateReportedDone, "success"),
  ];
  run_parallel(&cases, |&(phase, action, mutant, expected)| diverges(phase, action, mutant, expected));
}

#[test]
fn rejects_a_core_job_shape_reported_as_passed() {
  let cases = [
    (52, "fastSkipped", Mutant::ShapeReportedPassed, "success"),
    (53, "mixedTrio", Mutant::ShapeReportedPassed, "success"),
    (54, "docsWithFast", Mutant::ShapeReportedPassed, "success"),
  ];
  run_parallel(&cases, |&(phase, action, mutant, expected)| diverges(phase, action, mutant, expected));
}

#[test]
fn rejects_a_failure_that_outlives_its_rerun_or_its_blocker() {
  let cases = [
    (43, "draftRerun", Mutant::StillCancelled, "failure"),
    (46, "threadResolved", Mutant::ThreadStillOpen, "failure"),
  ];
  run_parallel(&cases, |&(phase, action, mutant, expected)| diverges(phase, action, mutant, expected));
}

#[test]
fn rejects_lean_verify_or_readiness_test_runs_reported_as_they_are_not() {
  let cases = [
    (3, "promote", Mutant::BranchProtectionView, "success"),
    (7, "leanLags", Mutant::LeanDone, "success"),
    (8, "readyLeanFails", Mutant::HideReadyTimeLean, "pending"),
    (10, "testsFail", Mutant::TestsGreen, "success"),
    (33, "leanSecondRun", Mutant::SuiteDone, "success"),
    (34, "leanTagFailed", Mutant::SuiteDone, "failure"),
    (35, "leanSuiteFinished", Mutant::PreviousHead, "pending"),
    (41, "testsTagSkipped", Mutant::SuiteDone, "success"),
    (42, "testsSuiteFinished", Mutant::PreviousHead, "pending"),
  ];
  run_parallel(&cases, |&(phase, action, mutant, expected)| diverges_in(Kind::Tag, phase, action, mutant, expected));
}

#[test]
fn rejects_a_failed_or_cancelled_tag_ignored_beside_a_green_run() {
  let cases = [
    (35, "leanSuiteFinished", Mutant::TagIgnored, "success"),
    (38, "leanCancelledBeforeTag", Mutant::TagIgnored, "success"),
    (39, "leanTagCancelled", Mutant::TagIgnored, "success"),
  ];
  run_parallel(&cases, |&(phase, action, mutant, expected)| diverges_in(Kind::Tag, phase, action, mutant, expected));
}

#[test]
fn rejects_success_from_another_pr_on_the_same_commit() {
  diverges_in(Kind::Tag, 21, "pushWithForeign", Mutant::OtherTagged, "success");
}

#[test]
fn rejects_a_draft_time_run_standing_in_for_an_absent_one() {
  diverges_in(Kind::Tag, 26, "readyLateDraftLeanOnly", Mutant::LateDraftTagged, "success");
}

#[test]
fn rejects_another_prs_run_standing_in_for_an_absent_one() {
  diverges_in(Kind::Tag, 28, "pushOtherPrLean", Mutant::OtherTagged, "success");
}

#[test]
fn rejects_another_prs_run_standing_in_for_a_deleted_one() {
  diverges_in(Kind::Tag, 30, "ownLeanDeleted", Mutant::OtherTagged, "success");
}
