// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/boundary/quint_net_recovery_boundary.qnt` on the real conditions of `quint-net.yml`,
//! `xtask quint-net publish` and `xtask quint-net sweep`, with a stub `gh` that answers from files
//! (#2235).
//!
//! A negative control changes what GitHub shows or what starts the net, so that the command decides as
//! one without the rule would. It names the step, the event and the fields at which the replay stops.
use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  rc::Rc,
};

use gha_expr_domain::{eval_bool, Value as Expr};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use tempfile::TempDir;
use workflow_verify::xtask_cli;

use super::{install_gh, net::reports_started, pick, repo_root, workflow};

const MAIN: &str = "quint_net_recovery_boundary";
const SEED: &str = "0x2235";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 6] = [
  ("reopenedTest", 6),
  ("timeoutTest", 6),
  ("staleTest", 6),
  ("failedRerunTest", 6),
  ("twoWorkflowsTest", 5),
  ("notRepairedTest", 6),
];
const GITHUB_ACTIONS_USER_ID: u64 = 41_898_282;
/// The two jobs whose annotations differ.
const TIMED_OUT_JOB: u64 = 3;
const CANCELLED_JOB: u64 = 4;

const GH: &str = r#"#!/bin/sh
cd "$NET_FILES" || exit 1
args="$*"
run="${args##*/actions/runs/}"
id="${run%%/*}"
attempt="${run##*/attempts/}"
attempt="${attempt%%/*}"
case "$args" in
  "issue create "* | "issue comment "* | "issue close "*) printf '%s\0' "$@" >> posts; printf '\n' >> posts; echo posted ;;
  *"/jobs?per_page=100") cat "jobs-$id-$attempt.json" ;;
  *"/actions/runs/"*"/attempts/"*) cat "run-$id-$attempt.json" ;;
  *"/check-runs/"*"/annotations?"*) job="${args##*/check-runs/}"; cat "annotations-${job%%/*}.json" ;;
  *"/ci.yml/runs?"*) echo '{"workflow_runs":[]}' ;;
  *".yml/runs?branch=main&status="*) list="${args##*/workflows/}"; status="${list##*status=}"
    cat "${list%%/*}-${status%%&*}.json" ;;
  *"/issues?state=all"*) cat issues.json ;;
  *"/comments?per_page=100") issue="${args%/comments*}"; cat "comments-${issue##*/}.json" ;;
  *"/events?per_page=100") issue="${args%/events*}"; cat "events-${issue##*/}.json" ;;
  *"/commits/"*) echo "feat: change main (#1)" ;;
  *) echo "unexpected gh call: $args" >&2; exit 1 ;;
esac
"#;

/// A rule that the net under test does not follow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
  /// `quint-net.yml` does not list the announced workflow.
  NotListed,
  /// The hourly sweep does not run.
  NoSweep,
  /// The annotation of a job over its time limit reads like that of a cancelled one.
  TimeoutUnread,
  /// A cancelled run counts as a failed one.
  CancelledAsFailure,
  /// A skipped job counts as a passed one.
  SkippedAsPassed,
  /// The part of a matrix that did not pass is not seen.
  PartUnseen,
  /// A run of a fork counts as one of this repository.
  ForkAsOwn,
  /// Every run counts as created when it ended.
  EndAsCreation,
  /// A rerun counts as a new run.
  RerunAsNew,
  /// A failed rerun counts as started when its run was created.
  FailedRerunAsFirst,
  /// The workflow of a failure is not compared.
  OneWorkflow,
  /// Nobody sees that a person reopened the issue.
  ReopeningUnseen,
}

#[derive(Clone, Debug, Deserialize)]
struct Tag {
  tag: String,
}

/// The name of a constructor without arguments.
fn tag<'de, D: Deserializer<'de>>(from: D) -> std::result::Result<String, D::Error> {
  Tag::deserialize(from).map(|constructor| constructor.tag)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct Attempt {
  #[serde(deserialize_with = "tag")]
  workflow: String,
  created:  u64,
  started:  u64,
}

/// What a reader of the issue sees. The model state also holds the runs.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Answer {
  #[serde(deserialize_with = "tag")]
  issue:    String,
  opened:   usize,
  closed:   bool,
  /// The attempts that the issue names.
  reported: BTreeSet<Attempt>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct View {
  seen: Answer,
}

impl View {
  fn fields(&self) -> BTreeMap<&'static str, String> {
    let Answer { issue, opened, closed, reported } = &self.seen;
    BTreeMap::from([
      ("issue", issue.clone()),
      ("opened", opened.to_string()),
      ("closed", closed.to_string()),
      ("reported", reported.len().to_string()),
    ])
  }
}

struct Issue {
  /// `failure` or `timeout`.
  reason:   String,
  open:     bool,
  reopened: Option<u64>,
  /// The body, followed by the comments.
  posts:    Vec<String>,
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  dir:       TempDir,
  quint_net: Value,
  fault:     Option<Fault>,
  now:       u64,
  reason:    String,
  /// Every attempt by the number of its run, oldest first. The list of GitHub shows the last one.
  runs:      BTreeMap<u64, Vec<(Attempt, Value)>>,
  issues:    Vec<Issue>,
  view:      View,
  log:       Log,
}

fn time(minute: u64) -> String {
  format!("2026-02-01T00:{minute:02}:00Z")
}

fn job(id: u64, name: &str, conclusion: &str) -> Value {
  json!({"id": id, "name": name, "conclusion": conclusion, "runner_id": 5,
    "started_at": "2026-02-01T00:00:00Z", "completed_at": "2026-02-01T00:30:05Z"})
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    let dir = tempfile::tempdir().unwrap();
    install_gh(dir.path(), GH);
    let mut quint_net = workflow("quint-net.yml");
    if fault == Some(Fault::NotListed) {
      quint_net["on"]["workflow_run"]["workflows"].as_array_mut().unwrap().retain(|name| name != "Fuzz");
    }
    let replay = Self {
      dir,
      quint_net,
      fault,
      now: 0,
      reason: String::new(),
      runs: BTreeMap::new(),
      issues: Vec::new(),
      view: View::default(),
      log: Rc::clone(log),
    };
    let annotation = |message: &str| json!([[{"path": ".github", "annotation_level": "failure", "message": message}]]);
    let cancelled = "The run was canceled by @someone.";
    let exceeded = "The job has exceeded the maximum execution time of 30m0s";
    let timed_out = if replay.is(Fault::TimeoutUnread) { cancelled } else { exceeded };
    replay.write(&format!("annotations-{TIMED_OUT_JOB}.json"), &annotation(timed_out));
    replay.write(&format!("annotations-{CANCELLED_JOB}.json"), &annotation(cancelled));
    replay
  }

  fn is(&self, fault: Fault) -> bool {
    self.fault == Some(fault)
  }

  fn write(&self, name: &str, value: &Value) {
    fs::write(self.dir.path().join(name), value.to_string()).unwrap();
  }

  /// The conclusion that GitHub shows for the run, and its jobs.
  fn ended(&self, ending: &str) -> (&'static str, Vec<Value>) {
    let parts = |first: (u64, &str), second: (u64, &str)| {
      vec![job(1, "changes", "success"), job(first.0, "cargo fuzz (a)", first.1), job(second.0, "cargo fuzz (b)", second.1)]
    };
    let skipped = if self.is(Fault::SkippedAsPassed) { "success" } else { "skipped" };
    let broken = if self.is(Fault::PartUnseen) { "skipped" } else { "cancelled" };
    match ending {
      | "Failed" => ("failure", parts((2, "failure"), (1, "success"))),
      | "TimedOut" => ("cancelled", parts((TIMED_OUT_JOB, "cancelled"), (1, "success"))),
      | "CancelledRun" => {
        let conclusion = if self.is(Fault::CancelledAsFailure) { "failure" } else { "cancelled" };
        (conclusion, parts((2, "failure"), (CANCELLED_JOB, "cancelled")))
      },
      | "Passed" | "PassedInFork" => ("success", parts((1, "success"), (1, "success"))),
      | "PassedInPart" => ("success", parts((1, "success"), (1, "skipped"))),
      | "SkippedJob" => ("success", parts((1, skipped), (1, skipped))),
      | "BrokenPart" => ("success", parts((1, "success"), (CANCELLED_JOB, broken))),
      | other => panic!("unknown ending {other}"),
    }
  }

  /// Adds the attempt to what GitHub shows, and delivers its end to the net if GitHub does.
  fn finish(&mut self, attempt: Attempt, ending: &str) {
    let polled = attempt.workflow == "Polled";
    let (name, file) = if polled { ("Lean Verify", "lean-verify.yml") } else { ("Fuzz", "fuzz.yml") };
    let fork = ending == "PassedInFork" && !self.is(Fault::ForkAsOwn);
    let event = if fork { "pull_request" } else if polled { "workflow_dispatch" } else { "push" };
    let (conclusion, jobs) = self.ended(ending);
    let id = attempt.created + if polled { 100 } else { 200 };
    let number = self.runs.get(&id).map_or(1, |attempts| attempts.len() + 1);
    let is_rerun = attempt.started > attempt.created;
    let started = if self.is(Fault::FailedRerunAsFirst) && ending == "Failed" { attempt.created } else { attempt.started };
    let created = if self.is(Fault::EndAsCreation) {
      self.now
    } else if self.is(Fault::RerunAsNew) && is_rerun {
      attempt.started
    } else {
      attempt.created
    };
    let path = if self.is(Fault::OneWorkflow) { "fuzz.yml" } else { file };
    let mut run = json!({
      "id": id, "run_attempt": number, "name": name, "path": format!(".github/workflows/{file}"), "event": event,
      "conclusion": conclusion, "created_at": time(created), "run_started_at": time(started),
      "head_sha": "a".repeat(40), "head_branch": "main",
      "head_repository": {"full_name": if fork { "fork/r" } else { "o/r" }},
      "html_url": format!("https://github.com/o/r/actions/runs/{id}"),
    });
    self.runs.entry(id).or_default().push((attempt, run.clone()));
    // GitHub shows the creation time of the attempt here, not the one of the run.
    run["created_at"] = json!(time(started));
    run["path"] = json!(format!(".github/workflows/{path}"));
    self.write(&format!("run-{id}-{number}.json"), &run);
    self.write(&format!("jobs-{id}-{number}.json"), &json!([{"total_count": jobs.len(), "jobs": jobs}]));
    // Heavy Dispatch starts the polled workflow with GITHUB_TOKEN, and GitHub announces its end to nobody.
    if !polled {
      for _ in 0..reports_started(&self.quint_net, name, event, "main", conclusion) {
        self.command("publish", &[
          ("HEAD_SHA", &"a".repeat(40)),
          ("RUN_ID", &id.to_string()),
          ("RUN_ATTEMPT", &number.to_string()),
          ("RUN_URL", &format!("https://github.com/o/r/actions/runs/{id}")),
        ]);
      }
    }
  }

  fn reopen(&mut self) {
    let (now, reason) = (self.now, &self.reason);
    let issue = self.issues.iter_mut().rev().find(|issue| issue.reason == *reason).expect("an issue to reopen");
    assert!(!issue.open, "the issue is open");
    (issue.open, issue.reopened) = (true, Some(now));
  }

  /// Runs the real sweep if the schedule of `quint-net.yml` starts it.
  fn sweep(&mut self) {
    let event = Expr::Object(BTreeMap::from([("event_name".to_owned(), Expr::Str("schedule".to_owned()))]));
    let context = BTreeMap::from([("github".to_owned(), event)]);
    let condition = self.quint_net["jobs"]["sweep"]["if"].as_str().unwrap();
    if eval_bool(condition, &context).unwrap() && !self.is(Fault::NoSweep) {
      self.command("sweep", &[]);
    }
  }

  fn write_github(&self) {
    for file in ["fuzz.yml", "lean-verify.yml"] {
      let mut runs: Vec<&Value> = self.runs.values().map(|attempts| &attempts.last().unwrap().1).collect();
      runs.retain(|run| run["path"].as_str().unwrap().ends_with(file));
      runs.sort_by_key(|run| std::cmp::Reverse(run["created_at"].as_str().unwrap()));
      self.write(&format!("{file}-completed.json"), &json!({"workflow_runs": runs}));
      runs.retain(|run| run["conclusion"] == "success");
      self.write(&format!("{file}-success.json"), &json!({"workflow_runs": runs}));
    }
    let user = json!({"id": GITHUB_ACTIONS_USER_ID});
    let mut issues = Vec::new();
    for (number, issue) in (1..).zip(&self.issues) {
      let (body, comments) = issue.posts.split_first().unwrap();
      let listed: Vec<Value> = comments.iter().map(|body| json!({"body": body, "user": user})).collect();
      self.write(&format!("comments-{number}.json"), &json!([listed]));
      let seen = issue.reopened.filter(|_| !self.is(Fault::ReopeningUnseen));
      let events: Vec<Value> = seen.iter().map(|at| json!({"event": "reopened", "created_at": time(*at)})).collect();
      self.write(&format!("events-{number}.json"), &json!([[{"event": "closed"}], events]));
      let state = if issue.open { "open" } else { "closed" };
      let issue = json!({"number": number, "state": state, "body": body, "comments": listed.len(), "user": user});
      issues.push(issue);
    }
    self.write("issues.json", &json!([issues]));
  }

  fn command(&mut self, name: &str, env: &[(&str, &str)]) {
    self.write_github();
    let posts = self.dir.path().join("posts");
    fs::write(&posts, "").unwrap();
    let mut command = xtask_cli();
    command.env_clear().args(["quint-net", name, "--root"]).arg(repo_root());
    command.env("PATH", format!("{}:/usr/bin:/bin", self.dir.path().display())).env("NET_FILES", self.dir.path());
    command.env("GITHUB_REPOSITORY", "o/r").envs(env.iter().copied());
    let out = command.output().unwrap();
    assert!(out.status.success(), "{name} at {}: {}", self.now, String::from_utf8_lossy(&out.stderr));
    let posts = fs::read_to_string(posts).unwrap();
    posts.split_terminator("\0\n").for_each(|post| self.record(post));
  }

  fn record(&mut self, post: &str) {
    let args: Vec<&str> = post.split('\0').collect();
    let value = |flag: &str| args[args.iter().position(|arg| *arg == flag).unwrap() + 1].to_owned();
    match args[1] {
      | "create" => {
        let body = value("--body");
        let (_, reason) = receipts(&body).next().expect("a receipt");
        self.issues.push(Issue { reason, open: true, reopened: None, posts: vec![body] });
      },
      | "comment" => self.issues[args[2].parse::<usize>().unwrap() - 1].posts.push(value("--body")),
      | _ => {
        let issue = &mut self.issues[args[2].parse::<usize>().unwrap() - 1];
        assert!(issue.open && value("--comment").contains("/actions/runs/"), "closed without a run: {post}");
        issue.open = false;
      },
    }
  }

  /// The issue for the reason that the walk follows.
  fn answer(&self, was_open: bool) -> Answer {
    let issues: Vec<&Issue> = self.issues.iter().filter(|issue| issue.reason == self.reason).collect();
    let attempt = |url: &str| {
      let (run, number) = url.split_once("/attempts/").unwrap();
      let id: u64 = run.rsplit('/').next().unwrap().parse().unwrap();
      self.runs[&id][number.parse::<usize>().unwrap() - 1].0.clone()
    };
    let Some(last) = issues.last() else {
      return Answer { issue: "NoIssue".to_owned(), ..Answer::default() };
    };
    Answer {
      issue:    if last.open { "OpenIssue" } else { "ClosedIssue" }.to_owned(),
      opened:   issues.len(),
      closed:   was_open && !last.open,
      reported: last.posts.iter().flat_map(|post| receipts(post)).map(|(url, _)| attempt(&url)).collect(),
    }
  }

  fn call(&mut self, step: &Step) {
    let opened = self.issues.len();
    match step.action_taken.as_str() {
      | "Init" => {
        // Every random walk starts here.
        (self.now, self.reason) = (0, pick::<Tag>(step, "reason").tag.to_ascii_lowercase());
        self.runs.clear();
        self.issues.clear();
      },
      | action => {
        self.now += 1;
        if action == "Reopen" {
          self.reopen();
        } else {
          let workflow = pick::<Tag>(step, "workflow").tag;
          let attempt = Attempt { workflow, created: pick(step, "created"), started: pick(step, "started") };
          self.finish(attempt, &pick::<Tag>(step, "ending").tag);
        }
        self.sweep();
      },
    }
    let was_open = self.view.seen.issue == "OpenIssue" || step.action_taken == "Reopen" || self.issues.len() > opened;
    self.view = View { seen: self.answer(was_open) };
    self.log.borrow_mut().push((step.action_taken.clone(), self.view.clone()));
  }
}

/// The attempt and the reason of each receipt in a post.
fn receipts(post: &str) -> impl Iterator<Item = (String, String)> + '_ {
  post.lines().filter_map(|line| {
    let mut words = line.strip_prefix("<!-- quint-net ")?.split(' ');
    Some((words.next()?.to_owned(), words.next()?.to_owned()))
  })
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
    self.call(step);
    Ok(())
  }
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (std::result::Result<(), String>, Vec<(String, View)>) {
  let log = Log::default();
  let driver = Replay::new(fault, &log);
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (format!("specs/boundary/{MAIN}.qnt"), Some(MAIN.to_owned()), SEED.to_owned());
  let result = if name == "init" {
    let (init, step) = (Some("init".into()), Some("step".into()));
    let gen_config = RunConfig { spec, main, init, step, max_samples: Some(20), max_steps: Some(5), seed };
    run_test(driver, Config { test_name, gen_config })
  } else {
    let gen_config = TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed };
    run_test(driver, Config { test_name, gen_config })
  };
  let log = log.borrow().clone();
  (result.map_err(|err| format!("{err:#}")), log)
}

/// Requires that the replay of `run` stops at `step`, where these fields differ, as
/// `(name, model, command)`.
fn assert_stops(fault: Fault, run: &str, step: usize, action: &str, fields: &[(&str, &str, &str)]) {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a net without the rule must not match the model");
  assert!(error.to_ascii_lowercase().contains("state invariant failed"), "{fault:?} on {run}: {error}");
  let (stopped_at, got) = log.last().unwrap();
  assert_eq!((log.len() - 1, stopped_at.as_str()), (step, action), "{fault:?} on {run}");
  let got = got.fields();
  let found: Vec<_> = wanted[step].1.fields().into_iter().filter(|(name, value)| got[name] != *value).collect();
  let found: Vec<_> = found.iter().map(|(name, value)| (*name, value.as_str(), got[name].as_str())).collect();
  assert_eq!(found, fields, "{fault:?} on {run}");
}

/// The model keeps the issue open, and the net closes it.
const CLOSED_TOO_EARLY: [(&str, &str, &str); 2] = [("closed", "false", "true"), ("issue", "OpenIssue", "ClosedIssue")];

#[test]
fn replays_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
  }
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err}"));
  assert!(log.len() >= 60, "the walks have {} states", log.len());
}

#[test]
fn rejects_a_lost_or_a_false_report() {
  let lost = [("issue", "OpenIssue", "NoIssue"), ("opened", "1", "0"), ("reported", "1", "0")];
  assert_stops(Fault::NotListed, "reopenedTest", 1, "Finish", &lost);
  assert_stops(Fault::NoSweep, "timeoutTest", 1, "Finish", &lost);
  assert_stops(Fault::TimeoutUnread, "timeoutTest", 1, "Finish", &lost);
  assert_stops(Fault::CancelledAsFailure, "reopenedTest", 4, "Finish", &[("reported", "1", "2")]);
}

#[test]
fn rejects_a_green_run_that_repaired_nothing() {
  assert_stops(Fault::SkippedAsPassed, "notRepairedTest", 2, "Finish", &CLOSED_TOO_EARLY);
  assert_stops(Fault::PartUnseen, "notRepairedTest", 3, "Finish", &CLOSED_TOO_EARLY);
  assert_stops(Fault::ForkAsOwn, "notRepairedTest", 4, "Finish", &CLOSED_TOO_EARLY);
  assert_stops(Fault::OneWorkflow, "twoWorkflowsTest", 3, "Finish", &CLOSED_TOO_EARLY);
}

#[test]
fn rejects_a_green_run_from_before_the_failure() {
  assert_stops(Fault::EndAsCreation, "staleTest", 3, "Finish", &CLOSED_TOO_EARLY);
  assert_stops(Fault::RerunAsNew, "staleTest", 4, "Finish", &CLOSED_TOO_EARLY);
  assert_stops(Fault::FailedRerunAsFirst, "failedRerunTest", 4, "Finish", &CLOSED_TOO_EARLY);
}

#[test]
fn rejects_closing_a_reopened_issue_again() {
  assert_stops(Fault::ReopeningUnseen, "reopenedTest", 3, "Reopen", &CLOSED_TOO_EARLY);
}
