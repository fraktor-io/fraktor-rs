// SPDX-License-Identifier: Apache-2.0
//! Delivers finished runs to the real `quint-net.yml` conditions and `xtask quint-net publish`,
//! with a stub `gh` that keeps the issues in files (#2219).
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
};

use gha_expr_domain::{eval_bool, Value as Expr};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tempfile::TempDir;

use super::{cli, install_gh, repo_root, workflow, Fault};

/// The number of the run before the first delivery.
const FIRST_RUN: u64 = 100;
const GITHUB_ACTIONS_USER_ID: u64 = 41_898_282;

const GH: &str = r#"#!/bin/sh
cd "$NET_FILES" || exit 1
case "$*" in
  *"/jobs?per_page=100") cat jobs.json ;;
  *"/attempts/"[12]) cat run.json ;;
  *"/issues?state=all"*) cat issues.json ;;
  *"/comments?per_page=100") issue="${4%/comments*}"; cat "comments-${issue##*/}.json" ;;
  *"/commits/"*) echo "feat: change main (#1)" ;;
  *"/ci.yml/runs?"*) echo '{"workflow_runs":[]}' ;;
  "issue create "* | "issue comment "*) printf '%s\0' "$@" >> posts; printf '\n' >> posts; echo posted ;;
  *) echo "unexpected gh call: $*" >&2; exit 1 ;;
esac
"#;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub(crate) struct NetView {
  issues: BTreeMap<String, i64>,
  last:   BTreeSet<String>,
}

/// A finished run as GitHub reports it to the net.
pub(crate) struct FinishedRun<'a> {
  pub event:       &'a str,
  pub main:        bool,
  pub source:      &'a str,
  pub conclusion:  &'a str,
  pub failed:      &'a [String],
  /// `quint-net watch` hands this run over as well.
  pub handed_over: bool,
}

pub(crate) struct Net {
  dir:      TempDir,
  workflow: Value,
  fault:    Fault,
  runs:     u64,
  /// The body of each open issue, followed by its comments.
  issues:   Vec<Vec<String>>,
  pub view: NetView,
}

/// The cause that the publisher recorded in a post for `url`.
fn receipt(post: &str, url: &str) -> String {
  let line = post.lines().find(|line| line.starts_with(&format!("<!-- quint-net {url}"))).expect("a receipt");
  let encoded = line.trim_end_matches(" -->").rsplit(' ').next().unwrap();
  let mut parts = encoded.split('%');
  let mut cause = parts.next().unwrap().to_owned();
  for part in parts {
    cause.push(char::from(u8::from_str_radix(&part[..2], 16).unwrap()));
    cause.push_str(&part[2..]);
  }
  if cause.ends_with(" workflow run") {
    return "run".to_owned();
  }
  cause
}

/// The reporting jobs of `quint-net.yml` that the end of a run starts.
pub(super) fn reports_started(quint_net: &Value, name: &str, event: &str, branch: &str, conclusion: &str) -> usize {
  let trigger = &quint_net["on"]["workflow_run"];
  let lists = |field: &str, value: &str| trigger[field].as_array().unwrap().iter().any(|item| item == value);
  if !lists("workflows", name) || !lists("branches", branch) || !lists("types", "completed") {
    return 0;
  }
  let fields = [("event", event), ("head_branch", branch), ("conclusion", conclusion)];
  let mut context = Expr::Object(fields.map(|(key, value)| (key.to_owned(), Expr::Str(value.to_owned()))).into());
  for key in ["workflow_run", "event"] {
    context = Expr::Object(BTreeMap::from([(key.to_owned(), context)]));
  }
  let context = BTreeMap::from([("github".to_owned(), context)]);
  let conditions = ["report", "report-dispatched"].map(|job| quint_net["jobs"][job]["if"].as_str().unwrap());
  conditions.iter().filter(|condition| eval_bool(condition, &context).unwrap()).count()
}

impl Net {
  pub(crate) fn new(fault: Fault) -> Self {
    let dir = tempfile::tempdir().unwrap();
    install_gh(dir.path(), GH);
    let mut workflow = workflow("quint-net.yml");
    if fault.1 == "smoke_not_listed" {
      workflow["on"]["workflow_run"]["workflows"].as_array_mut().unwrap().retain(|name| name != "Main Smoke");
    }
    if fault.1 == "deploy_not_listed" {
      workflow["on"]["workflow_run"]["workflows"].as_array_mut().unwrap().retain(|name| name != "Docs deploy");
    }
    let issues = ["quint (specs)", "check-tests", "check", "Deploy to Cloudflare Pages", "run"].map(|cause| (cause.to_owned(), 0));
    let view = NetView { issues: BTreeMap::from(issues), last: BTreeSet::new() };
    Self { dir, workflow, fault, runs: FIRST_RUN, issues: Vec::new(), view }
  }

  fn broken(&self) -> &'static str {
    let (first, fault) = self.fault;
    if self.runs > FIRST_RUN + first as u64 { fault } else { "" }
  }

  pub(crate) fn deliver(&mut self, run: &FinishedRun<'_>) {
    self.runs += 1;
    let mut attempts = vec!["1"; self.jobs_that_start(run)];
    if run.handed_over {
      attempts.push(if self.broken() == "second_receipt" { "2" } else { "1" });
    }
    let failed: Vec<&str> = run.failed.iter().map(String::as_str).collect();
    let failed: Vec<&[&str]> = match self.broken() {
      | "quint_only" if !failed.iter().all(|job| job.starts_with("quint")) => vec![&[]],
      | "each_job_a_cause" => failed.chunks(1).collect(),
      | _ => vec![&failed],
    };
    let mut posted = BTreeMap::<String, u32>::new();
    for attempt in attempts {
      for jobs in &failed {
        for cause in self.publish(run, attempt, jobs) {
          *posted.entry(cause).or_default() += 1;
        }
      }
    }
    let posted = posted.into_iter();
    self.view.last =
      posted.map(|(cause, times)| if times == 1 { cause } else { format!("{cause} posted {times} times") }).collect();
  }

  /// The workflow that a run of this event belongs to, as `quint-net.yml` names it.
  fn workflow_name(run: &FinishedRun<'_>) -> &'static str {
    match (run.event, run.source) {
      | (_, "deploy") => "Docs deploy",
      | ("push_main", _) => "Main Smoke",
      | ("workflow_dispatch", source) if source != "ci" => "Quint Verify",
      | _ => "CI",
    }
  }

  fn jobs_that_start(&self, run: &FinishedRun<'_>) -> usize {
    let branch = if run.main { "main" } else { "topic" };
    let event = if run.event == "push_main" { "push" } else { run.event };
    reports_started(&self.workflow, Self::workflow_name(run), event, branch, run.conclusion)
  }

  fn write(&self, name: &str, value: &Value) {
    fs::write(self.dir.path().join(name), value.to_string()).unwrap();
  }

  fn write_github(&self, run: &FinishedRun<'_>, failed: &[&str]) {
    let mut jobs = vec![json!({"id": 1, "name": "changes", "conclusion": "success"})];
    jobs.extend(failed.iter().map(|name| json!({"id": 2, "name": name, "conclusion": "failure"})));
    self.write("jobs.json", &json!([{"total_count": jobs.len(), "jobs": jobs}]));
    let conclusion = if self.broken() == "superseded_as_failure" { "failure" } else { run.conclusion };
    self.write("run.json", &json!({
      "id": self.runs, "run_attempt": 1, "name": Self::workflow_name(run), "path": ".github/workflows/any.yml",
      "event": run.event, "conclusion": conclusion, "created_at": "2026-02-01T00:00:00Z", "head_branch": "main",
      "head_sha": "a".repeat(40), "html_url": "https://github.com/o/r/actions/runs/1",
    }));
    let user = json!({"id": GITHUB_ACTIONS_USER_ID});
    let mut issues = Vec::new();
    for (number, posts) in (1..).zip(&self.issues) {
      let (body, comments) = posts.split_first().unwrap();
      let listed: Vec<Value> = comments.iter().map(|body| json!({"body": body, "user": user})).collect();
      self.write(&format!("comments-{number}.json"), &json!([listed]));
      let issue = json!({"number": number, "state": "open", "body": body, "comments": listed.len(), "user": user});
      issues.push(issue);
    }
    if self.broken() == "lost_issues" {
      issues.clear();
    }
    self.write("issues.json", &json!([issues]));
  }

  /// Runs the real publisher for one attempt and returns the cause of each post.
  fn publish(&mut self, run: &FinishedRun<'_>, attempt: &str, failed: &[&str]) -> Vec<String> {
    self.write_github(run, failed);
    let posts = self.dir.path().join("posts");
    fs::write(&posts, "").unwrap();
    let url = format!("https://github.com/o/r/actions/runs/{}", self.runs);
    let mut command = cli();
    command.env_clear().args(["quint-net", "publish", "--root"]).arg(repo_root());
    command.env("PATH", format!("{}:/usr/bin:/bin", self.dir.path().display())).env("NET_FILES", self.dir.path());
    command.env("GITHUB_REPOSITORY", "o/r").env("HEAD_SHA", "a".repeat(40));
    command.env("RUN_ID", self.runs.to_string()).env("RUN_ATTEMPT", attempt).env("RUN_URL", &url);
    let out = command.output().unwrap();
    assert!(out.status.success(), "publish run {}: {}", self.runs, String::from_utf8_lossy(&out.stderr));
    let posts = fs::read_to_string(posts).unwrap();
    posts.split_terminator("\0\n").map(|post| self.record(post, &url)).collect()
  }

  fn record(&mut self, post: &str, url: &str) -> String {
    let args: Vec<&str> = post.split('\0').collect();
    let body = args[args.iter().position(|arg| *arg == "--body").unwrap() + 1].to_owned();
    let cause = receipt(&body, url);
    if args[1] == "create" {
      *self.view.issues.entry(cause.clone()).or_default() += 1;
      self.issues.push(vec![body]);
    } else {
      self.issues[args[2].parse::<usize>().unwrap() - 1].push(body);
    }
    cause
  }
}
