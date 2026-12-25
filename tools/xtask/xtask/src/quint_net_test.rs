// SPDX-License-Identifier: Apache-2.0
//! Unit tests for `xtask quint-net publish` (#1786, #2117).

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::PathBuf,
  time::{Duration, Instant},
};

use serde_json::{json, Value};

use super::{
  client::{run_command_with_timeout, NewIssueRequest, QuintNetClient},
  format::{commit_range, issue_body, title, IssueBodyInput},
  model::{
    CheckAnnotation, IssueComment, JobResult, Outcome, PublishConfig, RunAttempt, TrackedIssue, WorkflowJob,
    ANNOTATION_TIMEOUT_SECONDS, DEPLOY_BUILD_JOB, DEPLOY_JOBS, GITHUB_ACTIONS_USER_ID, MILESTONE, RUN_CAUSE_SUFFIX,
    SWITCH_FILE,
  },
  parse::{
    cause_name, causes, parse_iso8601_nanos, parse_timeout_annotation, percent_decode, percent_encode, pr_number, quint_part,
    switch_line, validate_repo, validate_sha,
  },
  publish::{commits_between, last_green_sha, publish_with_client, timed_out, OutputSinks},
};

#[derive(Clone)]
struct StoredIssue {
  title: String,
  body: String,
  milestone: String,
  labels: Vec<String>,
  state: String,
  author_id: Option<u64>,
  comments: Vec<String>,
  other_comments: Vec<IssueComment>,
  comments_error: bool,
}

impl StoredIssue {
  fn open_actions(body: impl Into<String>) -> Self {
    Self {
      title: String::new(),
      body: body.into(),
      milestone: MILESTONE.to_string(),
      labels: Vec::new(),
      state: "open".to_string(),
      author_id: Some(GITHUB_ACTIONS_USER_ID),
      comments: Vec::new(),
      other_comments: Vec::new(),
      comments_error: false,
    }
  }
}

struct FakeClient {
  jobs: Vec<WorkflowJob>,
  run_conclusion: &'static str,
  annotations: BTreeMap<u64, Result<Vec<CheckAnnotation>, String>>,
  issues: BTreeMap<u64, StoredIssue>,
  created_bodies: Vec<String>,
  create_error_part: Option<String>,
  last_annotation_timeout: Option<Duration>,
  commit_message: String,
  green_shas: Vec<String>,
  compare_statuses: BTreeMap<(String, String), String>,
  compare_pages: BTreeMap<u32, Result<Vec<(String, String)>, String>>,
}

impl FakeClient {
  fn new(jobs: Vec<WorkflowJob>) -> Self {
    Self {
      jobs,
      run_conclusion: "cancelled",
      annotations: BTreeMap::new(),
      issues: BTreeMap::new(),
      created_bodies: Vec::new(),
      create_error_part: None,
      last_annotation_timeout: None,
      commit_message: "Merge (#123)".to_string(),
      green_shas: Vec::new(),
      compare_statuses: BTreeMap::new(),
      compare_pages: BTreeMap::new(),
    }
  }

  fn set_annotations(&mut self, job_id: u64, messages: &[&str]) {
    let items = messages
      .iter()
      .map(|msg| CheckAnnotation {
        path: ".github".to_string(),
        annotation_level: "failure".to_string(),
        message: (*msg).to_string(),
      })
      .collect();
    self.annotations.insert(job_id, Ok(items));
  }
}

impl QuintNetClient for FakeClient {
  fn run_attempt_jobs(&mut self, _repo: &str, _run_id: u64, _attempt: u32) -> Result<Vec<WorkflowJob>, String> {
    Ok(self.jobs.clone())
  }

  fn run_attempt(&mut self, _repo: &str, _run_id: u64, _attempt: u32) -> Result<RunAttempt, String> {
    Ok(RunAttempt { name: "Main Smoke".to_string(), conclusion: self.run_conclusion.to_string() })
  }

  fn check_run_annotations(
    &mut self,
    _repo: &str,
    job_id: u64,
    timeout: Duration,
  ) -> Result<Vec<CheckAnnotation>, String> {
    self.last_annotation_timeout = Some(timeout);
    self.annotations.get(&job_id).cloned().unwrap_or_else(|| Ok(Vec::new()))
  }

  fn list_actions_issues(&mut self, _repo: &str) -> Result<Vec<TrackedIssue>, String> {
    Ok(
      self
        .issues
        .iter()
        .map(|(&number, issue)| TrackedIssue {
          number,
          state: issue.state.clone(),
          body: issue.body.clone(),
          comments_count: (issue.comments.len() + issue.other_comments.len()) as u64,
          is_pull_request: false,
          author_id: issue.author_id,
        })
        .collect(),
    )
  }

  fn list_issue_comments(&mut self, _repo: &str, issue_number: u64) -> Result<Vec<IssueComment>, String> {
    let issue = self.issues.get(&issue_number).ok_or_else(|| format!("missing issue #{issue_number}"))?;
    if issue.comments_error {
      return Err("gh api failed".into());
    }
    let mut out: Vec<IssueComment> = issue
      .comments
      .iter()
      .map(|body| IssueComment { body: body.clone(), author_id: Some(GITHUB_ACTIONS_USER_ID) })
      .collect();
    out.extend(issue.other_comments.clone());
    Ok(out)
  }

  fn commit_message(&mut self, _repo: &str, _sha: &str) -> Result<String, String> {
    Ok(self.commit_message.clone())
  }

  fn green_ci_schedule_shas(&mut self, _repo: &str) -> Result<Vec<String>, String> {
    Ok(self.green_shas.clone())
  }

  fn compare_status(&mut self, _repo: &str, base: &str, head: &str) -> Result<String, String> {
    self.compare_statuses.get(&(base.to_string(), head.to_string())).cloned().ok_or_else(|| "compare failed".into())
  }

  fn compare_commits_page(
    &mut self,
    _repo: &str,
    _base: &str,
    _head: &str,
    page: u32,
  ) -> Result<Vec<(String, String)>, String> {
    self.compare_pages.get(&page).cloned().unwrap_or_else(|| Ok(Vec::new()))
  }

  fn comment_issue(&mut self, repo: &str, issue_number: u64, body: &str) -> Result<String, String> {
    let issue = self.issues.get_mut(&issue_number).ok_or_else(|| format!("missing issue #{issue_number}"))?;
    issue.comments.push(body.to_string());
    Ok(format!("https://github.com/{repo}/issues/{issue_number}#issuecomment-1"))
  }

  fn create_issue(&mut self, request: &NewIssueRequest<'_>) -> Result<String, String> {
    if let Some(err_part) = &self.create_error_part {
      if request.title.contains(err_part) {
        return Err("gh issue create failed".into());
      }
    }
    let number = self.issues.keys().copied().max().unwrap_or(0) + 1;
    self.issues.insert(
      number,
      StoredIssue {
        title: request.title.to_string(),
        body: request.body.to_string(),
        milestone: request.milestone.to_string(),
        labels: request.labels.iter().map(|l| (*l).to_string()).collect(),
        state: "open".to_string(),
        author_id: Some(GITHUB_ACTIONS_USER_ID),
        comments: Vec::new(),
        other_comments: Vec::new(),
        comments_error: false,
      },
    );
    self.created_bodies.push(request.body.to_string());
    Ok(format!("https://github.com/{}/issues/{number}", request.repo))
  }
}

fn repo_root() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..")
}

fn failed_job(name: &str) -> WorkflowJob {
  WorkflowJob {
    id: 1,
    name: name.to_string(),
    conclusion: Some("failure".to_string()),
    runner_id: None,
    started_at: None,
    completed_at: None,
  }
}

fn cancelled_job(name: &str, id: u64, runner_id: u64, started: &str, completed: &str) -> WorkflowJob {
  WorkflowJob {
    id,
    name: name.to_string(),
    conclusion: Some("cancelled".to_string()),
    runner_id: Some(runner_id),
    started_at: Some(started.to_string()),
    completed_at: Some(completed.to_string()),
  }
}

fn config_for(run_id: u64, attempt: u32, sha: &str) -> PublishConfig {
  PublishConfig {
    repo: "fraktor-io/fraktor-rs".to_string(),
    run_id,
    attempt,
    run_url: format!("https://github.com/fraktor-io/fraktor-rs/actions/runs/{run_id}"),
    head_sha: sha.to_string(),
    root: repo_root(),
    step_summary_path: None,
  }
}

fn run_publish(client: &mut FakeClient, config: &PublishConfig) -> (bool, String, String) {
  let mut stdout = Vec::new();
  let mut stderr = Vec::new();
  let mut sinks = OutputSinks { stdout: &mut stdout, stderr: &mut stderr };
  let complete = publish_with_client(client, config, &mut sinks).expect("publish_with_client");
  (complete, String::from_utf8(stdout).unwrap(), String::from_utf8(stderr).unwrap())
}

fn assert_ascii_english(text: &str) {
  assert!(
    !text.chars().any(|c| ('\u{3000}'..='\u{9FFF}').contains(&c) || ('\u{FF00}'..='\u{FFEF}').contains(&c)),
    "unexpected Japanese characters in English output:\n{text}"
  );
}

#[test]
fn reports_the_two_december_11_spec_timeouts() {
  let runs = [
    (48_727_941_304_u64, 149_792_383_637_u64, 1_000_080_811_u64, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z"),
    (48_733_048_763_u64, 149_806_781_668_u64, 1_000_081_042_u64, "2026-12-11T07:02:35Z", "2026-12-11T07:22:51Z"),
  ];
  for (run_id, job_id, runner_id, started, completed) in runs {
    let mut client = FakeClient::new(vec![cancelled_job("quint (specs)", job_id, runner_id, started, completed)]);
    client.set_annotations(
      job_id,
      &["The job has exceeded the maximum execution time of 20m0s", "The operation was canceled."],
    );
    let (complete, _, _) = run_publish(&mut client, &config_for(run_id, 1, &"a".repeat(40)));
    assert!(complete);
    assert_eq!(client.created_bodies.len(), 1);
    assert!(client.created_bodies[0].contains("- quint (specs) (timed out)"));
    assert_ascii_english(&client.created_bodies[0]);
    assert_ascii_english(&client.issues[&1].title);
  }
}

#[test]
fn reuses_open_issue_for_same_timeout_across_commits() {
  let first =
    cancelled_job("quint (specs)", 150_270_843_445, 1_000_085_701, "2026-12-11T20:12:58Z", "2026-12-11T20:33:13Z");
  let second =
    cancelled_job("quint (specs)", 150_309_442_091, 1_000_086_086, "2026-12-11T21:15:45Z", "2026-12-11T21:36:00Z");
  let messages = ["The job has exceeded the maximum execution time of 20m0s", "The operation was canceled."];
  let first_sha = "0f392666d84c4b05b0fbe92b47bc071de65468b7";
  let second_sha = "14f60d9aa9b2fd535c89429b6a1752091eb3801c";

  let mut client = FakeClient::new(vec![first.clone()]);
  client.set_annotations(first.id, &messages);
  let (ok1, _, _) = run_publish(&mut client, &config_for(48_865_076_817, 1, first_sha));
  assert!(ok1);

  client.jobs = vec![second.clone()];
  client.set_annotations(second.id, &messages);
  let (ok2, _, _) = run_publish(&mut client, &config_for(48_873_353_399, 1, second_sha));
  assert!(ok2);

  assert_eq!(client.created_bodies.len(), 1);
  assert_eq!(client.issues[&1].milestone, MILESTONE);
  assert_eq!(client.issues[&1].labels, vec!["bug", "severity:major", "ci"]);
  assert_eq!(client.issues[&1].comments.len(), 1);
  let comment = &client.issues[&1].comments[0];
  assert!(comment.contains(second_sha));
  assert!(comment.contains("/actions/runs/48873353399/attempts/1"));
  assert!(comment.contains("- quint (specs) (timed out)"));
  assert_ascii_english(comment);
}

#[test]
fn skips_empty_jobs_and_human_cancellations_and_short_timeouts() {
  let sha = "a".repeat(40);
  let mut empty = FakeClient::new(vec![]);
  let (ok, stdout, _) = run_publish(&mut empty, &config_for(48_727_232_529, 1, &sha));
  assert!(ok);
  assert!(empty.created_bodies.is_empty());
  assert!(stdout.contains("No failure or timeout to report."));

  let mut human_cancel = FakeClient::new(vec![cancelled_job(
    "quint (specs)",
    145_572_730_094,
    1_000_022_812,
    "2026-12-05T06:21:26Z",
    "2026-12-05T06:27:50Z",
  )]);
  human_cancel.set_annotations(145_572_730_094, &["The run was canceled by @j5ik2o.", "The operation was canceled."]);
  assert!(run_publish(&mut human_cancel, &config_for(47_487_594_773, 1, &sha)).0);
  assert!(human_cancel.created_bodies.is_empty());

  let mut short_run = FakeClient::new(vec![cancelled_job(
    "quint (specs)",
    145_572_730_094,
    1_000_022_812,
    "2026-12-05T06:21:26Z",
    "2026-12-05T06:27:50Z",
  )]);
  short_run.set_annotations(145_572_730_094, &["The job has exceeded the maximum execution time of 20m0s"]);
  assert!(run_publish(&mut short_run, &config_for(47_487_594_773, 1, &sha)).0);
  assert!(short_run.created_bodies.is_empty());
}

#[test]
fn replays_each_attempt_at_most_once_and_honors_legacy_receipts() {
  let sha = "a".repeat(40);
  let run_id = 48_727_941_304_u64;
  let job_id = 149_792_383_637_u64;
  let timeout = cancelled_job("quint (mbt)", job_id, 1_000_080_811, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z");
  let mut client = FakeClient::new(vec![timeout]);
  client.set_annotations(job_id, &["The job has exceeded the maximum execution time of 20m0s"]);
  assert!(run_publish(&mut client, &config_for(run_id, 1, &sha)).0);
  for _ in 0..2 {
    let before = client.created_bodies.len();
    assert!(run_publish(&mut client, &config_for(run_id, 1, &sha)).0);
    assert_eq!(client.created_bodies.len(), before);
    assert!(run_publish(&mut client, &config_for(run_id, 2, &sha)).0);
    assert_eq!(client.created_bodies.len(), before);
  }
  assert_eq!(client.issues[&1].comments.len(), 1);
  assert!(client.issues[&1].comments[0].contains(&format!("/actions/runs/{run_id}/attempts/2")));
  assert!(client.issues[&1].comments[0].contains("- quint (mbt) (timed out)"));

  // Legacy issue with edited Japanese title and existing receipt is reused.
  let mut legacy_client = FakeClient::new(vec![cancelled_job(
    "quint (specs)",
    150_309_442_091,
    1_000_086_086,
    "2026-12-11T21:15:45Z",
    "2026-12-11T21:36:00Z",
  )]);
  legacy_client.set_annotations(150_309_442_091, &["The job has exceeded the maximum execution time of 20m0s"]);
  let mut edited = StoredIssue::open_actions(
    "<!-- quint-net https://github.com/fraktor-io/fraktor-rs/actions/runs/48865076817/attempts/1 timeout \
     quint%20%28specs%29 -->",
  );
  edited.title = "specs の時間切れを調べる".to_string();
  legacy_client.issues.insert(2541, edited);
  assert!(run_publish(&mut legacy_client, &config_for(48_873_353_399, 1, &sha)).0);
  assert!(legacy_client.created_bodies.is_empty());
  assert_eq!(legacy_client.issues[&2541].comments.len(), 1);
  assert!(legacy_client.issues[&2541].comments[0].contains("/actions/runs/48873353399/attempts/1"));
}

#[test]
fn separates_parts_reasons_closed_issues_and_deduplicates_shards() {
  let sha = "a".repeat(40);
  let timeout = cancelled_job("quint (specs)", 9, 1, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z");
  let mut client = FakeClient::new(vec![timeout.clone()]);
  client.set_annotations(9, &["The job has exceeded the maximum execution time of 20m0s"]);
  assert!(run_publish(&mut client, &config_for(1, 1, &sha)).0);

  let mut other_part = timeout;
  other_part.name = "quint (fixtures)".to_string();
  client.jobs = vec![other_part, failed_job("quint (specs)")];
  client.created_bodies.clear();
  assert!(run_publish(&mut client, &config_for(2, 1, &sha)).0);
  assert_eq!(client.created_bodies.len(), 2);
  assert!(client.created_bodies[0].contains("- quint (fixtures) (timed out)"));
  assert!(client.created_bodies[1].contains("- quint (specs)\n"));
  assert!(client.created_bodies[1].contains("MERGE_GROUP_SELECTIVE = False"));
  assert!(client.issues[&1].comments.is_empty());

  // Closed issue does not absorb a new occurrence, nor reopen for an already-reported attempt.
  let mut closed_client = FakeClient::new(vec![failed_job("quint (specs)")]);
  assert!(run_publish(&mut closed_client, &config_for(1, 1, &sha)).0);
  assert!(run_publish(&mut closed_client, &config_for(1, 2, &"b".repeat(40))).0);
  closed_client.issues.get_mut(&1).unwrap().state = "closed".to_string();
  closed_client.created_bodies.clear();
  assert!(run_publish(&mut closed_client, &config_for(1, 1, &sha)).0);
  assert!(run_publish(&mut closed_client, &config_for(1, 2, &"b".repeat(40))).0);
  assert!(closed_client.created_bodies.is_empty());
  assert!(run_publish(&mut closed_client, &config_for(2, 1, &sha)).0);
  assert_eq!(closed_client.created_bodies.len(), 1);
  assert_eq!(closed_client.issues[&1].comments.len(), 1);

  // Shards of the same part share one issue.
  let mut shard_client = FakeClient::new(vec![failed_job("quint (specs 1/2)"), failed_job("quint (specs 2/2)")]);
  assert!(run_publish(&mut shard_client, &config_for(2541, 1, &sha)).0);
  assert_eq!(shard_client.created_bodies.len(), 1);
  assert!(shard_client.created_bodies[0].contains("- quint (specs)\n"));
}

#[test]
fn honors_legacy_first_attempt_and_legacy_commit_comments_and_author_checks() {
  let sha = "a".repeat(40);
  let run_id = 48_727_941_304_u64;
  let mut legacy_first = FakeClient::new(vec![failed_job("quint (specs)")]);
  legacy_first.issues.insert(
    1,
    StoredIssue::open_actions(format!(
      "# 起票のきっかけ\nmain への push の CI（https://github.com/fraktor-io/fraktor-rs/actions/runs/{run_id}）で、\
       次のジョブが落ちた。#1786 の網が拾った。\n- CI / quint (specs)\n\n# 再現手順"
    )),
  );
  assert!(run_publish(&mut legacy_first, &config_for(run_id, 1, &sha)).0);
  assert!(legacy_first.created_bodies.is_empty());
  assert!(legacy_first.issues[&1].comments.is_empty());

  // Legacy commit line matches both Japanese and English commit lines for cross-job comment dedup.
  let mut cross_job = FakeClient::new(vec![failed_job("quint (specs)")]);
  assert!(run_publish(&mut cross_job, &config_for(1, 1, &sha)).0);
  let marker = "<!-- quint-net https://github.com/fraktor-io/fraktor-rs/actions/runs/1/attempts/2 failure \
                quint%20%28fixtures%29 -->";
  cross_job.issues.get_mut(&1).unwrap().comments.push(marker.to_string());
  cross_job.jobs = vec![failed_job("quint (fixtures)")];
  cross_job.created_bodies.clear();
  assert!(run_publish(&mut cross_job, &config_for(1, 2, &sha)).0);
  assert!(cross_job.created_bodies.is_empty());
  assert!(run_publish(&mut cross_job, &config_for(1, 3, &sha)).0);
  assert_eq!(cross_job.created_bodies.len(), 1);
  assert!(cross_job.created_bodies[0].contains("- quint (fixtures)\n"));

  // Foreign author comment or issue cannot suppress a real failure.
  let mut auth_client = FakeClient::new(vec![failed_job("quint (fixtures)")]);
  assert!(run_publish(&mut auth_client, &config_for(run_id, 1, &sha)).0);
  auth_client.issues.get_mut(&1).unwrap().other_comments.push(IssueComment {
    body: format!(
      "<!-- quint-net https://github.com/fraktor-io/fraktor-rs/actions/runs/{run_id}/attempts/2 failure \
       quint%20%28fixtures%29 -->"
    ),
    author_id: Some(123),
  });
  assert!(run_publish(&mut auth_client, &config_for(run_id, 2, &sha)).0);
  assert_eq!(auth_client.issues[&1].comments.len(), 1);
  assert!(auth_client.issues[&1].comments[0].contains("MERGE_GROUP_SELECTIVE = False"));

  auth_client.issues.get_mut(&1).unwrap().author_id = Some(123);
  auth_client.created_bodies.clear();
  assert!(run_publish(&mut auth_client, &config_for(run_id, 1, &sha)).0);
  assert_eq!(auth_client.created_bodies.len(), 1);
}

#[test]
fn partial_errors_preserve_other_parts_and_return_incomplete() {
  let sha = "a".repeat(40);
  // Annotation failure preserves confirmed normal failure and retries cleanly.
  let run_id = 48_727_941_304_u64;
  let job_id = 149_792_383_637_u64;
  let jobs = vec![
    failed_job("quint (fixtures)"),
    cancelled_job("quint (specs)", job_id, 1_000_080_811, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z"),
  ];
  let mut client = FakeClient::new(jobs.clone());
  client.annotations.insert(job_id, Err("timed out after 15s".into()));
  let (complete, _, stderr) = run_publish(&mut client, &config_for(run_id, 1, &sha));
  assert!(!complete);
  assert!(stderr.contains("Cannot read timeout annotations for quint (specs)"));
  assert_eq!(client.created_bodies.len(), 1);
  assert!(client.created_bodies[0].contains("- quint (fixtures)\n"));
  assert_eq!(client.last_annotation_timeout, Some(Duration::from_secs(ANNOTATION_TIMEOUT_SECONDS)));

  client.set_annotations(job_id, &["The job has exceeded the maximum execution time of 20m0s"]);
  client.created_bodies.clear();
  let (complete2, _, _) = run_publish(&mut client, &config_for(run_id, 1, &sha));
  assert!(complete2);
  assert_eq!(client.created_bodies.len(), 1);
  assert!(client.created_bodies[0].contains("- quint (specs) (timed out)"));

  // Failed creation of one part does not stop creating a different part.
  let mut create_err = FakeClient::new(vec![failed_job("quint (fixtures)"), failed_job("quint (specs)")]);
  create_err.create_error_part = Some("quint (fixtures)".to_string());
  let (ok, _, err) = run_publish(&mut create_err, &config_for(1, 1, &sha));
  assert!(!ok);
  assert!(err.contains("Cannot open an issue for quint (fixtures)"));
  assert_eq!(create_err.created_bodies.len(), 1);
  assert!(create_err.created_bodies[0].contains("- quint (specs)\n"));

  // Unreadable comments on one issue do not block another part.
  let mut comment_err = FakeClient::new(vec![failed_job("quint (specs)")]);
  assert!(run_publish(&mut comment_err, &config_for(1, 1, &sha)).0);
  comment_err.issues.get_mut(&1).unwrap().comments_error = true;
  comment_err.jobs = vec![failed_job("quint (specs)"), failed_job("quint (fixtures)")];
  comment_err.created_bodies.clear();
  let (ok2, _, err2) = run_publish(&mut comment_err, &config_for(2, 1, &"b".repeat(40)));
  assert!(!ok2);
  assert!(err2.contains("Cannot check or publish quint (specs)"));
  assert_eq!(comment_err.created_bodies.len(), 1);
  assert!(comment_err.created_bodies[0].contains("- quint (fixtures)\n"));
}

#[test]
fn parses_parts_sharding_matrix_pr_switch_and_timestamps() {
  let jobs = vec![
    failed_job("quint (specs)"),
    WorkflowJob { conclusion: Some("success".into()), ..failed_job("quint (fixtures)") },
    failed_job("quint (mbt 2/3)"),
    failed_job("Quint Verify (Full) (crates/a/specs/x.qnt)"),
    failed_job("Quint Verify Gate"),
    failed_job("check"),
    failed_job("Quint Verify (hourly 3/18)"),
    failed_job("Run CI / quint (specs 10/12)"),
    failed_job("Quint Verify (Full 3/32)"),
    failed_job("Run CI / quint-parts"),
    failed_job("Quint Full specs"),
  ];
  let results = jobs.into_iter().filter(|job| job.conclusion.as_deref() == Some("failure"));
  let results = results.map(|job| JobResult::new(job.name, Outcome::Failure)).collect();
  let names: Vec<String> = causes(&results).into_iter().map(|job| job.name).collect();
  assert_eq!(
    names,
    [
      "Quint Full specs",
      "Quint Verify (Full)",
      "Quint Verify (hourly)",
      "Quint Verify Gate",
      "check",
      "quint (mbt)",
      "quint (specs)",
      "quint-parts",
    ]
  );
  assert_eq!(quint_part("Quint Verify (Full) (crates/a/specs/x.qnt)"), "Quint Verify (Full)");
  assert_eq!(quint_part("Quint Verify (hourly 3/18)"), "Quint Verify (hourly)");
  assert_eq!(quint_part("Run CI / quint (specs 10/12)"), "quint (specs)");
  assert_eq!(quint_part("Quint Verify (Full 3/32)"), "Quint Verify (Full)");
  assert_eq!(quint_part("Run CI / quint-parts"), "quint-parts");
  assert_eq!(quint_part("check"), "check");
  assert_eq!(cause_name("check-tests-workspace (2)"), "check-tests-workspace");
  assert_eq!(cause_name("analyze (a) (b)"), "analyze", "a receipt must name the same cause when read back");

  assert_eq!(pr_number("ci: x (#1786) (#1790)\n\nbody (#1)"), Some("1790".to_string()));
  assert_eq!(pr_number("no number"), None);

  let text = fs::read_to_string(repo_root().join(SWITCH_FILE)).expect("read switch file");
  let line = switch_line(&text).expect("switch line");
  assert!(matches!(
    text.lines().nth(line - 1).unwrap().trim(),
    "MERGE_GROUP_SELECTIVE = True" | "MERGE_GROUP_SELECTIVE = False"
  ));
  assert_eq!(switch_line("x = 1\nMERGE_GROUP_SELECTIVE = False\n"), Some(2));

  assert_eq!(percent_encode("quint (specs)"), "quint%20%28specs%29");
  assert_eq!(percent_decode("quint%20%28specs%29"), "quint (specs)");
  assert_eq!(parse_timeout_annotation("The job has exceeded the maximum execution time of 20m0s"), Some(1200));
  assert_eq!(parse_timeout_annotation("The job has exceeded the maximum execution time of 1h5m30s"), Some(3930));
  assert_eq!(parse_timeout_annotation("The operation was canceled."), None);

  let t1 = parse_iso8601_nanos("2026-12-11T06:29:18.500Z").unwrap();
  let t2 = parse_iso8601_nanos("2026-12-11T06:49:18.500+00:00").unwrap();
  assert_eq!(t2 - t1, 1200 * 1_000_000_000);
  assert!(parse_iso8601_nanos("not-a-date").is_err());

  assert!(validate_repo("fraktor-io/fraktor-rs").is_ok());
  assert!(validate_repo("../evil").is_err());
  assert!(validate_sha(&"a".repeat(40)).is_ok());
  assert!(validate_sha("short").is_err());
}

#[test]
fn formats_english_body_switch_rules_and_paginated_commit_range() {
  let sha = "a".repeat(40);
  for part in ["quint (mbt)", "Quint Verify (hourly)", "Quint Verify (Full)", "Quint Full specs"] {
    let job = JobResult::new(part, Outcome::Failure);
    let body = issue_body(&IssueBodyInput {
      sha: &sha,
      run_url: "https://run",
      job: &job,
      pr: Some("1790"),
      switch_line: Some(5),
      commits: "",
    });
    assert!(!body.contains("MERGE_GROUP_SELECTIVE"));
    assert!(!body.contains("SPEC_INPUTS"));
    assert!(body.contains("Fix the root cause of the failure."));
    assert_ascii_english(&body);
  }
  for part in ["quint (specs)", "quint (fixtures)", "quint (mutants)"] {
    let job = JobResult::new(part, Outcome::Failure);
    let body = issue_body(&IssueBodyInput {
      sha: &sha,
      run_url: "https://run",
      job: &job,
      pr: Some("1790"),
      switch_line: Some(59),
      commits: "",
    });
    assert!(body.contains("MERGE_GROUP_SELECTIVE = False"));
    assert!(body.contains("line 59 of `scripts/ci_quint_parts.py`"));
    assert_ascii_english(&body);
  }
  assert!(title(&sha, "quint (specs)", Outcome::Failure).contains("failed in hourly CI on main"));
  assert!(title(&sha, "quint (specs)", Outcome::Timeout).contains("timed out in hourly CI on main"));

  let mut client = FakeClient::new(vec![]);
  client.green_shas = vec!["a".repeat(40), "c".repeat(40), "b".repeat(40)];
  client.compare_statuses.insert(("c".repeat(40), "a".repeat(40)), "diverged".to_string());
  client.compare_statuses.insert(("b".repeat(40), "a".repeat(40)), "ahead".to_string());
  assert_eq!(last_green_sha(&mut client, "o/r", &"a".repeat(40)), Some("b".repeat(40)));

  client.compare_statuses.remove(&("c".repeat(40), "a".repeat(40)));
  assert_eq!(last_green_sha(&mut client, "o/r", &"a".repeat(40)), None);

  let page1: Vec<(String, String)> = (0..100).map(|i| (format!("{i:040x}"), format!("c{i} (#{i})"))).collect();
  let page2: Vec<(String, String)> = (100..130).map(|i| (format!("{i:040x}"), format!("c{i} (#{i})"))).collect();
  client.compare_pages.insert(1, Ok(page1));
  client.compare_pages.insert(2, Ok(page2));
  let commits = commits_between(&mut client, "o/r", &"b".repeat(40), &"a".repeat(40)).expect("commits");
  assert_eq!(commits.len(), 130);
  assert_eq!(commits.last().unwrap(), &(format!("{:040x}", 129), "c129 (#129)".to_string()));

  let range = commit_range(Some(&"b".repeat(40)), Some(&commits[..2]));
  assert!(range.contains("Last green commit on main: bbbbbbbbb. 2 commits"));
  assert!(commit_range(None, Some(&[])).contains("commit range is unknown"));
  assert!(commit_range(Some(&"b".repeat(40)), None).contains("Could not read the commit list"));

  client.compare_pages.insert(1, Err("api error".into()));
  assert_eq!(commits_between(&mut client, "o/r", &"b".repeat(40), &"a".repeat(40)), None);
}

#[cfg(unix)]
fn dilated(base: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|v| v.parse::<f64>().ok())
    .filter(|v| v.is_finite() && *v > 0.0)
    .map(|v| v.max(1.0))
    .unwrap_or(1.0);
  Duration::try_from_secs_f64(base.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[test]
fn timed_out_enforces_annotation_timeout_and_subprocess_deadline() {
  let job = cancelled_job("quint (specs)", 9, 1, "2026-12-11T00:00:00Z", "2026-12-11T00:20:15Z");
  let mut client = FakeClient::new(vec![]);
  assert!(!timed_out(&mut client, "fraktor-io/fraktor-rs", &job).unwrap());
  let timeout = client.last_annotation_timeout.unwrap();
  assert!(timeout > Duration::ZERO && timeout <= Duration::from_secs(30));

  #[cfg(unix)]
  {
    let deadline = dilated(Duration::from_millis(80));
    let max_elapsed = dilated(Duration::from_secs(2));
    let sleep_secs = dilated(Duration::from_secs(10)).as_secs().max(5).to_string();
    let started = Instant::now();
    let err = run_command_with_timeout("/bin/sleep", &[sleep_secs.as_str()], Some(deadline)).unwrap_err();
    let elapsed = started.elapsed();
    assert!(err.contains("timed out"), "unexpected error: {err}");
    assert!(
      elapsed < max_elapsed,
      "subprocess timeout waited {elapsed:?}, exceeding bound {max_elapsed:?} (deadline {deadline:?})"
    );
  }
}

#[test]
fn writes_step_summary_when_configured() {
  let dir = tempfile::tempdir().unwrap();
  let summary_path = dir.path().join("summary.md");
  let mut client = FakeClient::new(vec![failed_job("quint (mutants)")]);
  let mut cfg = config_for(2515, 1, &"a".repeat(40));
  cfg.step_summary_path = Some(summary_path.clone());
  let (complete, stdout, _) = run_publish(&mut client, &cfg);
  assert!(complete);
  assert!(stdout.contains("https://github.com/fraktor-io/fraktor-rs/issues/1"));
  let summary = fs::read_to_string(&summary_path).unwrap();
  assert!(summary.contains("### Quint Net"));
  assert!(summary.contains("`quint (mutants)`"));
  assert!(summary.contains("Opened https://github.com/fraktor-io/fraktor-rs/issues/1"));
  assert_ascii_english(&summary);
}

/// Main Smoke 50979453297 and scheduled CI 50513685701 failed without any report (#2219).
#[test]
fn reports_a_failed_job_outside_quint_once_per_cause() {
  let sha = "d".repeat(40);
  let mut client = FakeClient::new(vec![failed_job("fast-gates")]);
  assert!(run_publish(&mut client, &config_for(50_979_453_297, 1, &sha)).0);
  assert!(client.issues[&1].title.starts_with("ci: fast-gates failed on main (ddddddddd"));
  assert!(!client.issues[&1].body.contains("quint (mbt)"), "Quint advice in {}", client.issues[&1].body);
  assert_ascii_english(&client.issues[&1].body);

  client.jobs = vec![failed_job("fast-gates")];
  assert!(run_publish(&mut client, &config_for(50_986_353_836, 1, &"e".repeat(40))).0);
  assert_eq!((client.issues.len(), client.issues[&1].comments.len()), (1, 1), "a repeat must reuse the open issue");

  client.jobs = vec![failed_job("check-tests"), failed_job("check")];
  assert!(run_publish(&mut client, &config_for(50_513_685_701, 1, &sha)).0);
  assert_eq!(client.issues.len(), 2, "check only repeats the failure of check-tests");
  assert!(client.issues[&2].title.contains("check-tests failed"));
}

/// Main Smoke reaches this path when a job hits its `timeout-minutes` (#2219).
#[test]
fn reports_a_timed_out_job_outside_quint() {
  let job = cancelled_job("fast-gates", 7, 1, "2026-12-20T00:00:00Z", "2026-12-20T00:30:05Z");
  let mut client = FakeClient::new(vec![job]);
  client.set_annotations(7, &["The job has exceeded the maximum execution time of 30m0s"]);
  assert!(run_publish(&mut client, &config_for(3, 1, &"d".repeat(40))).0);
  assert_eq!(client.issues.len(), 1);
  assert!(client.issues[&1].title.starts_with("ci: fast-gates timed out on main"), "{}", client.issues[&1].title);
  assert!(client.issues[&1].body.contains("- fast-gates (timed out)"));
}

#[test]
fn a_superseded_job_outside_quint_is_not_reported() {
  let job = cancelled_job("fast-gates", 7, 1, "2026-12-20T00:00:00Z", "2026-12-20T00:05:00Z");
  let mut client = FakeClient::new(vec![job]);
  client.set_annotations(7, &["Canceling since a higher priority waiting request exists"]);
  assert!(run_publish(&mut client, &config_for(3, 1, &"d".repeat(40))).0);
  assert!(client.issues.is_empty());
}

#[test]
fn reports_a_failed_run_without_a_failed_job() {
  let sha = "d".repeat(40);
  let mut client = FakeClient::new(vec![]);
  client.run_conclusion = "failure";
  for run in [1, 2] {
    assert!(run_publish(&mut client, &config_for(run, 1, &sha)).0);
  }
  assert_eq!((client.issues.len(), client.issues[&1].comments.len()), (1, 1));
  assert!(client.issues[&1].title.starts_with("ci: Main Smoke workflow run failed on main"));
}

const BUILD_CAUSE: &str = "The cause is in the repository, such as a rustdoc warning or a broken page or link,";
const OWNER_CAUSE: &str = "The cause can need the repository owner: an expired token,";
const BUILD_IMPACT: &str = "This run published nothing, so `docs.fraktor.io` did not change.";
/// Wrangler can fail after the upload, so the issue must not say which version is online.
const OPEN_IMPACT: &str = "If the failure came after the upload, the new version can already be online. \
                           https://docs.fraktor.io/deployed-commit.txt shows the commit that is online.";
const DEPLOY_ADVICE: [&str; 2] = [
  "Do not rerun the failed run. A rerun publishes the old commit of that run.",
  "Start a new `Docs deploy` run on `main`. Check that it succeeds and that https://docs.fraktor.io/deployed-commit.txt \
   shows its commit.",
];

/// The daily run fails for the same reason every day, for example with an expired token (#2241).
#[test]
fn a_failed_deployment_asks_for_a_new_run_and_names_no_pull_request() {
  for name in DEPLOY_JOBS {
    let mut client = FakeClient::new(vec![failed_job(name)]);
    assert!(run_publish(&mut client, &config_for(1, 1, &"d".repeat(40))).0);
    assert!(run_publish(&mut client, &config_for(2, 1, &"e".repeat(40))).0);
    assert_eq!((client.issues.len(), client.issues[&1].comments.len()), (1, 1), "{name}");
    let issue = &client.issues[&1];
    assert_eq!(issue.title, format!("ci: {name} failed on main (ddddddddd, #2219 net)"));
    let (cause, other_cause) =
      if name == DEPLOY_BUILD_JOB { (BUILD_CAUSE, OWNER_CAUSE) } else { (OWNER_CAUSE, BUILD_CAUSE) };
    for text in [&issue.body, &issue.comments[0]] {
      assert!(text.contains(cause) && !text.contains(other_cause), "{name}: wrong cause:\n{text}");
    }
    let (impact, other_impact) =
      if name == DEPLOY_BUILD_JOB { (BUILD_IMPACT, OPEN_IMPACT) } else { (OPEN_IMPACT, BUILD_IMPACT) };
    assert!(issue.body.contains(impact) && !issue.body.contains(other_impact), "{name}: wrong impact:\n{}", issue.body);
    assert!(!issue.body.contains("did not publish"), "{name}: the result is unknown:\n{}", issue.body);
    assert!(issue.comments[0].contains("in [`Docs deploy` run 2 attempt 1]("), "{}", issue.comments[0]);
    for advice in DEPLOY_ADVICE {
      assert!(issue.body.contains(advice), "{name}: the issue lacks {advice:?}:\n{}", issue.body);
      assert!(issue.comments[0].contains(advice), "{name}: the comment lacks {advice:?}:\n{}", issue.comments[0]);
    }
    for ci_text in ["#123", "commit range", "Add a check", "Nothing caught"] {
      assert!(!issue.body.contains(ci_text), "{name}: the issue has the CI text {ci_text:?}:\n{}", issue.body);
    }
    assert_ascii_english(&issue.body);
  }
}

#[test]
fn a_timed_out_deployment_gets_the_same_advice() {
  let job = cancelled_job(DEPLOY_JOBS[1], 7, 1, "2026-12-20T00:00:00Z", "2026-12-20T00:20:05Z");
  let mut client = FakeClient::new(vec![job]);
  client.set_annotations(7, &["The job has exceeded the maximum execution time of 20m0s"]);
  for run in [1, 2] {
    assert!(run_publish(&mut client, &config_for(run, 1, &"d".repeat(40))).0);
  }
  let issue = &client.issues[&1];
  assert!(issue.body.contains("- Deploy to Cloudflare Pages (timed out)"), "{}", issue.body);
  for advice in DEPLOY_ADVICE.into_iter().chain([OWNER_CAUSE]) {
    assert!(issue.body.contains(advice) && issue.comments[0].contains(advice), "missing {advice:?}");
  }
}

fn workflow_file(name: &str) -> Value {
  pr_signal_yaml::parse(&fs::read(repo_root().join(".github/workflows").join(name)).unwrap()).unwrap()
}

fn docs_deploy_workflow() -> Value {
  workflow_file("docs-deploy.yml")
}

fn starts_quint_net(workflow: &Value, quint_net: &Value) -> bool {
  quint_net["on"]["workflow_run"]["workflows"].as_array().unwrap().contains(&workflow["name"])
}

/// GitHub matches `workflow_run` by name, so a rename on one side would stop every report.
#[test]
fn quint_net_listens_to_the_current_name_of_docs_deploy() {
  let (workflow, quint_net) = (docs_deploy_workflow(), workflow_file("quint-net.yml"));
  assert!(starts_quint_net(&workflow, &quint_net));

  let mut renamed = workflow.clone();
  renamed["name"] = json!("Docs publish");
  assert!(!starts_quint_net(&renamed, &quint_net), "only docs-deploy.yml was renamed");

  let mut other_list = quint_net.clone();
  let names = other_list["on"]["workflow_run"]["workflows"].as_array_mut().unwrap();
  *names.iter_mut().find(|name| **name == workflow["name"]).unwrap() = json!("Docs publish");
  assert!(!starts_quint_net(&workflow, &other_list), "only the list of quint-net.yml was changed");
  assert!(starts_quint_net(&renamed, &other_list));
}

/// The names in `DEPLOY_JOBS` and in the workflow that have no partner on the other side.
fn unmatched_deploy_names(workflow: &Value) -> Vec<String> {
  let jobs = workflow["jobs"].as_object().unwrap();
  let mut actual: BTreeSet<String> =
    jobs.iter().map(|(id, job)| job["name"].as_str().unwrap_or(id).to_string()).collect();
  actual.insert(format!("{}{RUN_CAUSE_SUFFIX}", workflow["name"].as_str().unwrap()));
  let known = BTreeSet::from(DEPLOY_JOBS.map(str::to_string));
  actual.symmetric_difference(&known).cloned().collect()
}

/// The text is chosen by job name, so a renamed job would silently get the text of a CI failure.
#[test]
fn every_job_of_docs_deploy_has_the_deployment_text() {
  assert_eq!(unmatched_deploy_names(&docs_deploy_workflow()), Vec::<String>::new());
}

#[test]
fn a_renamed_or_added_job_of_docs_deploy_is_detected() {
  let changes: [(&str, Value, &[&str]); 5] = [
    ("/jobs/build/name", json!("Build the site"), &["Build and verify the site", "Build the site"]),
    ("/jobs/deploy/name", json!("Publish"), &["Deploy to Cloudflare Pages", "Publish"]),
    ("/jobs/deploy/name", Value::Null, &["Deploy to Cloudflare Pages", "deploy"]),
    ("/name", json!("Docs publish"), &["Docs deploy workflow run", "Docs publish workflow run"]),
    ("/jobs/build/name", json!("Deploy to Cloudflare Pages"), &["Build and verify the site"]),
  ];
  for (field, value, unmatched) in changes {
    let mut workflow = docs_deploy_workflow();
    *workflow.pointer_mut(field).unwrap() = value.clone();
    assert_eq!(unmatched_deploy_names(&workflow), unmatched, "{field} = {value}");
  }
  let mut workflow = docs_deploy_workflow();
  workflow["jobs"]["notify"] = json!({"name": "Notify"});
  assert_eq!(unmatched_deploy_names(&workflow), ["Notify"]);
}
