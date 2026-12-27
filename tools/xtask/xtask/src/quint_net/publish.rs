// SPDX-License-Identifier: Apache-2.0
//! Orchestration for `xtask quint-net publish` (#1786, #2117).

use std::{
  collections::{BTreeSet, HashSet},
  env,
  fs::{self, OpenOptions},
  io::{self, Write},
  path::PathBuf,
  time::Duration,
};

use check_domain::merge_group_gate::{issue_action, reports_cause, reports_run, IssueAction, JobOutcome};

use super::{
  client::{GhClient, NewIssueRequest, QuintNetClient},
  format::{comment_body, commit_range, issue_body, step_summary, title, CommentInput, IssueBodyInput},
  model::{
    JobResult, Outcome, PublishConfig, SummaryEntry, SummaryStatus, TrackedIssue, WorkflowJob,
    ANNOTATION_TIMEOUT_SECONDS, LABELS, MILESTONE, RUN_CAUSE_SUFFIX, SWITCH_FILE,
  },
  parse::{
    causes, has_commit_line, legacy_results, normalize_attempt_url, parse_iso8601_nanos, parse_timeout_annotation,
    pr_number, reported_attempts, reported_in_body, switch_line, validate_repo, validate_sha,
  },
};

pub(super) struct OutputSinks<'a, WOut: Write, WErr: Write> {
  pub(super) stdout: &'a mut WOut,
  pub(super) stderr: &'a mut WErr,
}

struct PublishContext<'a> {
  config: &'a PublishConfig,
  attempt_url: &'a str,
  switch_line: Option<usize>,
}

enum JobAction {
  Handled(SummaryEntry, bool),
  NeedsIssue(JobResult),
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let root = parse_root_arg(args)?;
  let config = load_config_from_env(root)?;
  let mut stdout = io::stdout().lock();
  let mut stderr = io::stderr().lock();
  let mut client = GhClient { dry_run: false };
  let mut sinks = OutputSinks { stdout: &mut stdout, stderr: &mut stderr };
  let complete = publish_with_client(&mut client, &config, &mut sinks)?;
  drop(sinks.stdout.flush());
  drop(sinks.stderr.flush());
  if complete {
    Ok(())
  } else {
    Err("quint-net publish completed with errors".into())
  }
}

pub(super) fn parse_root_arg(args: &[String]) -> Result<PathBuf, String> {
  match args {
    | [] => Ok(PathBuf::from(".")),
    | [flag, dir] if flag == "--root" && !dir.is_empty() => Ok(PathBuf::from(dir)),
    | _ => Err("usage: xtask quint-net <publish|sweep|rehearse> [--root <dir>]".into()),
  }
}

pub(super) fn require_env(name: &str) -> Result<String, String> {
  let val = env::var(name).map_err(|_| format!("missing required environment variable `{name}`"))?;
  if val.trim().is_empty() {
    return Err(format!("environment variable `{name}` must not be empty"));
  }
  Ok(val)
}

fn load_config_from_env(root: PathBuf) -> Result<PublishConfig, String> {
  let repo = require_env("GITHUB_REPOSITORY")?;
  validate_repo(&repo)?;
  let run_id_raw = require_env("RUN_ID")?;
  let run_id = run_id_raw
    .parse::<u64>()
    .ok()
    .filter(|id| *id > 0)
    .ok_or_else(|| format!("invalid RUN_ID `{run_id_raw}`: expected positive integer"))?;
  let attempt = match env::var("RUN_ATTEMPT") {
    | Ok(raw) => raw
      .parse::<u32>()
      .ok()
      .filter(|value| *value > 0)
      .ok_or_else(|| format!("invalid RUN_ATTEMPT `{raw}`: expected positive integer"))?,
    | Err(env::VarError::NotPresent) => 1,
    | Err(err) => return Err(format!("invalid RUN_ATTEMPT: {err}")),
  };
  let run_url = require_env("RUN_URL")?;
  let head_sha = require_env("HEAD_SHA")?;
  validate_sha(&head_sha)?;
  let step_summary_path = env::var("GITHUB_STEP_SUMMARY").ok().filter(|p| !p.trim().is_empty()).map(PathBuf::from);
  Ok(PublishConfig { repo, run_id, attempt, run_url, head_sha, root, step_summary_path })
}

pub(super) fn timed_out(client: &mut impl QuintNetClient, repo: &str, job: &WorkflowJob) -> Result<bool, String> {
  let (Some(_), Some(started), Some(completed)) =
    (job.runner_id, job.started_at.as_deref(), job.completed_at.as_deref())
  else {
    return Ok(false);
  };
  let elapsed_nanos = parse_iso8601_nanos(completed)? - parse_iso8601_nanos(started)?;
  let annotations = client.check_run_annotations(repo, job.id, Duration::from_secs(ANNOTATION_TIMEOUT_SECONDS))?;
  for annotation in annotations {
    if annotation.path != ".github" || annotation.annotation_level != "failure" {
      continue;
    }
    let Some(limit_secs) = parse_timeout_annotation(&annotation.message) else {
      continue;
    };
    if elapsed_nanos >= i128::from(limit_secs) * 1_000_000_000 {
      return Ok(true);
    }
  }
  Ok(false)
}

pub(super) fn timeout_results<WErr: Write>(
  client: &mut impl QuintNetClient,
  repo: &str,
  jobs: &[WorkflowJob],
  stderr: &mut WErr,
) -> (BTreeSet<JobResult>, bool) {
  let mut results = BTreeSet::new();
  let mut complete = true;
  for job in jobs {
    if job.conclusion.as_deref() != Some("cancelled") {
      continue;
    }
    match timed_out(client, repo, job) {
      | Ok(true) => {
        results.insert(JobResult::new(job.name.clone(), Outcome::Timeout));
      },
      | Ok(false) => {},
      | Err(_) => {
        drop(writeln!(stderr, "Cannot read timeout annotations for {} (job {}).", job.name, job.id));
        complete = false;
      },
    }
  }
  (results, complete)
}

pub(super) fn last_green_sha(client: &mut impl QuintNetClient, repo: &str, sha: &str) -> Option<String> {
  let shas = client.green_ci_schedule_shas(repo).ok()?;
  let mut seen = HashSet::new();
  for green in shas {
    if green == sha || !seen.insert(green.clone()) {
      continue;
    }
    match client.compare_status(repo, &green, sha) {
      | Ok(status) if status == "ahead" => return Some(green),
      | Ok(_) => {},
      | Err(_) => return None,
    }
  }
  None
}

pub(super) fn commits_between(
  client: &mut impl QuintNetClient,
  repo: &str,
  base: &str,
  sha: &str,
) -> Option<Vec<(String, String)>> {
  let mut commits = Vec::new();
  let mut page = 1u32;
  loop {
    let listed = client.compare_commits_page(repo, base, sha, page).ok()?;
    let count = listed.len();
    commits.extend(listed);
    if count < 100 {
      return Some(commits);
    }
    page = page.checked_add(1)?;
  }
}

pub(super) fn tracked_quint_issues(
  client: &mut impl QuintNetClient,
  repo: &str,
) -> Result<Vec<(TrackedIssue, BTreeSet<JobResult>)>, String> {
  let raw_issues = client.list_actions_issues(repo)?;
  let mut tracked = Vec::new();
  for issue in raw_issues {
    if issue.is_pull_request || !issue.is_actions_authored() {
      continue;
    }
    let mut jobs: BTreeSet<JobResult> = reported_attempts(&issue.body).into_iter().map(|(_, job)| job).collect();
    if jobs.is_empty() {
      jobs = legacy_results(&issue.body);
    }
    if !jobs.is_empty() {
      tracked.push((issue, jobs));
    }
  }
  Ok(tracked)
}

fn reported_in_comments(
  client: &mut impl QuintNetClient,
  repo: &str,
  issue: &TrackedIssue,
  run_url: &str,
  job: &JobResult,
) -> Result<bool, String> {
  if issue.state == "closed" && issue.comments_count == 0 {
    return Ok(false);
  }
  let comments = client.list_issue_comments(repo, issue.number)?;
  Ok(comments.iter().any(|comment| {
    comment.is_actions_authored()
      && reported_attempts(&comment.body).iter().any(|(url, found)| url == run_url && found == job)
  }))
}

fn already_reported(
  client: &mut impl QuintNetClient,
  repo: &str,
  candidates: &[&TrackedIssue],
  run_url: &str,
  job: &JobResult,
) -> Result<bool, String> {
  if candidates.iter().any(|issue| reported_in_body(&issue.body, run_url, job)) {
    return Ok(true);
  }
  for issue in candidates {
    if reported_in_comments(client, repo, issue, run_url, job)? {
      return Ok(true);
    }
  }
  Ok(false)
}

fn handle_single_job<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  ctx: &PublishContext<'_>,
  tracked: &[(TrackedIssue, BTreeSet<JobResult>)],
  commit_reports: &[&TrackedIssue],
  job: JobResult,
  sinks: &mut OutputSinks<'_, WOut, WErr>,
) -> JobAction {
  let matching: Vec<&TrackedIssue> =
    tracked.iter().filter(|(_, jobs)| jobs.contains(&job)).map(|(issue, _)| issue).collect();
  let mut candidates = matching.clone();
  for issue in commit_reports {
    if !candidates.iter().any(|existing| existing.number == issue.number) {
      candidates.push(*issue);
    }
  }
  let target = matching.iter().copied().find(|issue| issue.state == "open");
  let reported = already_reported(client, &ctx.config.repo, &candidates, ctx.attempt_url, &job);
  match reported.map(|found| (issue_action(found, target.is_some()), target)) {
    | Ok((IssueAction::Skip, _)) => {
      drop(writeln!(sinks.stdout, "Already reported {} ({}) for {}.", job.name, job.outcome.as_str(), ctx.attempt_url));
      JobAction::Handled(SummaryEntry { job, status: SummaryStatus::AlreadyReported }, true)
    },
    | Ok((IssueAction::Comment, Some(issue))) => post_comment(client, ctx, issue.number, job, sinks),
    | Ok(_) => JobAction::NeedsIssue(job),
    | Err(_) => {
      drop(writeln!(
        sinks.stderr,
        "Cannot check or publish {} ({}) for {}.",
        job.name,
        job.outcome.as_str(),
        ctx.attempt_url
      ));
      JobAction::Handled(
        SummaryEntry { job, status: SummaryStatus::Failed("failed to inspect existing issues".to_string()) },
        false,
      )
    },
  }
}

fn post_comment<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  ctx: &PublishContext<'_>,
  issue_number: u64,
  job: JobResult,
  sinks: &mut OutputSinks<'_, WOut, WErr>,
) -> JobAction {
  let comment = comment_body(&CommentInput {
    sha: &ctx.config.head_sha,
    run_id: ctx.config.run_id,
    attempt: ctx.config.attempt,
    run_url: ctx.attempt_url,
    job: &job,
    switch_line: ctx.switch_line,
  });
  match client.comment_issue(&ctx.config.repo, issue_number, &comment) {
    | Ok(url) => {
      drop(writeln!(sinks.stdout, "{url}"));
      JobAction::Handled(SummaryEntry { job, status: SummaryStatus::Commented(url) }, true)
    },
    | Err(_) => {
      drop(writeln!(
        sinks.stderr,
        "Cannot check or publish {} ({}) for {}.",
        job.name,
        job.outcome.as_str(),
        ctx.attempt_url
      ));
      JobAction::Handled(
        SummaryEntry { job, status: SummaryStatus::Failed("failed to comment on issue".to_string()) },
        false,
      )
    },
  }
}

fn create_issues<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  ctx: &PublishContext<'_>,
  jobs: &[JobResult],
  sinks: &mut OutputSinks<'_, WOut, WErr>,
  summary_entries: &mut Vec<SummaryEntry>,
) -> Result<bool, String> {
  let commit_msg = client.commit_message(&ctx.config.repo, &ctx.config.head_sha)?;
  let pr = pr_number(&commit_msg);
  let last_green = last_green_sha(client, &ctx.config.repo, &ctx.config.head_sha);
  let commits_list =
    last_green.as_deref().and_then(|green| commits_between(client, &ctx.config.repo, green, &ctx.config.head_sha));
  let commits_text = commit_range(last_green.as_deref(), commits_list.as_deref());
  let mut complete = true;
  for job in jobs {
    let body_text = issue_body(&IssueBodyInput {
      sha: &ctx.config.head_sha,
      run_url: ctx.attempt_url,
      job,
      pr: pr.as_deref(),
      switch_line: ctx.switch_line,
      commits: &commits_text,
    });
    let issue_title = title(&ctx.config.head_sha, &job.name, job.outcome);
    let request = NewIssueRequest {
      repo: &ctx.config.repo,
      title: &issue_title,
      body: &body_text,
      milestone: MILESTONE,
      labels: &LABELS,
    };
    match client.create_issue(&request) {
      | Ok(url) => {
        drop(writeln!(sinks.stdout, "{url}"));
        summary_entries.push(SummaryEntry { job: job.clone(), status: SummaryStatus::Opened(url) });
      },
      | Err(_) => {
        drop(writeln!(
          sinks.stderr,
          "Cannot open an issue for {} ({}) for {}.",
          job.name,
          job.outcome.as_str(),
          ctx.attempt_url
        ));
        summary_entries
          .push(SummaryEntry { job: job.clone(), status: SummaryStatus::Failed("failed to create issue".to_string()) });
        complete = false;
      },
    }
  }
  Ok(complete)
}

fn publish_results<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  config: &PublishConfig,
  attempt_url: &str,
  results: &BTreeSet<JobResult>,
  sinks: &mut OutputSinks<'_, WOut, WErr>,
) -> Result<(bool, Vec<SummaryEntry>), String> {
  let tracked = tracked_quint_issues(client, &config.repo)?;
  let switch_path = config.root.join(SWITCH_FILE);
  let switch_text =
    fs::read_to_string(&switch_path).map_err(|err| format!("failed to read {}: {err}", switch_path.display()))?;
  let ctx = PublishContext { config, attempt_url, switch_line: switch_line(&switch_text) };
  let commit_reports: Vec<&TrackedIssue> =
    tracked.iter().filter(|(issue, _)| has_commit_line(&issue.body, &config.head_sha)).map(|(i, _)| i).collect();
  let mut complete = true;
  let mut new_jobs = Vec::new();
  let mut summary_entries = Vec::new();
  for job in results.iter().cloned() {
    match handle_single_job(client, &ctx, &tracked, &commit_reports, job, sinks) {
      | JobAction::Handled(entry, ok) => {
        summary_entries.push(entry);
        complete = ok && complete;
      },
      | JobAction::NeedsIssue(job) => new_jobs.push(job),
    }
  }
  if !new_jobs.is_empty() {
    let created_ok = create_issues(client, &ctx, &new_jobs, sinks, &mut summary_entries)?;
    complete = created_ok && complete;
  }
  Ok((complete, summary_entries))
}

/// How a run ended for the net. A conclusion that names neither a result nor a cancellation, such as
/// `neutral`, counts as skipped: it reports nothing and recovers nothing.
pub(super) fn run_outcome(conclusion: &str) -> JobOutcome {
  match conclusion {
    | "failure" | "timed_out" => JobOutcome::Failure,
    | "cancelled" => JobOutcome::Cancelled,
    | "success" => JobOutcome::Success,
    | _ => JobOutcome::Skipped,
  }
}

/// The causes that an attempt has to report, and whether every annotation was readable.
pub(super) fn causes_to_report(
  client: &mut impl QuintNetClient,
  repo: &str,
  run_id: u64,
  attempt: u32,
  stderr: &mut impl Write,
) -> Result<(BTreeSet<JobResult>, bool), String> {
  let run = client.run_attempt(repo, run_id, attempt)?;
  let ended = run_outcome(&run.conclusion);
  let jobs = client.run_attempt_jobs(repo, run_id, attempt)?;
  let (mut results, complete) = timeout_results(client, repo, &jobs, stderr);
  results.extend(jobs.iter().filter_map(|job| {
    let outcome = match job.conclusion.as_deref()? {
      | "failure" => Outcome::Failure,
      | "timed_out" => Outcome::Timeout,
      | _ => return None,
    };
    Some(JobResult::new(job.name.clone(), outcome))
  }));
  results.retain(|job| reports_cause(ended, job.outcome == Outcome::Timeout));
  let mut results = causes(&results);
  if reports_run(ended == JobOutcome::Failure, !results.is_empty()) {
    results.insert(JobResult::new(format!("{}{RUN_CAUSE_SUFFIX}", run.name), Outcome::Failure));
  }
  Ok((results, complete))
}

pub(super) fn publish_with_client<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  config: &PublishConfig,
  sinks: &mut OutputSinks<'_, WOut, WErr>,
) -> Result<bool, String> {
  let (results, mut complete) = causes_to_report(client, &config.repo, config.run_id, config.attempt, sinks.stderr)?;
  let attempt_url = normalize_attempt_url(&config.run_url, config.attempt);
  let mut summary_entries = Vec::new();
  if !results.is_empty() {
    let (pub_ok, entries) = publish_results(client, config, &attempt_url, &results, sinks)?;
    complete = pub_ok && complete;
    summary_entries = entries;
  } else if complete {
    drop(writeln!(sinks.stdout, "No failure or timeout to report."));
  }
  if let Some(path) = &config.step_summary_path {
    let content = step_summary(&attempt_url, &summary_entries, complete);
    match OpenOptions::new().create(true).append(true).open(path) {
      | Ok(mut file) => drop(file.write_all(content.as_bytes())),
      | Err(err) => drop(writeln!(sinks.stderr, "Cannot write GITHUB_STEP_SUMMARY {}: {err}", path.display())),
    }
  }
  Ok(complete)
}
