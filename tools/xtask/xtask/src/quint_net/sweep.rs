// SPDX-License-Identifier: Apache-2.0
//! `xtask quint-net sweep` (#2235): reports the failed runs of `Lean Verify` that GitHub announced to
//! nobody, and closes the issues whose jobs passed again on `main`. `xtask quint-net rehearse` shows
//! on any branch what the net would write, without writing it.

use std::{
  collections::{btree_map::Entry, BTreeMap, BTreeSet},
  env, fs,
  io::{self, Write},
  path::{Path, PathBuf},
};

use check_domain::merge_group_gate::{
  job_passed, recovers, runs_after_all, starts_after_reopening, JobOutcome, JobPart, RunOrder,
};

use serde_json::Value;

use super::{
  client::{GhClient, QuintNetClient},
  format::recovery_comment,
  model::{JobResult, PublishConfig, TrackedIssue, WorkflowJob, WorkflowRun, RUN_CAUSE_SUFFIX},
  parse::{cause_name, reported_attempts, validate_repo, validate_sha},
  publish::{
    causes_to_report, parse_root_arg, publish_with_client, require_env, run_outcome, tracked_quint_issues, OutputSinks,
  },
};

/// Heavy Dispatch starts this workflow with `GITHUB_TOKEN`, and GitHub often sends no `workflow_run`
/// event for such a run. Reading its runs needs no job with `actions: write`.
const POLLED_WORKFLOW: &str = "lean-verify.yml";
/// About two days of `Lean Verify` runs. GitHub can start a schedule hours late.
const POLLED_RUNS: usize = 20;
/// Green runs to search for one that ran the failed job. A run can skip it, for example when the
/// heavy jobs of a schedule are deferred.
const GREEN_RUNS: usize = 20;
/// Runs of each workflow in which a rehearsal looks for the latest one to report.
const REHEARSED_RUNS: usize = 20;

pub(super) struct SweepConfig {
  pub(super) repo: String,
  pub(super) root: PathBuf,
  pub(super) step_summary_path: Option<PathBuf>,
}

pub(super) fn execute(args: &[String], rehearse: bool) -> Result<(), String> {
  let root = parse_root_arg(args)?;
  let repo = require_env("GITHUB_REPOSITORY")?;
  validate_repo(&repo)?;
  let step_summary_path = env::var("GITHUB_STEP_SUMMARY").ok().filter(|p| !p.trim().is_empty()).map(PathBuf::from);
  let config = SweepConfig { repo, root, step_summary_path };
  let (mut stdout, mut stderr) = (io::stdout().lock(), io::stderr().lock());
  let mut sinks = OutputSinks { stdout: &mut stdout, stderr: &mut stderr };
  let mut client = GhClient { dry_run: rehearse };
  let complete = if rehearse {
    rehearse_with_client(&mut client, &config, &mut sinks)?
  } else {
    sweep_with_client(&mut client, &config, &mut sinks)?
  };
  drop(sinks.stdout.flush());
  if complete {
    Ok(())
  } else {
    Err("quint-net sweep completed with errors".into())
  }
}

/// The files of the workflows that `quint-net.yml` lists by name.
fn reported_workflow_files(root: &Path) -> Result<Vec<String>, String> {
  let dir = root.join(".github/workflows");
  let read = |path: &Path| -> Result<Value, String> {
    let text = fs::read(path).map_err(|err| format!("failed to read {}: {err}", path.display()))?;
    pr_signal_yaml::parse(&text).map_err(|err| format!("invalid workflow {}: {err}", path.display()))
  };
  let quint_net = read(&dir.join("quint-net.yml"))?;
  let listed = quint_net["on"]["workflow_run"]["workflows"].as_array().ok_or("quint-net.yml lists no workflow")?;
  let mut files = Vec::new();
  for entry in fs::read_dir(&dir).map_err(|err| err.to_string())? {
    let path = entry.map_err(|err| err.to_string())?.path();
    if path.extension().is_some_and(|extension| extension == "yml") && listed.contains(&read(&path)?["name"]) {
      files.extend(path.file_name().and_then(|name| name.to_str()).map(str::to_string));
    }
  }
  files.sort();
  Ok(files)
}

/// Reports the latest run of each workflow that has something to report, and sweeps.
pub(super) fn rehearse_with_client<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  config: &SweepConfig,
  sinks: &mut OutputSinks<'_, WOut, WErr>,
) -> Result<bool, String> {
  let mut complete = true;
  for file in reported_workflow_files(&config.root)? {
    let mut found = Vec::new();
    for run in client.latest_runs(&config.repo, &file, "completed", REHEARSED_RUNS)?.into_iter().filter(is_unsuccessful) {
      let (causes, read) =
        causes_to_report(client, &config.repo, run.order.id, run.order.attempt, sinks.stderr)?;
      complete = read && complete;
      if !causes.is_empty() {
        found.push(run);
        break;
      }
    }
    drop(writeln!(sinks.stdout, "=== {file}: {} failed or timed-out run to report", found.len()));
    complete = report_runs(client, config, found, sinks)? && complete;
  }
  drop(writeln!(sinks.stdout, "=== sweep"));
  Ok(sweep_with_client(client, config, sinks)? && complete)
}

/// A cancelled run counts, because one of its jobs can have exceeded its time limit.
fn is_unsuccessful(run: &WorkflowRun) -> bool {
  matches!(run_outcome(&run.conclusion), JobOutcome::Failure | JobOutcome::Cancelled)
}

/// Reports before it closes, so a failure that is already repaired leaves a closed issue.
pub(super) fn sweep_with_client<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  config: &SweepConfig,
  sinks: &mut OutputSinks<'_, WOut, WErr>,
) -> Result<bool, String> {
  let mut complete = report_polled_runs(client, config, sinks)?;
  let mut greens = Greens::default();
  for (issue, _) in tracked_quint_issues(client, &config.repo)?.iter().filter(|(issue, _)| issue.state == "open") {
    if let Err(err) = close_recovered(client, &config.repo, issue, &mut greens, sinks) {
      drop(writeln!(sinks.stderr, "Cannot check issue #{} for a recovery: {err}", issue.number));
      complete = false;
    }
  }
  Ok(complete)
}

fn report_polled_runs<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  config: &SweepConfig,
  sinks: &mut OutputSinks<'_, WOut, WErr>,
) -> Result<bool, String> {
  let runs = client.latest_runs(&config.repo, POLLED_WORKFLOW, "completed", POLLED_RUNS)?;
  report_runs(client, config, runs, sinks)
}

/// Reports the failed runs among `runs`, which GitHub lists newest first, in the order of their creation.
fn report_runs<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  config: &SweepConfig,
  runs: Vec<WorkflowRun>,
  sinks: &mut OutputSinks<'_, WOut, WErr>,
) -> Result<bool, String> {
  let mut complete = true;
  for run in runs.into_iter().rev().filter(is_unsuccessful) {
    validate_sha(&run.head_sha)?;
    let publish = PublishConfig {
      repo: config.repo.clone(),
      run_id: run.order.id,
      attempt: run.order.attempt,
      run_url: run.url,
      head_sha: run.head_sha,
      root: config.root.clone(),
      step_summary_path: config.step_summary_path.clone(),
    };
    complete = publish_with_client(client, &publish, sinks)? && complete;
  }
  Ok(complete)
}

/// What this sweep has read about green runs, since several issues can wait for one workflow.
#[derive(Default)]
struct Greens {
  /// Newest first, by workflow file.
  runs: BTreeMap<String, Vec<WorkflowRun>>,
  jobs: BTreeMap<u64, Vec<WorkflowJob>>,
}

/// The runs of one workflow that reported the same cause to an issue.
struct Failure {
  job: JobResult,
  path: String,
  runs: Vec<RunOrder>,
}

impl Greens {
  fn recovering_run(
    &mut self,
    client: &mut impl QuintNetClient,
    repo: &str,
    failure: &Failure,
    reopened: Option<u64>,
  ) -> Result<Option<WorkflowRun>, String> {
    let path = &failure.path;
    if !self.runs.contains_key(path) {
      let file = Path::new(path).file_name().and_then(|name| name.to_str()).ok_or("run without a file")?;
      self.runs.insert(path.clone(), client.latest_runs(repo, file, "success", GREEN_RUNS)?);
    }
    for run in &self.runs[path] {
      let after = runs_after_all(run.order, &failure.runs);
      let after_reopening = starts_after_reopening(run.order, reopened);
      if !(after && after_reopening) {
        continue;
      }
      let jobs = match self.jobs.entry(run.order.id) {
        | Entry::Occupied(known) => known.into_mut(),
        | Entry::Vacant(unread) => unread.insert(client.run_attempt_jobs(repo, run.order.id, run.order.attempt)?),
      };
      let cause = failure.job.name.as_str();
      let whole_run = cause.strip_suffix(RUN_CAUSE_SUFFIX) == Some(run.name.as_str());
      let parts: Vec<JobPart> = jobs.iter().map(|job| job_part(job, cause)).collect();
      let passed = job_passed(whole_run, &parts);
      if recovers(run_outcome(&run.conclusion), passed, run.path == *path, after, after_reopening) {
        return Ok(Some(run.clone()));
      }
    }
    Ok(None)
  }
}

fn job_part(job: &WorkflowJob, cause: &str) -> JobPart {
  let outcome = match job.conclusion.as_deref() {
    | Some("success") => JobOutcome::Success,
    | Some("skipped") => JobOutcome::Skipped,
    | Some("cancelled") => JobOutcome::Cancelled,
    | _ => JobOutcome::Failure,
  };
  JobPart { same_cause: cause_name(&job.name) == cause, outcome }
}

fn close_recovered<WOut: Write, WErr: Write>(
  client: &mut impl QuintNetClient,
  repo: &str,
  issue: &TrackedIssue,
  greens: &mut Greens,
  sinks: &mut OutputSinks<'_, WOut, WErr>,
) -> Result<(), String> {
  let failures = reported_failures(client, repo, issue)?;
  // An issue from before the receipts names no run to compare with, so a person closes it.
  let Some(first) = failures.first() else { return Ok(()) };
  let reopened = client.last_reopening(repo, issue.number)?;
  let mut recovery: Vec<WorkflowRun> = Vec::new();
  for failure in &failures {
    let Some(green) = greens.recovering_run(client, repo, failure, reopened)? else { return Ok(()) };
    if !recovery.contains(&green) {
      recovery.push(green);
    }
  }
  let cause = &first.job.name;
  client.close_issue(repo, issue.number, &recovery_comment(cause, &recovery.iter().collect::<Vec<_>>()))?;
  drop(writeln!(sinks.stdout, "Closed #{}: {cause} passed again in {}", issue.number, recovery[0].url));
  Ok(())
}

/// The failures that the body of the issue and its comments report for the causes of the issue.
fn reported_failures(
  client: &mut impl QuintNetClient,
  repo: &str,
  issue: &TrackedIssue,
) -> Result<Vec<Failure>, String> {
  let mut receipts: BTreeSet<(String, JobResult)> = reported_attempts(&issue.body).into_iter().collect();
  let causes: BTreeSet<JobResult> = receipts.iter().map(|(_, job)| job.clone()).collect();
  if !receipts.is_empty() && issue.comments_count > 0 {
    let comments = client.list_issue_comments(repo, issue.number)?;
    let posts = comments.iter().filter(|comment| comment.is_actions_authored());
    receipts.extend(posts.flat_map(|post| reported_attempts(&post.body)).filter(|(_, job)| causes.contains(job)));
  }
  let mut failures: BTreeMap<(JobResult, String), Vec<RunOrder>> = BTreeMap::new();
  for (url, job) in receipts {
    let (id, attempt) = run_and_attempt(&url).ok_or_else(|| format!("unreadable run URL {url}"))?;
    let run = client.run_attempt(repo, id, attempt)?;
    failures.entry((job, run.path)).or_default().push(run.order);
  }
  Ok(failures.into_iter().map(|((job, path), runs)| Failure { job, path, runs }).collect())
}

fn run_and_attempt(url: &str) -> Option<(u64, u32)> {
  let (run, attempt) = url.split_once("/attempts/")?;
  Some((run.rsplit('/').next()?.parse().ok()?, attempt.parse().ok()?))
}
