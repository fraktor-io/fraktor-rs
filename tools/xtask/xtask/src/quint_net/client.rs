// SPDX-License-Identifier: Apache-2.0
//! GitHub CLI (`gh`) transport and timeout-bounded command execution for `quint-net publish`.

use std::{
  io::Read,
  process::{Command, Stdio},
  thread,
  time::{Duration, Instant},
};

use check_domain::merge_group_gate::RunOrder;
use serde_json::Value;

use super::{
  model::{CheckAnnotation, IssueComment, TrackedIssue, WorkflowJob, WorkflowRun},
  parse::{parse_iso8601_nanos, percent_encode},
};

pub(super) struct NewIssueRequest<'a> {
  pub(super) repo: &'a str,
  pub(super) title: &'a str,
  pub(super) body: &'a str,
  pub(super) milestone: &'a str,
  pub(super) labels: &'a [&'a str],
}

/// The most that GitHub puts on one page.
pub(super) const RUNS_PER_PAGE: usize = 100;
/// GitHub lists at most 1,000 runs for a search by branch and status.
const RUN_PAGES: u32 = 10;

pub(super) trait QuintNetClient {
  fn run_attempt_jobs(&mut self, repo: &str, run_id: u64, attempt: u32) -> Result<Vec<WorkflowJob>, String>;
  fn run_attempt(&mut self, repo: &str, run_id: u64, attempt: u32) -> Result<WorkflowRun, String>;
  /// A page of the runs of a workflow with this status or conclusion on any branch named `main`, newest
  /// first. It can hold runs of pull requests from forks.
  fn runs_page(&mut self, repo: &str, file: &str, status: &str, page: u32) -> Result<Vec<WorkflowRun>, String>;
  /// The latest `count` runs on `main` of this repository, newest first. Runs of forks take no place.
  fn latest_runs(&mut self, repo: &str, file: &str, status: &str, count: usize) -> Result<Vec<WorkflowRun>, String> {
    let mut runs = Vec::new();
    for page in 1..=RUN_PAGES {
      let listed = self.runs_page(repo, file, status, page)?;
      let is_last = listed.len() < RUNS_PER_PAGE;
      runs.extend(listed.into_iter().filter(|run| run.on_main));
      if is_last || runs.len() >= count {
        break;
      }
    }
    runs.truncate(count);
    Ok(runs)
  }
  /// When the issue was last reopened, in seconds since the Unix epoch.
  fn last_reopening(&mut self, repo: &str, issue_number: u64) -> Result<Option<u64>, String>;
  fn check_run_annotations(
    &mut self,
    repo: &str,
    job_id: u64,
    timeout: Duration,
  ) -> Result<Vec<CheckAnnotation>, String>;
  fn list_actions_issues(&mut self, repo: &str) -> Result<Vec<TrackedIssue>, String>;
  fn list_issue_comments(&mut self, repo: &str, issue_number: u64) -> Result<Vec<IssueComment>, String>;
  fn commit_message(&mut self, repo: &str, sha: &str) -> Result<String, String>;
  fn green_ci_schedule_shas(&mut self, repo: &str) -> Result<Vec<String>, String>;
  fn compare_status(&mut self, repo: &str, base: &str, head: &str) -> Result<String, String>;
  fn compare_commits_page(
    &mut self,
    repo: &str,
    base: &str,
    head: &str,
    page: u32,
  ) -> Result<Vec<(String, String)>, String>;
  fn comment_issue(&mut self, repo: &str, issue_number: u64, body: &str) -> Result<String, String>;
  fn create_issue(&mut self, request: &NewIssueRequest<'_>) -> Result<String, String>;
  fn close_issue(&mut self, repo: &str, issue_number: u64, body: &str) -> Result<(), String>;
}

pub(super) struct GhClient {
  /// Prints every write instead of sending it.
  pub(super) dry_run: bool,
}

/// Runs `program` with `args`, enforcing an optional wall-clock deadline while draining pipes.
pub(super) fn run_command_with_timeout(
  program: &str,
  args: &[&str],
  timeout: Option<Duration>,
) -> Result<String, String> {
  let mut child = Command::new(program)
    .args(args)
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .map_err(|err| format!("failed to spawn {program}: {err}"))?;
  let mut stdout_pipe = child.stdout.take().ok_or_else(|| format!("missing stdout pipe for {program}"))?;
  let mut stderr_pipe = child.stderr.take().ok_or_else(|| format!("missing stderr pipe for {program}"))?;
  let out_thread = thread::spawn(move || {
    let mut buf = Vec::new();
    stdout_pipe.read_to_end(&mut buf).map(|_| buf)
  });
  let err_thread = thread::spawn(move || {
    let mut buf = Vec::new();
    stderr_pipe.read_to_end(&mut buf).map(|_| buf)
  });
  let status = wait_with_deadline(&mut child, program, timeout)?;
  let stdout = out_thread
    .join()
    .map_err(|_| format!("{program} stdout reader panicked"))?
    .map_err(|err| format!("failed to read {program} stdout: {err}"))?;
  let stderr = err_thread
    .join()
    .map_err(|_| format!("{program} stderr reader panicked"))?
    .map_err(|err| format!("failed to read {program} stderr: {err}"))?;
  if !status.success() {
    let err_text = String::from_utf8_lossy(&stderr);
    return Err(format!("{program} exited with {}: {}", status, err_text.trim()));
  }
  String::from_utf8(stdout).map_err(|err| format!("invalid UTF-8 from {program}: {err}"))
}

fn wait_with_deadline(
  child: &mut std::process::Child,
  program: &str,
  timeout: Option<Duration>,
) -> Result<std::process::ExitStatus, String> {
  let Some(limit) = timeout else {
    return child.wait().map_err(|err| format!("failed to wait on {program}: {err}"));
  };
  let deadline = Instant::now() + limit;
  loop {
    if let Some(status) = child.try_wait().map_err(|err| format!("failed to poll {program}: {err}"))? {
      return Ok(status);
    }
    if Instant::now() >= deadline {
      let kill_res = child.kill();
      let wait_res = child.wait();
      drop((kill_res, wait_res));
      return Err(format!("{program} timed out after {}s", limit.as_secs()));
    }
    thread::sleep(Duration::from_millis(20));
  }
}

impl GhClient {
  fn gh(&self, args: &[&str], timeout: Option<Duration>) -> Result<String, String> {
    run_command_with_timeout("gh", args, timeout)
  }

  /// Every write to GitHub goes through here.
  fn write(&self, args: &[&str]) -> Result<String, String> {
    if self.dry_run {
      println!("--- dry run, not sent: gh {}", args.join(" "));
      return Ok("(dry run)".to_string());
    }
    Ok(self.gh(args, None)?.trim().to_string())
  }

  fn api_json(&self, args: &[&str], timeout: Option<Duration>) -> Result<Value, String> {
    let raw = self.gh(args, timeout)?;
    serde_json::from_str(&raw).map_err(|err| format!("invalid JSON from gh: {err}"))
  }
}

fn parse_workflow_job(value: &Value) -> Result<WorkflowJob, String> {
  let name = value.get("name").and_then(Value::as_str).ok_or("job JSON missing `name`")?.to_string();
  let id = value.get("id").and_then(Value::as_u64).unwrap_or(0);
  let conclusion = value.get("conclusion").and_then(Value::as_str).map(str::to_string);
  let runner_id = value.get("runner_id").and_then(Value::as_u64).filter(|val| *val > 0);
  let started_at = value.get("started_at").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string);
  let completed_at = value.get("completed_at").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string);
  Ok(WorkflowJob { id, name, conclusion, runner_id, started_at, completed_at })
}

fn parse_seconds(time: &str) -> Result<u64, String> {
  u64::try_from(parse_iso8601_nanos(time)? / 1_000_000_000).map_err(|_| format!("{time} is before 1970"))
}

fn parse_workflow_run(repo: &str, value: &Value) -> Result<WorkflowRun, String> {
  let text = |field: &str| {
    value.get(field).and_then(Value::as_str).map(str::to_string).ok_or_else(|| format!("run JSON missing `{field}`"))
  };
  let number =
    |field: &str| value.get(field).and_then(Value::as_u64).ok_or_else(|| format!("run JSON missing `{field}`"));
  let created = parse_seconds(&text("created_at")?)?;
  let order = RunOrder {
    created,
    started: value.get("run_started_at").and_then(Value::as_str).map_or(Ok(created), parse_seconds)?,
    id: number("id")?,
    attempt: u32::try_from(number("run_attempt")?).map_err(|_| "run attempt out of range".to_string())?,
  };
  let started_on_main = matches!(text("event")?.as_str(), "push" | "schedule" | "workflow_dispatch");
  Ok(WorkflowRun {
    order,
    name: text("name")?,
    path: text("path")?,
    conclusion: text("conclusion")?,
    url: text("html_url")?,
    head_sha: text("head_sha")?,
    on_main: started_on_main && value["head_branch"] == "main" && value["head_repository"]["full_name"] == repo,
  })
}

fn parse_annotation(value: &Value) -> Result<CheckAnnotation, String> {
  let path = value.get("path").and_then(Value::as_str).ok_or("annotation JSON missing `path`")?.to_string();
  let annotation_level = value
    .get("annotation_level")
    .and_then(Value::as_str)
    .ok_or("annotation JSON missing `annotation_level`")?
    .to_string();
  let message = value.get("message").and_then(Value::as_str).ok_or("annotation JSON missing `message`")?.to_string();
  Ok(CheckAnnotation { path, annotation_level, message })
}

fn parse_tracked_issue(value: &Value) -> Result<TrackedIssue, String> {
  let number = value.get("number").and_then(Value::as_u64).ok_or("issue JSON missing `number`")?;
  let state = value.get("state").and_then(Value::as_str).ok_or("issue JSON missing `state`")?.to_string();
  let body = value.get("body").and_then(Value::as_str).unwrap_or("").to_string();
  let comments_count = value.get("comments").and_then(Value::as_u64).unwrap_or(0);
  let is_pull_request = value.get("pull_request").is_some();
  let author_id = value.get("user").and_then(Value::as_object).and_then(|u| u.get("id")).and_then(Value::as_u64);
  Ok(TrackedIssue { number, state, body, comments_count, is_pull_request, author_id })
}

fn parse_issue_comment(value: &Value) -> Result<IssueComment, String> {
  let body = value.get("body").and_then(Value::as_str).ok_or("comment JSON missing `body`")?.to_string();
  let author_id = value.get("user").and_then(Value::as_object).and_then(|u| u.get("id")).and_then(Value::as_u64);
  Ok(IssueComment { body, author_id })
}

impl QuintNetClient for GhClient {
  fn run_attempt_jobs(&mut self, repo: &str, run_id: u64, attempt: u32) -> Result<Vec<WorkflowJob>, String> {
    let endpoint = format!("repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100");
    let pages = self.api_json(&["api", "--paginate", "--slurp", &endpoint], None)?;
    let pages_arr = pages.as_array().ok_or("expected paginated array of job pages")?;
    let mut jobs = Vec::new();
    for page in pages_arr {
      let page_jobs = page.get("jobs").and_then(Value::as_array).ok_or("job page missing `jobs` array")?;
      for item in page_jobs {
        jobs.push(parse_workflow_job(item)?);
      }
    }
    Ok(jobs)
  }

  fn run_attempt(&mut self, repo: &str, run_id: u64, attempt: u32) -> Result<WorkflowRun, String> {
    let endpoint = format!("repos/{repo}/actions/runs/{run_id}/attempts/{attempt}");
    parse_workflow_run(repo, &self.api_json(&["api", &endpoint], None)?)
  }

  fn runs_page(&mut self, repo: &str, file: &str, status: &str, page: u32) -> Result<Vec<WorkflowRun>, String> {
    let endpoint = format!(
      "repos/{repo}/actions/workflows/{file}/runs?branch=main&status={status}&per_page={RUNS_PER_PAGE}&page={page}"
    );
    let value = self.api_json(&["api", &endpoint], None)?;
    let runs = value.get("workflow_runs").and_then(Value::as_array).ok_or("missing `workflow_runs` array")?;
    runs.iter().map(|run| parse_workflow_run(repo, run)).collect()
  }

  fn check_run_annotations(
    &mut self,
    repo: &str,
    job_id: u64,
    timeout: Duration,
  ) -> Result<Vec<CheckAnnotation>, String> {
    let endpoint = format!("repos/{repo}/check-runs/{job_id}/annotations?per_page=100");
    let pages = self.api_json(&["api", "--paginate", "--slurp", &endpoint], Some(timeout))?;
    let pages_arr = pages.as_array().ok_or("expected paginated array of annotation pages")?;
    let mut annotations = Vec::new();
    for page in pages_arr {
      let items = page.as_array().ok_or("annotation page is not an array")?;
      for item in items {
        annotations.push(parse_annotation(item)?);
      }
    }
    Ok(annotations)
  }

  fn list_actions_issues(&mut self, repo: &str) -> Result<Vec<TrackedIssue>, String> {
    let creator = percent_encode("github-actions[bot]");
    let endpoint = format!("repos/{repo}/issues?state=all&creator={creator}&per_page=100&sort=created&direction=asc");
    let pages = self.api_json(&["api", "--paginate", "--slurp", &endpoint], None)?;
    let pages_arr = pages.as_array().ok_or("expected paginated array of issue pages")?;
    let mut issues = Vec::new();
    for page in pages_arr {
      let items = page.as_array().ok_or("issue page is not an array")?;
      for item in items {
        issues.push(parse_tracked_issue(item)?);
      }
    }
    Ok(issues)
  }

  fn list_issue_comments(&mut self, repo: &str, issue_number: u64) -> Result<Vec<IssueComment>, String> {
    let endpoint = format!("repos/{repo}/issues/{issue_number}/comments?per_page=100");
    let pages = self.api_json(&["api", "--paginate", "--slurp", &endpoint], None)?;
    let pages_arr = pages.as_array().ok_or("expected paginated array of comment pages")?;
    let mut comments = Vec::new();
    for page in pages_arr {
      let items = page.as_array().ok_or("comment page is not an array")?;
      for item in items {
        comments.push(parse_issue_comment(item)?);
      }
    }
    Ok(comments)
  }

  fn last_reopening(&mut self, repo: &str, issue_number: u64) -> Result<Option<u64>, String> {
    let endpoint = format!("repos/{repo}/issues/{issue_number}/events?per_page=100");
    let pages = self.api_json(&["api", "--paginate", "--slurp", &endpoint], None)?;
    let mut last = None;
    for page in pages.as_array().ok_or("expected paginated array of event pages")? {
      for event in page.as_array().ok_or("event page is not an array")? {
        if event["event"] == "reopened" {
          let time = event["created_at"].as_str().ok_or("event JSON missing `created_at`")?;
          last = last.max(Some(parse_seconds(time)?));
        }
      }
    }
    Ok(last)
  }

  fn commit_message(&mut self, repo: &str, sha: &str) -> Result<String, String> {
    let endpoint = format!("repos/{repo}/commits/{sha}");
    self.gh(&["api", &endpoint, "--jq", ".commit.message"], None)
  }

  fn green_ci_schedule_shas(&mut self, repo: &str) -> Result<Vec<String>, String> {
    let endpoint =
      format!("repos/{repo}/actions/workflows/ci.yml/runs?branch=main&event=schedule&status=success&per_page=50");
    let value = self.api_json(&["api", &endpoint], None)?;
    let runs = value.get("workflow_runs").and_then(Value::as_array).ok_or("missing `workflow_runs` array")?;
    runs
      .iter()
      .map(|run| {
        run.get("head_sha").and_then(Value::as_str).map(str::to_string).ok_or_else(|| "missing `head_sha`".to_string())
      })
      .collect()
  }

  fn compare_status(&mut self, repo: &str, base: &str, head: &str) -> Result<String, String> {
    let endpoint = format!("repos/{repo}/compare/{base}...{head}");
    Ok(self.gh(&["api", &endpoint, "--jq", ".status"], None)?.trim().to_string())
  }

  fn compare_commits_page(
    &mut self,
    repo: &str,
    base: &str,
    head: &str,
    page: u32,
  ) -> Result<Vec<(String, String)>, String> {
    let endpoint = format!("repos/{repo}/compare/{base}...{head}?per_page=100&page={page}");
    let value = self.api_json(&["api", &endpoint], None)?;
    let commits = value.get("commits").and_then(Value::as_array).ok_or("missing `commits` array")?;
    let mut out = Vec::with_capacity(commits.len());
    for item in commits {
      let sha = item.get("sha").and_then(Value::as_str).ok_or("commit missing `sha`")?.to_string();
      let message = item
        .get("commit")
        .and_then(|c| c.get("message"))
        .and_then(Value::as_str)
        .ok_or("commit missing `commit.message`")?;
      let subject = message.lines().next().ok_or("commit message is empty")?.to_string();
      out.push((sha, subject));
    }
    Ok(out)
  }

  fn comment_issue(&mut self, repo: &str, issue_number: u64, body: &str) -> Result<String, String> {
    let num = issue_number.to_string();
    self.write(&["issue", "comment", &num, "--repo", repo, "--body", body])
  }

  fn create_issue(&mut self, request: &NewIssueRequest<'_>) -> Result<String, String> {
    let mut args = vec![
      "issue",
      "create",
      "--repo",
      request.repo,
      "--title",
      request.title,
      "--body",
      request.body,
      "--milestone",
      request.milestone,
    ];
    for label in request.labels {
      args.push("--label");
      args.push(label);
    }
    self.write(&args)
  }

  fn close_issue(&mut self, repo: &str, issue_number: u64, body: &str) -> Result<(), String> {
    let num = issue_number.to_string();
    self.write(&["issue", "close", &num, "--repo", repo, "--reason", "completed", "--comment", body]).map(drop)
  }
}
