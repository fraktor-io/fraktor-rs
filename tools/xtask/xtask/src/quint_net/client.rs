// SPDX-License-Identifier: Apache-2.0
//! GitHub CLI (`gh`) transport and timeout-bounded command execution for `quint-net publish`.

use std::{
  io::Read,
  process::{Command, Stdio},
  thread,
  time::{Duration, Instant},
};

use serde_json::Value;

use super::{
  model::{CheckAnnotation, IssueComment, RunAttempt, TrackedIssue, WorkflowJob},
  parse::percent_encode,
};

pub(super) struct NewIssueRequest<'a> {
  pub(super) repo: &'a str,
  pub(super) title: &'a str,
  pub(super) body: &'a str,
  pub(super) milestone: &'a str,
  pub(super) labels: &'a [&'a str],
}

pub(super) trait QuintNetClient {
  fn run_attempt_jobs(&mut self, repo: &str, run_id: u64, attempt: u32) -> Result<Vec<WorkflowJob>, String>;
  fn run_attempt(&mut self, repo: &str, run_id: u64, attempt: u32) -> Result<RunAttempt, String>;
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
}

pub(super) struct GhClient;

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

  fn run_attempt(&mut self, repo: &str, run_id: u64, attempt: u32) -> Result<RunAttempt, String> {
    let value = self.api_json(&["api", &format!("repos/{repo}/actions/runs/{run_id}/attempts/{attempt}")], None)?;
    let field = |name: &str| {
      value.get(name).and_then(Value::as_str).map(str::to_string).ok_or_else(|| format!("run JSON missing `{name}`"))
    };
    Ok(RunAttempt { name: field("name")?, conclusion: field("conclusion")? })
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
    Ok(self.gh(&["issue", "comment", &num, "--repo", repo, "--body", body], None)?.trim().to_string())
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
    Ok(self.gh(&args, None)?.trim().to_string())
  }
}
