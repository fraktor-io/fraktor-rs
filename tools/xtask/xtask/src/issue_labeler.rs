// SPDX-License-Identifier: Apache-2.0
//! Consistent GitHub Issue labeling using `.github/labeler.yml` (#748).

use std::{
  env, fs,
  io::{self, Read, Write},
  path::Path,
  process::{Command, Stdio},
};

use issue_labeler_domain::{
  classify_issue, plan_issue_write, reconcile_after_recheck, IssueInput, IssueSnapshot, LabelRule,
};
use serde::Deserialize;
use serde_json::{json, Value};

const MAX_RECONCILE_PAGES: u32 = 1000;
const PER_PAGE: u32 = 100;

#[derive(Deserialize)]
struct StdinIssue {
  title: String,
  #[serde(default)]
  body: String,
  #[serde(default)]
  issue_type: Option<String>,
  #[serde(default)]
  existing_labels: Vec<String>,
}

/// Parses `.github/labeler.yml` (JSON subset of YAML with `#` line comments) into `LabelRule`s.
pub(crate) fn parse_labeler_config(text: &str) -> Result<Vec<LabelRule>, String> {
  let stripped: String =
    text.lines().map(|line| if line.trim_start().starts_with('#') { "" } else { line }).collect::<Vec<_>>().join("\n");
  let value: Value = serde_json::from_str(&stripped).map_err(|e| format!("invalid labeler config JSON: {e}"))?;
  let mapping = value.as_object().ok_or_else(|| "labeler config must be a JSON object".to_string())?;
  let mut rules = Vec::with_capacity(mapping.len());
  for (label, entry) in mapping {
    let rule_list = entry.as_array().ok_or_else(|| format!("{label}: expected an array of rules"))?;
    let mut globs = Vec::new();
    for rule in rule_list {
      let changed = rule
        .as_object()
        .and_then(|obj| obj.get("changed-files"))
        .and_then(Value::as_array)
        .ok_or_else(|| format!("{label}: a rule is missing `changed-files`"))?;
      for matcher in changed {
        let patterns = matcher
          .as_object()
          .and_then(|obj| obj.get("any-glob-to-any-file"))
          .and_then(Value::as_array)
          .ok_or_else(|| format!("{label}: a `changed-files` entry is missing `any-glob-to-any-file`"))?;
        for pattern in patterns {
          let pat =
            pattern.as_str().ok_or_else(|| format!("{label}: `any-glob-to-any-file` entry must be a string"))?;
          globs.push(pat.to_string());
        }
      }
    }
    rules.push(LabelRule { label: label.clone(), globs });
  }
  Ok(rules)
}

fn parse_issue_snapshot(value: &Value) -> Result<IssueSnapshot, String> {
  let number = value.get("number").and_then(Value::as_u64).ok_or_else(|| "issue JSON missing `number`".to_string())?;
  let state = value.get("state").and_then(Value::as_str).unwrap_or("");
  let is_pull_request = value.get("pull_request").is_some_and(|v| !v.is_null());
  let title = value.get("title").and_then(Value::as_str).unwrap_or("").to_string();
  let body = value.get("body").and_then(Value::as_str).unwrap_or("").to_string();
  let issue_type = value
    .get("type")
    .and_then(Value::as_object)
    .and_then(|obj| obj.get("name"))
    .and_then(Value::as_str)
    .map(str::to_string);
  let existing_labels = value
    .get("labels")
    .and_then(Value::as_array)
    .map(|arr| {
      arr.iter().filter_map(|item| item.get("name").and_then(Value::as_str).map(str::to_string)).collect::<Vec<_>>()
    })
    .unwrap_or_default();

  Ok(IssueSnapshot {
    number,
    is_open: state == "open",
    is_pull_request,
    input: IssueInput { title, body, issue_type },
    existing_labels,
  })
}

pub(crate) trait GitHubIssueClient {
  fn list_open_issues_page(&mut self, page: u32, per_page: u32) -> Result<Vec<IssueSnapshot>, String>;
  fn get_issue(&mut self, number: u64) -> Result<IssueSnapshot, String>;
  fn add_labels(&mut self, number: u64, labels: &[String]) -> Result<(), String>;
}

struct GhCliClient {
  repo: String,
}

impl GhCliClient {
  fn new(repo: String) -> Result<Self, String> {
    let Some((owner, name)) = repo.split_once('/') else {
      return Err(format!("invalid GITHUB_REPOSITORY `{repo}`"));
    };
    let valid_part =
      |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if !valid_part(owner) || !valid_part(name) || name.contains('/') {
      return Err(format!("invalid GITHUB_REPOSITORY `{repo}`"));
    }
    Ok(Self { repo })
  }

  fn api_get(&self, endpoint: &str) -> Result<Value, String> {
    let output = Command::new("gh")
      .args(["api", "-H", "Accept: application/vnd.github+json", endpoint])
      .output()
      .map_err(|e| format!("failed to run gh api: {e}"))?;
    if !output.status.success() {
      let stderr = String::from_utf8_lossy(&output.stderr);
      return Err(format!("gh api GET {endpoint} failed: {}", stderr.trim()));
    }
    serde_json::from_slice(&output.stdout).map_err(|e| format!("invalid JSON from gh api GET {endpoint}: {e}"))
  }
}

impl GitHubIssueClient for GhCliClient {
  fn list_open_issues_page(&mut self, page: u32, per_page: u32) -> Result<Vec<IssueSnapshot>, String> {
    let endpoint = format!("repos/{}/issues?state=open&per_page={per_page}&page={page}", self.repo);
    let value = self.api_get(&endpoint)?;
    let arr = value.as_array().ok_or_else(|| format!("expected array from {endpoint}"))?;
    arr.iter().map(parse_issue_snapshot).collect()
  }

  fn get_issue(&mut self, number: u64) -> Result<IssueSnapshot, String> {
    let endpoint = format!("repos/{}/issues/{number}", self.repo);
    let value = self.api_get(&endpoint)?;
    parse_issue_snapshot(&value)
  }

  fn add_labels(&mut self, number: u64, labels: &[String]) -> Result<(), String> {
    let endpoint = format!("repos/{}/issues/{number}/labels", self.repo);
    let payload =
      serde_json::to_vec(&json!({ "labels": labels })).map_err(|e| format!("failed to encode labels JSON: {e}"))?;
    let mut child = Command::new("gh")
      .args(["api", "-X", "POST", "-H", "Accept: application/vnd.github+json", &endpoint, "--input", "-"])
      .stdin(Stdio::piped())
      .stdout(Stdio::null())
      .stderr(Stdio::piped())
      .spawn()
      .map_err(|e| format!("failed to spawn gh api POST: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
      stdin.write_all(&payload).map_err(|e| format!("failed to write labels payload: {e}"))?;
    }
    let output = child.wait_with_output().map_err(|e| format!("failed to wait on gh api POST: {e}"))?;
    if !output.status.success() {
      let stderr = String::from_utf8_lossy(&output.stderr);
      return Err(format!("gh api POST {endpoint} failed: {}", stderr.trim()));
    }
    Ok(())
  }
}

/// Synchronizes labels for a single issue, rechecking its live state immediately before writing.
pub(crate) fn sync_single_issue(
  client: &mut impl GitHubIssueClient,
  rules: &[LabelRule],
  number: u64,
) -> Result<Vec<String>, String> {
  let initial = client.get_issue(number)?;
  let planned = plan_issue_write(rules, &initial);
  if planned.is_empty() {
    return Ok(Vec::new());
  }
  let fresh = client.get_issue(number)?;
  let missing = reconcile_after_recheck(rules, &fresh);
  if !missing.is_empty() {
    client.add_labels(number, &missing)?;
  }
  Ok(missing)
}

/// Reconciles all open non-PR issues across paginated pages, rechecking each before writing.
pub(crate) fn sync_open_issues(
  client: &mut impl GitHubIssueClient,
  rules: &[LabelRule],
) -> Result<Vec<(u64, Vec<String>)>, String> {
  let mut applied = Vec::new();
  for page in 1..=MAX_RECONCILE_PAGES {
    let items = client.list_open_issues_page(page, PER_PAGE)?;
    let count = items.len();
    for item in items {
      let planned = plan_issue_write(rules, &item);
      if planned.is_empty() {
        continue;
      }
      let fresh = client.get_issue(item.number)?;
      let missing = reconcile_after_recheck(rules, &fresh);
      if !missing.is_empty() {
        client.add_labels(item.number, &missing)?;
        applied.push((item.number, missing));
      }
    }
    if count < PER_PAGE as usize {
      break;
    }
  }
  Ok(applied)
}

fn load_rules(config_path: &Path) -> Result<Vec<LabelRule>, String> {
  let text = fs::read_to_string(config_path).map_err(|e| format!("failed to read {}: {e}", config_path.display()))?;
  parse_labeler_config(&text)
}

fn run_classify(args: &[String]) -> Result<(), String> {
  let mut config = ".github/labeler.yml".to_string();
  let mut stdin_json = false;
  let mut i = 0;
  while i < args.len() {
    match args[i].as_str() {
      | "--config" => {
        i += 1;
        config = args.get(i).ok_or_else(|| "--config requires a path".to_string())?.clone();
      },
      | "--stdin-json" => {
        stdin_json = true;
      },
      | other => return Err(format!("unknown argument `{other}`")),
    }
    i += 1;
  }
  if !stdin_json {
    return Err("classify requires --stdin-json".to_string());
  }
  let rules = load_rules(Path::new(&config))?;
  let mut buf = String::new();
  io::stdin().read_to_string(&mut buf).map_err(|e| format!("failed to read stdin: {e}"))?;
  let parsed: StdinIssue = serde_json::from_str(&buf).map_err(|e| format!("invalid input JSON: {e}"))?;
  let labels = classify_issue(
    &rules,
    &IssueInput { title: parsed.title, body: parsed.body, issue_type: parsed.issue_type },
    &parsed.existing_labels,
  );
  let out = serde_json::to_string(&labels).map_err(|e| format!("failed to encode output JSON: {e}"))?;
  println!("{out}");
  Ok(())
}

fn run_sync(args: &[String]) -> Result<(), String> {
  let mut config = ".github/labeler.yml".to_string();
  let mut i = 0;
  while i < args.len() {
    match args[i].as_str() {
      | "--config" => {
        i += 1;
        config = args.get(i).ok_or_else(|| "--config requires a path".to_string())?.clone();
      },
      | other => return Err(format!("unknown argument `{other}`")),
    }
    i += 1;
  }
  let rules = load_rules(Path::new(&config))?;
  let repo = env::var("GITHUB_REPOSITORY").map_err(|_| "missing GITHUB_REPOSITORY".to_string())?;
  let event_name = env::var("GITHUB_EVENT_NAME").map_err(|_| "missing GITHUB_EVENT_NAME".to_string())?;
  let mut client = GhCliClient::new(repo)?;

  match event_name.as_str() {
    | "issues" => {
      let raw_num = env::var("ISSUE_NUMBER").map_err(|_| "missing ISSUE_NUMBER for issues event".to_string())?;
      let number: u64 =
        raw_num.trim().parse().ok().filter(|&n| n > 0).ok_or_else(|| format!("invalid ISSUE_NUMBER `{raw_num}`"))?;
      let added = sync_single_issue(&mut client, &rules, number)?;
      if !added.is_empty() {
        println!("issue #{number}: added {}", added.join(", "));
      }
      Ok(())
    },
    | "schedule" => {
      let applied = sync_open_issues(&mut client, &rules)?;
      for (number, labels) in applied {
        println!("issue #{number}: added {}", labels.join(", "));
      }
      Ok(())
    },
    | other => Err(format!("unsupported GITHUB_EVENT_NAME `{other}`")),
  }
}

pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  match args.first().map(String::as_str) {
    | Some("classify") => run_classify(&args[1..]),
    | Some("sync") => run_sync(&args[1..]),
    | _ => Err("usage: xtask issue-labeler <classify|sync> [--config <path>] [--stdin-json]".to_string()),
  }
}

#[cfg(test)]
#[path = "issue_labeler_test.rs"]
mod tests;
