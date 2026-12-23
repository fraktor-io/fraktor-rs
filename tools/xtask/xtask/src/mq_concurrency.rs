// SPDX-License-Identifier: Apache-2.0
//! `xtask mq-concurrency`: auto-tune the `main` Merge Queue ruleset concurrency from online
//! `fraktor-mq` self-hosted runners using asymmetric hysteresis (`mq-concurrency-domain`, #2104).
use std::{
  env,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process::{Command, Output, Stdio},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use mq_concurrency_domain::{
  can_advance_scale_up, evaluate_cycle, evaluate_with_schedule, Action, Cycle, Decision, PolicyConfig, RunnerCount,
  MIN_CONCURRENCY_FLOOR,
};
use serde_json::{json, Map, Value};

mod recount;

use recount::{count_again, LiveRecounts, RecordedRecounts, RecountSource};

#[cfg(test)]
#[path = "mq_concurrency_test.rs"]
mod tests;

const DEFAULT_REPO: &str = "fraktor-io/fraktor-rs";
const DEFAULT_RULESET_ID: &str = "29422058";
const DEFAULT_RUNNER_LABEL: &str = "fraktor-mq";
const DEFAULT_EVENT_NAME: &str = "schedule";
const MAX_RUNNERS_PER_PAGE: u64 = 100;
const MAX_RUNNER_PAGES: usize = 20;
const STREAK_VAR_NAME: &str = "MQ_CONCURRENCY_UP_STREAK";
const SHADOW_READ_ONLY_NOTE: &str = "Shadow mode is strictly read-only (no actions_variables: write permission) and does not persist MQ_CONCURRENCY_UP_STREAK across runs; consecutive scale-up observations are not accumulated until act mode is enabled. It also previews from the first count of the runners: act mode counts again for 180 seconds before a scale_down.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
  Shadow,
  Act,
}

impl Mode {
  fn parse(raw: &str) -> Result<Self, String> {
    match raw.trim() {
      | "" | "shadow" => Ok(Self::Shadow),
      | "act" => Ok(Self::Act),
      | other => Err(format!("invalid MQ_CONCURRENCY_MODE `{other}`: expected `shadow`, `act`, or empty")),
    }
  }

  fn as_str(self) -> &'static str {
    match self {
      | Self::Shadow => "shadow",
      | Self::Act => "act",
    }
  }
}

#[derive(Debug)]
struct CliOptions {
  mode: Mode,
  event_name: String,
  repo: String,
  ruleset_id: String,
  runner_label: String,
  slots_per_entry: String,
  min_concurrency: String,
  max_concurrency: String,
  scale_up_threshold: String,
  scale_up_cooldown_secs: String,
  up_streak: String,
  streak_age_secs: Option<u32>,
  runners_file: Option<PathBuf>,
  recounts_file: Option<PathBuf>,
  ruleset_file: Option<PathBuf>,
  out_ruleset_file: Option<PathBuf>,
  out_streak_file: Option<PathBuf>,
}

fn env_or(key: &str, default: &str) -> String {
  env::var(key).ok().filter(|v| !v.trim().is_empty()).unwrap_or_else(|| default.to_owned())
}

fn parse_args(args: &[String]) -> Result<CliOptions, String> {
  let mut mode_raw = env::var("MQ_CONCURRENCY_MODE").unwrap_or_default();
  let mut event_name = env_or("GITHUB_EVENT_NAME", DEFAULT_EVENT_NAME);
  let mut repo = env::var("MQ_CONCURRENCY_REPO")
    .ok()
    .filter(|v| !v.trim().is_empty())
    .or_else(|| env::var("GITHUB_REPOSITORY").ok().filter(|v| !v.trim().is_empty()))
    .unwrap_or_else(|| DEFAULT_REPO.to_owned());
  let mut ruleset_id = env_or("MQ_CONCURRENCY_RULESET_ID", DEFAULT_RULESET_ID);
  let mut runner_label = env_or("MQ_CONCURRENCY_RUNNER_LABEL", DEFAULT_RUNNER_LABEL);
  let mut slots_per_entry = env::var("MQ_CONCURRENCY_SLOTS_PER_ENTRY").unwrap_or_default();
  let mut min_concurrency = env::var("MQ_CONCURRENCY_MIN_CONCURRENCY").unwrap_or_default();
  let mut max_concurrency = env::var("MQ_CONCURRENCY_MAX_CONCURRENCY").unwrap_or_default();
  let mut scale_up_threshold = env::var("MQ_CONCURRENCY_SCALE_UP_THRESHOLD").unwrap_or_default();
  let mut scale_up_cooldown_secs = env::var("MQ_CONCURRENCY_SCALE_UP_COOLDOWN_SECS").unwrap_or_default();
  let mut up_streak = env::var(STREAK_VAR_NAME).unwrap_or_default();
  let mut streak_age_secs: Option<u32> = None;
  let mut runners_file = None;
  let mut recounts_file = None;
  let mut ruleset_file = None;
  let mut out_ruleset_file = None;
  let mut out_streak_file = None;

  let mut i = 0;
  while i < args.len() {
    let flag = args[i].as_str();
    i += 1;
    let val = args.get(i).ok_or_else(|| format!("missing value for {flag}"))?.clone();
    match flag {
      | "--mode" => mode_raw = val,
      | "--event-name" => event_name = val,
      | "--repo" => repo = val,
      | "--ruleset-id" => ruleset_id = val,
      | "--runner-label" => runner_label = val,
      | "--slots-per-entry" => slots_per_entry = val,
      | "--min-concurrency" => min_concurrency = val,
      | "--max-concurrency" => max_concurrency = val,
      | "--scale-up-threshold" => scale_up_threshold = val,
      | "--scale-up-cooldown-secs" => scale_up_cooldown_secs = val,
      | "--up-streak" => up_streak = val,
      | "--streak-age-secs" => {
        let trimmed = val.trim();
        let parsed = trimmed
          .parse::<u32>()
          .map_err(|_| format!("invalid --streak-age-secs `{val}`: expected non-negative integer"))?;
        streak_age_secs = Some(parsed);
      },
      | "--runners-file" => runners_file = Some(PathBuf::from(val)),
      | "--recounts-file" => recounts_file = Some(PathBuf::from(val)),
      | "--ruleset-file" => ruleset_file = Some(PathBuf::from(val)),
      | "--out-ruleset-file" => out_ruleset_file = Some(PathBuf::from(val)),
      | "--out-streak-file" => out_streak_file = Some(PathBuf::from(val)),
      | other => return Err(format!("unknown argument: {other}")),
    }
    i += 1;
  }

  let repo = repo.trim().to_owned();
  validate_repo(&repo)?;
  let ruleset_id = validate_ruleset_id(&ruleset_id)?;
  let runner_label = runner_label.trim().to_owned();
  if runner_label.is_empty() {
    return Err("runner label must not be empty".into());
  }
  let event_name = event_name.trim().to_owned();
  if event_name.is_empty() {
    return Err("event name must not be empty".into());
  }
  if recounts_file.is_some() && runners_file.is_none() {
    return Err("--recounts-file requires --runners-file".into());
  }
  Ok(CliOptions {
    mode: Mode::parse(&mode_raw)?,
    event_name,
    repo,
    ruleset_id,
    runner_label,
    slots_per_entry,
    min_concurrency,
    max_concurrency,
    scale_up_threshold,
    scale_up_cooldown_secs,
    up_streak,
    streak_age_secs,
    runners_file,
    recounts_file,
    ruleset_file,
    out_ruleset_file,
    out_streak_file,
  })
}

/// Classifies whether a GitHub Actions event name is eligible to advance scale-up hysteresis.
///
/// Strictly returns `true` only for exact `"schedule"` ticks; event-driven triggers
/// (`workflow_run`, `workflow_dispatch`, etc.) return `false` so bursts cannot accelerate scale-up
/// while still permitting a confirmed scale-down (#2118, #2494).
pub(crate) fn is_scheduled_event(event_name: &str) -> bool {
  event_name.trim() == DEFAULT_EVENT_NAME
}

fn validate_repo(repo: &str) -> Result<(), String> {
  let Some((owner, name)) = repo.split_once('/') else {
    return Err(format!("invalid repo `{repo}`: expected owner/name"));
  };
  let valid_part = |s: &str| {
    !s.is_empty()
      && s != "."
      && s != ".."
      && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
  };
  if !valid_part(owner) || !valid_part(name) {
    return Err(format!("invalid repo `{repo}`"));
  }
  Ok(())
}

fn validate_ruleset_id(id: &str) -> Result<String, String> {
  let trimmed = id.trim();
  if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
    return Err(format!("invalid ruleset id `{id}`: expected positive integer"));
  }
  if trimmed.parse::<u64>().ok().filter(|n| *n > 0).is_none() {
    return Err(format!("invalid ruleset id `{id}`: expected positive integer"));
  }
  Ok(trimmed.to_owned())
}

/// Counts online self-hosted runners carrying `required_label`.
/// Fails closed on truncated pagination (`total_count != runners.len()`) or malformed JSON.
pub(crate) fn count_online_runners(payload: &Value, required_label: &str) -> Result<u32, String> {
  let obj = payload.as_object().ok_or("runners payload must be a JSON object")?;
  let total_count =
    obj.get("total_count").and_then(Value::as_u64).ok_or("runners payload missing integer total_count")?;
  let runners = obj.get("runners").and_then(Value::as_array).ok_or("runners payload missing runners array")?;
  if total_count as usize != runners.len() {
    return Err(format!("runners pagination overflow: total_count={total_count}, received={}", runners.len()));
  }
  let mut online = 0u32;
  for (idx, runner) in runners.iter().enumerate() {
    let r = runner.as_object().ok_or_else(|| format!("runners[{idx}] must be an object"))?;
    let status = r.get("status").and_then(Value::as_str).ok_or_else(|| format!("runners[{idx}] missing status"))?;
    let labels = r.get("labels").and_then(Value::as_array).ok_or_else(|| format!("runners[{idx}] missing labels"))?;
    let mut has_label = false;
    for (lidx, label) in labels.iter().enumerate() {
      let name = label
        .as_object()
        .and_then(|m| m.get("name"))
        .and_then(Value::as_str)
        .ok_or_else(|| format!("runners[{idx}].labels[{lidx}] missing string name"))?;
      if name == required_label {
        has_label = true;
      }
    }
    if status == "online" && has_label {
      online = online.checked_add(1).ok_or("runner count overflow")?;
    }
  }
  Ok(online)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct RulesetInfo {
  pub current: u32,
  pub merge_queue_index: usize,
}

fn positive_u32(map: &Map<String, Value>, key: &str) -> Result<u32, String> {
  let raw =
    map.get(key).and_then(Value::as_u64).ok_or_else(|| format!("merge_queue.parameters missing integer {key}"))?;
  let val = u32::try_from(raw).map_err(|_| format!("merge_queue.parameters.{key} out of u32 range"))?;
  if val == 0 {
    return Err(format!("merge_queue.parameters.{key} must be >= 1"));
  }
  Ok(val)
}

fn verify_main_branch_conditions(conditions: &Map<String, Value>) -> Result<(), String> {
  let ref_name =
    conditions.get("ref_name").and_then(Value::as_object).ok_or("ruleset conditions missing ref_name object")?;
  let include =
    ref_name.get("include").and_then(Value::as_array).ok_or("ruleset conditions.ref_name missing include array")?;
  if include.is_empty() {
    return Err("ruleset conditions.ref_name.include must not be empty".into());
  }
  for entry in include {
    let pattern = entry.as_str().ok_or("ruleset conditions.ref_name.include entries must be strings")?;
    if !matches!(pattern, "~DEFAULT_BRANCH" | "refs/heads/main") {
      return Err(format!(
        "ruleset conditions.ref_name.include targets `{pattern}`, expected only `~DEFAULT_BRANCH` or `refs/heads/main`"
      ));
    }
  }
  if let Some(exclude_val) = ref_name.get("exclude") {
    let exclude = exclude_val.as_array().ok_or("ruleset conditions.ref_name.exclude must be an array")?;
    if !exclude.is_empty() {
      return Err("ruleset conditions.ref_name.exclude must be empty for the main merge queue ruleset".into());
    }
  }
  Ok(())
}

/// Validates a GitHub ruleset JSON document and extracts its active `merge_queue` concurrency.
/// Fails closed if enforcement is not `"active"`, the target is not `"branch"`, conditions do not
/// exclusively target `main` (`~DEFAULT_BRANCH` or `refs/heads/main`), the `merge_queue` rule is
/// missing or duplicated, or `max_entries_to_build` and `max_entries_to_merge` disagree or are invalid.
pub(crate) fn inspect_ruleset(ruleset: &Value) -> Result<RulesetInfo, String> {
  let obj = ruleset.as_object().ok_or("ruleset payload must be a JSON object")?;
  let enforcement = obj.get("enforcement").and_then(Value::as_str).ok_or("ruleset missing enforcement")?;
  if enforcement != "active" {
    return Err(format!("ruleset enforcement is `{enforcement}`, expected `active`"));
  }
  if obj.get("name").and_then(Value::as_str).is_none_or(|s| s.trim().is_empty()) {
    return Err("ruleset missing non-empty name".into());
  }
  let target = obj.get("target").and_then(Value::as_str).ok_or("ruleset missing target")?;
  if target != "branch" {
    return Err(format!("ruleset target is `{target}`, expected `branch`"));
  }
  let conditions = obj.get("conditions").and_then(Value::as_object).ok_or("ruleset missing conditions object")?;
  verify_main_branch_conditions(conditions)?;
  let rules = obj.get("rules").and_then(Value::as_array).ok_or("ruleset missing rules array")?;
  let mq_indices: Vec<usize> = rules
    .iter()
    .enumerate()
    .filter_map(|(idx, rule)| (rule.get("type").and_then(Value::as_str) == Some("merge_queue")).then_some(idx))
    .collect();
  if mq_indices.len() != 1 {
    return Err(format!("ruleset must contain a unique merge_queue rule, found {}", mq_indices.len()));
  }
  let merge_queue_index = mq_indices[0];
  let params = rules[merge_queue_index]
    .get("parameters")
    .and_then(Value::as_object)
    .ok_or("merge_queue rule missing parameters object")?;
  let build = positive_u32(params, "max_entries_to_build")?;
  let merge = positive_u32(params, "max_entries_to_merge")?;
  if build != merge {
    return Err(format!(
      "merge_queue max_entries_to_build ({build}) != max_entries_to_merge ({merge}); refusing to overwrite"
    ));
  }
  Ok(RulesetInfo { current: build, merge_queue_index })
}

/// Builds a strict `PUT /rulesets/{id}` body updating ONLY `max_entries_to_build` and
/// `max_entries_to_merge` inside the unique `merge_queue` rule while preserving every other
/// writable ruleset field verbatim.
pub(crate) fn build_ruleset_put_payload(ruleset: &Value, target_concurrency: u32) -> Result<Value, String> {
  if target_concurrency < MIN_CONCURRENCY_FLOOR {
    return Err(format!("target concurrency must be >= {MIN_CONCURRENCY_FLOOR}"));
  }
  let info = inspect_ruleset(ruleset)?;
  let obj = ruleset.as_object().ok_or("ruleset payload must be a JSON object")?;
  let mut rules = obj["rules"].as_array().ok_or("ruleset missing rules array")?.clone();
  let mq_params = rules[info.merge_queue_index]
    .as_object_mut()
    .and_then(|r| r.get_mut("parameters"))
    .and_then(Value::as_object_mut)
    .ok_or("merge_queue rule missing parameters object")?;
  mq_params.insert("max_entries_to_build".into(), json!(target_concurrency));
  mq_params.insert("max_entries_to_merge".into(), json!(target_concurrency));

  let mut put = Map::new();
  for key in ["name", "target", "enforcement", "conditions"] {
    put.insert(key.into(), obj[key].clone());
  }
  if let Some(bypass) = obj.get("bypass_actors").filter(|v| !v.is_null()) {
    put.insert("bypass_actors".into(), bypass.clone());
  }
  put.insert("rules".into(), Value::Array(rules));
  let patched = Value::Object(put);
  verify_unrelated_fields_preserved(ruleset, &patched, target_concurrency)?;
  Ok(patched)
}

/// Verifies that `patched` differs from `original` ONLY in `max_entries_to_build` and
/// `max_entries_to_merge` of the unique `merge_queue` rule (both set to `target_concurrency`).
pub(crate) fn verify_unrelated_fields_preserved(
  original: &Value,
  patched: &Value,
  target_concurrency: u32,
) -> Result<(), String> {
  let info = inspect_ruleset(original)?;
  let orig = original.as_object().ok_or("original ruleset is not an object")?;
  let next = patched.as_object().ok_or("patched ruleset is not an object")?;
  for key in ["name", "target", "enforcement", "conditions"] {
    if next.get(key) != orig.get(key) {
      return Err(format!("unrelated ruleset field `{key}` changed"));
    }
  }
  let orig_bypass = orig.get("bypass_actors").filter(|v| !v.is_null());
  let next_bypass = next.get("bypass_actors").filter(|v| !v.is_null());
  if next_bypass != orig_bypass {
    return Err("unrelated ruleset field `bypass_actors` changed".into());
  }
  let orig_rules = orig["rules"].as_array().ok_or("original rules missing")?;
  let next_rules = next.get("rules").and_then(Value::as_array).ok_or("patched rules missing")?;
  if orig_rules.len() != next_rules.len() {
    return Err("ruleset rules length changed".into());
  }
  for (idx, (o_rule, n_rule)) in orig_rules.iter().zip(next_rules.iter()).enumerate() {
    if idx != info.merge_queue_index {
      if o_rule != n_rule {
        return Err(format!("unrelated rule at index {idx} changed"));
      }
      continue;
    }
    verify_merge_queue_rule_preserved(o_rule, n_rule, target_concurrency)?;
  }
  Ok(())
}

fn verify_merge_queue_rule_preserved(o_rule: &Value, n_rule: &Value, target_concurrency: u32) -> Result<(), String> {
  let o_obj = o_rule.as_object().ok_or("original merge_queue rule not object")?;
  let n_obj = n_rule.as_object().ok_or("patched merge_queue rule not object")?;
  if o_obj.len() != n_obj.len() {
    return Err("merge_queue rule keys changed".into());
  }
  for (key, o_val) in o_obj {
    if key == "parameters" {
      continue;
    }
    if n_obj.get(key) != Some(o_val) {
      return Err(format!("merge_queue rule field `{key}` changed"));
    }
  }
  let o_params = o_obj["parameters"].as_object().ok_or("original merge_queue.parameters not object")?;
  let n_params =
    n_obj.get("parameters").and_then(Value::as_object).ok_or("patched merge_queue.parameters not object")?;
  if o_params.len() != n_params.len() {
    return Err("merge_queue.parameters keys changed".into());
  }
  for (key, o_val) in o_params {
    if matches!(key.as_str(), "max_entries_to_build" | "max_entries_to_merge") {
      if n_params.get(key) != Some(&json!(target_concurrency)) {
        return Err(format!("merge_queue.parameters.{key} was not updated to {target_concurrency}"));
      }
    } else if n_params.get(key) != Some(o_val) {
      return Err(format!("unrelated merge_queue.parameters.{key} changed"));
    }
  }
  Ok(())
}

fn verify_ruleset_snapshot_unchanged(inspected: &Value, latest: &Value) -> Result<(), String> {
  if inspected != latest {
    return Err(
      "ruleset changed concurrently between inspection and write; aborting PUT to avoid overwriting concurrent edits"
        .into(),
    );
  }
  Ok(())
}

fn gh_get_command(endpoint: &str) -> Command {
  let mut command = Command::new("gh");
  command.args([
    "api",
    "-H",
    "Accept: application/vnd.github+json",
    "-H",
    "X-GitHub-Api-Version: 2022-11-28",
    endpoint,
  ]);
  command
}

fn parse_gh_get(endpoint: &str, output: &Output) -> Result<Value, GhApiError> {
  if !output.status.success() {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    if stderr.contains("HTTP 404") || stderr.contains("Not Found") {
      return Err(GhApiError::NotFound(stderr));
    }
    if is_permission_denied(&stderr) {
      return Err(GhApiError::Forbidden(stderr));
    }
    return Err(GhApiError::Other(format!("gh api GET {endpoint} failed: {stderr}")));
  }
  serde_json::from_slice(&output.stdout)
    .map_err(|e| GhApiError::Other(format!("invalid JSON from GET {endpoint}: {e}")))
}

fn gh_api_get(endpoint: &str) -> Result<Value, GhApiError> {
  let output =
    gh_get_command(endpoint).output().map_err(|e| GhApiError::Other(format!("failed to launch gh: {e}")))?;
  parse_gh_get(endpoint, &output)
}

fn gh_api_write(method: &str, endpoint: &str, body: &Value) -> Result<(), GhApiError> {
  let mut child = Command::new("gh")
    .args([
      "api",
      "-X",
      method,
      "-H",
      "Accept: application/vnd.github+json",
      "-H",
      "X-GitHub-Api-Version: 2022-11-28",
      endpoint,
      "--input",
      "-",
    ])
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .map_err(|e| GhApiError::Other(format!("failed to launch gh: {e}")))?;
  if let Some(mut stdin) = child.stdin.take() {
    let serialized = serde_json::to_vec(body).map_err(|e| GhApiError::Other(e.to_string()))?;
    stdin.write_all(&serialized).map_err(|e| GhApiError::Other(format!("failed writing body to gh stdin: {e}")))?;
  }
  let output = child.wait_with_output().map_err(|e| GhApiError::Other(format!("gh wait failed: {e}")))?;
  if !output.status.success() {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    if stderr.contains("HTTP 404") || stderr.contains("Not Found") {
      return Err(GhApiError::NotFound(stderr));
    }
    if is_permission_denied(&stderr) {
      return Err(GhApiError::Forbidden(stderr));
    }
    return Err(GhApiError::Other(format!("gh api {method} {endpoint} failed: {stderr}")));
  }
  Ok(())
}

enum GhApiError {
  Forbidden(String),
  NotFound(String),
  Other(String),
}

impl GhApiError {
  fn into_message(self) -> String {
    match self {
      | Self::Forbidden(m) | Self::NotFound(m) | Self::Other(m) => m,
    }
  }
}

fn is_permission_denied(stderr: &str) -> bool {
  stderr.contains("HTTP 401")
    || stderr.contains("HTTP 403")
    || stderr.contains("Resource not accessible")
    || stderr.contains("Must have admin rights")
}

fn read_json_file(path: &Path) -> Result<Value, String> {
  let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
  serde_json::from_str(&text).map_err(|e| format!("{}: invalid JSON: {e}", path.display()))
}

fn action_name(action: Action) -> &'static str {
  match action {
    | Action::ScaleDown { .. } => "scale_down",
    | Action::ScaleUp { .. } => "scale_up",
    | Action::HoldForScaleUp { .. } => "hold_for_scale_up",
    | Action::NoOp => "noop",
  }
}

fn emit_shadow_skip_notice(reason: &str) {
  println!("::notice::mq-concurrency shadow mode skipped: {reason}");
  let summary = json!({
    "mode": "shadow",
    "skipped": true,
    "reason": reason,
    "mutated_ruleset": false,
    "updated_streak": false,
    "shadow_mode_note": SHADOW_READ_ONLY_NOTE
  });
  println!("{summary}");
}

fn write_step_summary(report: &Value, cfg: PolicyConfig) -> Result<(), String> {
  let Ok(path) = env::var("GITHUB_STEP_SUMMARY") else { return Ok(()) };
  if path.trim().is_empty() {
    return Ok(());
  }
  let mut file = OpenOptions::new().create(true).append(true).open(&path).map_err(|e| format!("{path}: {e}"))?;
  writeln!(file, "### Merge Queue Concurrency Controller\n").map_err(|e| e.to_string())?;
  writeln!(file, "| Field | Value |\n|---|---|").map_err(|e| e.to_string())?;
  writeln!(file, "| Mode | `{}` |", report["mode"].as_str().unwrap_or("")).map_err(|e| e.to_string())?;
  writeln!(file, "| Event | `{}` |", report["event_name"].as_str().unwrap_or("")).map_err(|e| e.to_string())?;
  writeln!(file, "| Online `fraktor-mq` runners | `{}` |", report["online_mq_runners"]).map_err(|e| e.to_string())?;
  writeln!(
    file,
    "| First count / recounts / seconds | `{} / {} / {}` |",
    report["first_online_mq_runners"], report["recounts"], report["recount_secs"]
  )
  .map_err(|e| e.to_string())?;
  writeln!(
    file,
    "| Policy (`slots`, `min`, `max`, `up_threshold`) | `({}, {}, {}, {})` |",
    cfg.slots_per_entry, cfg.min_concurrency, cfg.max_concurrency, cfg.scale_up_threshold
  )
  .map_err(|e| e.to_string())?;
  writeln!(
    file,
    "| Current -> Desired -> Target | `{} -> {} -> {}` |",
    report["current"], report["desired"], report["target"]
  )
  .map_err(|e| e.to_string())?;
  writeln!(file, "| Action | `{}` |", report["action"].as_str().unwrap_or("")).map_err(|e| e.to_string())?;
  writeln!(file, "| Up streak (`prev -> next`) | `{} -> {}` |", report["up_streak"], report["next_up_streak"])
    .map_err(|e| e.to_string())?;
  writeln!(
    file,
    "| Mutated ruleset / Updated streak | `{} / {}` |",
    report["mutated_ruleset"], report["updated_streak"]
  )
  .map_err(|e| e.to_string())?;
  if let Some(diff) = report.get("proposed_diff").filter(|v| !v.is_null()) {
    let build = &diff["changes"]["max_entries_to_build"];
    let merge = &diff["changes"]["max_entries_to_merge"];
    writeln!(
      file,
      "| Proposed ruleset diff | `max_entries_to_build: {} -> {}`, `max_entries_to_merge: {} -> {}` (unrelated fields preserved: `{}`) |",
      build["from"], build["to"], merge["from"], merge["to"], diff["unchanged_fields_verified"]
    )
    .map_err(|e| e.to_string())?;
  }
  writeln!(file).map_err(|e| e.to_string())?;
  if let Some(note) = report["shadow_mode_note"].as_str() {
    writeln!(file, "> Note: {note}\n").map_err(|e| e.to_string())?;
  }
  Ok(())
}

fn persist_streak(opts: &CliOptions, next_streak: u32) -> Result<(), String> {
  if let Some(path) = &opts.out_streak_file {
    return fs::write(path, format!("{next_streak}\n")).map_err(|e| format!("{}: {e}", path.display()));
  }
  let body = json!({ "name": STREAK_VAR_NAME, "value": next_streak.to_string() });
  let patch_ep = format!("repos/{}/actions/variables/{STREAK_VAR_NAME}", opts.repo);
  match gh_api_write("PATCH", &patch_ep, &body) {
    | Ok(()) => Ok(()),
    | Err(GhApiError::NotFound(_)) => {
      let create_ep = format!("repos/{}/actions/variables", opts.repo);
      gh_api_write("POST", &create_ep, &body).map_err(GhApiError::into_message)
    },
    | Err(e) => Err(e.into_message()),
  }
}

struct ProposedPatch {
  payload: Value,
  diff_summary: Value,
}

fn prepare_proposed_patch(
  ruleset: &Value,
  info: &RulesetInfo,
  ruleset_id: &str,
  action: Action,
) -> Result<Option<ProposedPatch>, String> {
  if !action.mutates_ruleset() {
    return Ok(None);
  }
  let target = action.target().ok_or("mutating action missing target")?;
  let payload = build_ruleset_put_payload(ruleset, target)?;
  verify_unrelated_fields_preserved(ruleset, &payload, target)?;
  let diff_summary = json!({
    "ruleset_id": ruleset_id,
    "merge_queue_rule_index": info.merge_queue_index,
    "unchanged_fields_verified": true,
    "changes": {
      "max_entries_to_build": { "from": info.current, "to": target },
      "max_entries_to_merge": { "from": info.current, "to": target }
    }
  });
  Ok(Some(ProposedPatch { payload, diff_summary }))
}

struct ActIo<FRefetch, FPut, FStreak> {
  refetch_ruleset: FRefetch,
  write_ruleset: FPut,
  write_streak: FStreak,
}

fn apply_act_mutations_with<FRefetch, FPut, FStreak>(
  ruleset: &Value,
  proposed: Option<&ProposedPatch>,
  decision: Decision,
  prev_streak: Option<u32>,
  mut io: ActIo<FRefetch, FPut, FStreak>,
) -> Result<(bool, bool), String>
where
  FRefetch: FnMut() -> Result<Value, String>,
  FPut: FnMut(&Value) -> Result<(), String>,
  FStreak: FnMut(u32) -> Result<(), String>,
{
  let needs_streak_write =
    prev_streak != Some(decision.next_up_streak) || matches!(decision.action, Action::ScaleUp { .. });
  let Some(patch) = proposed else {
    let mut updated_streak = false;
    if needs_streak_write {
      (io.write_streak)(decision.next_up_streak)?;
      updated_streak = true;
    }
    return Ok((false, updated_streak));
  };

  let latest = (io.refetch_ruleset)()?;
  verify_ruleset_snapshot_unchanged(ruleset, &latest)?;

  match decision.action {
    | Action::ScaleUp { .. } | Action::ScaleDown { .. } => {
      // Invalidate streak to 0 BEFORE mutating the ruleset so neither ScaleUp nor ScaleDown can
      // leave a stale qualifying streak if the process terminates after PUT, and always persist
      // `0` on ScaleUp (even when `scale_up_threshold == 1` leaves `up_streak` at `0`) so
      // `MQ_CONCURRENCY_UP_STREAK`'s `updated_at` advances for subsequent cooldown checks. On
      // ScaleDown, still apply the confirmed reduction if streak persistence fails
      // transiently, then surface the streak error.
      let mut updated_streak = false;
      let mut streak_err: Option<String> = None;
      if needs_streak_write {
        match (io.write_streak)(decision.next_up_streak) {
          | Ok(()) => updated_streak = true,
          | Err(err) if matches!(decision.action, Action::ScaleDown { .. }) => {
            streak_err = Some(err);
          },
          | Err(err) => return Err(err),
        }
      }
      (io.write_ruleset)(&patch.payload)?;
      if let Some(err) = streak_err {
        return Err(err);
      }
      Ok((true, updated_streak))
    },
    | Action::HoldForScaleUp { .. } | Action::NoOp => Err("unexpected non-mutating action with proposed patch".into()),
  }
}

fn apply_act_mutations(
  opts: &CliOptions,
  ruleset: &Value,
  proposed: Option<&ProposedPatch>,
  decision: Decision,
  prev_streak: Option<u32>,
) -> Result<(bool, bool), String> {
  let ruleset_ep = format!("repos/{}/rulesets/{}", opts.repo, opts.ruleset_id);
  let io = ActIo {
    refetch_ruleset: || match &opts.ruleset_file {
      | Some(path) => read_json_file(path),
      | None => gh_api_get(&ruleset_ep).map_err(GhApiError::into_message),
    },
    write_ruleset: |payload: &Value| {
      if let Some(path) = &opts.out_ruleset_file {
        let text = serde_json::to_string_pretty(payload).map_err(|e| e.to_string())?;
        fs::write(path, format!("{text}\n")).map_err(|e| format!("{}: {e}", path.display()))
      } else {
        gh_api_write("PUT", &ruleset_ep, payload).map_err(GhApiError::into_message)
      }
    },
    write_streak: |next_streak: u32| persist_streak(opts, next_streak),
  };
  apply_act_mutations_with(ruleset, proposed, decision, prev_streak, io)
}

fn fetch_all_runners_with<F>(mut fetch_page: F) -> Result<Value, GhApiError>
where
  F: FnMut(usize) -> Result<Value, GhApiError>,
{
  let mut expected_total: Option<u64> = None;
  let mut collected: Vec<Value> = Vec::new();
  for page in 1..=MAX_RUNNER_PAGES {
    let payload = fetch_page(page)?;
    let obj = payload.as_object().ok_or_else(|| GhApiError::Other("runners payload must be a JSON object".into()))?;
    let total = obj
      .get("total_count")
      .and_then(Value::as_u64)
      .ok_or_else(|| GhApiError::Other("runners payload missing integer total_count".into()))?;
    let page_runners = obj
      .get("runners")
      .and_then(Value::as_array)
      .ok_or_else(|| GhApiError::Other("runners payload missing runners array".into()))?;
    match expected_total {
      | None => expected_total = Some(total),
      | Some(prev) if prev != total => {
        return Err(GhApiError::Other(format!(
          "runners total_count changed during pagination: page 1={prev}, page {page}={total}"
        )));
      },
      | Some(_) => {},
    }
    collected.extend(page_runners.iter().cloned());
    if collected.len() as u64 >= total || page_runners.is_empty() {
      break;
    }
  }
  let total_count = expected_total.unwrap_or(0);
  if collected.len() as u64 != total_count {
    return Err(GhApiError::Other(format!(
      "runners pagination overflow: total_count={total_count}, received={} (max_pages={MAX_RUNNER_PAGES})",
      collected.len()
    )));
  }
  Ok(json!({ "total_count": total_count, "runners": collected }))
}

fn runners_endpoint(repo: &str, page: usize) -> String {
  format!("repos/{repo}/actions/runners?per_page={MAX_RUNNERS_PER_PAGE}&page={page}")
}

fn load_inputs(opts: &CliOptions) -> Result<Option<(Value, Value)>, String> {
  let offline = opts.runners_file.is_some() || opts.ruleset_file.is_some();
  if !offline && env::var("GH_TOKEN").ok().is_none_or(|t| t.trim().is_empty()) {
    if opts.mode == Mode::Shadow {
      emit_shadow_skip_notice("GH_TOKEN is empty (GitHub App Administration: read token not yet available)");
      return Ok(None);
    }
    return Err("GH_TOKEN is required in act mode".into());
  }
  let runners = match &opts.runners_file {
    | Some(path) => read_json_file(path)?,
    | None => {
      let result = fetch_all_runners_with(|page| {
        gh_api_get(&runners_endpoint(&opts.repo, page))
      });
      match result {
        | Ok(v) => v,
        | Err(GhApiError::Forbidden(msg)) if opts.mode == Mode::Shadow => {
          emit_shadow_skip_notice(&format!("Administration: read not granted for runners endpoint ({msg})"));
          return Ok(None);
        },
        | Err(e) => return Err(e.into_message()),
      }
    },
  };
  let ruleset = match &opts.ruleset_file {
    | Some(path) => read_json_file(path)?,
    | None => {
      let endpoint = format!("repos/{}/rulesets/{}", opts.repo, opts.ruleset_id);
      match gh_api_get(&endpoint) {
        | Ok(v) => v,
        | Err(GhApiError::Forbidden(msg)) if opts.mode == Mode::Shadow => {
          emit_shadow_skip_notice(&format!("Administration: read not granted for ruleset endpoint ({msg})"));
          return Ok(None);
        },
        | Err(e) => return Err(e.into_message()),
      }
    },
  };
  Ok(Some((runners, ruleset)))
}

fn parse_rfc3339_utc_secs(ts: &str) -> Result<u64, String> {
  let s = ts.trim();
  let core = s.strip_suffix('Z').ok_or_else(|| format!("expected UTC RFC-3339 timestamp ending in Z, got `{ts}`"))?;
  let main = core.split('.').next().unwrap_or(core);
  let bytes = main.as_bytes();
  if bytes.len() != 19 || bytes[4] != b'-' || bytes[7] != b'-' || bytes[10] != b'T' || bytes[13] != b':' || bytes[16] != b':' {
    return Err(format!("invalid RFC-3339 UTC timestamp `{ts}`"));
  }
  let parse2 = |start: usize| -> Result<u64, String> {
    main[start..start + 2].parse::<u64>().map_err(|_| format!("invalid RFC-3339 UTC timestamp `{ts}`"))
  };
  let year: i64 = main[0..4].parse().map_err(|_| format!("invalid RFC-3339 UTC timestamp `{ts}`"))?;
  let month = parse2(5)? as u32;
  let day = parse2(8)? as u32;
  let hour = parse2(11)?;
  let minute = parse2(14)?;
  let second = parse2(17)?;
  if year < 1970 || !(1..=12).contains(&month) || hour > 23 || minute > 59 || second > 59 {
    return Err(format!("out-of-range RFC-3339 UTC timestamp `{ts}`"));
  }
  let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
  let max_day = match month {
    | 1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    | 4 | 6 | 9 | 11 => 30,
    | 2 => if leap { 29 } else { 28 },
    | _ => unreachable!(),
  };
  if day == 0 || day > max_day {
    return Err(format!("invalid calendar date in RFC-3339 UTC timestamp `{ts}`"));
  }
  // Civil date to days since 1970-01-01 (Howard Hinnant's algorithm).
  let y = year - i64::from(month <= 2);
  let era = y.div_euclid(400);
  let yoe = (y - era * 400) as u64;
  let m = month as u64;
  let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day as u64 - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  let days = era * 146_097 + doe as i64 - 719_468;
  if days < 0 {
    return Err(format!("timestamp precedes Unix epoch `{ts}`"));
  }
  Ok((days as u64) * 86_400 + hour * 3_600 + minute * 60 + second)
}

fn parse_streak_variable_payload(payload: &Value, now_unix_secs: u64) -> Result<(u32, u32), String> {
  let obj = payload.as_object().ok_or("streak variable payload must be a JSON object")?;
  let raw_val = obj.get("value").and_then(Value::as_str).ok_or("streak variable payload missing string value")?;
  let trimmed = raw_val.trim();
  let streak = if trimmed.is_empty() {
    0
  } else {
    trimmed.parse::<u32>().map_err(|_| format!("invalid {STREAK_VAR_NAME} value `{raw_val}`"))?
  };
  let updated_at =
    obj.get("updated_at").and_then(Value::as_str).ok_or("streak variable payload missing updated_at timestamp")?;
  let updated_secs = parse_rfc3339_utc_secs(updated_at)?;
  let age = now_unix_secs.saturating_sub(updated_secs).min(u32::MAX as u64) as u32;
  Ok((streak, age))
}

fn resolve_streak_state(opts: &CliOptions, fallback_streak: u32) -> Result<(u32, u32), String> {
  if let Some(age) = opts.streak_age_secs {
    return Ok((fallback_streak, age));
  }
  let offline = opts.runners_file.is_some() || opts.ruleset_file.is_some();
  if offline || opts.mode == Mode::Shadow {
    return Ok((fallback_streak, 0));
  }
  let endpoint = format!("repos/{}/actions/variables/{STREAK_VAR_NAME}", opts.repo);
  match gh_api_get(&endpoint) {
    | Ok(payload) => {
      let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| format!("system clock error: {e}"))?
        .as_secs();
      parse_streak_variable_payload(&payload, now_secs)
    },
    | Err(GhApiError::NotFound(_)) => Ok((0, u32::MAX)),
    | Err(e) => Err(e.into_message()),
  }
}

fn run_with_report_and_io<FStreak, FAct>(
  args: &[String],
  recount_source: Option<&mut dyn RecountSource>,
  resolve_streak: FStreak,
  apply_act: FAct,
) -> Result<Option<Value>, String>
where
  FStreak: FnOnce(&CliOptions, u32) -> Result<(u32, u32), String>,
  FAct: FnOnce(&CliOptions, &Value, Option<&ProposedPatch>, Decision, Option<u32>) -> Result<(bool, bool), String>,
{
  let opts = parse_args(args)?;
  let (cfg, fallback_streak) = PolicyConfig::parse(
    &opts.slots_per_entry,
    &opts.min_concurrency,
    &opts.max_concurrency,
    &opts.scale_up_threshold,
    &opts.up_streak,
  )
  .map_err(|e| format!("invalid mq-concurrency config: {e}"))?;
  let cooldown_secs = PolicyConfig::parse_scale_up_cooldown_secs(&opts.scale_up_cooldown_secs)
    .map_err(|e| format!("invalid mq-concurrency config: {e}"))?;

  let Some((runners, ruleset)) = load_inputs(&opts)? else {
    return Ok(None);
  };
  let first_online = count_online_runners(&runners, &opts.runner_label)?;
  let mut default_source: Box<dyn RecountSource + '_> = if opts.runners_file.is_some() {
    Box::new(RecordedRecounts::load(&opts)?)
  } else {
    Box::new(LiveRecounts { opts: &opts, first_count_ended: Instant::now() })
  };
  let source: &mut dyn RecountSource = match recount_source {
    | Some(source) => source,
    | None => default_source.as_mut(),
  };
  let info = inspect_ruleset(&ruleset)?;
  let is_scheduled = is_scheduled_event(&opts.event_name);
  let (prev_streak, streak_age_secs, streak_read_err) = match resolve_streak(&opts, fallback_streak) {
    | Ok((streak, age)) => (Some(streak), age, None),
    | Err(err) => (None, 0, Some(err)),
  };
  let eval_streak = prev_streak.unwrap_or(0);
  let allow_scale_up = can_advance_scale_up(is_scheduled, streak_age_secs, cooldown_secs);
  let mut count = RunnerCount::First { online: first_online };
  let mut recounts = 0u32;
  let decision = loop {
    // Shadow mode writes nothing, so a count that is too low for a moment does no harm there. It
    // previews from the first count and does not hold the GitHub-hosted runner any longer.
    let cycle = match opts.mode {
      | Mode::Shadow => evaluate_with_schedule(
        cfg,
        first_online,
        info.current,
        eval_streak,
        is_scheduled,
        streak_age_secs,
        cooldown_secs,
      )
      .map(Cycle::Decided),
      | Mode::Act => {
        evaluate_cycle(cfg, count, info.current, eval_streak, is_scheduled, streak_age_secs, cooldown_secs)
      },
    };
    match cycle.ok_or("mq-concurrency domain refused evaluation due to invalid invariants")? {
      | Cycle::Decided(decision) => break decision,
      | Cycle::Recount => {
        recounts += 1;
        count = count_again(count, source).map_err(|e| {
          format!("recount {recounts} failed, so the concurrency stays at {}: {e}", info.current)
        })?;
        eprintln!("recount {recounts}: {count:?}");
      },
    }
  };
  let recount_secs = match count {
    | RunnerCount::First { .. } => 0,
    | RunnerCount::Recounted { elapsed_secs, .. } => elapsed_secs,
  };

  // Keep scale-up / steady-state fail-closed when the Variables API read fails, while allowing a
  // confirmed ScaleDown to proceed before surfacing the variable error.
  if !matches!(decision.action, Action::ScaleDown { .. }) {
    if let Some(read_err) = streak_read_err {
      return Err(read_err);
    }
  }

  let proposed = prepare_proposed_patch(&ruleset, &info, &opts.ruleset_id, decision.action)?;
  let (mutated_ruleset, updated_streak) = match opts.mode {
    | Mode::Shadow => (false, false),
    | Mode::Act => match apply_act(&opts, &ruleset, proposed.as_ref(), decision, prev_streak) {
      | Ok(res) => res,
      | Err(act_err) => {
        return Err(match streak_read_err {
          | Some(read_err) => format!("{read_err}; {act_err}"),
          | None => act_err,
        });
      },
    },
  };
  if let Some(read_err) = streak_read_err {
    return Err(read_err);
  }
  let target = decision.action.target().unwrap_or(info.current);
  let proposed_diff = proposed.as_ref().map_or(Value::Null, |p| p.diff_summary.clone());
  let shadow_note = match opts.mode {
    | Mode::Shadow => Value::String(SHADOW_READ_ONLY_NOTE.into()),
    | Mode::Act => Value::Null,
  };
  let report = json!({
    "mode": opts.mode.as_str(),
    "event_name": opts.event_name,
    "scheduled": is_scheduled,
    "streak_age_secs": streak_age_secs,
    "scale_up_cooldown_secs": cooldown_secs,
    "can_advance_scale_up": allow_scale_up && recounts == 0,
    "online_mq_runners": count.peak_online(),
    "first_online_mq_runners": first_online,
    "recounts": recounts,
    "recount_secs": recount_secs,
    "current": info.current,
    "desired": decision.desired,
    "action": action_name(decision.action),
    "target": target,
    "up_streak": eval_streak,
    "next_up_streak": decision.next_up_streak,
    "mutated_ruleset": mutated_ruleset,
    "updated_streak": updated_streak,
    "preserves_unrelated_fields": true,
    "proposed_diff": proposed_diff,
    "shadow_mode_note": shadow_note,
  });
  write_step_summary(&report, cfg)?;
  Ok(Some(report))
}

fn run_with_report(args: &[String]) -> Result<Option<Value>, String> {
  run_with_report_and_io(args, None, resolve_streak_state, apply_act_mutations)
}

pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  if let Some(report) = run_with_report(args)? {
    println!("{report}");
  }
  Ok(())
}
