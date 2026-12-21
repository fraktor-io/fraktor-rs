// SPDX-License-Identifier: Apache-2.0
//! `xtask mq-concurrency`: auto-tune the `main` Merge Queue ruleset concurrency from online
//! `fraktor-mq` self-hosted runners using asymmetric hysteresis (`mq-concurrency-domain`, #2104).
use std::{
  env,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process::{Command, Stdio},
};

use mq_concurrency_domain::{action_target, evaluate, mutates_ruleset, parse_config, Action, Decision, PolicyConfig};
use serde_json::{json, Map, Value};

const DEFAULT_REPO: &str = "fraktor-io/fraktor-rs";
const DEFAULT_RULESET_ID: &str = "29422058";
const DEFAULT_RUNNER_LABEL: &str = "fraktor-mq";
const MAX_RUNNERS_PER_PAGE: u64 = 100;
const STREAK_VAR_NAME: &str = "MQ_CONCURRENCY_UP_STREAK";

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
  repo: String,
  ruleset_id: String,
  runner_label: String,
  slots_per_entry: String,
  min_concurrency: String,
  max_concurrency: String,
  scale_up_threshold: String,
  up_streak: String,
  runners_file: Option<PathBuf>,
  ruleset_file: Option<PathBuf>,
  out_ruleset_file: Option<PathBuf>,
  out_streak_file: Option<PathBuf>,
}

fn env_or(key: &str, default: &str) -> String {
  env::var(key).ok().filter(|v| !v.trim().is_empty()).unwrap_or_else(|| default.to_owned())
}

fn parse_args(args: &[String]) -> Result<CliOptions, String> {
  let mut mode_raw = env::var("MQ_CONCURRENCY_MODE").unwrap_or_default();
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
  let mut up_streak = env::var(STREAK_VAR_NAME).unwrap_or_default();
  let mut runners_file = None;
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
      | "--repo" => repo = val,
      | "--ruleset-id" => ruleset_id = val,
      | "--runner-label" => runner_label = val,
      | "--slots-per-entry" => slots_per_entry = val,
      | "--min-concurrency" => min_concurrency = val,
      | "--max-concurrency" => max_concurrency = val,
      | "--scale-up-threshold" => scale_up_threshold = val,
      | "--up-streak" => up_streak = val,
      | "--runners-file" => runners_file = Some(PathBuf::from(val)),
      | "--ruleset-file" => ruleset_file = Some(PathBuf::from(val)),
      | "--out-ruleset-file" => out_ruleset_file = Some(PathBuf::from(val)),
      | "--out-streak-file" => out_streak_file = Some(PathBuf::from(val)),
      | other => return Err(format!("unknown argument: {other}")),
    }
    i += 1;
  }

  validate_repo(&repo)?;
  validate_ruleset_id(&ruleset_id)?;
  if runner_label.trim().is_empty() {
    return Err("runner label must not be empty".into());
  }
  Ok(CliOptions {
    mode: Mode::parse(&mode_raw)?,
    repo,
    ruleset_id,
    runner_label,
    slots_per_entry,
    min_concurrency,
    max_concurrency,
    scale_up_threshold,
    up_streak,
    runners_file,
    ruleset_file,
    out_ruleset_file,
    out_streak_file,
  })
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

fn validate_ruleset_id(id: &str) -> Result<(), String> {
  let trimmed = id.trim();
  if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
    return Err(format!("invalid ruleset id `{id}`: expected positive integer"));
  }
  if trimmed.parse::<u64>().ok().filter(|n| *n > 0).is_none() {
    return Err(format!("invalid ruleset id `{id}`: expected positive integer"));
  }
  Ok(())
}

/// Counts online self-hosted runners carrying `required_label`.
/// Fails closed on pagination overflow (`total_count != runners.len()` or `> 100`) or malformed JSON.
pub(crate) fn count_online_runners(payload: &Value, required_label: &str) -> Result<u32, String> {
  let obj = payload.as_object().ok_or("runners payload must be a JSON object")?;
  let total_count =
    obj.get("total_count").and_then(Value::as_u64).ok_or("runners payload missing integer total_count")?;
  let runners = obj.get("runners").and_then(Value::as_array).ok_or("runners payload missing runners array")?;
  if total_count > MAX_RUNNERS_PER_PAGE || total_count as usize != runners.len() {
    return Err(format!(
      "runners pagination overflow: total_count={total_count}, received={} (limit={MAX_RUNNERS_PER_PAGE})",
      runners.len()
    ));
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

/// Validates a GitHub ruleset JSON document and extracts its active `merge_queue` concurrency.
/// Fails closed if enforcement is not `"active"`, the `merge_queue` rule is missing or duplicated,
/// or `max_entries_to_build` and `max_entries_to_merge` disagree or are invalid.
pub(crate) fn inspect_ruleset(ruleset: &Value) -> Result<RulesetInfo, String> {
  let obj = ruleset.as_object().ok_or("ruleset payload must be a JSON object")?;
  let enforcement = obj.get("enforcement").and_then(Value::as_str).ok_or("ruleset missing enforcement")?;
  if enforcement != "active" {
    return Err(format!("ruleset enforcement is `{enforcement}`, expected `active`"));
  }
  if obj.get("name").and_then(Value::as_str).is_none_or(|s| s.trim().is_empty()) {
    return Err("ruleset missing non-empty name".into());
  }
  if obj.get("target").and_then(Value::as_str).is_none_or(|s| s.trim().is_empty()) {
    return Err("ruleset missing non-empty target".into());
  }
  if !obj.get("conditions").is_some_and(Value::is_object) {
    return Err("ruleset missing conditions object".into());
  }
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
  if target_concurrency == 0 {
    return Err("target concurrency must be >= 1".into());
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

fn gh_api_get(endpoint: &str) -> Result<Value, GhApiError> {
  let output = Command::new("gh")
    .args(["api", "-H", "Accept: application/vnd.github+json", "-H", "X-GitHub-Api-Version: 2022-11-28", endpoint])
    .output()
    .map_err(|e| GhApiError::Other(format!("failed to launch gh: {e}")))?;
  if !output.status.success() {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    if is_permission_denied(&stderr) {
      return Err(GhApiError::Forbidden(stderr));
    }
    return Err(GhApiError::Other(format!("gh api GET {endpoint} failed: {stderr}")));
  }
  serde_json::from_slice(&output.stdout)
    .map_err(|e| GhApiError::Other(format!("invalid JSON from GET {endpoint}: {e}")))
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
    "updated_streak": false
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
  writeln!(file, "| Online `fraktor-mq` runners | `{}` |", report["online_mq_runners"]).map_err(|e| e.to_string())?;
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
    "| Mutated ruleset / Updated streak | `{} / {}` |\n",
    report["mutated_ruleset"], report["updated_streak"]
  )
  .map_err(|e| e.to_string())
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

fn apply_act_mutations(
  opts: &CliOptions,
  ruleset: &Value,
  decision: Decision,
  prev_streak: u32,
) -> Result<(bool, bool, bool), String> {
  let mut mutated_ruleset = false;
  let mut preserves_unrelated = true;
  if mutates_ruleset(decision.action) {
    let target = action_target(decision.action).ok_or("mutating action missing target")?;
    let payload = build_ruleset_put_payload(ruleset, target)?;
    preserves_unrelated = verify_unrelated_fields_preserved(ruleset, &payload, target).is_ok();
    if let Some(path) = &opts.out_ruleset_file {
      let text = serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?;
      fs::write(path, format!("{text}\n")).map_err(|e| format!("{}: {e}", path.display()))?;
    } else {
      let endpoint = format!("repos/{}/rulesets/{}", opts.repo, opts.ruleset_id);
      gh_api_write("PUT", &endpoint, &payload).map_err(GhApiError::into_message)?;
    }
    mutated_ruleset = true;
  }
  let mut updated_streak = false;
  if decision.next_up_streak != prev_streak {
    persist_streak(opts, decision.next_up_streak)?;
    updated_streak = true;
  }
  Ok((mutated_ruleset, updated_streak, preserves_unrelated))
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
      let endpoint = format!("repos/{}/actions/runners?per_page={MAX_RUNNERS_PER_PAGE}", opts.repo);
      match gh_api_get(&endpoint) {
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

pub fn execute(args: &[String]) -> Result<(), String> {
  let opts = parse_args(args)?;
  let (cfg, prev_streak) = parse_config(
    &opts.slots_per_entry,
    &opts.min_concurrency,
    &opts.max_concurrency,
    &opts.scale_up_threshold,
    &opts.up_streak,
  )
  .map_err(|e| format!("invalid mq-concurrency config: {e}"))?;

  let Some((runners, ruleset)) = load_inputs(&opts)? else {
    return Ok(());
  };
  let online = count_online_runners(&runners, &opts.runner_label)?;
  let info = inspect_ruleset(&ruleset)?;
  let decision = evaluate(cfg, online, info.current, prev_streak)
    .ok_or("mq-concurrency domain refused evaluation due to invalid invariants")?;

  let (mutated_ruleset, updated_streak, preserves_unrelated) = match opts.mode {
    | Mode::Shadow => (false, false, true),
    | Mode::Act => apply_act_mutations(&opts, &ruleset, decision, prev_streak)?,
  };
  let target = action_target(decision.action).unwrap_or(info.current);
  let report = json!({
    "mode": opts.mode.as_str(),
    "online_mq_runners": online,
    "current": info.current,
    "desired": decision.desired,
    "action": action_name(decision.action),
    "target": target,
    "up_streak": prev_streak,
    "next_up_streak": decision.next_up_streak,
    "mutated_ruleset": mutated_ruleset,
    "updated_streak": updated_streak,
    "preserves_unrelated_fields": preserves_unrelated,
  });
  write_step_summary(&report, cfg)?;
  println!("{report}");
  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;
  use tempfile::tempdir;

  fn sample_ruleset(build: u32, merge: u32, enforcement: &str) -> Value {
    json!({
      "id": 29422058,
      "name": "main merge queue",
      "target": "branch",
      "source_type": "Repository",
      "source": "fraktor-io/fraktor-rs",
      "enforcement": enforcement,
      "conditions": {
        "ref_name": { "exclude": [], "include": ["~DEFAULT_BRANCH"] }
      },
      "bypass_actors": [
        { "actor_id": 5, "actor_type": "RepositoryRole", "bypass_mode": "pull_request" }
      ],
      "rules": [
        { "type": "non_fast_forward" },
        {
          "type": "merge_queue",
          "parameters": {
            "merge_method": "SQUASH",
            "max_entries_to_build": build,
            "min_entries_to_merge": 1,
            "max_entries_to_merge": merge,
            "min_entries_to_merge_wait_minutes": 1,
            "grouping_strategy": "ALLGREEN",
            "check_response_timeout_minutes": 90
          }
        }
      ],
      "node_id": "RRS_test",
      "_links": { "self": { "href": "https://example.invalid" } }
    })
  }

  fn sample_runners(online_mq: usize, offline_mq: usize, online_pr: usize) -> Value {
    let mut list = Vec::new();
    for i in 0..online_mq {
      list.push(json!({
        "id": 100 + i,
        "status": "online",
        "labels": [{ "name": "self-hosted" }, { "name": "fraktor-mq" }]
      }));
    }
    for i in 0..offline_mq {
      list.push(json!({
        "id": 200 + i,
        "status": "offline",
        "labels": [{ "name": "self-hosted" }, { "name": "fraktor-mq" }]
      }));
    }
    for i in 0..online_pr {
      list.push(json!({
        "id": 300 + i,
        "status": "online",
        "labels": [{ "name": "self-hosted" }, { "name": "fraktor-pr" }]
      }));
    }
    json!({ "total_count": list.len(), "runners": list })
  }

  #[test]
  fn patcher_preserves_every_unrelated_ruleset_field() {
    let original = sample_ruleset(2, 2, "active");
    let patched = build_ruleset_put_payload(&original, 3).unwrap();
    verify_unrelated_fields_preserved(&original, &patched, 3).unwrap();
    assert_eq!(patched["name"], original["name"]);
    assert_eq!(patched["target"], original["target"]);
    assert_eq!(patched["enforcement"], original["enforcement"]);
    assert_eq!(patched["conditions"], original["conditions"]);
    assert_eq!(patched["bypass_actors"], original["bypass_actors"]);
    assert_eq!(patched["rules"][0], original["rules"][0]);
    let params = &patched["rules"][1]["parameters"];
    assert_eq!(params["max_entries_to_build"], json!(3));
    assert_eq!(params["max_entries_to_merge"], json!(3));
    assert_eq!(params["merge_method"], json!("SQUASH"));
    assert_eq!(params["min_entries_to_merge"], json!(1));
    assert_eq!(params["min_entries_to_merge_wait_minutes"], json!(1));
    assert_eq!(params["grouping_strategy"], json!("ALLGREEN"));
    assert_eq!(params["check_response_timeout_minutes"], json!(90));
    assert!(patched.get("node_id").is_none());
    assert!(patched.get("_links").is_none());
  }

  #[test]
  fn verify_catches_unrelated_field_mutation() {
    let original = sample_ruleset(2, 2, "active");
    let mut mutated = build_ruleset_put_payload(&original, 3).unwrap();
    mutated["rules"][1]["parameters"]["merge_method"] = json!("MERGE");
    let err = verify_unrelated_fields_preserved(&original, &mutated, 3).unwrap_err();
    assert!(err.contains("merge_method"), "unexpected error: {err}");

    let mut mutated_cond = build_ruleset_put_payload(&original, 3).unwrap();
    mutated_cond["conditions"]["ref_name"]["include"] = json!(["refs/heads/other"]);
    let err = verify_unrelated_fields_preserved(&original, &mutated_cond, 3).unwrap_err();
    assert!(err.contains("conditions"), "unexpected error: {err}");
  }

  #[test]
  fn inspect_ruleset_fails_closed_on_inactive_missing_or_mismatched() {
    assert!(inspect_ruleset(&sample_ruleset(2, 2, "disabled")).unwrap_err().contains("active"));
    assert!(inspect_ruleset(&sample_ruleset(2, 3, "active")).unwrap_err().contains("!="));
    let mut no_mq = sample_ruleset(2, 2, "active");
    no_mq["rules"] = json!([{ "type": "non_fast_forward" }]);
    assert!(inspect_ruleset(&no_mq).unwrap_err().contains("unique merge_queue"));
    let mut dup_mq = sample_ruleset(2, 2, "active");
    let mq = dup_mq["rules"][1].clone();
    dup_mq["rules"].as_array_mut().unwrap().push(mq);
    assert!(inspect_ruleset(&dup_mq).unwrap_err().contains("unique merge_queue"));
  }

  #[test]
  fn count_online_runners_filters_and_rejects_truncation() {
    assert_eq!(count_online_runners(&sample_runners(4, 2, 10), "fraktor-mq").unwrap(), 4);
    let truncated = json!({
      "total_count": 101,
      "runners": [{ "id": 1, "status": "online", "labels": [{ "name": "fraktor-mq" }] }]
    });
    assert!(count_online_runners(&truncated, "fraktor-mq").unwrap_err().contains("pagination overflow"));
    let malformed = json!({ "total_count": 1, "runners": [{ "status": "online" }] });
    assert!(count_online_runners(&malformed, "fraktor-mq").unwrap_err().contains("labels"));
  }

  #[test]
  fn shadow_mode_never_writes_ruleset_or_streak() {
    let dir = tempdir().unwrap();
    let runners_path = dir.path().join("runners.json");
    let ruleset_path = dir.path().join("ruleset.json");
    let out_ruleset = dir.path().join("out_ruleset.json");
    let out_streak = dir.path().join("out_streak.txt");
    fs::write(&runners_path, serde_json::to_vec(&sample_runners(2, 0, 0)).unwrap()).unwrap();
    fs::write(&ruleset_path, serde_json::to_vec(&sample_ruleset(4, 4, "active")).unwrap()).unwrap();

    let args: Vec<String> = [
      "--mode",
      "shadow",
      "--runners-file",
      runners_path.to_str().unwrap(),
      "--ruleset-file",
      ruleset_path.to_str().unwrap(),
      "--out-ruleset-file",
      out_ruleset.to_str().unwrap(),
      "--out-streak-file",
      out_streak.to_str().unwrap(),
      "--up-streak",
      "2",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    execute(&args).unwrap();
    assert!(!out_ruleset.exists(), "shadow mode must never write ruleset");
    assert!(!out_streak.exists(), "shadow mode must never write streak");
  }

  #[test]
  fn act_mode_scales_down_immediately_and_preserves_unrelated_fields() {
    let dir = tempdir().unwrap();
    let runners_path = dir.path().join("runners.json");
    let ruleset_path = dir.path().join("ruleset.json");
    let out_ruleset = dir.path().join("out_ruleset.json");
    let out_streak = dir.path().join("out_streak.txt");
    let original = sample_ruleset(4, 4, "active");
    fs::write(&runners_path, serde_json::to_vec(&sample_runners(2, 0, 5)).unwrap()).unwrap();
    fs::write(&ruleset_path, serde_json::to_vec(&original).unwrap()).unwrap();

    let args: Vec<String> = [
      "--mode",
      "act",
      "--runners-file",
      runners_path.to_str().unwrap(),
      "--ruleset-file",
      ruleset_path.to_str().unwrap(),
      "--out-ruleset-file",
      out_ruleset.to_str().unwrap(),
      "--out-streak-file",
      out_streak.to_str().unwrap(),
      "--up-streak",
      "2",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    execute(&args).unwrap();
    let written: Value = serde_json::from_str(&fs::read_to_string(&out_ruleset).unwrap()).unwrap();
    verify_unrelated_fields_preserved(&original, &written, 1).unwrap();
    assert_eq!(fs::read_to_string(&out_streak).unwrap().trim(), "0");
  }
}
