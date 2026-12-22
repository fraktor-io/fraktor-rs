// SPDX-License-Identifier: Apache-2.0
//! Real-path replay of `tools/xtask/specs/mq_concurrency.qnt` (#2104, #2118).
//!
//! Each trace state is replayed through `mq_concurrency_domain::evaluate_with_schedule` and through
//! the real `xtask mq-concurrency` CLI against realistic GitHub runners and Merge Queue ruleset
//! payloads (across scheduled ticks and non-scheduled `workflow_run`/`workflow_dispatch` events).
//! Negative-control mutants assert the exact diverging step, action, field, and expected/actual
//! values (delayed scale-down, premature scale-up, mutating unrelated ruleset fields, shadow
//! mode mutating the ruleset, and non-scheduled event bursts scaling up, advancing streak, or
//! skipping immediate scale-down).
use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use mq_concurrency_domain::{evaluate_with_schedule, Action, PolicyConfig};
use serde_json::{json, Value};
use tempfile::tempdir;

fn xtask() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_xtask") {
      return PathBuf::from(path);
    }
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("built xtask CLI")
  })
}

fn action_label(action: Action) -> &'static str {
  match action {
    | Action::ScaleDown { .. } => "scale_down",
    | Action::ScaleUp { .. } => "scale_up",
    | Action::HoldForScaleUp { .. } => "hold_for_scale_up",
    | Action::NoOp => "noop",
  }
}

fn runners_fixture(online_mq: u32) -> Value {
  let mut list = Vec::new();
  for i in 0..online_mq {
    list.push(json!({
      "id": 1000 + i,
      "name": format!("fraktor-mq-{i}"),
      "status": "online",
      "labels": [{ "name": "self-hosted" }, { "name": "linux" }, { "name": "fraktor-mq" }]
    }));
  }
  // Distractors: offline fraktor-mq runner and online fraktor-pr runner must not be counted.
  list.push(json!({
    "id": 9001,
    "name": "fraktor-mq-offline",
    "status": "offline",
    "labels": [{ "name": "self-hosted" }, { "name": "fraktor-mq" }]
  }));
  list.push(json!({
    "id": 9002,
    "name": "fraktor-pr-online",
    "status": "online",
    "labels": [{ "name": "self-hosted" }, { "name": "fraktor-pr" }]
  }));
  json!({ "total_count": list.len(), "runners": list })
}

fn ruleset_fixture(current: u32) -> Value {
  json!({
    "id": 29422058,
    "name": "main merge queue",
    "target": "branch",
    "source_type": "Repository",
    "source": "fraktor-io/fraktor-rs",
    "enforcement": "active",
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
          "max_entries_to_build": current,
          "min_entries_to_merge": 1,
          "max_entries_to_merge": current,
          "min_entries_to_merge_wait_minutes": 1,
          "grouping_strategy": "ALLGREEN",
          "check_response_timeout_minutes": 90
        }
      }
    ],
    "node_id": "RRS_mbt",
    "_links": { "self": { "href": "https://api.github.com/repos/fraktor-io/fraktor-rs/rulesets/29422058" } }
  })
}

fn patched_preserves_unrelated(original: &Value, patched: &Value, target: u32) -> bool {
  let top_same = ["name", "target", "enforcement", "conditions", "bypass_actors"]
    .iter()
    .all(|k| patched.get(*k) == original.get(*k));
  if !top_same {
    return false;
  }
  let (Some(o_rules), Some(p_rules)) = (original["rules"].as_array(), patched["rules"].as_array()) else {
    return false;
  };
  if o_rules.len() != p_rules.len() || o_rules[0] != p_rules[0] {
    return false;
  }
  let (Some(o_params), Some(p_params)) = (o_rules[1]["parameters"].as_object(), p_rules[1]["parameters"].as_object())
  else {
    return false;
  };
  o_rules[1]["type"] == p_rules[1]["type"]
    && o_params.len() == p_params.len()
    && o_params.iter().all(|(k, v)| match k.as_str() {
      | "max_entries_to_build" | "max_entries_to_merge" => p_params.get(k) == Some(&json!(target)),
      | _ => p_params.get(k) == Some(v),
    })
}

struct CliObservation {
  desired: u32,
  decision: String,
  target: u32,
  next_up_streak: u32,
  mutates_ruleset: bool,
  preserves_unrelated: bool,
}

struct CliInput<'a> {
  cfg: PolicyConfig,
  online: u32,
  current: u32,
  up_streak: u32,
  mode: &'a str,
  event_name: &'a str,
  elapsed_secs: u32,
  cooldown_secs: u32,
}

fn observe_cli(input: CliInput<'_>) -> CliObservation {
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  let out_ruleset = dir.path().join("patched_ruleset.json");
  let out_streak = dir.path().join("next_streak.txt");
  let original_ruleset = ruleset_fixture(input.current);
  fs::write(&runners_path, serde_json::to_vec(&runners_fixture(input.online)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&original_ruleset).unwrap()).unwrap();

  let output = Command::new(xtask())
    .args([
      "mq-concurrency",
      "--mode",
      input.mode,
      "--event-name",
      input.event_name,
      "--slots-per-entry",
      &input.cfg.slots_per_entry.to_string(),
      "--min-concurrency",
      &input.cfg.min_concurrency.to_string(),
      "--max-concurrency",
      &input.cfg.max_concurrency.to_string(),
      "--scale-up-threshold",
      &input.cfg.scale_up_threshold.to_string(),
      "--scale-up-cooldown-secs",
      &input.cooldown_secs.to_string(),
      "--up-streak",
      &input.up_streak.to_string(),
      "--streak-age-secs",
      &input.elapsed_secs.to_string(),
      "--runners-file",
      runners_path.to_str().unwrap(),
      "--ruleset-file",
      ruleset_path.to_str().unwrap(),
      "--out-ruleset-file",
      out_ruleset.to_str().unwrap(),
      "--out-streak-file",
      out_streak.to_str().unwrap(),
    ])
    .env_remove("GITHUB_EVENT_NAME")
    .env_remove("GITHUB_STEP_SUMMARY")
    .output()
    .unwrap();
  assert_eq!(output.status.code(), Some(0), "mq-concurrency failed: {}", String::from_utf8_lossy(&output.stderr));
  let report: Value = serde_json::from_slice(&output.stdout).expect("JSON report from mq-concurrency");
  assert_eq!(report["event_name"].as_str(), Some(input.event_name), "reported event_name must match input");
  assert_eq!(
    report["scheduled"].as_bool(),
    Some(input.event_name == "schedule"),
    "only exact schedule event may report scheduled=true"
  );
  let wrote_ruleset = out_ruleset.is_file();
  let mutates = report["mutated_ruleset"].as_bool().unwrap();
  assert_eq!(wrote_ruleset, mutates, "written ruleset file presence must match mutated_ruleset");
  let decision = report["action"].as_str().unwrap().to_owned();
  let next_up_streak = report["next_up_streak"].as_u64().unwrap() as u32;
  let expected_streak_write =
    input.mode == "act" && (next_up_streak != input.up_streak || decision == "scale_up");
  assert_eq!(
    out_streak.is_file(),
    expected_streak_write,
    "streak file write must occur iff mode==act and either next_up_streak changed or action==scale_up"
  );
  let target = report["target"].as_u64().unwrap() as u32;
  let preserves_unrelated = if wrote_ruleset {
    let patched: Value = serde_json::from_str(&fs::read_to_string(&out_ruleset).unwrap()).unwrap();
    patched_preserves_unrelated(&original_ruleset, &patched, target)
  } else {
    true
  };
  CliObservation {
    desired: report["desired"].as_u64().unwrap() as u32,
    decision,
    target,
    next_up_streak,
    mutates_ruleset: mutates,
    preserves_unrelated,
  }
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step: usize,
  action: String,
  field: String,
  expected: String,
  actual: String,
}

fn check_field(
  step: usize,
  action: &str,
  field: &str,
  expected: impl ToString,
  actual: impl ToString,
) -> Result<(), Divergence> {
  let e = expected.to_string();
  let a = actual.to_string();
  if e != a {
    return Err(Divergence { step, action: action.into(), field: field.into(), expected: e, actual: a });
  }
  Ok(())
}

fn replay(trace: &str) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(trace).expect("expected a Quint mq_concurrency trace");
  let states = trace["verdictsTest"].as_array().unwrap();
  for (step, state) in states.iter().enumerate() {
    let action = state["action"].as_str().unwrap();
    let input = &state["current"];
    let expected = &state["result"];

    let cfg = PolicyConfig {
      slots_per_entry: input["slotsPerEntry"].as_u64().unwrap() as u32,
      min_concurrency: input["minConcurrency"].as_u64().unwrap() as u32,
      max_concurrency: input["maxConcurrency"].as_u64().unwrap() as u32,
      scale_up_threshold: input["scaleUpThreshold"].as_u64().unwrap() as u32,
    };
    let online = input["onlineRunners"].as_u64().unwrap() as u32;
    let current = input["current"].as_u64().unwrap() as u32;
    let up_streak = input["upStreak"].as_u64().unwrap() as u32;
    let mode = input["mode"].as_str().unwrap();
    let event_name = input["eventName"].as_str().unwrap();
    let elapsed_secs = input["elapsedSecs"].as_u64().unwrap() as u32;
    let cooldown_secs = input["cooldownSecs"].as_u64().unwrap() as u32;
    let is_scheduled = event_name == "schedule";

    let domain = evaluate_with_schedule(cfg, online, current, up_streak, is_scheduled, elapsed_secs, cooldown_secs)
      .expect("valid config in trace");
    let domain_decision = action_label(domain.action);
    let domain_target = domain.action.target().unwrap_or(current);
    let domain_mutates = mode == "act" && domain.action.mutates_ruleset();

    check_field(step, action, "desired", expected["desired"].as_u64().unwrap(), domain.desired)?;
    check_field(step, action, "decision", expected["decision"].as_str().unwrap(), domain_decision)?;
    check_field(step, action, "target", expected["target"].as_u64().unwrap(), domain_target)?;
    check_field(step, action, "nextUpStreak", expected["nextUpStreak"].as_u64().unwrap(), domain.next_up_streak)?;
    check_field(step, action, "mutatesRuleset", expected["mutatesRuleset"].as_bool().unwrap(), domain_mutates)?;

    let cli = observe_cli(CliInput { cfg, online, current, up_streak, mode, event_name, elapsed_secs, cooldown_secs });
    check_field(step, action, "cli.desired", expected["desired"].as_u64().unwrap(), cli.desired)?;
    check_field(step, action, "cli.decision", expected["decision"].as_str().unwrap(), &cli.decision)?;
    check_field(step, action, "cli.target", expected["target"].as_u64().unwrap(), cli.target)?;
    check_field(step, action, "cli.nextUpStreak", expected["nextUpStreak"].as_u64().unwrap(), cli.next_up_streak)?;
    check_field(
      step,
      action,
      "cli.mutatesRuleset",
      expected["mutatesRuleset"].as_bool().unwrap(),
      cli.mutates_ruleset,
    )?;
    check_field(
      step,
      action,
      "cli.preservesUnrelated",
      expected["preservesUnrelated"].as_bool().unwrap(),
      cli.preserves_unrelated,
    )?;
  }
  Ok(())
}

#[test]
fn replays_mq_concurrency_trace() {
  assert_eq!(replay(include_str!("data/mq_concurrency_traces.json")), Ok(()));
}

#[test]
fn delayed_scale_down_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_delayed_scale_down_traces.json")),
    Err(Divergence {
      step: 5,
      action: "step".into(),
      field: "decision".into(),
      expected: "hold_for_scale_up".into(),
      actual: "scale_down".into(),
    })
  );
}

#[test]
fn premature_scale_up_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_premature_scale_up_traces.json")),
    Err(Divergence {
      step: 1,
      action: "step".into(),
      field: "decision".into(),
      expected: "scale_up".into(),
      actual: "hold_for_scale_up".into(),
    })
  );
}

#[test]
fn mutates_unrelated_fields_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_mutates_unrelated_fields_traces.json")),
    Err(Divergence {
      step: 3,
      action: "step".into(),
      field: "cli.preservesUnrelated".into(),
      expected: "false".into(),
      actual: "true".into(),
    })
  );
}

#[test]
fn shadow_mutates_ruleset_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_shadow_mutates_ruleset_traces.json")),
    Err(Divergence {
      step: 7,
      action: "step".into(),
      field: "mutatesRuleset".into(),
      expected: "true".into(),
      actual: "false".into(),
    })
  );
}

#[test]
fn unclamped_desired_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_unclamped_desired_traces.json")),
    Err(Divergence {
      step: 9,
      action: "step".into(),
      field: "desired".into(),
      expected: "10".into(),
      actual: "4".into(),
    })
  );
}

#[test]
fn zero_runners_unclamped_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_zero_runners_unclamped_traces.json")),
    Err(Divergence {
      step: 6,
      action: "step".into(),
      field: "desired".into(),
      expected: "0".into(),
      actual: "2".into(),
    })
  );
}

#[test]
fn scale_up_jumps_to_desired_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_scale_up_jumps_to_desired_traces.json")),
    Err(Divergence {
      step: 3,
      action: "step".into(),
      field: "target".into(),
      expected: "4".into(),
      actual: "3".into(),
    })
  );
}

#[test]
fn steady_increments_streak_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_steady_increments_streak_traces.json")),
    Err(Divergence {
      step: 0,
      action: "init".into(),
      field: "nextUpStreak".into(),
      expected: "1".into(),
      actual: "0".into(),
    })
  );
}

#[test]
fn non_scheduled_scales_up_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_non_scheduled_scales_up_traces.json")),
    Err(Divergence {
      step: 10,
      action: "step".into(),
      field: "decision".into(),
      expected: "scale_up".into(),
      actual: "hold_for_scale_up".into(),
    })
  );
}

#[test]
fn non_scheduled_increments_streak_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_non_scheduled_increments_streak_traces.json")),
    Err(Divergence {
      step: 10,
      action: "step".into(),
      field: "nextUpStreak".into(),
      expected: "3".into(),
      actual: "2".into(),
    })
  );
}

#[test]
fn non_scheduled_skips_scale_down_diverges() {
  assert_eq!(
    replay(include_str!("data/mq_concurrency_non_scheduled_skips_scale_down_traces.json")),
    Err(Divergence {
      step: 12,
      action: "step".into(),
      field: "decision".into(),
      expected: "hold_for_scale_up".into(),
      actual: "scale_down".into(),
    })
  );
}

#[test]
fn scale_up_threshold_one_writes_streak_for_cooldown_refresh() {
  let cfg = PolicyConfig { slots_per_entry: 2, min_concurrency: 2, max_concurrency: 4, scale_up_threshold: 1 };
  let obs = observe_cli(CliInput {
    cfg,
    online: 8,
    current: 2,
    up_streak: 0,
    mode: "act",
    event_name: "workflow_run",
    elapsed_secs: 240,
    cooldown_secs: 240,
  });
  assert_eq!(obs.decision, "scale_up");
  assert_eq!(obs.target, 3);
  assert_eq!(obs.next_up_streak, 0);
  assert!(obs.mutates_ruleset);
  assert!(obs.preserves_unrelated);

  let held = observe_cli(CliInput {
    cfg,
    online: 8,
    current: 3,
    up_streak: 0,
    mode: "act",
    event_name: "workflow_run",
    elapsed_secs: 5,
    cooldown_secs: 240,
  });
  assert_eq!(held.decision, "hold_for_scale_up");
  assert_eq!(held.target, 3);
  assert_eq!(held.next_up_streak, 0);
  assert!(!held.mutates_ruleset);
}
