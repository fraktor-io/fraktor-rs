// SPDX-License-Identifier: Apache-2.0
//! Real-path `quint-connect` replay of `tools/xtask/specs/mq_concurrency.qnt` (#2104, #2118, #2176).
//!
//! Each Quint ITF state is replayed through `mq_concurrency_domain::evaluate_with_schedule` and
//! through the real `xtask mq-concurrency` CLI against realistic GitHub runners and Merge Queue
//! ruleset payloads (across scheduled ticks and non-scheduled `workflow_run`/`workflow_dispatch`
//! events). Negative-control mutants assert the exact diverging step, action, field, and
//! expected/actual values.
use std::{
  cell::RefCell,
  fs,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  sync::OnceLock,
};

use mq_concurrency_domain::{can_advance_scale_up, evaluate_with_schedule, Action, PolicyConfig};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tempfile::tempdir;

fn spec_path() -> String {
  let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
  let direct = manifest_dir.join("specs/mq_concurrency.qnt");
  if direct.is_file() {
    direct.to_string_lossy().into_owned()
  } else {
    manifest_dir.join("../specs/mq_concurrency.qnt").to_string_lossy().into_owned()
  }
}

#[derive(Clone, Copy)]
struct CaseInput {
  online_runners:     u32,
  slots_per_entry:    u32,
  min_concurrency:    u32,
  max_concurrency:    u32,
  scale_up_threshold: u32,
  current:            u32,
  up_streak:          u32,
  mode:               &'static str,
  event_name:         &'static str,
  elapsed_secs:       u32,
  cooldown_secs:      u32,
}

const fn mk(
  online_runners: u32,
  current: u32,
  up_streak: u32,
  mode: &'static str,
  event_name: &'static str,
  elapsed_secs: u32,
) -> CaseInput {
  CaseInput {
    online_runners,
    slots_per_entry: 2,
    min_concurrency: 2,
    max_concurrency: 4,
    scale_up_threshold: 3,
    current,
    up_streak,
    mode,
    event_name,
    elapsed_secs,
    cooldown_secs: 240,
  }
}

const CASES: [CaseInput; 16] = [
  mk(4, 2, 0, "act", "schedule", 0),
  mk(8, 2, 0, "act", "schedule", 0),
  mk(8, 2, 1, "act", "schedule", 0),
  mk(8, 2, 2, "act", "schedule", 0),
  mk(8, 3, 0, "act", "schedule", 0),
  mk(4, 3, 2, "act", "schedule", 0),
  mk(0, 4, 1, "act", "schedule", 0),
  mk(2, 4, 0, "shadow", "schedule", 0),
  mk(8, 2, 2, "shadow", "schedule", 0),
  mk(20, 4, 2, "act", "schedule", 0),
  mk(8, 2, 2, "act", "workflow_run", 30),
  mk(8, 2, 0, "act", "workflow_run", 30),
  mk(2, 3, 2, "act", "workflow_run", 30),
  mk(8, 2, 2, "act", "workflow_dispatch", 30),
  mk(3, 2, 0, "act", "workflow_run", 30),
  mk(4, 1, 2, "act", "workflow_run", 240),
];

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StepInputView {
  online_runners:     u32,
  slots_per_entry:    u32,
  min_concurrency:    u32,
  max_concurrency:    u32,
  scale_up_threshold: u32,
  current:            u32,
  up_streak:          u32,
  mode:               String,
  event_name:         String,
  elapsed_secs:       u32,
  cooldown_secs:      u32,
}

impl From<CaseInput> for StepInputView {
  fn from(c: CaseInput) -> Self {
    Self {
      online_runners:     c.online_runners,
      slots_per_entry:    c.slots_per_entry,
      min_concurrency:    c.min_concurrency,
      max_concurrency:    c.max_concurrency,
      scale_up_threshold: c.scale_up_threshold,
      current:            c.current,
      up_streak:          c.up_streak,
      mode:               c.mode.into(),
      event_name:         c.event_name.into(),
      elapsed_secs:       c.elapsed_secs,
      cooldown_secs:      c.cooldown_secs,
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct VerdictView {
  desired:             u32,
  decision:            String,
  target:              u32,
  next_up_streak:      u32,
  mutates_ruleset:     bool,
  preserves_unrelated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct StateView {
  index:   usize,
  current: StepInputView,
  result:  VerdictView,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  DelayedScaleDown,
  PrematureScaleUp,
  MutatesUnrelatedFields,
  ShadowMutatesRuleset,
  UnclampedDesired,
  ZeroRunnersUnclamped,
  ScaleUpJumpsToDesired,
  SteadyIncrementsStreak,
  NonScheduledScalesUp,
  NonScheduledIncrementsStreak,
  NonScheduledSkipsScaleDown,
}

struct Observation {
  action: String,
  state:  StateView,
}

struct Replay {
  index:        usize,
  mutant:       Option<Mutant>,
  observations: Rc<RefCell<Vec<Observation>>>,
}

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

struct CliInput<'a> {
  cfg:           PolicyConfig,
  online:        u32,
  current:       u32,
  up_streak:     u32,
  mode:          &'a str,
  event_name:    &'a str,
  elapsed_secs:  u32,
  cooldown_secs: u32,
}

fn observe_cli(input: CliInput<'_>) -> VerdictView {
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
  VerdictView {
    desired: report["desired"].as_u64().unwrap() as u32,
    decision,
    target,
    next_up_streak,
    mutates_ruleset: mutates,
    preserves_unrelated,
  }
}

fn apply_mutant(mutant: Mutant, input: CaseInput, verdict: &mut VerdictView) {
  let is_scheduled = input.event_name == "schedule";
  let allow_scale_up = can_advance_scale_up(is_scheduled, input.elapsed_secs, input.cooldown_secs);
  let raw_desired = input.online_runners / input.slots_per_entry;
  match mutant {
    | Mutant::DelayedScaleDown => {
      if verdict.desired < input.current {
        verdict.decision = "hold_for_scale_up".into();
        verdict.target = input.current;
        verdict.next_up_streak = input.up_streak + 1;
        verdict.mutates_ruleset = false;
      }
    },
    | Mutant::PrematureScaleUp => {
      if allow_scale_up && verdict.desired > input.current {
        verdict.decision = "scale_up".into();
        verdict.target = input.current + 1;
        verdict.next_up_streak = 0;
        verdict.mutates_ruleset = input.mode == "act";
      }
    },
    | Mutant::MutatesUnrelatedFields => {
      if verdict.mutates_ruleset {
        verdict.preserves_unrelated = false;
      }
    },
    | Mutant::ShadowMutatesRuleset => {
      if input.mode == "shadow" && matches!(verdict.decision.as_str(), "scale_down" | "scale_up") {
        verdict.mutates_ruleset = true;
      }
    },
    | Mutant::UnclampedDesired => {
      if raw_desired > input.max_concurrency {
        verdict.desired = raw_desired;
      }
    },
    | Mutant::ZeroRunnersUnclamped => {
      if raw_desired < input.min_concurrency {
        verdict.desired = raw_desired;
      }
    },
    | Mutant::ScaleUpJumpsToDesired => {
      if verdict.decision == "scale_up" {
        verdict.target = verdict.desired;
      }
    },
    | Mutant::SteadyIncrementsStreak => {
      if verdict.decision == "noop" {
        verdict.next_up_streak = input.up_streak + 1;
      }
    },
    | Mutant::NonScheduledScalesUp => {
      if !allow_scale_up && verdict.desired > input.current && input.up_streak + 1 >= input.scale_up_threshold {
        verdict.decision = "scale_up".into();
        verdict.target = input.current + 1;
        verdict.next_up_streak = 0;
        verdict.mutates_ruleset = input.mode == "act";
      }
    },
    | Mutant::NonScheduledIncrementsStreak => {
      if !allow_scale_up && verdict.desired > input.current {
        verdict.next_up_streak = input.up_streak + 1;
      }
    },
    | Mutant::NonScheduledSkipsScaleDown => {
      if !allow_scale_up && verdict.desired < input.current {
        verdict.decision = "hold_for_scale_up".into();
        verdict.target = input.current;
        verdict.next_up_streak = input.up_streak;
        verdict.mutates_ruleset = false;
      }
    },
  }
}

impl State<Replay> for StateView {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().expect("at least one observation").state.clone())
  }
}

impl Driver for Replay {
  type State = StateView;

  fn step(&mut self, step: &Step) -> Result<()> {
    let index = match step.action_taken.as_str() {
      | "init" => 0,
      | "step" => (self.index + 1) % CASES.len(),
      | other => panic!("unexpected mq_concurrency action `{other}`"),
    };
    self.index = index;
    let input = CASES[index];
    let cfg = PolicyConfig {
      slots_per_entry:    input.slots_per_entry,
      min_concurrency:    input.min_concurrency,
      max_concurrency:    input.max_concurrency,
      scale_up_threshold: input.scale_up_threshold,
    };
    let is_scheduled = input.event_name == "schedule";
    let domain = evaluate_with_schedule(
      cfg,
      input.online_runners,
      input.current,
      input.up_streak,
      is_scheduled,
      input.elapsed_secs,
      input.cooldown_secs,
    )
    .expect("valid config in mq_concurrency case");
    let mut verdict = observe_cli(CliInput {
      cfg,
      online: input.online_runners,
      current: input.current,
      up_streak: input.up_streak,
      mode: input.mode,
      event_name: input.event_name,
      elapsed_secs: input.elapsed_secs,
      cooldown_secs: input.cooldown_secs,
    });
    assert_eq!(verdict.desired, domain.desired, "step {index}: CLI desired must match domain");
    assert_eq!(verdict.decision, action_label(domain.action), "step {index}: CLI decision must match domain");
    assert_eq!(verdict.target, domain.action.target().unwrap_or(input.current), "step {index}: CLI target must match domain");
    assert_eq!(verdict.next_up_streak, domain.next_up_streak, "step {index}: CLI next_up_streak must match domain");
    assert_eq!(
      verdict.mutates_ruleset,
      input.mode == "act" && domain.action.mutates_ruleset(),
      "step {index}: CLI mutates_ruleset must match domain"
    );
    if let Some(mutant) = self.mutant {
      apply_mutant(mutant, input, &mut verdict);
    }
    let state = StateView { index, current: input.into(), result: verdict };
    self.observations.borrow_mut().push(Observation { action: step.action_taken.clone(), state });
    Ok(())
  }
}

fn replay(mutant: Option<Mutant>) -> (Result<()>, Rc<RefCell<Vec<Observation>>>) {
  let driver = Replay { index: 0, mutant, observations: Rc::default() };
  let observations = Rc::clone(&driver.observations);
  let result = run_test(driver, Config {
    test_name:  format!("mq_concurrency {mutant:?}"),
    gen_config: RunConfig {
      spec:        spec_path(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(CASES.len() - 1),
      seed:        "0x2176".into(),
    },
  });
  (result, observations)
}

fn assert_mutant_diverges(
  mutant: Mutant,
  expected_step: usize,
  expected_action: &str,
  check_verdict: impl FnOnce(&VerdictView),
) {
  let (result, observations) = replay(Some(mutant));
  let err = result.expect_err(&format!("{mutant:?} must diverge at step {expected_step} ({expected_action})"));
  assert!(
    err.to_string().contains("State invariant failed"),
    "{mutant:?} must fail with State invariant failed at step {expected_step} ({expected_action}): {err:#}"
  );
  let observations = observations.borrow();
  assert_eq!(
    observations.len(),
    expected_step + 1,
    "{mutant:?} first divergence must occur at step {expected_step} ({expected_action})"
  );
  let last = observations.last().unwrap();
  assert_eq!(last.action, expected_action, "{mutant:?} diverging action");
  assert_eq!(last.state.index, expected_step, "{mutant:?} diverging step index");
  check_verdict(&last.state.result);
}

#[test]
fn replays_mq_concurrency_trace() {
  let (result, observations) = replay(None);
  result.unwrap();
  let observations = observations.borrow();
  assert_eq!(observations.len(), CASES.len(), "all 16 mq_concurrency cases must be replayed");
  assert_eq!(observations.last().unwrap().state.index, CASES.len() - 1);
}

#[test]
fn delayed_scale_down_diverges() {
  assert_mutant_diverges(Mutant::DelayedScaleDown, 5, "step", |v| {
    assert_eq!(v.decision, "hold_for_scale_up", "step 5 delayed scale-down must report hold_for_scale_up instead of scale_down");
  });
}

#[test]
fn premature_scale_up_diverges() {
  assert_mutant_diverges(Mutant::PrematureScaleUp, 1, "step", |v| {
    assert_eq!(v.decision, "scale_up", "step 1 premature scale-up must report scale_up instead of hold_for_scale_up");
  });
}

#[test]
fn mutates_unrelated_fields_diverges() {
  assert_mutant_diverges(Mutant::MutatesUnrelatedFields, 3, "step", |v| {
    assert!(!v.preserves_unrelated, "step 3 unrelated field mutation must set preserves_unrelated=false instead of true");
  });
}

#[test]
fn shadow_mutates_ruleset_diverges() {
  assert_mutant_diverges(Mutant::ShadowMutatesRuleset, 7, "step", |v| {
    assert!(v.mutates_ruleset, "step 7 shadow mutation must set mutates_ruleset=true instead of false");
  });
}

#[test]
fn unclamped_desired_diverges() {
  assert_mutant_diverges(Mutant::UnclampedDesired, 9, "step", |v| {
    assert_eq!(v.desired, 10, "step 9 unclamped desired must report 10 instead of 4");
  });
}

#[test]
fn zero_runners_unclamped_diverges() {
  assert_mutant_diverges(Mutant::ZeroRunnersUnclamped, 6, "step", |v| {
    assert_eq!(v.desired, 0, "step 6 zero-runner unclamped desired must report 0 instead of 2");
  });
}

#[test]
fn scale_up_jumps_to_desired_diverges() {
  assert_mutant_diverges(Mutant::ScaleUpJumpsToDesired, 3, "step", |v| {
    assert_eq!(v.target, 4, "step 3 scale-up jump must report target=4 instead of 3");
  });
}

#[test]
fn steady_increments_streak_diverges() {
  assert_mutant_diverges(Mutant::SteadyIncrementsStreak, 0, "init", |v| {
    assert_eq!(v.next_up_streak, 1, "step 0 init steady streak increment must report next_up_streak=1 instead of 0");
  });
}

#[test]
fn non_scheduled_scales_up_diverges() {
  assert_mutant_diverges(Mutant::NonScheduledScalesUp, 10, "step", |v| {
    assert_eq!(v.decision, "scale_up", "step 10 non-scheduled scale-up must report scale_up instead of hold_for_scale_up");
  });
}

#[test]
fn non_scheduled_increments_streak_diverges() {
  assert_mutant_diverges(Mutant::NonScheduledIncrementsStreak, 10, "step", |v| {
    assert_eq!(v.next_up_streak, 3, "step 10 non-scheduled streak increment must report next_up_streak=3 instead of 2");
  });
}

#[test]
fn non_scheduled_skips_scale_down_diverges() {
  assert_mutant_diverges(Mutant::NonScheduledSkipsScaleDown, 12, "step", |v| {
    assert_eq!(v.decision, "hold_for_scale_up", "step 12 non-scheduled skipped scale-down must report hold_for_scale_up instead of scale_down");
  });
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
