// SPDX-License-Identifier: Apache-2.0
//! Real-path `quint-connect` replay of `tools/xtask/specs/mq_concurrency.qnt` (#2104, #2118, #2176,
//! #2494).
//!
//! One Quint state is one count of the runners. Each state is replayed through
//! `mq_concurrency_domain::evaluate_cycle` (`evaluate_with_schedule` in shadow mode) and through the real `xtask mq-concurrency` CLI against realistic GitHub runners and Merge Queue
//! ruleset payloads (across scheduled ticks and non-scheduled `workflow_run`/`workflow_dispatch`
//! events). The CLI reads the counts of the cycle so far from a recording. Where the model asks for
//! another count, the CLI must ask for one too and must write nothing. Negative-control mutants assert the exact diverging step, action, field, and
//! expected/actual values.
use std::{
  cell::RefCell,
  fs,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  sync::OnceLock,
};

use mq_concurrency_domain::{
  can_advance_scale_up, compute_desired, evaluate_cycle, evaluate_with_schedule, Action, Cycle, PolicyConfig, RunnerCount,
  RECOUNT_INTERVAL_SECS, RECOUNT_LIMIT_SECS, RECOUNT_WINDOW_SECS,
};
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
struct Recount {
  online:       u32,
  elapsed_secs: u32,
  ended_secs:   u32,
  ok:           bool,
}

impl Recount {
  /// Whether the answer counts: it was read, and it started before the limit and ended by it.
  const fn usable(&self) -> bool {
    self.ok && self.elapsed_secs < RECOUNT_LIMIT_SECS && self.ended_secs <= RECOUNT_LIMIT_SECS
  }
}

const fn slow_at(elapsed_secs: u32, ended_secs: u32, online: u32) -> Recount {
  Recount { online, elapsed_secs, ended_secs, ok: true }
}

const fn at(elapsed_secs: u32, online: u32) -> Recount {
  slow_at(elapsed_secs, elapsed_secs, online)
}

const fn failed_at(elapsed_secs: u32) -> Recount {
  Recount { online: 0, elapsed_secs, ended_secs: elapsed_secs, ok: false }
}

const FIVE_UNTIL_WINDOW: &[Recount] = &[
  at(15, 5),
  at(30, 5),
  at(45, 5),
  at(60, 5),
  at(75, 5),
  at(90, 5),
  at(105, 5),
  at(120, 5),
  at(135, 5),
  at(150, 5),
  at(165, 5),
  at(180, 5),
];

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
  recounts:           &'static [Recount],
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
    recounts: &[],
  }
}

const fn recounting(first: CaseInput, recounts: &'static [Recount]) -> CaseInput {
  CaseInput { recounts, ..first }
}

const CASES: [CaseInput; 27] = [
  mk(4, 2, 0, "act", "schedule", 0),
  mk(8, 2, 0, "act", "schedule", 0),
  mk(8, 2, 1, "act", "schedule", 0),
  mk(8, 2, 2, "act", "schedule", 0),
  mk(8, 3, 0, "act", "schedule", 0),
  recounting(mk(5, 3, 2, "act", "schedule", 0), FIVE_UNTIL_WINDOW),
  recounting(mk(0, 4, 1, "act", "schedule", 0), &[at(90, 0), at(180, 0)]),
  mk(2, 4, 0, "shadow", "schedule", 0),
  mk(8, 2, 2, "shadow", "schedule", 0),
  mk(20, 4, 2, "act", "schedule", 0),
  mk(8, 2, 2, "act", "workflow_run", 30),
  mk(8, 2, 0, "act", "workflow_run", 30),
  recounting(mk(2, 3, 2, "act", "workflow_run", 30), &[at(60, 2), at(120, 2), at(195, 2)]),
  mk(8, 2, 2, "act", "workflow_dispatch", 30),
  mk(3, 2, 0, "act", "workflow_run", 30),
  mk(4, 1, 2, "act", "workflow_run", 240),
  recounting(mk(5, 3, 0, "act", "workflow_run", 30), &[at(15, 6)]),
  recounting(mk(5, 3, 0, "act", "workflow_run", 30), &[at(90, 5), at(179, 5), at(194, 6)]),
  recounting(mk(5, 3, 0, "act", "workflow_run", 30), &[at(179, 5), at(194, 5)]),
  recounting(mk(3, 4, 0, "act", "schedule", 0), &[at(90, 6), at(180, 4)]),
  recounting(mk(5, 3, 2, "act", "schedule", 0), &[at(15, 5), at(30, 8)]),
  recounting(mk(5, 3, 2, "act", "schedule", 0), &[at(15, 5), failed_at(30)]),
  recounting(mk(5, 3, 2, "act", "schedule", 0), &[at(90, 5), failed_at(180)]),
  recounting(mk(5, 3, 2, "act", "schedule", 0), &[slow_at(15, 285, 5)]),
  recounting(mk(5, 3, 2, "act", "schedule", 0), &[slow_at(15, 284, 5), slow_at(299, 300, 5)]),
  recounting(mk(5, 3, 2, "act", "schedule", 0), &[slow_at(15, 284, 5), slow_at(299, 301, 5)]),
  recounting(mk(5, 3, 2, "act", "schedule", 0), &[at(90, 5), at(300, 5)]),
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
#[serde(rename_all = "camelCase")]
struct StateView {
  index:       usize,
  current:     StepInputView,
  recounts:    usize,
  peak:        u32,
  enough_once: bool,
  waited_secs: u32,
  ended_secs:  u32,
  read_failed: bool,
  result:      VerdictView,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  LowersOnFirstCount,
  LowersBeforeWindow,
  LowersAlthoughRunnersReturned,
  LastingShortageNotLowered,
  LowersToLatestCount,
  RaisesDuringRecount,
  FailedRecountLowers,
  WaitsPastLimit,
  LateAnswerCounts,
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
  /// Recounts of the current case that this cycle has taken.
  taken:        usize,
  /// Whether the last state asked for another count.
  recounting:   bool,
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
  recounts:      &'a [Recount],
}

/// Runs the CLI. `Err` carries the message of a run that failed because of a recount.
fn observe_cli(input: CliInput<'_>) -> std::result::Result<VerdictView, String> {
  let dir = tempdir().unwrap();
  let runners_path = dir.path().join("runners.json");
  let ruleset_path = dir.path().join("ruleset.json");
  let recounts_path = dir.path().join("recounts.json");
  let out_ruleset = dir.path().join("patched_ruleset.json");
  let out_streak = dir.path().join("next_streak.txt");
  let original_ruleset = ruleset_fixture(input.current);
  fs::write(&runners_path, serde_json::to_vec(&runners_fixture(input.online)).unwrap()).unwrap();
  fs::write(&ruleset_path, serde_json::to_vec(&original_ruleset).unwrap()).unwrap();

  let recording: Vec<Value> = input
    .recounts
    .iter()
    .map(|r| match r.ok {
      | true => {
        json!({ "elapsed_secs": r.elapsed_secs, "ended_secs": r.ended_secs, "runners": runners_fixture(r.online) })
      },
      | false => json!({ "elapsed_secs": r.elapsed_secs }),
    })
    .collect();
  fs::write(&recounts_path, serde_json::to_vec(&recording).unwrap()).unwrap();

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
      "--recounts-file",
      recounts_path.to_str().unwrap(),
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
  let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
  if output.status.code() != Some(0) {
    assert!(!out_ruleset.exists() && !out_streak.exists(), "a failed run must write nothing: {stderr}");
    let stays = format!("so the concurrency stays at {}: ", input.current);
    assert!(stderr.contains(&stays), "mq-concurrency failed outside a recount: {stderr}");
    return Err(stderr);
  }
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
  Ok(VerdictView {
    desired: report["desired"].as_u64().unwrap() as u32,
    decision,
    target,
    next_up_streak,
    mutates_ruleset: mutates,
    preserves_unrelated,
  })
}

/// Counts of the running cycle at one state.
struct Counted {
  counts:      Vec<u32>,
  waited_secs: u32,
  ended_secs:  u32,
  read_failed: bool,
}

fn apply_mutant(mutant: Mutant, input: CaseInput, counted: &Counted, verdict: &mut VerdictView) {
  let recounted = counted.waited_secs > 0;
  let desired_for = |online| {
    compute_desired(online, input.slots_per_entry, input.min_concurrency, input.max_concurrency).unwrap()
  };
  let lower_to = |target: u32, verdict: &mut VerdictView| {
    verdict.decision = "scale_down".into();
    verdict.target = target;
    verdict.next_up_streak = 0;
    verdict.mutates_ruleset = true;
  };
  let is_scheduled = input.event_name == "schedule";
  let allow_scale_up = can_advance_scale_up(is_scheduled, input.elapsed_secs, input.cooldown_secs);
  let raw_desired = input.online_runners / input.slots_per_entry;
  match mutant {
    | Mutant::LowersOnFirstCount => {
      if verdict.decision == "recount" && !recounted {
        lower_to(verdict.desired, verdict);
      }
    },
    | Mutant::LowersBeforeWindow => {
      if verdict.decision == "recount" && recounted && counted.waited_secs < RECOUNT_WINDOW_SECS {
        lower_to(verdict.desired, verdict);
      }
    },
    | Mutant::LowersAlthoughRunnersReturned => {
      if recounted && verdict.decision == "noop" {
        lower_to(desired_for(counted.counts[0]), verdict);
      }
    },
    | Mutant::LastingShortageNotLowered => {
      if recounted && verdict.decision == "scale_down" {
        verdict.decision = "recount".into();
        verdict.target = input.current;
        verdict.next_up_streak = input.up_streak;
        verdict.mutates_ruleset = false;
      }
    },
    | Mutant::LowersToLatestCount => {
      if recounted && verdict.decision == "scale_down" {
        verdict.target = desired_for(*counted.counts.last().unwrap());
      }
    },
    | Mutant::RaisesDuringRecount => {
      if recounted && verdict.decision == "hold_for_scale_up" {
        verdict.decision = "scale_up".into();
        verdict.target = input.current + 1;
        verdict.next_up_streak = 0;
        verdict.mutates_ruleset = true;
      }
    },
    | Mutant::FailedRecountLowers => {
      if verdict.decision == "recount_failed" {
        lower_to(verdict.desired, verdict);
      }
    },
    | Mutant::WaitsPastLimit => {
      if verdict.decision == "recount_failed" && !counted.read_failed && counted.waited_secs < RECOUNT_WINDOW_SECS {
        verdict.decision = "recount".into();
      }
    },
    | Mutant::LateAnswerCounts => {
      if verdict.decision == "recount_failed" && !counted.read_failed && counted.ended_secs > RECOUNT_LIMIT_SECS {
        lower_to(verdict.desired, verdict);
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
      if !allow_scale_up && verdict.decision == "scale_down" {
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
    match step.action_taken.as_str() {
      | "replayInit" => (self.index, self.taken) = (0, 0),
      | "replayStep" if self.recounting => self.taken += 1,
      | "replayStep" => (self.index, self.taken) = ((self.index + 1) % CASES.len(), 0),
      | other => panic!("unexpected mq_concurrency action `{other}`"),
    }
    let index = self.index;
    let input = CASES[index];
    let taken = &input.recounts[..self.taken];
    let last = taken.last();
    let read_failed = last.is_some_and(|r| !r.ok);
    let mut count = RunnerCount::First { online: input.online_runners };
    let mut counts = vec![input.online_runners];
    for r in taken.iter().filter(|r| r.usable()) {
      count = count.recounted(r.online, r.elapsed_secs);
      counts.push(r.online);
    }
    let counted = Counted {
      counts,
      waited_secs: last.map_or(0, |r| r.elapsed_secs),
      ended_secs: last.map_or(0, |r| r.ended_secs),
      read_failed,
    };
    let cfg = PolicyConfig {
      slots_per_entry:    input.slots_per_entry,
      min_concurrency:    input.min_concurrency,
      max_concurrency:    input.max_concurrency,
      scale_up_threshold: input.scale_up_threshold,
    };
    let is_scheduled = input.event_name == "schedule";
    let (current, streak, age, cooldown) =
      (input.current, input.up_streak, input.elapsed_secs, input.cooldown_secs);
    let domain = match input.mode {
      | "act" => evaluate_cycle(cfg, count, current, streak, is_scheduled, age, cooldown),
      | _ => evaluate_with_schedule(cfg, input.online_runners, current, streak, is_scheduled, age, cooldown)
        .map(Cycle::Decided),
    }
    .expect("valid config in mq_concurrency case");
    let cli = observe_cli(CliInput {
      cfg,
      online: input.online_runners,
      current,
      up_streak: streak,
      mode: input.mode,
      event_name: input.event_name,
      elapsed_secs: age,
      cooldown_secs: cooldown,
      recounts: taken,
    });
    self.recounting = false;
    let mut verdict = match (domain, cli) {
      | (Cycle::Decided(decision), Ok(verdict)) => {
        assert_eq!(verdict.desired, decision.desired, "case {index}: CLI desired must match domain");
        assert_eq!(verdict.decision, action_label(decision.action), "case {index}: CLI decision must match domain");
        assert_eq!(
          verdict.target,
          decision.action.target().unwrap_or(current),
          "case {index}: CLI target must match domain"
        );
        assert_eq!(
          verdict.next_up_streak, decision.next_up_streak,
          "case {index}: CLI next_up_streak must match domain"
        );
        assert_eq!(
          verdict.mutates_ruleset,
          input.mode == "act" && decision.action.mutates_ruleset(),
          "case {index}: CLI mutates_ruleset must match domain"
        );
        verdict
      },
      | (Cycle::Recount, Err(stderr)) => {
        // The recording ends here. The CLI fails on its last entry, or it needs one more count, for
        // which it has no time or finds no entry.
        let no_time = last.is_some_and(|r| r.ended_secs + RECOUNT_INTERVAL_SECS >= RECOUNT_LIMIT_SECS);
        let limit = format!("no decision within {RECOUNT_LIMIT_SECS} seconds");
        let (decision, number, reason) = if read_failed {
          ("recount_failed", taken.len(), "runners payload".to_owned())
        } else if last.is_some_and(|r| !r.usable()) {
          ("recount_failed", taken.len(), limit)
        } else if no_time {
          ("recount_failed", taken.len() + 1, limit)
        } else {
          ("recount", taken.len() + 1, "the recording has no further count".to_owned())
        };
        let message = format!("recount {number} failed, so the concurrency stays at {current}: {reason}");
        assert!(stderr.contains(&message), "case {index}: expected `{message}` in: {stderr}");
        self.recounting = decision == "recount";
        VerdictView {
          desired:             compute_desired(
            count.peak_online(),
            cfg.slots_per_entry,
            cfg.min_concurrency,
            cfg.max_concurrency,
          )
          .unwrap(),
          decision:            decision.into(),
          target:              current,
          next_up_streak:      streak,
          mutates_ruleset:     false,
          preserves_unrelated: true,
        }
      },
      | (domain, cli) => panic!("case {index}: domain {domain:?} and CLI {cli:?} disagree"),
    };
    if let Some(mutant) = self.mutant {
      apply_mutant(mutant, input, &counted, &mut verdict);
    }
    let enough = |online: &u32| {
      let desired = compute_desired(*online, cfg.slots_per_entry, cfg.min_concurrency, cfg.max_concurrency);
      desired.unwrap() >= current
    };
    let state = StateView {
      index,
      current: input.into(),
      recounts: taken.len(),
      peak: count.peak_online(),
      enough_once: counted.counts.iter().any(enough),
      waited_secs: counted.waited_secs,
      ended_secs: counted.ended_secs,
      read_failed,
      result: verdict,
    };
    self.observations.borrow_mut().push(Observation { action: step.action_taken.clone(), state });
    Ok(())
  }
}

/// States of one walk over all cases: one per count.
fn trace_len() -> usize {
  CASES.iter().map(|c| 1 + c.recounts.len()).sum()
}

fn replay(mutant: Option<Mutant>) -> (Result<()>, Rc<RefCell<Vec<Observation>>>) {
  let driver = Replay { index: 0, taken: 0, recounting: false, mutant, observations: Rc::default() };
  let observations = Rc::clone(&driver.observations);
  let result = run_test(driver, Config {
    test_name:  format!("mq_concurrency {mutant:?}"),
    gen_config: RunConfig {
      spec:        spec_path(),
      main:        None,
      init:        Some("replayInit".into()),
      step:        Some("replayStep".into()),
      max_samples: Some(1),
      max_steps:   Some(trace_len() - 1),
      seed:        "0x2176".into(),
    },
  });
  (result, observations)
}

fn assert_mutant_diverges(
  mutant: Mutant,
  expected_case: usize,
  expected_recounts: usize,
  check_verdict: impl FnOnce(&VerdictView),
) {
  let expected_step = CASES[..expected_case].iter().map(|c| 1 + c.recounts.len()).sum::<usize>() + expected_recounts;
  let expected_action = if expected_step == 0 { "replayInit" } else { "replayStep" };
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
  assert_eq!(last.state.index, expected_case, "{mutant:?} diverging case");
  check_verdict(&last.state.result);
}

#[test]
fn replays_mq_concurrency_trace() {
  let (result, observations) = replay(None);
  result.unwrap();
  let observations = observations.borrow();
  assert_eq!(observations.len(), trace_len(), "every count of all 27 mq_concurrency cases must be replayed");
  assert_eq!(observations.last().unwrap().state.index, CASES.len() - 1);
}

#[test]
fn lowers_on_first_count_diverges() {
  assert_mutant_diverges(Mutant::LowersOnFirstCount, 5, 0, |v| {
    assert_eq!(v.decision, "scale_down", "case 5 must report scale_down on the first count instead of recount");
  });
}

#[test]
fn lowers_before_window_diverges() {
  assert_mutant_diverges(Mutant::LowersBeforeWindow, 5, 1, |v| {
    assert_eq!(v.decision, "scale_down", "case 5 must report scale_down at 15 seconds instead of recount");
  });
}

#[test]
fn lowers_although_runners_returned_diverges() {
  assert_mutant_diverges(Mutant::LowersAlthoughRunnersReturned, 16, 1, |v| {
    assert_eq!(v.decision, "scale_down", "case 16 must report scale_down although six runners are back instead of noop");
  });
}

#[test]
fn lasting_shortage_not_lowered_diverges() {
  assert_mutant_diverges(Mutant::LastingShortageNotLowered, 5, 12, |v| {
    assert_eq!(v.decision, "recount", "case 5 must still report recount at 180 seconds instead of scale_down");
  });
}

#[test]
fn lowers_to_latest_count_diverges() {
  assert_mutant_diverges(Mutant::LowersToLatestCount, 19, 2, |v| {
    assert_eq!(v.target, 2, "case 19 must report the target for the latest count, 2, instead of 3");
  });
}

#[test]
fn raises_during_recount_diverges() {
  assert_mutant_diverges(Mutant::RaisesDuringRecount, 20, 2, |v| {
    assert_eq!(v.decision, "scale_up", "case 20 must report scale_up after a recount instead of hold_for_scale_up");
  });
}

#[test]
fn failed_recount_lowers_diverges() {
  assert_mutant_diverges(Mutant::FailedRecountLowers, 21, 2, |v| {
    assert_eq!(v.decision, "scale_down", "case 21 must report scale_down after a failed read instead of recount_failed");
  });
}

#[test]
fn waits_past_limit_diverges() {
  assert_mutant_diverges(Mutant::WaitsPastLimit, 23, 1, |v| {
    assert_eq!(v.decision, "recount", "case 23 must report recount after an answer at 285 seconds instead of recount_failed");
  });
}

#[test]
fn late_answer_counts_diverges() {
  assert_mutant_diverges(Mutant::LateAnswerCounts, 25, 2, |v| {
    assert_eq!(v.decision, "scale_down", "case 25 must report scale_down for an answer at 301 seconds instead of recount_failed");
  });
}

#[test]
fn premature_scale_up_diverges() {
  assert_mutant_diverges(Mutant::PrematureScaleUp, 1, 0, |v| {
    assert_eq!(v.decision, "scale_up", "case 1 premature scale-up must report scale_up instead of hold_for_scale_up");
  });
}

#[test]
fn mutates_unrelated_fields_diverges() {
  assert_mutant_diverges(Mutant::MutatesUnrelatedFields, 3, 0, |v| {
    assert!(!v.preserves_unrelated, "case 3 unrelated field mutation must set preserves_unrelated=false instead of true");
  });
}

#[test]
fn shadow_mutates_ruleset_diverges() {
  assert_mutant_diverges(Mutant::ShadowMutatesRuleset, 7, 0, |v| {
    assert!(v.mutates_ruleset, "case 7 shadow mutation must set mutates_ruleset=true instead of false");
  });
}

#[test]
fn unclamped_desired_diverges() {
  assert_mutant_diverges(Mutant::UnclampedDesired, 9, 0, |v| {
    assert_eq!(v.desired, 10, "case 9 unclamped desired must report 10 instead of 4");
  });
}

#[test]
fn zero_runners_unclamped_diverges() {
  assert_mutant_diverges(Mutant::ZeroRunnersUnclamped, 6, 0, |v| {
    assert_eq!(v.desired, 0, "case 6 zero-runner unclamped desired must report 0 instead of 2");
  });
}

#[test]
fn scale_up_jumps_to_desired_diverges() {
  assert_mutant_diverges(Mutant::ScaleUpJumpsToDesired, 3, 0, |v| {
    assert_eq!(v.target, 4, "case 3 scale-up jump must report target=4 instead of 3");
  });
}

#[test]
fn steady_increments_streak_diverges() {
  assert_mutant_diverges(Mutant::SteadyIncrementsStreak, 0, 0, |v| {
    assert_eq!(v.next_up_streak, 1, "case 0 init steady streak increment must report next_up_streak=1 instead of 0");
  });
}

#[test]
fn non_scheduled_scales_up_diverges() {
  assert_mutant_diverges(Mutant::NonScheduledScalesUp, 10, 0, |v| {
    assert_eq!(v.decision, "scale_up", "case 10 non-scheduled scale-up must report scale_up instead of hold_for_scale_up");
  });
}

#[test]
fn non_scheduled_increments_streak_diverges() {
  assert_mutant_diverges(Mutant::NonScheduledIncrementsStreak, 10, 0, |v| {
    assert_eq!(v.next_up_streak, 3, "case 10 non-scheduled streak increment must report next_up_streak=3 instead of 2");
  });
}

#[test]
fn non_scheduled_skips_scale_down_diverges() {
  assert_mutant_diverges(Mutant::NonScheduledSkipsScaleDown, 12, 3, |v| {
    assert_eq!(v.decision, "hold_for_scale_up", "case 12 non-scheduled skipped scale-down must report hold_for_scale_up instead of scale_down");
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
    recounts: &[],
  })
  .unwrap();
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
    recounts: &[],
  })
  .unwrap();
  assert_eq!(held.decision, "hold_for_scale_up");
  assert_eq!(held.target, 3);
  assert_eq!(held.next_up_streak, 0);
  assert!(!held.mutates_ruleset);
}
