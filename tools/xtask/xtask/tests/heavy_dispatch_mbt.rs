// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]
//! Replays `tools/xtask/specs/heavy_dispatch.qnt` on `xtask heavy-due`, `xtask heavy-due settle`,
//! and the dispatch steps of `heavy-dispatch.yml`.
//!
//! A stand-in `gh` gives the answers of GitHub for the state of the model. What GitHub does between
//! the jobs is played here: a job starts a step only for a workflow that `decide` gave `true`, and
//! `check-workflows` fixes that text. Each decision is also taken by `HourlyRuns::due` from the
//! facts of the model. A negative control lets the command read one fact wrongly.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  io::{BufRead, BufReader},
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::{Command, Stdio},
  rc::Rc,
  sync::OnceLock,
  time::{SystemTime, UNIX_EPOCH},
};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use tempfile::TempDir;
use workflows_domain::heavy::{HourlyRuns, HourlyVerdicts, LastHeavyRun, LastOutcome};

const MAIN: &str = "heavy_dispatch";
const SEED: &str = "0x1349";
const HEAD: &str = "1111111111111111111111111111111111111111";
const OLD_HEAD: &str = "2222222222222222222222222222222222222222";
const WORKFLOWS: [&str; 3] = ["ci", "lean", "quint"];
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 12] = [
  ("aFailedHeadRunsAgainTest", 3),
  ("nothingStartsBeforeTheIntervalTest", 3),
  ("nothingStartsBesideARunningOneTest", 3),
  ("theLongestWaitStartsAloneTest", 3),
  ("mergeGroupsCountTest", 3),
  ("onePullRequestRunCountsTest", 3),
  ("overdueStartsUnderLoadTest", 6),
  ("aDeferredRunChecksNothingTest", 3),
  ("theDailyRunCoversTheSlotTest", 3),
  ("theNextRoundSeesTheRunTest", 6),
  ("aFailedDispatchIsTriedAgainTest", 5),
  ("aLateListingAllowsASecondRunTest", 6),
];

/// A command of the binary `xtask`. The CI workflow replay package and xtask both run this test.
fn xtask() -> Command {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  let binary = CLI.get_or_init(|| {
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
      .unwrap()
  });
  Command::new(binary)
}

fn repository() -> &'static Path {
  let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
  manifest.ancestors().find(|dir| dir.join(".github/workflows").is_dir()).unwrap()
}

/// A fact that `heavy-due` reads wrongly.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mutant {
  /// A failed run counts as a success, so a failed head is not checked again.
  FailureAsSuccess,
  /// Every run looks old enough, so a run starts before it is due.
  IntervalIgnored,
  /// The run that a round started is not seen, so the round does not settle.
  ListedRunAsNone,
  /// Lean Verify and Quint Verify get the state of ci.yml.
  SharedVerdict,
  /// Each workflow is decided without the other two, as before.
  TwoAtOnce,
  /// The merge group runs in progress are not counted.
  MergeGroupsNotCounted,
  /// A cron run that the gate deferred counts as a check.
  DeferredRunCounts,
  /// The daily run of ci.yml does not count, although its heavy jobs ran.
  DailyRunNotCounted,
  /// No run looks older than 12 hours.
  OverdueIgnored,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  NoRun,
  Running,
  Succeeded,
  Failed,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Last {
  outcome:   Outcome,
  same_head: bool,
  minutes:   u64,
}

const NEVER: Last = Last { outcome: Outcome::NoRun, same_head: false, minutes: 0 };
/// The head is checked, so the workflow is not due.
const CHECKED: Last = Last { outcome: Outcome::Succeeded, same_head: true, minutes: 175 };

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Load {
  queued_pr:  usize,
  queued_mq:  usize,
  running_pr: usize,
  running_mq: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Phase {
  Idle,
  Decided,
  Sent,
}

/// The state of the model that the round decides. The rest is what it reads.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Round {
  phase:     Phase,
  starts:    BTreeSet<String>,
  unlisted:  BTreeSet<String>,
  in_flight: usize,
  gave_up:   bool,
}

const IDLE: Round = Round {
  phase:     Phase::Idle,
  starts:    BTreeSet::new(),
  unlisted:  BTreeSet::new(),
  in_flight: 0,
  gave_up:   false,
};

fn file(workflow: &str) -> &'static str {
  match workflow {
    | "ci" => "ci.yml",
    | "lean" => "lean-verify.yml",
    | "quint" => "quint-verify.yml",
    | other => panic!("unknown workflow {other}"),
  }
}

fn heavy_job(workflow: &str) -> &'static str {
  match workflow {
    | "ci" => "check-lints",
    | "lean" => "Lean proofs",
    | "quint" => "Quint Verify (hourly 1/24)",
    | other => panic!("unknown workflow {other}"),
  }
}

/// The GitHub form of a time, such as `2026-12-18T18:17:00Z`.
fn stamp(epoch: u64) -> String {
  let (days, second) = (i64::try_from(epoch / 86_400).unwrap() + 719_468, epoch % 86_400);
  let era = days.div_euclid(146_097);
  let day_of_era = days.rem_euclid(146_097);
  let year_of_era = (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
  let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
  let shifted = (5 * day_of_year + 2) / 153;
  let day = day_of_year - (153 * shifted + 2) / 5 + 1;
  let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
  let year = year_of_era + era * 400 + i64::from(month <= 2);
  format!("{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z", second / 3_600, second / 60 % 60, second % 60)
}

/// A run of a workflow of main. It started `minutes` ago, and its heavy job ended as `heavy`.
struct Listed {
  cron:    bool,
  last:    Last,
  heavy:   Option<&'static str>,
  /// The platform jobs of the daily cron of ci.yml.
  windows: &'static str,
}

/// What GitHub knows about main.
#[derive(Clone)]
struct World {
  last:     BTreeMap<String, Last>,
  deferred: BTreeSet<String>,
  daily:    bool,
  load:     Load,
}

impl World {
  fn new() -> Self {
    let last = WORKFLOWS.iter().map(|workflow| ((*workflow).to_owned(), NEVER)).collect();
    Self { last, deferred: BTreeSet::new(), daily: false, load: Load::default() }
  }

  /// The runs of a workflow as GitHub lists them, the newest first, in the eyes of `mutant`.
  fn runs(&self, workflow: &str, mutant: Option<Mutant>) -> Vec<Listed> {
    let read = if mutant == Some(Mutant::SharedVerdict) { "ci" } else { workflow };
    let mut runs = Vec::new();
    if self.deferred.contains(read) {
      let heavy = if mutant == Some(Mutant::DeferredRunCounts) { "success" } else { "skipped" };
      runs.push(Listed {
        cron:    true,
        last:    Last { minutes: 1, ..CHECKED },
        heavy:   Some(heavy),
        windows: "success",
      });
    }
    let mut last = self.last[read];
    match mutant {
      | Some(Mutant::FailureAsSuccess) if last.outcome == Outcome::Failed => last.outcome = Outcome::Succeeded,
      | Some(Mutant::ListedRunAsNone) if last.outcome == Outcome::Running => last = NEVER,
      | Some(Mutant::IntervalIgnored) => last.minutes = last.minutes.max(175),
      | Some(Mutant::OverdueIgnored) => last.minutes = last.minutes.min(719),
      | _ => (),
    }
    let daily = self.daily && read == "ci";
    let heavy = match last.outcome {
      | Outcome::NoRun => return runs,
      | Outcome::Running => None,
      | _ if daily && mutant == Some(Mutant::DailyRunNotCounted) => Some("skipped"),
      | Outcome::Succeeded => Some("success"),
      | Outcome::Failed => Some("failure"),
    };
    runs.push(Listed { cron: daily, last, heavy, windows: if daily { "success" } else { "skipped" } });
    runs
  }
}

/// The workflows that the domain starts for the facts of the model.
fn domain_starts(world: &World) -> BTreeSet<String> {
  let last = |workflow: &str| {
    let Last { outcome, same_head, minutes } = world.last[workflow];
    let outcome = match outcome {
      | Outcome::NoRun => return None,
      | Outcome::Running => LastOutcome::Running,
      | Outcome::Succeeded => LastOutcome::Succeeded,
      | Outcome::Failed => LastOutcome::Failed,
    };
    Some(LastHeavyRun { same_head, outcome, minutes })
  };
  let Load { queued_pr, queued_mq, running_pr, running_mq } = world.load;
  let busy = queued_pr + queued_mq > 0 || running_pr + running_mq >= 1;
  let runs = HourlyRuns { ci: last("ci"), lean: last("lean"), quint: last("quint") };
  let HourlyVerdicts { ci, lean, quint } = runs.due(busy);
  let starts = WORKFLOWS.into_iter().zip([ci, lean, quint]).filter(|(_, due)| *due);
  starts.map(|(workflow, _)| workflow.to_owned()).collect()
}

/// The directory of the stand-in `gh`.
struct GitHub {
  dir: TempDir,
}

impl GitHub {
  fn path(&self, name: &str) -> PathBuf {
    self.dir.path().join(name)
  }

  /// Answers `gh api` for `endpoint`, the part after `/actions/`.
  fn answer(&self, endpoint: &str, body: &Value) {
    let name = endpoint.replace(|c: char| !c.is_ascii_alphanumeric() && c != '.', "-");
    fs::write(self.path(&format!("{name}.json")), body.to_string()).unwrap();
  }

  fn answer_load(&self, load: Load, mutant: Option<Mutant>) {
    let running_mq = if mutant == Some(Mutant::MergeGroupsNotCounted) { 0 } else { load.running_mq };
    for (event, status, count) in [
      ("pull_request", "queued", load.queued_pr),
      ("merge_group", "queued", load.queued_mq),
      ("pull_request", "in_progress", load.running_pr),
      ("merge_group", "in_progress", running_mq),
    ] {
      let mut runs = vec![json!({"path": ".github/workflows/main-pr-ci.yml"}); count];
      runs.push(json!({"path": ".github/workflows/cla.yml"}));
      self.answer(&format!("runs?event={event}&status={status}&per_page=100"), &json!({"workflow_runs": runs}));
    }
  }

  fn answer_runs(&self, world: &World, mutant: Option<Mutant>) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
    for (index, workflow) in WORKFLOWS.into_iter().enumerate() {
      let (mut all, mut cron) = (Vec::new(), Vec::new());
      for (place, run) in world.runs(workflow, mutant).iter().enumerate() {
        let id = 100 * (index + 1) + 10 - place;
        let completed = run.last.outcome != Outcome::Running;
        let row = json!({
          "id": id,
          "head_branch": "main",
          "event": if run.cron { "schedule" } else { "workflow_dispatch" },
          "display_title": if workflow == "ci" { "CI hourly 1111" } else { "Verify" },
          "triggering_actor": {"login": "github-actions[bot]"},
          "status": if completed { "completed" } else { "in_progress" },
          "conclusion": completed.then_some(if run.last.outcome == Outcome::Failed { "failure" } else { "success" }),
          "head_sha": if run.last.same_head { HEAD } else { OLD_HEAD },
          "run_started_at": stamp(now - run.last.minutes * 60 - 1),
        });
        let jobs = json!({"jobs": [
          {"name": heavy_job(workflow), "conclusion": run.heavy},
          {"name": "windows", "conclusion": run.windows},
        ]});
        self.answer(&format!("runs/{id}/jobs?per_page=100"), &jobs);
        self.answer(&format!("runs/{id}/jobs?per_page=100&page=1"), &jobs);
        cron.extend(run.cron.then(|| row.clone()));
        all.push(row);
      }
      let runs = format!("workflows/{}/runs?branch=main", file(workflow));
      self.answer(&format!("{runs}&per_page=100&page=1"), &json!({"workflow_runs": all}));
      for per_page in [1, 10] {
        self.answer(&format!("{runs}&event=schedule&per_page={per_page}"), &json!({"workflow_runs": cron}));
      }
    }
  }

  /// Lets `command` read the answers, and gives the file of its outputs.
  fn serve(&self, command: &mut Command) -> PathBuf {
    let stubs = repository().join("tools/xtask/xtask/heavy-dispatch-stubs");
    let outputs = self.path("outputs");
    fs::write(&outputs, "").unwrap();
    fs::write(self.path("calls.log"), "").unwrap();
    command
      .env("PATH", format!("{}:{}", stubs.display(), std::env::var("PATH").unwrap()))
      .env("MOCK", self.dir.path())
      .env("GITHUB_REPOSITORY", "org/repo")
      .env("GH_REPO", "org/repo")
      .env("GITHUB_SHA", HEAD)
      .env("GITHUB_OUTPUT", &outputs);
    outputs
  }
}

fn outputs(path: &Path) -> BTreeMap<String, String> {
  let text = fs::read_to_string(path).unwrap();
  text.lines().filter_map(|line| line.split_once('=')).map(|(key, value)| (key.into(), value.into())).collect()
}

/// The step of the job `dispatch` that starts `workflow`.
fn dispatch_script(workflow: &str) -> String {
  let raw = fs::read(repository().join(".github/workflows/heavy-dispatch.yml")).unwrap();
  let doc: Value = pr_signal_yaml::parse(&raw).unwrap();
  let steps = doc["jobs"]["dispatch"]["steps"].as_array().unwrap();
  steps.iter().find(|step| step["id"] == workflow).unwrap()["run"].as_str().unwrap().to_owned()
}

type Log = Rc<RefCell<Vec<(String, Round)>>>;

struct Replay {
  mutant:   Option<Mutant>,
  github:   GitHub,
  world:    World,
  /// The outputs of `decide` and then those of `dispatch`, the workflows that it tried to start.
  decided:  BTreeMap<String, String>,
  attempts: Vec<&'static str>,
  round:    Round,
  log:      Log,
}

impl Replay {
  fn new(mutant: Option<Mutant>, log: &Log) -> Self {
    let github = GitHub { dir: tempfile::tempdir().unwrap() };
    let decided = BTreeMap::new();
    Self { mutant, github, world: World::new(), decided, attempts: Vec::new(), round: IDLE, log: Rc::clone(log) }
  }

  fn observe(&mut self, step: &Step) {
    for workflow in WORKFLOWS {
      self.world.last.insert(workflow.to_owned(), pick(step, workflow));
    }
    self.world.deferred = pick(step, "deferred");
    self.world.daily = pick(step, "daily");
    self.world.load = pick(step, "load");
    self.round = IDLE;
  }

  /// The job `decide` for what GitHub knows.
  fn heavy_due(&mut self, world: &World) -> BTreeSet<String> {
    self.github.answer_load(world.load, self.mutant);
    self.github.answer_runs(world, self.mutant);
    let mut command = xtask();
    command.arg("heavy-due");
    let left = self.github.serve(&mut command);
    let ran = command.output().unwrap();
    assert!(ran.status.success(), "{}", String::from_utf8_lossy(&ran.stderr));
    self.decided = outputs(&left);
    WORKFLOWS.into_iter().filter(|workflow| self.decided[*workflow] == "true").map(str::to_owned).collect()
  }

  fn decide(&mut self) {
    let world = self.world.clone();
    self.round.starts = if self.mutant == Some(Mutant::TwoAtOnce) {
      let alone = |workflow: &str| {
        let mut world = world.clone();
        let others = world.last.iter_mut().filter(|(other, _)| *other != workflow);
        others.for_each(|(_, last)| *last = CHECKED);
        self.heavy_due(&world)
      };
      WORKFLOWS.into_iter().flat_map(alone).collect()
    } else {
      self.heavy_due(&world)
    };
    if self.mutant.is_none() {
      assert_eq!(self.round.starts, domain_starts(&world), "the command and the domain differ");
    }
    self.round.phase = Phase::Decided;
  }

  fn dispatch(&mut self, ok: bool) {
    self.github.answer_runs(&self.world, self.mutant);
    fs::write(self.github.path("workflow-run-exit"), if ok { "0" } else { "1" }).unwrap();
    self.attempts.clear();
    for workflow in WORKFLOWS.into_iter().filter(|workflow| self.round.starts.contains(*workflow)) {
      let mut command = Command::new("bash");
      command.args(["--noprofile", "--norc", "-eo", "pipefail", "-c", &dispatch_script(workflow)]);
      command.env("LAST_SCHEDULE_ID", &self.decided[&format!("{workflow}_schedule_id")]);
      let left = self.github.serve(&mut command);
      let ran = command.output().unwrap();
      assert_eq!(ran.status.success(), ok, "{}", String::from_utf8_lossy(&ran.stderr));
      let started = format!("workflow run {} --ref main", file(workflow));
      let calls = fs::read_to_string(self.github.path("calls.log")).unwrap();
      assert!(calls.lines().last().is_some_and(|call| call.starts_with(&started)), "{calls}");
      if outputs(&left).get("attempted").is_some_and(|attempted| attempted == "true") {
        self.attempts.push(workflow);
      }
      if ok {
        self.round.unlisted.insert(workflow.to_owned());
        self.round.in_flight += 1;
      }
    }
    self.round.phase = Phase::Sent;
  }

  fn list(&mut self) {
    for workflow in std::mem::take(&mut self.round.unlisted) {
      self.world.last.insert(workflow, Last { outcome: Outcome::Running, same_head: true, minutes: 0 });
    }
  }

  /// Whether the first reading of `heavy-due settle` finds every run. Otherwise the command waits,
  /// and this ends it: it gives up after 3 minutes, which `heavy_dispatch_test.rs` tests.
  fn settles(&self) -> bool {
    self.github.answer_runs(&self.world, self.mutant);
    let mut command = xtask();
    command.args(["heavy-due", "settle"]).args(&self.attempts).stdout(Stdio::piped());
    self.github.serve(&mut command);
    let mut child = command.spawn().unwrap();
    let lines = BufReader::new(child.stdout.take().unwrap()).lines().take(self.attempts.len());
    let read: Vec<String> = lines.map(|line| line.unwrap()).collect();
    for (workflow, line) in self.attempts.iter().zip(&read) {
      assert!(line.starts_with(&format!("heavy run {workflow} ")), "{line}");
    }
    assert_eq!(read.len(), self.attempts.len());
    if read.iter().any(|line| line.contains(" due for ")) {
      child.kill().unwrap();
      assert!(!child.wait().unwrap().success());
      return false;
    }
    assert!(child.wait().unwrap().success());
    true
  }

  fn end_round(&mut self, ended: bool) {
    if ended {
      self.round.phase = Phase::Idle;
      self.round.starts.clear();
    }
  }
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).cloned();
  let value = value.unwrap_or_else(|| panic!("{}: no argument `{name}`", step.action_taken));
  T::deserialize(value).unwrap_or_else(|err| panic!("{}: {name}: {err}", step.action_taken))
}

impl State<Replay> for Round {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.round.clone())
  }
}

impl Driver for Replay {
  type State = Round;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    match step.action_taken.as_str() {
      | "Init" => (self.world, self.round) = (World::new(), IDLE),
      | "Observe" => self.observe(step),
      | "Decide" => self.decide(),
      | "Dispatch" => self.dispatch(pick(step, "ok")),
      | "Listed" => self.list(),
      | "Settle" => self.end_round(self.settles()),
      | "GiveUp" => {
        self.round.gave_up = !self.settles();
        self.end_round(self.round.gave_up);
      },
      | "EndRound" => self.end_round(self.round.starts.is_empty()),
      | other => panic!("unknown action `{other}`"),
    }
    self.log.borrow_mut().push((step.action_taken.clone(), self.round.clone()));
    Ok(())
  }
}

/// Replays one named run, or random walks for `judge`.
fn replay(name: &str, mutant: Option<Mutant>) -> (Result<()>, Vec<(String, Round)>) {
  let log = Log::default();
  let driver = Replay::new(mutant, &log);
  let test_name = format!("{MAIN} {name} {mutant:?}");
  let spec = repository().join("tools/xtask/specs/heavy_dispatch.qnt").display().to_string();
  let (main, seed) = (Some(MAIN.to_owned()), SEED.to_owned());
  let result = if name == "judge" {
    let gen_config = RunConfig {
      spec,
      main,
      init: Some("init".into()),
      step: Some(name.into()),
      max_samples: Some(4),
      max_steps: Some(24),
      seed,
    };
    run_test(driver, Config { test_name, gen_config })
  } else {
    let gen_config = TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed };
    run_test(driver, Config { test_name, gen_config })
  };
  let log = log.borrow().clone();
  (result, log)
}

/// The step at which the replay of `run` stops under `mutant`, with the round of the model and that
/// of the command.
fn divergence(run: &str, mutant: Mutant) -> (usize, String, Round, Round) {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a mutant: {err:#}"));
  let (result, log) = replay(run, Some(mutant));
  let error = result.expect_err("a fact that is read wrongly must not match the model");
  assert!(error.to_string().contains("State invariant failed"), "{mutant:?} on {run}: {error:#}");
  let step = log.len() - 1;
  (step, log[step].0.clone(), wanted[step].1.clone(), log[step].1.clone())
}

/// Asserts that the decision at `step` of `run` starts `got` under `mutant` instead of `wanted`.
fn starts_differ(run: &str, mutant: Mutant, step: usize, wanted: &[&str], got: &[&str]) {
  let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect::<BTreeSet<_>>();
  let (at, action, model, command) = divergence(run, mutant);
  assert_eq!((at, action.as_str()), (step, "Decide"));
  assert_eq!((model.starts, command.starts), (names(wanted), names(got)));
}

#[test]
fn replays_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
  }
  let (result, log) = replay("judge", None);
  result.unwrap_or_else(|err| panic!("random walks: {err:#}"));
  assert_eq!(log.len(), 4 * 25);
  for workflow in WORKFLOWS {
    assert!(log.iter().any(|(_, round)| round.starts.contains(workflow)), "no round starts {workflow}");
  }
  assert!(log.iter().any(|(action, round)| action == "Decide" && round.starts.is_empty()), "every round starts a run");
}

#[test]
fn rejects_a_failed_head_that_is_not_rerun() {
  starts_differ("aFailedHeadRunsAgainTest", Mutant::FailureAsSuccess, 2, &["ci"], &[]);
}

#[test]
fn rejects_a_run_started_before_the_interval() {
  starts_differ("nothingStartsBeforeTheIntervalTest", Mutant::IntervalIgnored, 2, &[], &["ci"]);
}

#[test]
fn rejects_a_listed_run_read_as_no_run() {
  let (step, action, wanted, got) = divergence("theNextRoundSeesTheRunTest", Mutant::ListedRunAsNone);
  assert_eq!((step, action.as_str()), (4, "Settle"));
  assert_eq!((wanted.phase, got.phase), (Phase::Idle, Phase::Sent));
}

#[test]
fn rejects_a_shared_verdict() {
  starts_differ("theLongestWaitStartsAloneTest", Mutant::SharedVerdict, 2, &["quint"], &["ci"]);
  assert_eq!(
    reject(
      "        if: ${{ !cancelled() && needs.decide.outputs.lean == 'true' }}\n",
      "        if: ${{ !cancelled() && needs.decide.outputs.ci == 'true' }}\n",
    ),
    (Some(1), "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)".to_owned()),
  );
}

// `decidingEachAloneStartsThreeTest` in heavy_dispatch.qnt is the model of this decision.
#[test]
fn rejects_two_workflows_in_one_round() {
  starts_differ("theLongestWaitStartsAloneTest", Mutant::TwoAtOnce, 2, &["quint"], &["ci", "quint"]);
}

#[test]
fn rejects_merge_groups_that_are_not_counted() {
  starts_differ("mergeGroupsCountTest", Mutant::MergeGroupsNotCounted, 2, &[], &["ci"]);
}

#[test]
fn rejects_a_deferred_run_that_counts_as_a_check() {
  starts_differ("aDeferredRunChecksNothingTest", Mutant::DeferredRunCounts, 2, &["ci"], &[]);
}

#[test]
fn rejects_a_daily_run_that_does_not_cover_the_slot() {
  starts_differ("theDailyRunCoversTheSlotTest", Mutant::DailyRunNotCounted, 2, &[], &["ci"]);
}

#[test]
fn rejects_an_overdue_run_that_waits_for_pull_requests() {
  starts_differ("overdueStartsUnderLoadTest", Mutant::OverdueIgnored, 5, &["ci"], &[]);
}

/// Runs `check-workflows` on a copy of the repository's workflows in which `from` in
/// heavy-dispatch.yml became `to`, and returns its exit code and first line.
fn reject(from: &str, to: &str) -> (Option<i32>, String) {
  let repo = repository();
  let root = tempfile::tempdir().unwrap();
  let workflows = root.path().join(".github/workflows");
  fs::create_dir_all(&workflows).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let path = entry.unwrap().path();
    if path.is_file() {
      fs::copy(&path, workflows.join(path.file_name().unwrap())).unwrap();
    }
  }
  for action in ["cargo-make", "itf-cache-fetch"] {
    fs::create_dir_all(root.path().join(".github/actions").join(action)).unwrap();
  }
  for file in
    ["Makefile.toml", ".github/actions/cargo-make/action.yml", ".github/actions/itf-cache-fetch/action.yml"]
  {
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  symlink(repo.join("scripts"), root.path().join("scripts")).unwrap();
  // check-workflows runs scripts/syn_check.sh on this tree, which scans every crate of the
  // repository (#1873).
  fs::copy(repo.join("Cargo.toml"), root.path().join("Cargo.toml")).unwrap();
  for path in ["crates", "examples", "tools", "Cargo.lock"] {
    symlink(repo.join(path), root.path().join(path)).unwrap();
  }
  let baseline = xtask().arg("check-workflows").current_dir(root.path()).output().unwrap();
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  let path = workflows.join("heavy-dispatch.yml");
  let text = fs::read_to_string(&path).unwrap();
  assert!(text.contains(from), "{from}");
  fs::write(&path, text.replacen(from, to, 1)).unwrap();
  let output = xtask().arg("check-workflows").current_dir(root.path()).output().unwrap();
  (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next().unwrap_or("").to_owned())
}

// `perRunGroupStartsTwoRunsTest` in heavy_dispatch.qnt is the model of the rejected workflow.
#[test]
fn rejects_a_concurrency_group_per_run() {
  let (result, log) = replay("aLateListingAllowsASecondRunTest", None);
  result.unwrap_or_else(|err| panic!("{err:#}"));
  assert_eq!(log.last().unwrap().1.in_flight, 2, "a round that does not see the run before it starts a second one");
  assert_eq!(
    reject("  group: heavy-dispatch\n", "  group: ${{ format('heavy-dispatch-{0}', github.run_id) }}\n"),
    (
      Some(1),
      "heavy-dispatch.yml: the rounds must share the heavy-dispatch concurrency group with queue: max, or two rounds \
       started seconds apart both start an hourly run (#1349)"
        .to_owned()
    ),
  );
}

// `roundEndsBeforeTheRunIsListedTest` in heavy_dispatch.qnt is the model of the rejected workflow.
#[test]
fn rejects_a_round_that_ends_before_the_run_is_listed() {
  let (result, log) = replay("theNextRoundSeesTheRunTest", None);
  result.unwrap_or_else(|err| panic!("{err:#}"));
  let settled = log.iter().find(|(action, _)| action == "Settle").unwrap();
  assert_eq!(settled.1.unlisted, BTreeSet::new(), "a round ends with its run listed");
  assert_eq!(
    reject("-p xtask -- heavy-due settle\n", "-p xtask -- heavy-due\n"),
    (Some(1), "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)".to_owned()),
  );
}
