// SPDX-License-Identifier: Apache-2.0
//! Replays `workflows_policy_check_needs` on the two steps of `check` that refuse a run whose jobs
//! did not all succeed: `xtask check-workflows --needs`, and the script that requires every shard of
//! `check-tests-workspace`. A negative control hands over a good answer where the model has another
//! one, so that the steps answer as they would without the rule.
use std::{cell::RefCell, io, process::Command, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};
use workflows_domain::{
  check_needs::{unmet_need, CheckNeeds},
  StepOutcome,
};

use super::{cli, producer, step_script::extract_gate_script, tools_owners};

const CASES: usize = 26;
const SHARDS: &str = "shards";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Needs {
  workspace:   String,
  loom:        String,
  tests:       String,
  lints:       String,
  lints_build: String,
  planned:     u32,
  shards:      u32,
}

impl Needs {
  /// Each job of `ci.yml` with the way it ended.
  fn results(&self) -> [(&'static str, &str); 5] {
    [
      ("check-tests-workspace", &self.workspace),
      ("check-loom", &self.loom),
      ("check-tests", &self.tests),
      ("check-lints", &self.lints),
      ("check-lints-build", &self.lints_build),
    ]
  }

  /// The job that the proved decision refuses for these results.
  fn unmet(&self) -> Option<String> {
    let [shards, loom, tests, lints, lints_build] = self.results().map(|(_, result)| match result {
      | "success" => StepOutcome::Success,
      | "failure" => StepOutcome::Failure,
      | "cancelled" => StepOutcome::Cancelled,
      | "skipped" => StepOutcome::Skipped,
      | "absent" => StepOutcome::Missing,
      | other => panic!("unknown result `{other}`"),
    });
    unmet_need(CheckNeeds { shards, loom, tests, lints, lints_build }).map(|need| need.job().to_owned())
  }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
struct Observation {
  visited: usize,
  refused: String,
}

struct Replay {
  /// The receipts of `check-lints` and `check-lints-build`.
  lints:  [String; 2],
  tools:  [String; 2],
  /// The job, or the number of shards, whose answer `check` does not read.
  unread: Option<&'static str>,
  seen:   Rc<RefCell<Vec<Observation>>>,
}

impl State<Replay> for Observation {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.seen.borrow().last().cloned().unwrap_or_default())
  }
}

impl Replay {
  /// The `needs` context of `check`. GitHub leaves out a job that the list of `check` does not name.
  fn context(&self, needs: &Needs) -> Value {
    let mut context = json!({
      "check-tools": {"result": "success", "outputs": {"receipt-1": self.tools[0], "receipt-2": self.tools[1]}},
      "check-tools-gate": {"result": "success"},
      "matrix-plan": {"outputs": {
        "check-tools-shard-count": "2", "check-tools-owners": json!(tools_owners()).to_string()
      }},
      "pr-ci-jobs": {"outputs": {"run-check-tools": "true"}}
    });
    for (job, result) in needs.results() {
      let result = if self.unread == Some(job) { "success" } else { result };
      if result != "absent" {
        context[job] = json!({"result": result, "outputs": {}});
      }
    }
    for (job, receipt) in ["check-lints", "check-lints-build"].into_iter().zip(&self.lints) {
      if context[job].is_object() {
        context[job]["outputs"]["receipt"] = json!(receipt);
      }
    }
    context
  }

  /// The job that `--needs` refuses first.
  fn refused_job(&self, needs: &Needs) -> Result<Option<String>> {
    let files = tempfile::tempdir()?;
    let output = cli(files.path())
      .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
      .arg("--needs")
      .env("CHECK_NEEDS", self.context(needs).to_string())
      .output()?;
    if output.status.success() {
      return Ok(None);
    }
    let error = String::from_utf8_lossy(&output.stderr);
    let named = error.lines().find_map(|line| line.strip_prefix("check requires the success of "));
    let job = named.and_then(|rest| rest.split_once(',')).map(|(job, _)| job.to_owned());
    Ok(Some(job.ok_or_else(|| io::Error::other(format!("check named no job: {error}")))?))
  }

  fn refuses_shards(&self, needs: &Needs) -> Result<bool> {
    let shards = if self.unread == Some(SHARDS) { needs.planned } else { needs.shards };
    let listed: Vec<_> = (1..=shards).map(|shard| shard.to_string()).collect();
    let files = tempfile::tempdir()?;
    let output = Command::new("bash")
      .args(["--noprofile", "--norc", "-eo", "pipefail", "-c"])
      .arg(extract_gate_script("ci.yml", "Require every check-tests-workspace shard"))
      .env("GITHUB_OUTPUT", files.path().join("outputs"))
      .env("TESTS_RESULT", "success")
      .env("SHARD_COUNT", needs.planned.to_string())
      .env("SHARDS_JSON", format!("[{}]", listed.join(",")))
      .output()?;
    Ok(!output.status.success())
  }
}

impl Driver for Replay {
  type State = Observation;

  fn step(&mut self, step: &Step) -> Result {
    let picked = step.nondet_picks.get("needs").ok_or_else(|| io::Error::other("trace step did not pick needs"))?;
    let needs = Needs::deserialize(picked.clone())?;
    let job = self.refused_job(&needs)?;
    if self.unread.is_none() {
      assert_eq!(job, needs.unmet(), "the command and the domain differ");
    }
    let refused = match job {
      | Some(job) => job,
      | None if self.refuses_shards(&needs)? => SHARDS.to_owned(),
      | None => String::new(),
    };
    let visited = self.seen.borrow().len() + 1;
    self.seen.borrow_mut().push(Observation { visited, refused });
    Ok(())
  }
}

fn run(unread: Option<&'static str>) -> (Result<()>, Vec<Observation>) {
  let files = tempfile::tempdir().unwrap();
  let seen = Rc::new(RefCell::new(Vec::new()));
  let [lints, tools] =
    [["lints", "lints-build"], ["tools-1", "tools-2"]].map(|lanes| lanes.map(|lane| producer(files.path(), lane)));
  let replay = Replay { lints, tools, unread, seen: Rc::clone(&seen) };
  let result = run_test(replay, Config {
    test_name:  "ci.yml jobs that check needs".into(),
    gen_config: RunConfig {
      spec:        "specs/workflows_policy.qnt".into(),
      main:        Some("workflows_policy_check_needs".into()),
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(CASES - 1),
      seed:        "0x2070".into(),
    },
  });
  (result, Rc::try_unwrap(seen).unwrap().into_inner())
}

/// A `check` that does not read `unread` accepts the case `visited` and is refuted there.
fn diverges(unread: &'static str, visited: usize) {
  let (result, seen) = run(Some(unread));
  let error = result.expect_err("the unread answer must change the verdict");
  assert!(error.to_string().contains("State invariant failed"), "{unread}: {error:#}");
  let accepted = Observation { visited, refused: String::new() };
  assert_eq!(seen.last(), Some(&accepted), "the first case in which only {unread} went wrong");
}

#[test]
fn replays_every_job_that_check_needs() {
  let (result, seen) = run(None);
  result.unwrap_or_else(|error| panic!("last observation {:?}: {error:#}", seen.last()));
  assert_eq!(seen.len(), CASES, "every case must run");
}

#[test]
fn accept_failed_shard_diverges() {
  diverges("check-tests-workspace", 2);
}

#[test]
fn accept_failed_loom_diverges() {
  diverges("check-loom", 6);
}

#[test]
fn accept_failed_check_tests_diverges() {
  diverges("check-tests", 10);
}

#[test]
fn accept_failed_lints_build_diverges() {
  diverges("check-lints-build", 18);
}

#[test]
fn accept_wrong_shard_count_diverges() {
  diverges(SHARDS, 22);
}
