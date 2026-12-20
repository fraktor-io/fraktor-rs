// SPDX-License-Identifier: Apache-2.0
// Replays protection_pin.qnt through the real `xtask protection-pin` (#1269, G5). Each step writes
// main's required_status_checks as GitHub returns them and reads whether the CLI accepts the pin.
use std::{
  cell::RefCell,
  env, fs,
  process::Command,
  rc::Rc,
  sync::atomic::{AtomicUsize, Ordering},
};

use quint_connect::{
  runner::{run_test, Config as ReplayConfig, RunConfig},
  *,
};
use serde_json::{json, Value};
use workflows_domain::{contract::CI_SUCCESS_APP_ID, pinned};

const SPEC: &str = "../specs/protection_pin.qnt";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mutant {
  /// The removed pin is reported as still pinned.
  RemovedReportedPinned,
  /// The pin to another App is reported as the CI Success App's.
  OtherAppReportedPinned,
}

#[derive(Default, Clone, Debug, Eq, PartialEq, serde::Deserialize)]
struct StateView {
  phase:   usize,
  verdict: String,
}

#[derive(Default)]
struct Cli {
  state:    StateView,
  mutant:   Option<(usize, Mutant)>,
  domain:   Option<fn(&str) -> &'static str>,
  observed: Rc<RefCell<(usize, &'static str)>>,
}

fn checks(shape: &str) -> Value {
  let pin = |app: Value| json!({"context": "CI Success", "app_id": app});
  let checks = match shape {
    | "pinned" => json!([pin(json!(6226862))]),
    | "unpinned" => json!([pin(Value::Null)]),
    | "other-app" => json!([pin(json!(15368))]),
    | "any-app" => json!([pin(json!(-1))]),
    | "extra-check" => json!([pin(json!(6226862)), {"context": "PR readiness", "app_id": Value::Null}]),
    | _ => json!([
      {"context": "Quint Verify Gate", "app_id": 15368},
      {"context": "Lean Verify Gate", "app_id": 15368},
      {"context": "Run CI / check-tests", "app_id": 15368},
      {"context": "Run CI / check-lints", "app_id": 15368},
      {"context": "Run CI / fast-gates", "app_id": 15368},
      {"context": "PR readiness", "app_id": Value::Null}
    ]),
  };
  let contexts = checks.as_array().unwrap().iter().map(|c| c["context"].clone()).collect::<Vec<_>>();
  json!({"strict": false, "contexts": contexts, "checks": checks})
}

/// The domain decision on the same shape. The positive replay hands it to the driver, which checks
/// it at every unmutated step, so the replay also pins the CLI to the decision it calls.
fn decided(shape: &str) -> &'static str {
  let (only_ci_success, app_id) = match shape {
    | "pinned" => (true, Some(CI_SUCCESS_APP_ID)),
    | "unpinned" => (true, None),
    | "other-app" => (true, Some(15368)),
    | "any-app" => (true, Some(-1)),
    | "extra-check" => (false, Some(CI_SUCCESS_APP_ID)),
    | _ => (false, Some(15368)),
  };
  if pinned(only_ci_success, app_id) {
    "pinned"
  } else {
    "rejected"
  }
}

fn judge(shape: &str) -> String {
  static CALLS: AtomicUsize = AtomicUsize::new(0);
  let call = CALLS.fetch_add(1, Ordering::Relaxed);
  let file = env::temp_dir().join(format!("protection-pin-{}-{call}-{shape}.json", std::process::id()));
  fs::write(&file, checks(shape).to_string()).unwrap();
  let out = Command::new(env!("CARGO_BIN_EXE_xtask")).arg("protection-pin").arg(&file).output().unwrap();
  fs::remove_file(&file).unwrap();
  if out.status.success() {
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "pinned");
    "pinned".into()
  } else {
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(error.starts_with("CI Success must be the only required check") && error.lines().count() == 1, "{error}");
    "rejected".into()
  }
}

impl Cli {
  fn advance(&mut self, action: &'static str, shape: &'static str) {
    let phase = if action == "init" { 0 } else { self.state.phase + 1 };
    *self.observed.borrow_mut() = (phase, action);
    let mutated = self.mutant.filter(|(at, _)| *at == phase).map(|(_, m)| m);
    let verdict = match mutated {
      | Some(Mutant::RemovedReportedPinned | Mutant::OtherAppReportedPinned) => judge("pinned"),
      | None => {
        let verdict = judge(shape);
        if let Some(decide) = self.domain {
          assert_eq!(verdict, decide(shape), "domain at step {phase} ({action})");
        }
        verdict
      },
    };
    self.state = StateView { phase, verdict };
  }
}

impl State<Cli> for StateView {
  fn from_driver(driver: &Cli) -> Result<Self> {
    Ok(driver.state.clone())
  }
}

impl Driver for Cli {
  type State = StateView;

  fn step(&mut self, step: &Step) -> Result {
    switch!(step{
    init=>self.advance("init", "six-checks"),
    switched=>self.advance("switched", "pinned"),
    pinRemoved=>self.advance("pinRemoved", "unpinned"),
    otherApp=>self.advance("otherApp", "other-app"),
    anyApp=>self.advance("anyApp", "any-app"),
    extraCheck=>self.advance("extraCheck", "extra-check"),
    restored=>self.advance("restored", "pinned"),
    settled=>{}
    })
  }
}

#[quint_run(spec = "../specs/protection_pin.qnt", max_samples = 1, max_steps = 6)]
fn switch_over_and_drift() -> impl Driver {
  Cli { domain: Some(decided), ..Default::default() }
}

fn diverges(phase: usize, action: &'static str, mutant: Mutant) {
  let driver = Cli { mutant: Some((phase, mutant)), ..Default::default() };
  let observed = Rc::clone(&driver.observed);
  let config = ReplayConfig {
    test_name:  format!("{mutant:?}"),
    gen_config: RunConfig {
      spec:        SPEC.into(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(phase),
      seed:        "0x1269".into(),
    },
  };
  let err = run_test(driver, config).expect_err("mutant survived");
  assert!(err.to_string().contains("State invariant failed"), "{mutant:?} must diverge on the verdict: {err:#}");
  assert_eq!(*observed.borrow(), (phase, action), "{mutant:?} must diverge at step {phase} ({action})");
}

#[test]
fn rejects_a_removed_or_foreign_pin() {
  diverges(2, "pinRemoved", Mutant::RemovedReportedPinned);
  diverges(3, "otherApp", Mutant::OtherAppReportedPinned);
}
