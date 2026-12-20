// SPDX-License-Identifier: Apache-2.0
//! Domain replay of `tools/xtask/specs/xtask_tests.qnt` (#1805).
//!
//! Each trace state names the facts `workflows_domain::xtask_test_run` and
//! `workflows_domain::counts_manifest` decide about one test target and one manifest place under
//! `tools/xtask`. The positive trace checks every state against the spec; the four negative traces
//! are the spec's mutants and assert the exact diverging step, action, field, and verdicts.
use serde_json::Value;
use workflows_domain::{counts_manifest, xtask_test_run, ManifestPlace, XtaskTestRun, XtaskTestTarget};

fn facts(state: &Value) -> XtaskTestTarget {
  let fact = |name: &str| state[name].as_bool().unwrap();
  XtaskTestTarget { root: fact("root"), named: fact("named"), elsewhere: fact("elsewhere") }
}

fn place(state: &Value) -> ManifestPlace {
  ManifestPlace { in_tests: state["tests"].as_bool().unwrap(), in_target: state["target"].as_bool().unwrap() }
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   String,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn replay(trace: &str) -> Result<usize, Divergence> {
  let trace: Value = serde_json::from_str(trace).expect("expected a Quint xtask tests trace");
  let states = trace["verdictsTest"].as_array().unwrap();
  for (step, state) in states.iter().enumerate() {
    let action = state["action"].as_str().unwrap();
    let expected = state["result"].as_str().unwrap();
    let counted = state["counted"].as_bool().unwrap();
    let actual_verdict = xtask_test_run(&facts(&state["current"])).code();
    let actual_counted = counts_manifest(&place(&state["manifest"]));
    if actual_verdict != expected {
      return Err(Divergence {
        step,
        action: action.into(),
        field: "result",
        expected: expected.into(),
        actual: actual_verdict.into(),
      });
    }
    if actual_counted != counted {
      return Err(Divergence {
        step,
        action: action.into(),
        field: "counted",
        expected: counted.to_string(),
        actual: actual_counted.to_string(),
      });
    }
  }
  Ok(states.len())
}

fn div(step: usize, field: &'static str, expected: &str, actual: &str) -> Divergence {
  Divergence { step, action: "step".into(), field, expected: expected.into(), actual: actual.into() }
}

#[test]
fn replays_xtask_tests_trace() {
  assert_eq!(replay(include_str!("data/xtask_tests_traces.json")), Ok(8));
}

#[test]
fn root_ignored_diverges() {
  let err = replay(include_str!("data/xtask_tests_root_ignored_traces.json")).unwrap_err();
  assert_eq!(err, div(1, "result", "unrun", "root"));
}

#[test]
fn elsewhere_ignored_diverges() {
  let err = replay(include_str!("data/xtask_tests_elsewhere_ignored_traces.json")).unwrap_err();
  assert_eq!(err, div(2, "result", "unrun", "elsewhere"));
}

#[test]
fn unrun_accepted_diverges() {
  let err = replay(include_str!("data/xtask_tests_unrun_accepted_traces.json")).unwrap_err();
  assert_eq!(err, div(3, "result", "root", "unrun"));
}

#[test]
fn tests_counted_diverges() {
  let err = replay(include_str!("data/xtask_tests_tests_counted_traces.json")).unwrap_err();
  assert_eq!(err, div(1, "counted", "true", "false"));
}

#[test]
fn exhaustive_domain_decisions_match_order_and_manifest_place() {
  for named in [false, true] {
    for root in [false, true] {
      for elsewhere in [false, true] {
        let got = xtask_test_run(&XtaskTestTarget { root, named, elsewhere });
        let (want, code) = if named {
          (XtaskTestRun::Named, "named")
        } else if root {
          (XtaskTestRun::Root, "root")
        } else if elsewhere {
          (XtaskTestRun::Elsewhere, "elsewhere")
        } else {
          (XtaskTestRun::Unrun, "unrun")
        };
        assert_eq!((got, got.code()), (want, code));
      }
    }
  }
  for in_tests in [false, true] {
    for in_target in [false, true] {
      assert_eq!(counts_manifest(&ManifestPlace { in_tests, in_target }), !in_tests && !in_target);
    }
  }
}
