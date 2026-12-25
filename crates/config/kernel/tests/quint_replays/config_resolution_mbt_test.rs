// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_resolution_contract.qnt` against
//! `fraktor_config_kernel::Config::resolve` (#1013, #1014).

use std::collections::BTreeMap;

use fraktor_config_kernel::{resolve::ResolveOptions, value::ConfigValue, Config, ConfigError};

use crate::mbt_support_test::{extract_states, field_bigint, field_str, field_str_map, run_mbt};

const SPEC: &str = "specs/interface/config_resolution_contract.qnt";
const POSITIVE_SAMPLES: usize = 30;
const MUTANT_SAMPLES: usize = 40;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Mismatch {
  trace_index: usize,
  step_index: usize,
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

fn build_hocon(
  kind: &BTreeMap<String, String>,
  target: &BTreeMap<String, String>,
  fb_kind: &BTreeMap<String, String>,
) -> String {
  let mut doc = String::new();
  for key in ["a", "b", "c"] {
    if fb_kind.get(key).map(String::as_str) == Some("lit") {
      doc.push_str(&format!("{key} = \"fb_{key}\"\n"));
    }
    match kind.get(key).map(String::as_str).unwrap_or("absent") {
      | "absent" => {},
      | "lit" => doc.push_str(&format!("{key} = \"top_{key}\"\n")),
      | "req" => {
        let t = target.get(key).map(String::as_str).unwrap_or("m");
        doc.push_str(&format!("{key} = ${{{t}}}\n"));
      },
      | "opt" => {
        let t = target.get(key).map(String::as_str).unwrap_or("m");
        doc.push_str(&format!("{key} = ${{?{t}}}\n"));
      },
      | other => panic!("unexpected kind `{other}`"),
    }
  }
  doc
}

fn replay_traces(traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  let mut resolved_checks = 0usize;
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      let phase = field_str(state, "phase");
      if action != "runResolve" {
        continue;
      }
      resolved_checks += 1;
      let kind = field_str_map(state, "kind");
      let target = field_str_map(state, "target");
      let fb_kind = field_str_map(state, "fbKind");
      let expected_err = field_str(state, "errKind");
      let expected_resolved = field_str_map(state, "resolvedKeys");
      let budget_limit = field_bigint(state, "budgetLimit");

      let doc = build_hocon(&kind, &target, &fb_kind);
      let cfg = Config::parse_str(&doc).unwrap_or_else(|e| panic!("parse `{doc}` failed: {e}"));

      let outcome = if expected_err == "budget" {
        cfg.resolve_with(ResolveOptions::default().with_max_steps(budget_limit))
      } else {
        cfg.resolve()
      };

      match outcome {
        | Ok(resolved) => {
          if phase != "resolved" {
            return Err(Mismatch {
              trace_index,
              step_index,
              action: action.to_owned(),
              field: "phase",
              expected: phase.to_owned(),
              actual: "resolved".to_owned(),
            });
          }
          for key in ["a", "b", "c"] {
            let actual_state = if resolved.has_path(key).expect("has_path") {
              let val = resolved.get_string(key).expect("get_string");
              if val == format!("fb_{key}") {
                "fb"
              } else {
                "top"
              }
            } else {
              "absent"
            };
            let expected_state = expected_resolved.get(key).map(String::as_str).unwrap_or("absent");
            if actual_state != expected_state {
              return Err(Mismatch {
                trace_index,
                step_index,
                action: action.to_owned(),
                field: "resolvedKeys",
                expected: format!("{key}={expected_state}"),
                actual: format!("{key}={actual_state}"),
              });
            }
          }
        },
        | Err(err) => {
          if phase != "error" {
            return Err(Mismatch {
              trace_index,
              step_index,
              action: action.to_owned(),
              field: "phase",
              expected: phase.to_owned(),
              actual: "error".to_owned(),
            });
          }
          let actual_err = match err {
            | ConfigError::Cycle { .. } => "cycle",
            | ConfigError::UnresolvedSubstitution { .. } => "unresolved",
            | ConfigError::ExpansionExceeded { .. } => "budget",
            | other => panic!("unexpected error variant during MBT replay: {other:?}"),
          };
          if actual_err != expected_err {
            return Err(Mismatch {
              trace_index,
              step_index,
              action: action.to_owned(),
              field: "errKind",
              expected: expected_err.to_owned(),
              actual: actual_err.to_owned(),
            });
          }
        },
      }
    }
  }
  Ok(resolved_checks)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_quint_spec() {
  let checks = run_mbt(
    SPEC,
    "init",
    POSITIVE_SAMPLES,
    "config_resolution_mbt_test::config_resolution_matches_quint_spec",
    replay_traces,
  )
  .expect("positive traces must match");
  assert!(checks > 0, "expected at least one runResolve step in positive traces");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_skip_cycle_check() {
  let mismatch = run_mbt(
    SPEC,
    "initSkipCycleCheck",
    MUTANT_SAMPLES,
    "config_resolution_mbt_test::config_resolution_rejects_skip_cycle_check",
    replay_traces,
  )
  .expect_err("skipCycleCheck mutant must diverge from Config::resolve");
  assert_eq!(mismatch.action, "runResolve");
  assert_eq!(mismatch.field, "errKind");
  assert_eq!(mismatch.expected, "unresolved");
  assert_eq!(mismatch.actual, "cycle");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_optional_missing_fails() {
  let mismatch = run_mbt(
    SPEC,
    "initOptionalMissingFails",
    MUTANT_SAMPLES,
    "config_resolution_mbt_test::config_resolution_rejects_optional_missing_fails",
    replay_traces,
  )
  .expect_err("optionalMissingFails mutant must diverge from Config::resolve");
  assert_eq!(mismatch.action, "runResolve");
  assert_eq!(mismatch.field, "phase");
  assert_eq!(mismatch.expected, "error");
  assert_eq!(mismatch.actual, "resolved");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_reverse_merge_order() {
  let mismatch = run_mbt(
    SPEC,
    "initReverseMergeOrder",
    MUTANT_SAMPLES,
    "config_resolution_mbt_test::config_resolution_rejects_reverse_merge_order",
    replay_traces,
  )
  .expect_err("reverseMergeOrder mutant must diverge from Config::resolve");
  assert_eq!(mismatch.action, "runResolve");
  assert!(
    mismatch.field == "resolvedKeys" || mismatch.field == "phase",
    "expected merge-order divergence on resolvedKeys or phase, got {mismatch:?}"
  );
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_self_reference_reads_current_value() {
  let mismatch = run_mbt(
    SPEC,
    "initSelfReferenceReadsCurrentValue",
    MUTANT_SAMPLES,
    "config_resolution_mbt_test::config_resolution_rejects_self_reference_reads_current_value",
    replay_traces,
  )
  .expect_err("selfReferenceReadsCurrentValue mutant must diverge from Config::resolve");
  assert_eq!(mismatch.action, "runResolve");
  assert_eq!(mismatch.field, "phase");
  assert_eq!(mismatch.expected, "error");
  assert_eq!(mismatch.actual, "resolved");
}
