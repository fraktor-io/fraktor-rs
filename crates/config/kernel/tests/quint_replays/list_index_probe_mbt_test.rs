// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `list_index_probe_boundary.qnt` against
//! `fraktor_config_domain::env::ListIndexProbe` (#1017).
//!
//! The walks take the steps that a caller can take. The end of the index range is `u64::MAX` calls away, so
//! `list_index_probe_test.rs` in the domain crate starts just before it.

use fraktor_config_domain::env::ListIndexProbe;
use fraktor_config_kernel::value::ConfigValue;

use crate::mbt_support_test::{extract_states, field_bigint, field_str, run_mbt, Walks};

const SPEC: &str = "../domain/specs/boundary/list_index_probe_boundary.qnt";
const SAMPLES: usize = 20;

const fn walks(step: &'static str) -> Walks {
  Walks { main: "list_index_probe_boundary", init: "init", step, samples: SAMPLES }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
  Begin,
  Record(bool),
}

/// What the probe answers: the next index and the count.
type Answer = (Option<u64>, u64);

/// The first call after which the probe answers something else than the model.
#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  call: Call,
  model: Answer,
  probe: Answer,
}

fn member<'a>(value: &'a ConfigValue, key: &str) -> &'a ConfigValue {
  let ConfigValue::Object(object) = value else {
    panic!("expected an object with `{key}`, got {value:?}");
  };
  object.get(key).unwrap_or_else(|| panic!("no `{key}` in {value:?}"))
}

fn call_of(step: &ConfigValue) -> Call {
  let action = member(step, "lastAction");
  match (field_str(action, "tag"), member(action, "value")) {
    | ("Begin", _) => Call::Begin,
    | ("Record", ConfigValue::Bool(present, _)) => Call::Record(*present),
    | _ => panic!("unknown action {action:?}"),
  }
}

fn answer_of(step: &ConfigValue) -> Answer {
  let state = member(step, "state");
  let index = member(state, "index");
  let next = match field_str(index, "tag") {
    | "Next" => Some(field_bigint(index, "value")),
    | "Stopped" => None,
    | other => panic!("unknown index `{other}`"),
  };
  (next, field_bigint(state, "count"))
}

/// Makes the calls of every walk on real probes. Returns each call with whether the probe had stopped before it.
fn replay_traces(traces: &[ConfigValue]) -> Result<Vec<(Call, bool)>, Mismatch> {
  let mut calls = Vec::new();
  for trace in traces {
    let mut probe = ListIndexProbe::new();
    for step in extract_states(trace) {
      let call = call_of(step);
      calls.push((call, probe.index().is_none()));
      match call {
        | Call::Begin => probe = ListIndexProbe::new(),
        | Call::Record(present) => probe.record(present),
      }
      let (model, answer) = (answer_of(step), (probe.index(), probe.count()));
      if answer != model {
        return Err(Mismatch { call, model, probe: answer });
      }
    }
  }
  Ok(calls)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn list_index_probe_matches_quint_spec() {
  let calls =
    run_mbt(SPEC, walks("walk"), "list_index_probe_mbt_test::list_index_probe_matches_quint_spec", replay_traces)
      .expect("the probe must follow the spec");
  for present in [true, false] {
    for stopped in [true, false] {
      let call = (Call::Record(present), stopped);
      assert!(calls.contains(&call), "no walk has the call and the state before it of {call:?}");
    }
  }
}

/// A step that breaks one rule of the model, and where the probe leaves it.
const BROKEN: [(&str, Mismatch); 4] = [
  ("mutantWalkPassesTheGap", Mismatch { call: Call::Record(false), model: (Some(1), 0), probe: (None, 0) }),
  ("mutantWalkCountsTheGap", Mismatch { call: Call::Record(false), model: (None, 1), probe: (None, 0) }),
  ("mutantWalkKeepsTheIndex", Mismatch { call: Call::Record(true), model: (Some(0), 1), probe: (Some(1), 1) }),
  ("mutantWalkGoesOnAfterTheGap", Mismatch { call: Call::Record(true), model: (Some(1), 1), probe: (None, 0) }),
];

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn list_index_probe_rejects_each_broken_probe() {
  for (step, expected) in BROKEN {
    let mismatch = run_mbt(
      SPEC,
      walks(step),
      "list_index_probe_mbt_test::list_index_probe_rejects_each_broken_probe",
      replay_traces,
    )
    .expect_err("the probe must not follow a broken model");
    assert_eq!(mismatch, expected, "{step}");
  }
}
