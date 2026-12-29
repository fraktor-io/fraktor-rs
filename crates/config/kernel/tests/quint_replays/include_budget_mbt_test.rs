// SPDX-License-Identifier: Apache-2.0

//! Replay one load per Quint trace against the domain's `IncludeBudget` (#1019).

use fraktor_config_domain::include::{IncludeBudget, IncludeError};
use fraktor_config_kernel::value::ConfigValue;

use crate::mbt_support_test::{extract_states, field_bigint, field_str, run_mbt, Walks};

const SPEC: &str = "../domain/specs/boundary/include_budget_boundary.qnt";
const WALKS: Walks = Walks { main: "include_budget_boundary", init: "init", step: "step", samples: 20 };

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
  Enter,
  Leave,
  Consume(u64),
}

/// Result, open documents and cumulative bytes after the call.
type Answer = (Result<(), IncludeError>, u32, u64);

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  step: usize,
  call: Call,
  model: Answer,
  actual: Answer,
}

fn member<'a>(value: &'a ConfigValue, key: &str) -> &'a ConfigValue {
  let ConfigValue::Object(object) = value else {
    panic!("expected an object with `{key}`, got {value:?}");
  };
  object.get(key).unwrap_or_else(|| panic!("no `{key}` in {value:?}"))
}

fn counters(value: &ConfigValue) -> (u32, u64) {
  (field_bigint(value, "depth").try_into().expect("u32 depth"), field_bigint(value, "bytes"))
}

fn answer(state: &ConfigValue) -> Answer {
  let result = match field_str(member(state, "outcome"), "tag") {
    | "Accepted" => Ok(()),
    | "DepthExceeded" => Err(IncludeError::DepthExceeded),
    | "DepthUnderflow" => Err(IncludeError::DepthUnderflow),
    | "BytesExceeded" => Err(IncludeError::BytesExceeded),
    | other => panic!("unknown outcome {other}"),
  };
  let (depth, bytes) = counters(member(state, "current"));
  (result, depth, bytes)
}

fn replay(trace: &ConfigValue) -> Result<Vec<(Call, Answer)>, Mismatch> {
  let (start, steps) = extract_states(trace).split_first().expect("initial budget");
  let begin = member(start, "lastAction");
  assert_eq!(field_str(begin, "tag"), "Begin");
  let (depth, bytes) = counters(member(begin, "value"));
  let mut budget = IncludeBudget::new(depth, bytes);
  assert_eq!(answer(member(start, "state")), (Ok(()), budget.depth(), budget.bytes()));
  let mut calls = Vec::new();
  for (index, entry) in steps.iter().enumerate() {
    let action = member(entry, "lastAction");
    let (call, result) = match field_str(action, "tag") {
      | "Enter" => (Call::Enter, budget.enter()),
      | "Leave" => (Call::Leave, budget.leave()),
      | "Consume" => {
        let n = field_bigint(action, "value");
        (Call::Consume(n), budget.consume(n))
      },
      | other => panic!("unknown call {other}"),
    };
    let model = answer(member(entry, "state"));
    let actual = (result, budget.depth(), budget.bytes());
    if model != actual {
      return Err(Mismatch { step: index + 1, call, model, actual });
    }
    calls.push((call, actual));
  }
  Ok(calls)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn include_budget_matches_quint() {
  let calls = run_mbt(SPEC, WALKS, "include_budget_mbt_test::include_budget_matches_quint", |traces| {
    traces.iter().flat_map(|trace| replay(trace).expect("budget diverged")).collect::<Vec<_>>()
  });
  for observation in [
    (Call::Enter, (Ok(()), 2, 3)),
    (Call::Enter, (Err(IncludeError::DepthExceeded), 2, 3)),
    (Call::Leave, (Ok(()), 0, 3)),
    (Call::Leave, (Err(IncludeError::DepthUnderflow), 0, 0)),
    (Call::Consume(3), (Ok(()), 1, 5)),
    (Call::Consume(3), (Err(IncludeError::BytesExceeded), 0, 3)),
    (Call::Consume(u64::MAX), (Err(IncludeError::BytesExceeded), 2, 5)),
  ] {
    assert!(calls.contains(&observation), "missing budget transition {observation:?}");
  }
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn include_budget_rejects_each_mutant() {
  let walks = Walks { step: "mutantStep", samples: 8, ..WALKS };
  let expected = [
    Mismatch { step: 4, call: Call::Enter, model: (Ok(()), 3, 3), actual: (Err(IncludeError::DepthExceeded), 2, 3) },
    Mismatch { step: 4, call: Call::Leave, model: (Ok(()), 1, 0), actual: (Ok(()), 1, 3) },
    Mismatch {
      step: 4,
      call: Call::Consume(3),
      model: (Err(IncludeError::BytesExceeded), 2, 5),
      actual: (Err(IncludeError::BytesExceeded), 2, 3),
    },
  ];
  run_mbt(SPEC, walks, "include_budget_mbt_test::include_budget_rejects_each_mutant", |traces| {
    let mut seen = Vec::new();
    for trace in traces {
      let mismatch = replay(trace).expect_err("the fourth call must diverge");
      assert!(expected.contains(&mismatch), "unexpected divergence {mismatch:?}");
      seen.push(mismatch);
    }
    for mismatch in expected {
      assert!(seen.contains(&mismatch), "missing divergence {mismatch:?}");
    }
  });
}
