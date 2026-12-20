// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay `DurableStateError::is_revision_conflict` classification across equal/unequal revisions
//! and all non-conflict error variants.

use std::collections::BTreeMap;

use fraktor_persistence_port::durable_state::DurableStateError;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Step {
  action: String,
  #[serde(flatten)]
  output: Output,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Output {
  error_kind: String,
  expected: u64,
  actual: u64,
  conflict: bool,
}

fn observe(error: Option<&DurableStateError>) -> Output {
  match error {
    | None => Output { error_kind: "none".into(), expected: 0, actual: 0, conflict: false },
    | Some(err) => {
      let (error_kind, expected, actual) = match err {
        | DurableStateError::RevisionConflict { expected, actual } => ("revision_conflict", *expected, *actual),
        | DurableStateError::Rejected(_) => ("rejected", 0, 0),
        | DurableStateError::IoFailure(_) => ("io_failure", 0, 0),
        | DurableStateError::Serialization(_) => ("serialization", 0, 0),
        | DurableStateError::Unavailable(_) => ("unavailable", 0, 0),
      };
      Output { error_kind: error_kind.into(), expected, actual, conflict: err.is_revision_conflict() }
    },
  }
}

fn build_other_variant(kind: &str) -> DurableStateError {
  match kind {
    | "rejected" => DurableStateError::Rejected("rejected".into()),
    | "io_failure" => DurableStateError::IoFailure("io failure".into()),
    | "serialization" => DurableStateError::Serialization("serialization failure".into()),
    | "unavailable" => DurableStateError::Unavailable("unavailable".into()),
    | other => panic!("unknown non-conflict variant {other}"),
  }
}

fn eval_step(step: &Step) -> Output {
  match step.action.as_str() {
    | "init" => observe(None),
    | name if name == format!("classifyConflict({}, {})", step.output.expected, step.output.actual) => {
      let error = DurableStateError::RevisionConflict { expected: step.output.expected, actual: step.output.actual };
      observe(Some(&error))
    },
    | name if name == format!("classifyOther({:?})", step.output.error_kind) => {
      let error = build_other_variant(&step.output.error_kind);
      observe(Some(&error))
    },
    | other => panic!("unknown stimulus {other}"),
  }
}

fn replay(json: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  for (name, steps) in runs {
    for (index, step) in steps.iter().enumerate() {
      let actual = serde_json::to_value(eval_step(step)).unwrap();
      let expected = serde_json::to_value(&step.output).unwrap();
      for (field, want) in expected.as_object().unwrap() {
        let got = &actual[field];
        if want != got {
          let action = step.action.split('(').next().unwrap();
          return Err(format!("{name} step {index} {action}.{field}: expected {want}, got {got}"));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn state_error_replays_all_runs() {
  let traces = include_str!("persistence_state_error_traces.json");
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 3);
  assert_eq!(replay(traces), Ok(()));
}

#[test]
fn state_error_rejects_broken_traces() {
  assert_eq!(
    replay(include_str!("persistence_state_error_BugRequireUnequalRevisions_traces.json")),
    Err("conflictRevisionsTest step 1 classifyConflict.conflict: expected false, got true".into())
  );
  assert_eq!(
    replay(include_str!("persistence_state_error_BugClassifyOtherAsConflict_traces.json")),
    Err("otherVariantsTest step 1 classifyOther.conflict: expected true, got false".into())
  );
}
