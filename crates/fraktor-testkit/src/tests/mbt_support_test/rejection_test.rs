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

use super::*;

#[test]
fn temp_dir_allocates_fresh_name_without_touching_existing_dir() {
  let sandbox = TempDir::new("fraktor-testkit-mbt-collision");
  let prefix = "fraktor-testkit-mbt-dup";
  let existing = sandbox.path().join(format!("{prefix}-{}-0", process::id()));
  fs::create_dir(&existing).expect("create pre-existing dir");
  let sentinel = existing.join("sentinel.txt");
  fs::write(&sentinel, "keep").expect("write sentinel");

  let allocated_path = {
    let allocated = TempDir::new_in(sandbox.path(), prefix);
    assert_ne!(allocated.path(), existing);
    assert!(allocated.path().is_dir());
    assert_eq!(fs::read_to_string(&sentinel).expect("read sentinel"), "keep");
    allocated.path().to_path_buf()
  };

  assert!(!allocated_path.exists());
  assert!(existing.is_dir());
  assert_eq!(fs::read_to_string(&sentinel).expect("sentinel survives drop"), "keep");
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct SyntheticState {
  a: i32,
  b: i32,
}

#[derive(Default)]
struct SyntheticDriver {
  state: SyntheticState,
}

impl Driver for SyntheticDriver {
  type State = SyntheticState;

  fn step(&mut self, _step: &Step) -> Result {
    Ok(())
  }
}

impl State<SyntheticDriver> for SyntheticState {
  fn from_driver(driver: &SyntheticDriver) -> Result<Self> {
    Ok(driver.state.clone())
  }
}

fn replay_synthetic_traces(
  mut observed: ObservedDriver<SyntheticDriver>,
  traces: &[&[(&str, SyntheticState, SyntheticState)]],
) -> Result {
  for trace in traces {
    for (action, model_state, impl_state) in *trace {
      let starts_trace = matches!(*action, "init" | "Init");
      let should_run = observed.observation.borrow_mut().begin_step(action, starts_trace);
      if should_run {
        observed.driver.state = impl_state.clone();
      }
      let model = ObservedState { state: Some(model_state.clone()), observation: None };
      let actual = ObservedState::from_driver(&observed)?;
      if model != actual {
        return Err(io::Error::other("State invariant failed").into());
      }
    }
  }
  Ok(())
}

#[test]
fn rejected_verdict_rejects_partial_trace_match_regardless_of_order() {
  let matching_trace: &[(&str, SyntheticState, SyntheticState)] = &[
    ("init", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("act", SyntheticState { a: 1, b: 0 }, SyntheticState { a: 0, b: 0 }),
  ];
  let wrong_diff_trace: &[(&str, SyntheticState, SyntheticState)] = &[
    ("init", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("act", SyntheticState { a: 0, b: 1 }, SyntheticState { a: 0, b: 0 }),
  ];
  let make_expectation = || RejectionExpectation {
    at: Some("act"),
    differs: |model: &SyntheticState, rust: &SyntheticState| model.a != rust.a,
    is_trace_start: default_trace_start,
    expected_traces: Some(2),
  };

  let matching_first =
    rejected_with_expectation("partial", SyntheticDriver::default(), make_expectation(), |observed| {
      replay_synthetic_traces(observed, &[matching_trace, wrong_diff_trace])
    });
  let wrong_first = rejected_with_expectation("partial", SyntheticDriver::default(), make_expectation(), |observed| {
    replay_synthetic_traces(observed, &[wrong_diff_trace, matching_trace])
  });

  assert!(matching_first.is_err(), "matching trace first must still reject partial mutant: {matching_first:?}");
  assert!(wrong_first.is_err(), "wrong-diff trace first must reject partial mutant: {wrong_first:?}");
  assert_eq!(matching_first, wrong_first, "verdict must be independent of trace order");
}

#[test]
fn rejected_verdict_accepts_when_every_failing_trace_matches_in_any_order() {
  let matching_trace: &[(&str, SyntheticState, SyntheticState)] = &[
    ("init", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("act", SyntheticState { a: 1, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("other", SyntheticState { a: 0, b: 9 }, SyntheticState { a: 0, b: 0 }),
  ];
  let clean_trace: &[(&str, SyntheticState, SyntheticState)] = &[
    ("init", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
    ("act", SyntheticState { a: 0, b: 0 }, SyntheticState { a: 0, b: 0 }),
  ];
  let make_expectation = || RejectionExpectation {
    at: Some("act"),
    differs: |model: &SyntheticState, rust: &SyntheticState| model.a != rust.a,
    is_trace_start: default_trace_start,
    expected_traces: Some(2),
  };

  assert_eq!(
    rejected_with_expectation("subset-clean", SyntheticDriver::default(), make_expectation(), |observed| {
      replay_synthetic_traces(observed, &[matching_trace, clean_trace])
    }),
    Ok(())
  );
  assert_eq!(
    rejected_with_expectation("subset-clean", SyntheticDriver::default(), make_expectation(), |observed| {
      replay_synthetic_traces(observed, &[clean_trace, matching_trace])
    }),
    Ok(())
  );
}

#[test]
fn replay_error_preserves_the_cause_and_expected_action() {
  let failure: Result = Err(
    io::Error::other("quint-shim: quint was terminated by signal 9 (SIGKILL); stdout (0 bytes, last 0 shown): \"\"")
      .into(),
  );
  let expectation = RejectionExpectation {
    at: Some("act"),
    differs: |_, _| false,
    is_trace_start: default_trace_start,
    expected_traces: None,
  };
  let verdict = rejected_with_expectation("omit-log", SyntheticDriver::default(), expectation, |_| {
    failure.map_err(|error| error.context("Quint returned non-zero code."))
  });

  assert_eq!(
    verdict,
    Err(String::from(
      "omit-log: expected a rejection after act, got replay error `Quint returned non-zero code.: quint-shim: quint was terminated by signal 9 (SIGKILL); stdout (0 bytes, last 0 shown): \"\"`"
    ))
  );
}
