// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `logging_test_kit_contract.qnt` on the real `LoggingTestKit`.

// Replays the runs of crates/actor-typed-testkit/bundle/specs/interface/logging_test_kit_contract.qnt
// on the real LoggingTestKit (#1395). An `arm` step runs `expect` and replays
// the next steps inside its block, up to the `finish` that ends it; a
// `publish` step publishes an info event whose source names the logger. An
// `armType` step runs the `expect` of `LoggingTestKit::error_cause`, and a
// `publishFailure` step has an actor fail with that cause: in handling a
// message, or in its setup, which the kernel logs wrapped in
// `ActorInitializationException`. The fixtures come from
// scripts/quint_fixtures/logging_test_kit.py.

use std::{
  collections::BTreeMap,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor_kernel::kernel::actor::{logging::Info, supervision::ActorError};
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, TestError, TestKitSettings,
};
use serde::Deserialize;

const HIT: &str = "hit";

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  counted: Vec<(u32, u32)>,
  verdicts: Vec<(u32, String)>,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  kit: Observed,
}

struct Replay<'a> {
  kit: &'a ActorTestKit,
  counted: Arc<Mutex<BTreeMap<u32, u32>>>,
  verdicts: BTreeMap<u32, String>,
  next_id: u32,
}

/// The arguments of an action, `arm("a", 1, true)` giving `["a", "1", "true"]`.
fn arguments(action: &str) -> Vec<String> {
  let inner = &action[action.find('(').expect("an argument list") + 1..action.len() - 1];
  inner.split(',').map(|argument| argument.trim().trim_matches('"').to_owned()).collect()
}

impl<'a> Replay<'a> {
  fn new(kit: &'a ActorTestKit) -> Self {
    Self { kit, counted: Arc::default(), verdicts: BTreeMap::new(), next_id: 0 }
  }

  fn observe(&self) -> Observed {
    let counted = self.counted.lock().unwrap_or_else(PoisonError::into_inner);
    Observed {
      counted: counted.iter().map(|(id, count)| (*id, *count)).collect(),
      verdicts: self.verdicts.iter().map(|(id, verdict)| (*id, verdict.clone())).collect(),
    }
  }

  fn check(&self, row: &Row) -> Result<(), Box<Diverged>> {
    let kit = self.observe();
    if kit == row.state {
      Ok(())
    } else {
      Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), kit }))
    }
  }

  // Replays rows from `next` until the run ends or a `finish` ends the block
  // this call runs in; returns the index after the last row it took.
  fn replay(&mut self, rows: &[Row], mut next: usize) -> Result<usize, Box<Diverged>> {
    while let Some(row) = rows.get(next) {
      next += 1;
      match row.action.as_str() {
        | "init" => {},
        | "finish" => return Ok(next),
        | arm if arm.starts_with("arm(") => {
          next = self.arm(rows, row, next)?;
          continue;
        },
        | arm if arm.starts_with("armType(") => {
          next = self.arm(rows, row, next)?;
          continue;
        },
        | publish if publish.starts_with("publish(") => {
          let arguments = arguments(publish);
          let text = if arguments[1] == "true" { HIT } else { "miss" };
          self.kit.system().classic().event_stream().publish(Info::new(arguments[0].clone(), 0, text));
        },
        | failure if failure.starts_with("publishFailure(") => self.fail_an_actor(arguments(failure)[0] == "true"),
        | other => panic!("unmapped Quint action {other}"),
      }
      self.check(row)?;
    }
    Ok(next)
  }

  // Has an actor fail with a `TestError` and waits until it has stopped,
  // after the kernel has logged its failure.
  fn fail_an_actor(&self, in_setup: bool) {
    let probe = self.kit.create_test_probe::<()>();
    let actor = if in_setup {
      self.kit.spawn(Behaviors::try_setup::<(), _>(|_ctx| Err(ActorError::from(TestError::new("in setup")))))
    } else {
      let actor =
        self.kit.spawn(Behaviors::try_receive(|_ctx, _: ()| Err(ActorError::from(TestError::new("in receive")))));
      actor.tell(());
      actor
    };
    probe.expect_terminated(&actor);
  }

  // Runs an `expect` for the `arm` row and replays the following rows inside
  // its block. It checks the `arm` row inside the block, and the `finish` row
  // that ends it once `expect` has judged the count.
  fn arm(&mut self, rows: &[Row], row: &Row, next: usize) -> Result<usize, Box<Diverged>> {
    let by_type = row.action.starts_with("armType(");
    let mut arguments = arguments(&row.action);
    if by_type {
      // `armType` listens to the root logger.
      arguments.insert(0, String::new());
    }
    let id = self.next_id;
    self.next_id += 1;
    self.counted.lock().unwrap_or_else(PoisonError::into_inner).insert(id, 0);
    let counted = Arc::clone(&self.counted);
    let count = move || *counted.lock().unwrap_or_else(PoisonError::into_inner).entry(id).or_default() += 1;
    let expectation = if by_type {
      // The custom test runs after the cause filter, so it counts only the
      // events the filter accepts.
      LoggingTestKit::error_cause::<TestError>().with_custom(move |_| {
        count();
        true
      })
    } else {
      LoggingTestKit::custom(move |event| {
        let hit = event.message() == Some(HIT);
        if hit {
          count();
        }
        hit
      })
    };
    let mut expectation = expectation
      .with_occurrences(arguments[1].parse().expect("the occurrences"))
      .with_check_excess(arguments[2] == "true");
    if !arguments[0].is_empty() {
      expectation = expectation.with_logger_name(arguments[0].clone());
    }
    let kit = self.kit;
    let settings = TestKitSettings::with_time_factor(0.01 * TestKitSettings::default().time_factor());
    let mut inside: Option<Result<usize, Box<Diverged>>> = None;
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      expectation.expect_with_settings(kit.system(), settings, || {
        inside = Some(self.check(row).and_then(|()| self.replay(rows, next)));
      });
    }));
    let verdict = match outcome {
      | Ok(()) => "ok",
      | Err(failure) => match failure.downcast_ref::<String>() {
        | Some(text) if text.starts_with("Timeout") => "timeout",
        | Some(text) if text.starts_with("Received") => "excess",
        | _ => panic::resume_unwind(failure),
      },
    };
    self.verdicts.insert(id, verdict.to_owned());
    let after = inside.expect("the block runs")?;
    self.check(&rows[after - 1])?;
    Ok(after)
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut kit = ActorTestKit::new("LoggingTestKitMbt");
  let result = {
    let mut replay = Replay::new(&kit);
    replay.replay(rows, 0).map(|end| assert_eq!(end, rows.len(), "every row is replayed"))
  };
  kit.shutdown_test_kit();
  result
}

#[test]
fn logging_test_kit_replays_the_selected_runs() {
  let runs = runs(include_str!("logging_test_kit_traces.json"));
  assert_eq!(runs.len(), 12, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

// Replays the only run of a broken model's fixture, which must part from the
// real test kit at `step`, and hands both sides of that step to `parted`.
fn rejects(json: &str, run: &str, step: &str, parted: impl Fn(&Observed, &Observed) -> bool) {
  let runs = runs(json);
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [run], "the broken run is replayed");
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step: at, model, kit }) if at == step && parted(&model, &kit) => {},
      | Ok(()) => panic!("{run}: the test kit follows the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at {step}: {diverged:?}"),
    }
  }
}

// The broken appender lets every filter count an event. The real one counts
// it only with the newest filter.
#[test]
fn logging_test_kit_rejects_counting_an_event_with_every_filter() {
  rejects(
    include_str!("logging_test_kit_counts_every_filter_traces.json"),
    "nestedSameLoggerTest",
    "publish(\"a\", true)",
    |model, kit| model.counted == [(0, 1), (1, 1)] && kit.counted == [(0, 0), (1, 1)],
  );
}

// The broken expect passes with an excess event. The real one fails.
#[test]
fn logging_test_kit_rejects_ignoring_an_excess_event() {
  rejects(include_str!("logging_test_kit_ignores_excess_traces.json"), "excessTest", "finish", |model, kit| {
    model.verdicts == [(0, String::from("ok"))] && kit.verdicts == [(0, String::from("excess"))]
  });
}

// The broken expect leaves its filter armed. The real one removes it, so a
// later event is not counted by it.
#[test]
fn logging_test_kit_rejects_keeping_a_finished_filter() {
  rejects(
    include_str!("logging_test_kit_keeps_finished_filters_traces.json"),
    "removedFilterTest",
    "publish(\"a\", true)",
    |model, kit| model.counted == [(0, 1)] && kit.counted == [(0, 0)],
  );
}

// The broken type filter accepts a failure wrapped in
// ActorInitializationException by the type of the failure it wraps. The real
// one does not, as `isInstance` in Pekko.
#[test]
fn logging_test_kit_rejects_a_type_filter_matching_a_wrapped_failure() {
  rejects(
    include_str!("logging_test_kit_type_filter_matches_wrapped_traces.json"),
    "typeFilterSkipsWrappedFailureTest",
    "publishFailure(true)",
    |model, kit| model.counted == [(0, 1)] && kit.counted == [(0, 0)],
  );
}
