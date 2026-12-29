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

use alloc::{boxed::Box, vec, vec::Vec};
use core::mem;

use super::StageContext;
use crate::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, StageLogic},
  sync::{Arc, LockCell},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const STAGE: usize = 0;
const RECEIVER: usize = 1;

type Log = Arc<LockCell<Vec<&'static str>>>;

fn note(log: &Log, entry: &'static str) {
  log.with(|entries| entries.push(entry));
}

/// Notes what the receiver gets, and asks for nothing by itself.
struct Receiver(Log);

impl InHandler for Receiver {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    note(&self.0, cx.grab(IN)?);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    note(&self.0, "completed");
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    note(&self.0, "failed");
    Ok(())
  }
}

/// A stage with one outlet, and a receiver that asks when the test says so.
struct Bench {
  interpreter: GraphInterpreter,
  log: Log,
}

impl Bench {
  fn new() -> Self {
    let log = Log::new(LockCell::new(Vec::new()));
    let mut receiver = StageLogic::new(vec![0], vec![]);
    receiver.set_in_handler(0, Box::new(Receiver(log.clone())));
    let mut interpreter = GraphInterpreter::new(
      vec![StageLogic::new(vec![], vec![0]), receiver],
      vec![Connection::new(Some((STAGE, 0)), Some((RECEIVER, 0)))],
    );
    interpreter.init();
    Self { interpreter, log }
  }

  /// Runs `act` in the stage, as a handler of it would.
  fn stage(&mut self, act: impl FnOnce(&mut StageContext<'_>, &Log) -> Result<(), StreamError>) {
    let log = self.log.clone();
    self.interpreter.with_stage_context(STAGE, |cx| act(cx, &log)).expect("the stage is alive").expect("no failure");
    self.interpreter.execute(100);
  }

  fn ask(&mut self) {
    self.interpreter.with_stage_context(RECEIVER, |cx| cx.pull(IN)).expect("the receiver is alive").expect("a pull");
    self.interpreter.execute(100);
  }

  /// What was noted since the last call.
  fn noted(&self) -> Vec<&'static str> {
    self.log.with(mem::take)
  }
}

/// Emits `element` with a callback that notes `called` and then emits `added`.
fn emit_then(
  cx: &mut StageContext<'_>,
  log: &Log,
  element: &'static str,
  called: &'static str,
  added: &'static [&'static str],
) -> Result<(), StreamError> {
  let log = log.clone();
  cx.emit_and_then(OUT, element, move |cx| {
    note(&log, called);
    added.iter().try_for_each(|element| cx.emit(OUT, *element)).map_err(StreamError::from_protocol)
  })
}

/// `GraphStage.scala:1241-1244`.
#[test]
fn a_waiting_demand_runs_the_callback_at_once() {
  let mut bench = Bench::new();
  bench.ask();
  bench.stage(|cx, log| {
    emit_then(cx, log, "a", "after a", &[])?;
    note(log, "emitted");
    Ok(())
  });
  assert_eq!(bench.noted(), ["after a", "emitted", "a"]);
}

/// `GraphStage.scala:1245-1246,1345-1352`.
#[test]
fn without_a_demand_the_callback_waits_for_the_push() {
  let mut bench = Bench::new();
  bench.stage(|cx, log| emit_then(cx, log, "a", "after a", &[]));
  assert_eq!(bench.noted(), Vec::<&str>::new());
  bench.ask();
  assert_eq!(bench.noted(), ["after a", "a"]);
}

/// `GraphStage.scala:1283-1295,1314-1321`.
#[test]
fn an_element_of_the_callback_goes_behind_the_waiting_ones() {
  let mut bench = Bench::new();
  bench.stage(|cx, log| {
    emit_then(cx, log, "a", "after a", &["d"])?;
    cx.emit_multiple(OUT, ["b", "c"]).map_err(StreamError::from_protocol)
  });
  (0..4).for_each(|_| bench.ask());
  assert_eq!(bench.noted(), ["after a", "a", "b", "c", "d"]);
}

/// `GraphStage.scala:1283-1286`: with nothing else in the queue, everything that the callback emits stays.
#[test]
fn every_element_of_the_callback_stays_in_an_empty_queue() {
  let mut bench = Bench::new();
  bench.stage(|cx, log| emit_then(cx, log, "a", "after a", &["b", "c", "d"]));
  (0..4).for_each(|_| bench.ask());
  assert_eq!(bench.noted(), ["after a", "a", "b", "c", "d"]);
}

/// `GraphStage.scala:1296-1306`: the completion moves behind the element of the callback.
#[test]
fn a_waiting_completion_lets_the_element_of_the_callback_pass() {
  let mut bench = Bench::new();
  bench.stage(|cx, log| {
    emit_then(cx, log, "a", "after a", &["b"])?;
    cx.complete_stage();
    Ok(())
  });
  bench.ask();
  assert_eq!(bench.noted(), ["after a", "a"]);
  bench.ask();
  assert_eq!(bench.noted(), ["b", "completed"]);
}

/// `GraphStage.scala:1323-1329`: `dequeueHeadAndAddToTail` cuts off all but the first element.
#[test]
fn a_waiting_completion_keeps_only_the_first_element_of_the_callback() {
  let mut bench = Bench::new();
  bench.stage(|cx, log| {
    emit_then(cx, log, "a", "after a", &["b", "c", "d"])?;
    cx.complete_stage();
    Ok(())
  });
  bench.ask();
  bench.ask();
  assert_eq!(bench.noted(), ["after a", "a", "b", "completed"]);
}

/// `GraphStage.scala:1147-1157,1323-1329`: the elements of one `emit_multiple` wait in one entry, so the
/// completion moves behind all of them.
#[test]
fn a_waiting_completion_lets_a_whole_emit_multiple_of_the_callback_pass() {
  let mut bench = Bench::new();
  bench.stage(|cx, _| {
    cx.emit_and_then(OUT, "a", |cx| cx.emit_multiple(OUT, ["b", "c", "d"]).map_err(StreamError::from_protocol))?;
    cx.complete_stage();
    Ok(())
  });
  (0..4).for_each(|_| bench.ask());
  assert_eq!(bench.noted(), ["a", "b", "c", "d", "completed"]);
}

/// A queue in which the callback of `a` has added `c`, `d` and `e` behind `b`, after `asks` elements.
fn chained_behind_another(asks: usize) -> Bench {
  let mut bench = Bench::new();
  bench.stage(|cx, log| {
    emit_then(cx, log, "a", "after a", &["c", "d", "e"])?;
    cx.emit(OUT, "b").map_err(StreamError::from_protocol)
  });
  (0..asks).for_each(|_| bench.ask());
  bench
}

/// `GraphStage.scala:1314-1321`: only the first element of the callback became the tail.
#[test]
fn a_later_emission_replaces_what_hangs_behind_the_tail() {
  let mut bench = chained_behind_another(1);
  bench.stage(|cx, _| cx.emit(OUT, "f").map_err(StreamError::from_protocol));
  (0..4).for_each(|_| bench.ask());
  assert_eq!(bench.noted(), ["after a", "a", "b", "c", "f"]);
}

/// `GraphStage.scala:1314-1321,1336-1340`: `c` is still the tail after it has left the queue.
#[test]
fn an_emission_behind_a_tail_that_is_gone_is_lost() {
  let mut bench = chained_behind_another(3);
  bench.stage(|cx, _| cx.emit(OUT, "f").map_err(StreamError::from_protocol));
  bench.ask();
  bench.ask();
  assert_eq!(bench.noted(), ["after a", "a", "b", "c", "d", "e"]);
  bench.stage(|cx, _| cx.emit(OUT, "g").map_err(StreamError::from_protocol));
  bench.ask();
  assert_eq!(bench.noted(), ["g"]);
}

/// The same for a completion: the outlet stays open.
#[test]
fn a_completion_behind_a_tail_that_is_gone_is_lost() {
  let mut bench = chained_behind_another(3);
  bench.stage(|cx, _| {
    cx.complete(OUT);
    Ok(())
  });
  bench.ask();
  bench.ask();
  assert_eq!(bench.noted(), ["after a", "a", "b", "c", "d", "e"]);
  bench.stage(|cx, _| {
    cx.complete(OUT);
    Ok(())
  });
  assert_eq!(bench.noted(), ["completed"]);
}

/// `GraphStage.scala:910-914,1379-1382`: the second completion handles the next pull, and `complete` finds it
/// in place, so that it only adds another one.
#[test]
fn two_waiting_completions_never_complete() {
  let mut bench = Bench::new();
  bench.stage(|cx, _| {
    cx.emit(OUT, "a").map_err(StreamError::from_protocol)?;
    cx.complete(OUT);
    cx.complete_stage();
    Ok(())
  });
  bench.ask();
  bench.ask();
  assert_eq!(bench.noted(), ["a"]);
}

/// `GraphStage.scala:1288-1306`: the callback of `d` finds a tail that is gone. The completion that is next
/// then waits behind what this callback emits.
#[test]
fn a_completion_waits_for_an_emission_that_nothing_leads_to() {
  let mut bench = Bench::new();
  bench.stage(|cx, _| {
    cx.emit_and_then(OUT, "a", |cx| {
      cx.emit(OUT, "c").map_err(StreamError::from_protocol)?;
      cx.emit_and_then(OUT, "d", |cx| cx.emit(OUT, "e").map_err(StreamError::from_protocol))?;
      cx.complete(OUT);
      Ok(())
    })?;
    cx.emit(OUT, "b").map_err(StreamError::from_protocol)
  });
  (0..4).for_each(|_| bench.ask());
  assert_eq!(bench.noted(), ["a", "b", "c", "d"]);
  bench.ask();
  assert_eq!(bench.noted(), ["e", "completed"]);
}

/// `GraphStage.scala:969-973,1283-1285`: the callback runs with the replaced handler back in place, so a
/// completion by it does not wait and drops what does.
#[test]
fn a_completion_by_the_callback_does_not_wait() {
  let mut bench = Bench::new();
  bench.stage(|cx, _| {
    cx.emit_and_then(OUT, "a", |cx| {
      cx.complete_stage();
      Ok(())
    })?;
    cx.emit(OUT, "b").map_err(StreamError::from_protocol)
  });
  bench.ask();
  assert_eq!(bench.noted(), ["a", "completed"]);
}

/// `GraphStage.scala:955`: a failure drops the queue together with its callbacks.
#[test]
fn a_failure_drops_the_waiting_callback() {
  let mut bench = Bench::new();
  bench.stage(|cx, log| {
    emit_then(cx, log, "a", "after a", &[])?;
    cx.fail_stage(StreamError::from_message("the stage failed"));
    Ok(())
  });
  assert_eq!(bench.noted(), ["failed"]);
}

/// A callback that fails fails the stage, as an exception from `andThen` does in Pekko.
#[test]
fn a_failing_callback_fails_the_stage() {
  let mut bench = Bench::new();
  bench.stage(|cx, _| cx.emit_and_then(OUT, "a", |_| Err(StreamError::from_message("the callback failed"))));
  bench.ask();
  assert_eq!(bench.noted().last(), Some(&"failed"));
}

/// `GraphStage.scala:1262-1270`.
#[test]
fn an_abort_drops_the_waiting_callback() {
  let mut bench = Bench::new();
  bench.stage(|cx, log| {
    emit_then(cx, log, "a", "after a", &[])?;
    cx.abort_emitting(OUT);
    emit_then(cx, log, "b", "after b", &[])
  });
  bench.ask();
  assert_eq!(bench.noted(), ["after b", "b"]);
}
