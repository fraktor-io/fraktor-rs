// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Destructors that panic while the timers of a stage or of a whole graph are released (#3901).
//!
//! Pekko cancels every timer behind the `postStop` of a stage and clears its references, and the JVM runs no code
//! of the user for that (`GraphStage.scala:1986-1992`, `GraphInterpreter.scala:381-410`). Two panics that meet end
//! the process, so each case where they could meet runs in a child process of this binary.

use std::{
  env,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerHandler, TimerKey},
  attributes::Attributes,
  error::StreamError,
  fusing::GraphInterpreterShell,
  interpreter::{Connection, GraphInterpreter},
  shape::InletId,
  stage::{CancellationStrategy, StageContext, StageLogic},
};

use super::{
  held_scheduler::HeldScheduler,
  owned_graph::OwnedGraph,
  stage_timer_tasks_test::{Discard, Island, SOURCE},
};

const IN_CHILD: &str = "FRAKTOR_STAGE_TIMER_RELEASE_CHILD";
/// The delays of the tasks whose cancellation panics.
const LOUD: [Duration; 2] = [Duration::from_millis(11), Duration::from_millis(12)];
/// The delay of a timer of a stage that goes on.
const QUIET: Duration = Duration::from_millis(10);

/// A handler whose destructor always panics.
struct Loud(Arc<AtomicUsize>);

impl TimerHandler for Loud {
  fn on_timer(&mut self, _: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    panic!("the exception of onTimer")
  }
}

impl Drop for Loud {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("the destructor of a handler")
  }
}

/// Counts the handlers and the tasks that are gone.
#[derive(Clone, Default)]
struct Gone {
  handlers: Arc<AtomicUsize>,
  tasks: Arc<AtomicUsize>,
}

impl Gone {
  fn handler(&self) -> Box<Loud> {
    Box::new(Loud(self.handlers.clone()))
  }

  /// Makes the cancellation of every [`LOUD`] task panic.
  fn listen(&self, scheduler: &HeldScheduler) {
    for delay in LOUD {
      let tasks = self.tasks.clone();
      scheduler.when_cancelled(delay, move || {
        tasks.fetch_add(1, Ordering::SeqCst);
        panic!("the cancellation of a task")
      });
    }
  }

  fn counts(&self) -> (usize, usize) {
    (self.handlers.load(Ordering::SeqCst), self.tasks.load(Ordering::SeqCst))
  }
}

/// Runs `body` in a child process of this binary, and fails when it ends with an error.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let (_, module) = module_path!().split_once("::").expect("a module of the test binary");
  let child = Command::new(env::current_exe().expect("the path of the test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("run the test binary");
  let errors = String::from_utf8_lossy(&child.stderr);
  assert!(child.status.success(), "{name} ended with {}: {errors}", child.status);
  let output = String::from_utf8_lossy(&child.stdout);
  assert!(output.contains("1 passed"), "the child ran no test: {output}");
}

fn registry() -> StageTimerRegistry {
  StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))))
}

fn keeps_going() -> StageLogic {
  let mut logic = StageLogic::new(vec![], vec![]);
  logic.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  logic
}

/// Schedules every [`LOUD`] timer of `stage`.
fn schedule_loud(timers: &StageTimerRegistry, stage: usize) {
  for (key, delay) in (0..).zip(LOUD) {
    timers.stage_timers(stage).schedule_once(TimerKey::new(key), delay).expect("wait for the actor");
  }
}

#[test]
fn every_handler_goes_with_a_graph_that_ends_before_it_starts() {
  in_a_child_process("every_handler_goes_with_a_graph_that_ends_before_it_starts", || {
    for abort in [false, true] {
      let (gone, timers) = (Gone::default(), registry());
      let stages = (0..3).map(|stage| {
        let mut logic = keeps_going();
        timers.install(&mut logic, stage, gone.handler());
        logic
      });
      let interpreter = GraphInterpreter::new(stages.collect(), vec![]);
      let mut shell = GraphInterpreterShell::with_interpreter(1, "unstarted", interpreter).with_timers(timers.clone());
      if abort {
        shell.try_abort(StreamError::from_message("the materialization fails"));
      } else {
        shell.complete();
      }
      assert_eq!(gone.counts(), (3, 0), "abort: {abort}");
      assert!((0..3).all(|stage| !timers.has_handler(stage)), "abort: {abort}");
    }
  });
}

#[test]
fn every_handler_goes_with_a_registry_that_nobody_ended() {
  in_a_child_process("every_handler_goes_with_a_registry_that_nobody_ended", || {
    let (gone, timers) = (Gone::default(), registry());
    for stage in 0..3 {
      timers.attach(stage, gone.handler());
    }
    drop(timers);
    assert_eq!(gone.counts(), (3, 0));
  });
}

/// The stages attach their handlers without a hook behind their `postStop`, so only the end of the island is left
/// to release both the tasks and the handlers.
#[test]
fn every_task_and_handler_goes_with_an_island() {
  in_a_child_process("every_task_and_handler_goes_with_an_island", || {
    let gone = Gone::default();
    let mut island = Island::start_with(|timers, _, tasks| {
      gone.listen(tasks);
      for stage in [SOURCE, SOURCE + 1] {
        timers.attach(stage, gone.handler());
        schedule_loud(timers, stage);
      }
      (vec![keeps_going(), keeps_going()], vec![])
    });
    assert_eq!(LOUD.map(|delay| island.tasks.live(delay)), [2, 2]);
    island.materializer.shutdown();
    island.settle();
    assert_eq!(gone.counts(), (2, 4));
    assert_eq!(LOUD.map(|delay| island.tasks.live(delay)), [0, 0]);
    assert!(island.actor.is_terminated());
  });
}

#[test]
fn every_task_and_the_handler_go_with_their_stage() {
  in_a_child_process("every_task_and_the_handler_go_with_their_stage", || {
    let gone = Gone::default();
    let mut stops = None;
    let mut island = Island::start_with(|timers, _, tasks| {
      gone.listen(tasks);
      let mut logic = keeps_going();
      timers.install(&mut logic, SOURCE, gone.handler());
      schedule_loud(timers, SOURCE);
      stops = Some(logic.async_callback(|cx, (): ()| {
        cx.complete_stage();
        Ok(())
      }));
      (vec![logic], vec![])
    });
    stops.expect("the callback of the stage").invoke(());
    island.settle();
    assert_eq!(gone.counts(), (1, 2));
    assert_eq!(LOUD.map(|delay| island.tasks.live(delay)), [0, 0]);
    island.schedule_once(0, QUIET);
    island.run(QUIET);
    assert_eq!(island.fired(), [0], "its neighbour goes on");
  });
}

/// The panic of `onTimer` fails the stage, and the panic of the destructor behind it fails the end of the stage.
#[test]
fn a_handler_goes_behind_the_panic_of_its_own_timer() {
  in_a_child_process("a_handler_goes_behind_the_panic_of_its_own_timer", || {
    let gone = Gone::default();
    let mut island = Island::start_with(|timers, _, tasks| {
      gone.listen(tasks);
      let mut logic = keeps_going();
      timers.install(&mut logic, SOURCE, gone.handler());
      schedule_loud(timers, SOURCE);
      (vec![logic], vec![])
    });
    island.run(LOUD[0]);
    assert_eq!(gone.counts(), (1, 2));
    assert_eq!(LOUD.map(|delay| island.tasks.live(delay)), [0, 0]);
    island.schedule_once(0, QUIET);
    island.run(QUIET);
    assert_eq!(island.fired(), [0], "its neighbour goes on");
  });
}

/// The ways in which `onTimer` ends its own stage.
#[derive(Clone, Copy, Debug)]
enum End {
  Panics,
  Fails,
  Completes,
}

/// A handler that ends its stage, and whose destructor panics.
struct Ends(End);

impl TimerHandler for Ends {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    match self.0 {
      | End::Panics => panic!("the exception of onTimer"),
      | End::Fails => Err(StreamError::from_message("the failure of onTimer")),
      | End::Completes => {
        cx.complete_stage();
        Ok(())
      },
    }
  }
}

impl Drop for Ends {
  fn drop(&mut self) {
    panic!("the destructor of a handler")
  }
}

/// Without an actor the owner of the graph delivers the timers. The handler is back before its stage ends, as with
/// an actor, so the panic of its destructor is a failure of that end (`GraphInterpreter.scala:859-868`).
#[test]
fn a_handler_fails_the_end_of_its_stage_without_an_actor() {
  for end in [End::Panics, End::Fails, End::Completes] {
    let mut graph = OwnedGraph::start(|timers| {
      let mut logic = keeps_going();
      logic.set_label("timed");
      timers.install(&mut logic, 0, Box::new(Ends(end)));
      timers.stage_timers(0).schedule_once(TimerKey::new(0), QUIET).expect("wait in the queue");
      vec![logic]
    });
    assert_eq!(graph.fire_at(QUIET), 1, "{end:?}");
    let logs: Vec<_> = graph.records.all().into_iter().map(|record| record.message).collect();
    assert_eq!(logs, ["Error during postStop in [timed]: the destructor of a handler"], "{end:?}");
    assert!(!graph.timers.has_handler(0), "{end:?}");
  }
}

/// `runAsyncInput` skips a stage that has stopped (`GraphInterpreter.scala:583-584`), so its handler neither runs
/// nor moves.
#[test]
fn a_timer_behind_the_end_of_its_stage_runs_nothing() {
  let gone = Gone::default();
  let mut graph = OwnedGraph::start(|timers| {
    timers.attach(0, gone.handler());
    timers.stage_timers(0).schedule_once(TimerKey::new(0), QUIET).expect("wait in the queue");
    vec![keeps_going()]
  });
  graph.on(0, |cx| {
    cx.complete_stage();
    Ok(())
  });
  assert!(graph.interpreter.stage(0).is_finalized());
  assert_eq!(graph.fire_at(QUIET), 0);
  assert_eq!(gone.counts(), (0, 0));
  assert!(graph.timers.has_handler(0));
}

/// The tasks of `AfterDelay` cancellations go in front of the timers when the island ends.
#[test]
fn every_delayed_cancellation_goes_with_an_island() {
  in_a_child_process("every_delayed_cancellation_goes_with_an_island", || {
    let gone = Gone::default();
    let mut island = Island::start_with(|timers, _, tasks| {
      gone.listen(tasks);
      let (mut stages, mut connections) = (Vec::new(), Vec::new());
      for (port, delay) in LOUD.into_iter().enumerate() {
        let mut source = StageLogic::new(vec![], vec![port]);
        source.set_pre_start(|cx| {
          cx.set_keep_going(true);
          Ok(())
        });
        let mut sink = StageLogic::new(vec![port], vec![]);
        sink.set_in_handler(0, Box::new(Discard));
        let strategy = CancellationStrategy::after_delay(delay, CancellationStrategy::CompleteStage);
        sink.set_attributes(&Attributes::cancellation_strategy(strategy));
        sink.set_pre_start(|cx| {
          cx.cancel(InletId::new(0), None);
          Ok(())
        });
        let first = SOURCE + stages.len();
        connections.push(Connection::new(Some((first, 0)), Some((first + 1, 0))));
        stages.extend([source, sink]);
      }
      timers.attach(SOURCE, gone.handler());
      (stages, connections)
    });
    assert_eq!(LOUD.map(|delay| island.tasks.live(delay)), [1, 1]);
    island.materializer.shutdown();
    island.settle();
    assert_eq!(gone.counts(), (1, 2));
    assert_eq!(LOUD.map(|delay| island.tasks.live(delay)), [0, 0]);
    assert!(island.actor.is_terminated());
  });
}
