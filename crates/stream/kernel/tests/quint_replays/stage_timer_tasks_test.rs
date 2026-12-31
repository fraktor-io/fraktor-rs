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

//! Every timer of a stage is a task of its own on the scheduler of the system (#3793).
//!
//! Pekko v2.0.0: `scheduleOnce`, `scheduleWithFixedDelay` and `scheduleAtFixedRate` register one task
//! each, whose run is an async callback of that stage (`GraphStage.scala:1959-1980`, `:1998-2006`,
//! `:2024-2036`, `:2058-2070`). A replaced or cancelled timer, and every timer of a stopped stage,
//! cancels its task (`:1985-1991`, `:2090-2094`).

use std::{
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, actor_system::ActorSystem, scheduler::ScheduleError};
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  attributes::{Attributes, DispatcherAttribute},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  shape::InletId,
  stage::{
    callback::AsyncCallback, CancellationStrategy, InHandler, InOutHandler, OutHandler, StageContext, StageLogic,
  },
  stage_actor::StreamSupervisor,
};

use super::{held_scheduler::HeldScheduler, step_executor::StepExecutor};

const STEPPED: &str = "stream-test.stage-timer-tasks";
const KEY: TimerKey = TimerKey::STAGE;
const FAST: Duration = Duration::from_millis(10);
const SLOW: Duration = Duration::from_millis(20);
/// The delay of the timer that [`LastWords`] schedules in its `post_stop`.
const LAST: Duration = Duration::from_millis(30);
/// The first stage behind the two timed ones.
pub(crate) const SOURCE: usize = 2;
const TOO_LONG: Duration = Duration::from_secs(300 * 24 * 3600);

type Work = Box<dyn FnOnce(&mut StageContext<'_>, &StageTimers) -> Result<(), StreamError> + Send>;

struct Fired {
  stage: usize,
  fired: Arc<Mutex<Vec<usize>>>,
}

impl TimerHandler for Fired {
  fn on_timer(&mut self, _: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    self.fired.lock().unwrap().push(self.stage);
    Ok(())
  }
}

/// Two stages without ports in one island, on a clock and a scheduler that only the test moves.
pub(crate) struct Island {
  pub(crate) system: ActorSystem,
  pub(crate) materializer: StreamMaterializer,
  turns: StepExecutor,
  pub(crate) tasks: HeldScheduler,
  clock: Arc<ManualClock>,
  timers: StageTimerRegistry,
  stages: Vec<AsyncCallback<Work>>,
  fired: Arc<Mutex<Vec<usize>>>,
  pub(crate) actor: ActorRef,
}

impl Island {
  fn start() -> Self {
    Self::start_after(|_, _| {})
  }

  /// Runs `before` on the timers before an actor hosts them.
  fn start_after(before: impl FnOnce(&StageTimerRegistry, &ManualClock)) -> Self {
    Self::start_with(|timers, clock, _| {
      before(timers, clock);
      (vec![], vec![])
    })
  }

  /// Puts the stages of `more`, which its connections connect, behind the two timed ones.
  pub(crate) fn start_with(
    more: impl FnOnce(&StageTimerRegistry, &ManualClock, &HeldScheduler) -> (Vec<StageLogic>, Vec<Connection>),
  ) -> Self {
    let (turns, tasks) = (StepExecutor::default(), HeldScheduler::default());
    let mut system = StepExecutor::system_with("StageTimerTasks", &[(STEPPED, &turns)], tasks.setup());
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let shared = SharedClock::new(clock.clone());
    let timers = StageTimerRegistry::new(shared.clone());
    let fired = Arc::<Mutex<Vec<usize>>>::default();
    let mut logics = Vec::new();
    let mut stages = Vec::new();
    for stage in 0..2 {
      let mut logic = StageLogic::new(vec![], vec![]);
      logic.set_pre_start(|cx| {
        cx.set_keep_going(true);
        Ok(())
      });
      timers.install(&mut logic, stage, Box::new(Fired { stage, fired: fired.clone() }));
      let own = timers.stage_timers(stage);
      stages.push(logic.async_callback(move |cx, work: Work| work(cx, &own)));
      logics.push(logic);
    }
    let (more, connections) = more(&timers, &clock, &tasks);
    logics.extend(more);
    let attributes = Attributes::from_attribute(DispatcherAttribute::new(STEPPED));
    let materializer = StreamMaterializer::from_attributes(attributes).with_supervisor(&supervisor).with_clock(shared);
    let interpreter = GraphInterpreter::new(logics, connections);
    let actor = materializer.materialize_interpreter(interpreter, Some(timers.clone())).expect("host the island");
    StepExecutor::await_runs(&mut system, &[&turns]);
    turns.settle(&mut system);
    Self { system, materializer, turns, tasks, clock, timers, stages, fired, actor }
  }

  /// Runs `work` in a turn of `stage`, and every turn that it causes.
  fn on(
    &mut self,
    stage: usize,
    work: impl FnOnce(&mut StageContext<'_>, &StageTimers) -> Result<(), StreamError> + Send + 'static,
  ) {
    self.stages[stage].invoke(Box::new(work));
    self.settle();
  }

  /// Takes every turn that is left.
  pub(crate) fn settle(&mut self) {
    self.turns.settle(&mut self.system);
  }

  pub(crate) fn schedule_once(&mut self, stage: usize, delay: Duration) {
    self.on(stage, move |_, timers| once(timers, delay));
  }

  /// Takes a turn of the island that has nothing to do with a timer.
  fn unrelated_turn(&mut self) {
    self.on(0, |_, _| Ok(()));
  }

  pub(crate) fn run(&mut self, delay: Duration) {
    self.tasks.run(delay);
    self.settle();
  }

  /// The stages whose timers fired since the last question.
  pub(crate) fn fired(&self) -> Vec<usize> {
    mem::take(&mut self.fired.lock().unwrap())
  }

  fn live(&self) -> usize {
    self.tasks.live(FAST) + self.tasks.live(SLOW)
  }
}

impl Drop for Island {
  fn drop(&mut self) {
    StepExecutor::end(&mut self.system, &[&self.turns]);
  }
}

fn once(timers: &StageTimers, delay: Duration) -> Result<(), StreamError> {
  timers.schedule_once(KEY, delay).map_err(StreamError::from_error)
}

/// A source that notes its cancellation in the log of the fired timers, as [`SOURCE`].
struct CancelledSource(Arc<Mutex<Vec<usize>>>);

impl OutHandler for CancelledSource {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(SOURCE);
    cx.complete_stage();
    Ok(())
  }
}

pub(crate) struct Discard;

impl InHandler for Discard {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `AfterDelay` has a task of its own, whose run is an async callback (`GraphStage.scala:775-789`).
#[test]
fn a_delayed_cancellation_waits_for_its_own_task() {
  let cancelled = Arc::<Mutex<Vec<usize>>>::default();
  let (mut source, mut sink) = (StageLogic::new(vec![], vec![0]), StageLogic::new(vec![0], vec![]));
  source.set_out_handler(0, Box::new(CancelledSource(cancelled.clone())));
  sink.set_in_handler(0, Box::new(Discard));
  let strategy = CancellationStrategy::after_delay(FAST, CancellationStrategy::CompleteStage);
  sink.set_attributes(&Attributes::cancellation_strategy(strategy));
  sink.set_pre_start(|cx| {
    cx.cancel(InletId::new(0), None);
    Ok(())
  });
  let connection = Connection::new(Some((SOURCE, 0)), Some((SOURCE + 1, 0)));
  let mut island = Island::start_with(|_, _, _| (vec![source, sink], vec![connection]));
  assert_eq!(island.tasks.live(FAST), 1);
  island.schedule_once(0, SLOW);
  island.clock.advance(SLOW * 2);
  island.unrelated_turn();
  island.run(SLOW);
  assert_eq!(island.fired(), [0]);
  assert!(cancelled.lock().unwrap().is_empty(), "the task of the cancellation has not run");
  island.run(FAST);
  assert_eq!(*cancelled.lock().unwrap(), [SOURCE]);
  assert_eq!(island.live(), 0);
}

#[test]
fn no_turn_of_the_island_fires_a_timer_before_its_task_has_run() {
  let mut island = Island::start();
  island.schedule_once(0, FAST);
  island.schedule_once(1, SLOW);
  island.clock.advance(SLOW * 2);
  island.unrelated_turn();
  assert!(island.fired().is_empty(), "both deadlines have passed, but no task has run");
  island.run(FAST);
  assert_eq!(island.fired(), [0], "the task of one timer fires no other timer");
  island.unrelated_turn();
  assert!(island.fired().is_empty());
  island.run(SLOW);
  assert_eq!(island.fired(), [1]);
  assert_eq!(island.live(), 0);
}

#[test]
fn every_run_of_a_repeating_task_fires_its_own_timer_until_the_stage_cancels_it() {
  for fixed_rate in [false, true] {
    let mut island = Island::start();
    island.schedule_once(1, SLOW);
    island.on(0, move |_, timers| {
      if fixed_rate {
        timers.schedule_at_fixed_rate(KEY, FAST, SLOW)
      } else {
        timers.schedule_with_fixed_delay(KEY, FAST, SLOW)
      }
      .map_err(StreamError::from_error)
    });
    for _ in 0..2 {
      island.run(FAST);
      assert_eq!(island.fired(), [0], "fixed rate: {fixed_rate}");
    }
    assert!(island.timers.stage_timers(0).is_active(KEY));
    island.on(0, |_, timers| {
      timers.cancel(KEY);
      Ok(())
    });
    assert_eq!((island.tasks.live(FAST), island.tasks.live(SLOW)), (0, 1), "fixed rate: {fixed_rate}");
  }
}

#[test]
fn a_delivery_of_a_cancelled_or_replaced_timer_fires_nothing() {
  for replaced in [false, true] {
    let mut island = Island::start();
    island.schedule_once(0, FAST);
    // The turn that cancels the timer is ahead of the delivery in the mailbox.
    island.stages[0].invoke(Box::new(move |_, timers| {
      if replaced {
        return once(timers, SLOW);
      }
      timers.cancel(KEY);
      Ok(())
    }));
    island.run(FAST);
    assert!(island.fired().is_empty(), "replaced: {replaced}");
    assert_eq!(island.live(), usize::from(replaced));
    if replaced {
      island.run(SLOW);
      assert_eq!(island.fired(), [0]);
    }
  }
}

#[test]
fn replacing_a_timer_cancels_the_task_of_the_old_one() {
  let mut island = Island::start();
  island.schedule_once(0, FAST);
  island.schedule_once(0, SLOW);
  assert_eq!((island.tasks.live(FAST), island.tasks.live(SLOW)), (0, 1));
}

#[test]
fn a_stage_that_ends_cancels_its_own_tasks_only() {
  for fails in [false, true] {
    let mut island = Island::start();
    island.schedule_once(0, FAST);
    island.schedule_once(1, SLOW);
    island.on(0, move |cx, _| {
      if fails {
        return Err(StreamError::from_message("the stage fails"));
      }
      cx.complete_stage();
      Ok(())
    });
    assert_eq!((island.tasks.live(FAST), island.tasks.live(SLOW)), (0, 1), "fails: {fails}");
    island.run(SLOW);
    assert_eq!(island.fired(), [1], "fails: {fails}");
  }
}

#[test]
fn the_end_of_the_last_stage_leaves_no_task() {
  let mut island = Island::start();
  for stage in 0..2 {
    island.schedule_once(stage, FAST);
    island.on(stage, |cx, _| {
      cx.complete_stage();
      Ok(())
    });
  }
  assert!(island.actor.is_terminated());
  assert_eq!(island.live(), 0);
}

#[test]
fn a_shutdown_leaves_no_task() {
  let mut island = Island::start();
  island.schedule_once(0, FAST);
  island.schedule_once(1, SLOW);
  island.materializer.shutdown();
  island.settle();
  assert!(island.actor.is_terminated());
  assert_eq!(island.live(), 0);
}

/// A stage between a source and a sink that schedules one more timer when it stops.
struct LastWords {
  timers: StageTimers,
  tasks: HeldScheduler,
  /// How many tasks with the delay `LAST` waited at the end of `post_stop`.
  waiting: Arc<Mutex<Vec<usize>>>,
}

impl InOutHandler for LastWords {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), StreamError> {
    once(&self.timers, LAST)?;
    self.waiting.lock().unwrap().push(self.tasks.live(LAST));
    Ok(())
  }
}

/// `afterPostStop` cancels the tasks behind the `postStop` of the stage (`GraphStage.scala:1986-1992`).
#[test]
fn a_task_from_the_post_stop_of_a_stage_ends_with_the_stage() {
  let complete: fn() -> Result<(), StreamError> = || Ok(());
  let fail: fn() -> Result<(), StreamError> = || Err(StreamError::from_message("the stage fails"));
  for end in [Some(complete), Some(fail), None] {
    let waiting = Arc::<Mutex<Vec<usize>>>::default();
    let mut ends = None;
    let mut island = Island::start_with(|timers, _, tasks| {
      let stage = SOURCE + 1;
      let mut source = StageLogic::new(vec![], vec![0]);
      source.set_out_handler(0, Box::new(CancelledSource(Arc::default())));
      let mut last = StageLogic::new(vec![0], vec![1]);
      timers.install(&mut last, stage, Box::new(Fired { stage, fired: Arc::default() }));
      last.set_in_out_handler(Box::new(LastWords {
        timers: timers.stage_timers(stage),
        tasks: tasks.clone(),
        waiting: waiting.clone(),
      }));
      ends = Some(last.async_callback(|cx, end: fn() -> Result<(), StreamError>| {
        end()?;
        cx.complete_stage();
        Ok(())
      }));
      let mut sink = StageLogic::new(vec![1], vec![]);
      sink.set_in_handler(0, Box::new(Discard));
      let connections = (0..2).map(|port| Connection::new(Some((SOURCE + port, 0)), Some((stage + port, 0))));
      (vec![source, last, sink], connections.collect())
    });
    match end {
      | Some(end) => ends.expect("the callback of the stage").invoke(end),
      | None => island.materializer.shutdown(),
    }
    island.settle();
    assert_eq!(*waiting.lock().unwrap(), [1], "the scheduler has the task at the end of `post_stop`");
    assert_eq!(island.tasks.live(LAST), 0);
  }
}

#[test]
fn a_panic_in_a_stage_leaves_no_task_of_an_island_that_stopped() {
  let mut island = Island::start();
  island.schedule_once(0, FAST);
  island.schedule_once(1, SLOW);
  island.on(0, |_, _| panic!("the handler of a stage panics"));
  let ended = [island.timers.has_handler(0), island.timers.has_handler(1)].map(|runs| !runs);
  assert!(ended[0], "the stage that panicked has stopped");
  assert_eq!([island.tasks.live(FAST), island.tasks.live(SLOW)], ended.map(|ended| usize::from(!ended)));
}

#[test]
fn a_timer_from_before_the_start_gets_a_task_for_the_rest_of_its_delay() {
  let mut island = Island::start_after(|timers, clock| {
    once(&timers.stage_timers(0), SLOW).expect("wait for the actor");
    clock.advance(SLOW - FAST);
  });
  assert_eq!((island.tasks.live(FAST), island.tasks.live(SLOW)), (1, 0));
  island.run(FAST);
  assert_eq!(island.fired(), [0]);
}

/// Pekko's scheduler throws out of the handler for such a delay (`LightArrayRevolverScheduler.scala:248-254`).
#[test]
fn a_delay_that_the_scheduler_refuses_fails_the_stage() {
  let mut running = Island::start();
  running.schedule_once(0, FAST);
  running.schedule_once(1, SLOW);
  running.schedule_once(0, TOO_LONG);
  let waiting = Island::start_after(|timers, _| {
    once(&timers.stage_timers(0), TOO_LONG).expect("wait for the actor");
    once(&timers.stage_timers(1), SLOW).expect("wait for the actor");
  });
  for island in [&running, &waiting] {
    assert!(!island.timers.has_handler(0), "the stage has failed");
    assert_eq!((island.tasks.live(FAST), island.tasks.live(SLOW)), (0, 1), "its sibling goes on");
  }
}

/// A timer that a stage schedules behind `afterPostStop` leaves no scheduler task even while a
/// sibling stage keeps the island alive, and still rejects invalid periods.
#[test]
fn a_timer_from_after_the_stop_of_its_stage_fires_nothing_and_leaves_no_task() {
  let mut island = Island::start();
  let complete = |cx: &mut StageContext<'_>, _: &StageTimers| {
    cx.complete_stage();
    Ok(())
  };
  island.on(0, complete);
  let kept = island.timers.stage_timers(0);
  kept.schedule_with_fixed_delay(KEY, FAST, FAST).expect("a valid fixed delay");
  assert!(!kept.is_active(KEY), "a stopped stage must not activate a timer");
  assert_eq!(island.live(), 0, "a repeating timer after stop must leave no live task while sibling lives");
  assert_eq!(island.timers.queued(), 0);
  kept.schedule_at_fixed_rate(KEY, FAST, FAST).expect("a valid fixed rate");
  kept.schedule_once(KEY, FAST).expect("a valid single-shot delay");
  assert!(!kept.is_active(KEY));
  assert_eq!(island.live(), 0);
  assert_eq!(island.timers.queued(), 0);
  assert!(matches!(kept.schedule_with_fixed_delay(KEY, FAST, Duration::ZERO), Err(ScheduleError::InvalidPeriod(_))));
  assert!(matches!(kept.schedule_at_fixed_rate(KEY, FAST, Duration::ZERO), Err(ScheduleError::InvalidPeriod(_))));

  // Sibling stage 1 is still alive and its own timers keep working normally.
  island.schedule_once(1, SLOW);
  assert_eq!(island.tasks.live(SLOW), 1);
  island.run(SLOW);
  assert_eq!(island.fired(), [1]);
  assert_eq!(island.live(), 0);

  // Completing the last stage clears the registry; retained handles still leave no tasks.
  island.on(1, complete);
  assert!(island.actor.is_terminated());
  let sibling = island.timers.stage_timers(1);
  sibling.schedule_with_fixed_delay(KEY, FAST, FAST).expect("a valid fixed delay");
  kept.schedule_once(KEY, FAST).expect("a valid single-shot delay");
  assert!(!sibling.is_active(KEY));
  assert!(!kept.is_active(KEY));
  assert_eq!(island.live(), 0);
  assert_eq!(island.timers.queued(), 0);
}
