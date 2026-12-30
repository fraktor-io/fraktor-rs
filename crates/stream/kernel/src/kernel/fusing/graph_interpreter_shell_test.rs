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

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::time::Duration;
use std::sync::Mutex;

use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, scheduler::ScheduleError};
use fraktor_actor_port::Clock;
use portable_atomic::{AtomicU64, AtomicUsize, Ordering};

use super::GraphInterpreterShell;
use crate::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerHandler, TimerKey},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, AsyncInput, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::{StageActorReceive, StreamSupervisor},
  sync::Arc,
  tests::QueueBoundary,
};

const BUDGET: usize = 4;
const MAX_CLOCK_READS: u64 = 10_000;

struct Endless;
impl OutHandler for Endless {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OutletId::new(0), 0_i32).map_err(StreamError::from_protocol)
  }
}

struct Eager;
impl InHandler for Eager {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(InletId::new(0))?;
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

struct Idle;
impl TimerHandler for Idle {
  fn on_timer(&mut self, _: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    Ok(())
  }
}

fn endless_shell(timers: &StageTimerRegistry, pushes: &Arc<AtomicUsize>) -> (GraphInterpreterShell, AsyncCallback<()>) {
  let (mut src, mut sink) = (StageLogic::new(vec![], vec![0]), StageLogic::new(vec![0], vec![]));
  src.set_out_handler(0, Box::new(Endless));
  timers.install(&mut src, 0, Box::new(Idle));
  let callback = src.async_callback(|_, (): ()| Ok(()));
  sink.set_in_handler(0, Box::new(Eager));
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  let mut interpreter =
    GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]).with_chase_limit(0);
  let counter = pushes.clone();
  interpreter.set_push_instrumentation_hook(move |_| _ = counter.fetch_add(1, Ordering::SeqCst));
  let mut shell = GraphInterpreterShell::with_interpreter(1, "endless", interpreter).with_timers(timers.clone());
  shell.init();
  (shell, callback)
}

/// Takes the oldest input that waits for the shell's owner, as the hosting actor's mailbox does.
fn next_input(shell: &GraphInterpreterShell) -> AsyncInput {
  shell.interpreter.as_ref().expect("interpreter").async_inputs().pop().expect("a queued input")
}

#[test]
fn process_event_gives_every_async_input_the_full_limit() {
  let timers = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
  let pushes = Arc::new(AtomicUsize::new(0));
  let (mut shell, callback) = endless_shell(&timers, &pushes);
  for _ in 0..3 {
    callback.invoke(());
  }
  for input in 1..=3 {
    let before = pushes.load(Ordering::SeqCst);
    let event = next_input(&shell);
    assert_eq!(shell.process_event(event, BUDGET), (BUDGET, true), "input {input} spends a limit of its own");
    assert!(pushes.load(Ordering::SeqCst) > before, "input {input} is followed by events");
  }
}

#[test]
fn drive_step_charges_the_events_timers_run_against_the_budget() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let timers = StageTimerRegistry::new(SharedClock::new(clock.clone()));
  let pushes = Arc::new(AtomicUsize::new(0));
  let (mut shell, _callback) = endless_shell(&timers, &pushes);
  for key in 1..=3 {
    timers.stage_timers(0).schedule_once(TimerKey::new(key), Duration::from_millis(1));
  }
  clock.advance(Duration::from_millis(2));
  let (spent, _) = shell.drive_step(BUDGET, true);
  let pushed = pushes.load(Ordering::SeqCst);
  assert!(spent <= BUDGET && pushed <= BUDGET, "spent {spent}, pushed {pushed}, budget {BUDGET}");
  assert!(shell.has_pending_work(), "the rest of the work waits for the next turn");
}

#[test]
fn process_event_charges_an_input_of_a_stopped_stage_and_runs_nothing() {
  let mut done = StageLogic::new(vec![], vec![]);
  done.set_pre_start(|cx| {
    cx.complete_stage();
    Ok(())
  });
  let mut live = StageLogic::new(vec![], vec![]);
  live.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  let ran = Arc::new(AtomicUsize::new(0));
  let seen = ran.clone();
  let callback = live.async_callback(move |_, (): ()| {
    seen.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  let mut shell = GraphInterpreterShell::with_interpreter(1, "stale", GraphInterpreter::new(vec![done, live], vec![]));
  shell.init();
  // `AsyncInput.execute` charges one whether the stage still runs or not (`:624-650`).
  assert_eq!(shell.process_event(AsyncInput::StageActorDrain { stage: 0 }, 2), (1, false));
  callback.invoke(());
  let event = next_input(&shell);
  assert_eq!(shell.process_event(event, 2), (1, false));
  assert_eq!(ran.load(Ordering::SeqCst), 1);
  assert!(!shell.has_pending_work());
}

#[test]
fn process_event_charges_each_lazy_stage_actor_message_to_the_budget() {
  let system = ActorSystem::new("ShellLazyBudget", Arc::new(QueueBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let mut idle = StageLogic::new(vec![], vec![]);
  idle.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  let interpreter = GraphInterpreter::new(vec![idle], vec![]).with_supervisor(supervisor);
  let mut shell = GraphInterpreterShell::with_interpreter(1, "lazy", interpreter);
  shell.init();
  let received = Arc::new(Mutex::new(Vec::new()));
  let log = received.clone();
  let receive = StageActorReceive::new(move |_, _, message| {
    log.lock().expect("log").push(*message.downcast_ref::<i32>().expect("i32 message"));
    Ok(())
  });
  let interp = shell.interpreter.as_mut().expect("interpreter");
  let actor = interp.with_stage_context(0, |cx| cx.get_stage_actor(receive)).expect("live stage").expect("stage actor");
  for value in 1..=3 {
    actor.tell(value, actor.no_sender());
  }
  let drain = next_input(&shell);
  let (spent, _) = shell.process_event(drain, 2);
  assert_eq!((spent, received.lock().expect("log").clone()), (2, vec![1, 2]), "two handlers fit a budget of two");
  let drain = next_input(&shell);
  assert_eq!(shell.process_event(drain, 2).0, 1, "the third message comes with a drain of its own");
  assert_eq!(*received.lock().expect("log"), [1, 2, 3]);
}

/// A clock that advances one nanosecond on every read, so a 1ns repeat is always due again.
struct Ticking(AtomicU64);
impl Clock for Ticking {
  fn monotonic(&self) -> Duration {
    let reads = self.0.fetch_add(1, Ordering::SeqCst);
    assert!(reads < MAX_CLOCK_READS, "drive_step kept dequeuing a timer it cannot deliver");
    Duration::from_nanos(reads)
  }
}

#[test]
fn drive_step_drops_a_repeat_scheduled_through_the_handle_of_a_detached_stage() {
  let timers = StageTimerRegistry::new(SharedClock::new(Arc::new(Ticking(AtomicU64::new(0)))));
  let mut detached = StageLogic::new(vec![], vec![]);
  timers.install(&mut detached, 0, Box::new(Idle));
  detached.set_pre_start(|cx| {
    cx.complete_stage();
    Ok(())
  });
  let mut live = StageLogic::new(vec![], vec![]);
  live.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  let interpreter = GraphInterpreter::new(vec![detached, live], vec![]);
  let mut shell = GraphInterpreterShell::with_interpreter(1, "detached", interpreter).with_timers(timers.clone());
  shell.init();
  assert!(!timers.has_handler(0), "the stopped stage detached its timer handler");
  timers
    .stage_timers(0)
    .schedule_with_fixed_delay(TimerKey::new(1), Duration::ZERO, Duration::from_nanos(1))
    .expect("positive delay");
  assert_eq!(shell.drive_step(BUDGET, true).0, 0, "an undeliverable timer runs no handler");
  assert_eq!(timers.queued(), 0, "the repeat of a detached stage must not stay queued");
}

#[test]
fn arm_wake_arms_a_delay_beyond_the_scheduler_limit_at_a_shorter_delay() {
  let limit = Duration::from_secs(60);
  let mut asked = vec![];
  let armed = GraphInterpreterShell::arm_wake(Duration::from_secs(365 * 24 * 3600), |delay| {
    asked.push(delay);
    if delay > limit {
      Err(ScheduleError::DelayTooLong(String::from("too far")))
    } else {
      Ok(delay)
    }
  });
  let delay = armed.expect("a wake must be armed so the timer re-arms when it fires");
  assert!(delay <= limit && delay > limit / 2, "armed at {delay:?} after {asked:?}");
  let shut_down = GraphInterpreterShell::arm_wake(Duration::from_secs(1), |_| {
    Err::<(), _>(ScheduleError::SchedulerShutDown(String::from("down")))
  });
  assert!(shut_down.is_none());
}

#[test]
fn complete_and_try_abort_clear_timers_scheduled_during_post_stop() {
  for abort in [false, true] {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let timers = StageTimerRegistry::new(SharedClock::new(clock));
    let mut stage = StageLogic::new(vec![], vec![]);
    timers.install(&mut stage, 0, Box::new(Idle));
    let handle = timers.stage_timers(0);
    stage.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    stage.set_post_stop(move || {
      handle.schedule_once(TimerKey::new(2), Duration::from_millis(10));
    });
    let mut shell =
      GraphInterpreterShell::with_interpreter(1, "post-stop-timer", GraphInterpreter::new(vec![stage], vec![]))
        .with_timers(timers.clone());
    shell.init();
    timers.stage_timers(0).schedule_once(TimerKey::new(1), Duration::from_millis(5));
    assert_eq!(timers.queued(), 1);
    if abort {
      shell.try_abort(StreamError::from_message("abort"));
    } else {
      shell.complete();
    }
    assert_eq!(timers.queued(), 0, "abort={abort}: timers scheduled in post_stop must not remain queued");
  }
}

/// `ActorGraphInterpreter.scala:782-783`: synchronous events queued during `preStart`
/// (such as `Sink.cancelled` cancelling its inlet) execute in `runBatch` before any `AsyncInput`
/// queued during `preStart` is delivered.
#[test]
fn process_event_executes_pre_start_sync_events_before_the_async_input() {
  let async_ran = Arc::new(AtomicUsize::new(0));
  let async_ran_cb = async_ran.clone();
  let mut source = StageLogic::new(vec![], vec![0]);
  let callback = source.async_callback(move |_, (): ()| {
    async_ran_cb.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  source.set_pre_start(move |_cx| {
    callback.invoke(());
    Ok(())
  });
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_pre_start(|cx| {
    cx.cancel(InletId::new(0), None);
    Ok(())
  });
  let interpreter = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  let mut shell = GraphInterpreterShell::with_interpreter(1, "pre-start-cancel", interpreter);
  shell.init();
  let event = next_input(&shell);
  let (_, needs_short_circuit) = shell.process_event(event, 16);
  assert!(!needs_short_circuit, "completed shell must not request short-circuit resume");
  assert!(shell.is_interpreter_done(), "downstream pre_start cancel must complete the shell");
  assert_eq!(
    async_ran.load(Ordering::SeqCst),
    0,
    "async callback queued during pre_start must not run before pre_start cancel completes the stage"
  );
}

/// `ActorGraphInterpreter.scala:810-836`: after the start batch, an `AsyncInput` runs its handler
/// before the interpreter events that an earlier batch left behind.
#[test]
fn process_event_runs_an_async_input_before_the_events_left_by_an_earlier_batch() {
  let ran = Arc::new(AtomicUsize::new(0));
  let seen = ran.clone();
  let (mut source, mut sink) = (StageLogic::new(vec![], vec![0]), StageLogic::new(vec![0], vec![]));
  source.set_out_handler(0, Box::new(Endless));
  let callback = source.async_callback(move |_, (): ()| {
    seen.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  sink.set_in_handler(0, Box::new(Eager));
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  let interpreter =
    GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]).with_chase_limit(0);
  let mut shell = GraphInterpreterShell::with_interpreter(1, "callback-first", interpreter);
  shell.init();
  assert_eq!(shell.drive_step(1, false).0, 1, "the start batch runs the pull");
  assert!(shell.has_pending_work(), "the push waits for the next batch");
  callback.invoke(());
  let event = next_input(&shell);
  assert_eq!(shell.process_event(event, 1), (1, true));
  assert_eq!(ran.load(Ordering::SeqCst), 1, "the callback must not wait behind the push");
}

/// `ActorGraphInterpreter.scala:1027-1031`: the event that starts a shell runs after the start batch.
#[test]
fn process_event_runs_the_start_batch_before_the_event() {
  let ran = Arc::new(AtomicUsize::new(0));
  let seen = ran.clone();
  let source = StageLogic::new(vec![], vec![0]);
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_pre_start(|cx| {
    cx.cancel(InletId::new(0), None);
    Ok(())
  });
  let interpreter = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  let mut shell = GraphInterpreterShell::with_interpreter(1, "boundary-start", interpreter);
  shell.init();
  let event = Box::new(move |_: &mut StageContext<'_>| {
    seen.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  assert_eq!(shell.process_event(AsyncInput::boundary(0, event), 16), (1, false), "the cancel is charged once");
  assert!(shell.is_interpreter_done());
  assert_eq!(ran.load(Ordering::SeqCst), 0, "the event finds its stage stopped by the start batch");
}

/// `ActorGraphInterpreter.scala:1030-1031,624-650`: the event that started a shell runs right
/// behind the start batch, also when that batch spent the limit and left events of `preStart`
/// behind.
#[test]
fn process_event_runs_the_input_behind_a_start_batch_that_spent_the_limit() {
  let timers = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
  let pushes = Arc::new(AtomicUsize::new(0));
  let (mut shell, _callback) = endless_shell(&timers, &pushes);
  let ran = Arc::new(AtomicUsize::new(0));
  let seen = ran.clone();
  let event = Box::new(move |_: &mut StageContext<'_>| {
    seen.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  assert_eq!(shell.process_event(AsyncInput::callback(0, event), 1), (1, true));
  assert_eq!((ran.load(Ordering::SeqCst), pushes.load(Ordering::SeqCst)), (1, 0), "the push waits for the next batch");
}

/// A signal of another island stays a `SimpleBoundaryEvent`, which is free
/// (`ActorGraphInterpreter.scala:70-79`), when it arrives before its stage starts.
#[test]
fn process_event_does_not_charge_a_boundary_signal_that_came_before_the_start() {
  let mut stage = StageLogic::new(vec![], vec![]);
  stage.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  let ran = Arc::new(AtomicUsize::new(0));
  let seen = ran.clone();
  let callback = stage.async_callback(move |_, (): ()| {
    seen.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  callback.invoke_boundary(());
  callback.invoke(());
  let mut shell = GraphInterpreterShell::with_interpreter(1, "early", GraphInterpreter::new(vec![stage], vec![]));
  shell.init();
  let signal = next_input(&shell);
  assert_eq!(shell.process_event(signal, BUDGET), (0, false), "the signal is free");
  let event = next_input(&shell);
  assert_eq!(shell.process_event(event, BUDGET), (1, false), "the callback costs one");
  assert_eq!(ran.load(Ordering::SeqCst), 2);
}
