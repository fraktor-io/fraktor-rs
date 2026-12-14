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

use alloc::{boxed::Box, string::String, vec};
use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use portable_atomic::{AtomicUsize, Ordering};

use super::GraphInterpreterShell;
use crate::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerHandler, TimerKey},
  kernel::{
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{AsyncCallback, InHandler, OutHandler, StageContext, StageLogic},
    sync::Arc,
  },
};

const BUDGET: usize = 4;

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

#[test]
fn drive_step_charges_the_events_async_inputs_and_timers_run_against_the_budget() {
  for timed in [false, true] {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let timers = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let pushes = Arc::new(AtomicUsize::new(0));
    let (mut shell, callback) = endless_shell(&timers, &pushes);
    for key in 1..=3 {
      if timed {
        timers.stage_timers(0).schedule_once(TimerKey::new(key), Duration::from_millis(1));
      } else {
        callback.invoke(());
      }
    }
    clock.advance(Duration::from_millis(2));
    let spent = shell.drive_step(BUDGET, timed);
    let pushed = pushes.load(Ordering::SeqCst);
    assert!(spent <= BUDGET && pushed <= BUDGET, "timed={timed}: spent {spent}, pushed {pushed}, budget {BUDGET}");
    assert!(shell.has_pending_work(), "timed={timed}: the rest of the work waits for the next turn");
  }
}

#[test]
fn drive_step_runs_a_live_input_queued_behind_inputs_of_a_stopped_stage() {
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
  let queue = shell.interpreter.as_ref().expect("interpreter").async_inputs();
  queue.schedule_stage_actor_drain(0);
  queue.schedule_stage_actor_drain(0);
  callback.invoke(());
  shell.drive_step(2, false);
  assert_eq!(ran.load(Ordering::SeqCst), 1, "the live input must not be stranded behind dropped inputs");
  assert!(!shell.has_pending_work());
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
