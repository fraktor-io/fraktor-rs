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

//! #1513: replays `crates/actor/kernel/specs/impl/dispatcher_lifecycle_impl.qnt`
//! traces (written by scripts/quint_run_fixtures.py) on a real
//! [`LazyDispatcherExecutor`](super::super::LazyDispatcherExecutor) and the
//! system's revolving-wheel scheduler on a hand-driven clock. Each action of
//! a run is done on them, and the dispatcher's inhabitants, schedule,
//! executor, the executors shut down and whether an inhabitant found an
//! executor are compared with the trace after every step.

use alloc::{string::String, vec::Vec};

use fraktor_actor_kernel_domain::dispatch::ShutdownSchedule;
use fraktor_actor_port::Runnable;
use serde::Deserialize;

use super::Rig;
use crate::kernel::dispatch::pool::PoolAttachment;

#[derive(Deserialize, PartialEq, Debug, Clone)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  inhabitants: i64,
  schedule: i64,
  live: bool,
  timers: i64,
  scheduler_open: bool,
  shutdowns: i64,
  stranded: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  idle_shuts_down_after_timeout_test: Vec<State>,
  arrival_before_timeout_keeps_executor_test: Vec<State>,
  leaving_twice_reschedules_test: Vec<State>,
  work_after_shutdown_recreates_test: Vec<State>,
  task_after_terminate_shuts_down_test: Vec<State>,
  closing_runs_the_waiting_shutdown_test: Vec<State>,
  closing_while_rescheduled_shuts_down_test: Vec<State>,
  dropped_timer_shuts_down_test: Vec<State>,
}

impl Traces {
  fn runs(self) -> [(&'static str, Vec<State>); 8] {
    [
      ("idleShutsDownAfterTimeoutTest", self.idle_shuts_down_after_timeout_test),
      ("arrivalBeforeTimeoutKeepsExecutorTest", self.arrival_before_timeout_keeps_executor_test),
      ("leavingTwiceReschedulesTest", self.leaving_twice_reschedules_test),
      ("workAfterShutdownRecreatesTest", self.work_after_shutdown_recreates_test),
      ("taskAfterTerminateShutsDownTest", self.task_after_terminate_shuts_down_test),
      ("closingRunsTheWaitingShutdownTest", self.closing_runs_the_waiting_shutdown_test),
      ("closingWhileRescheduledShutsDownTest", self.closing_while_rescheduled_shuts_down_test),
      ("droppedTimerShutsDownTest", self.dropped_timer_shuts_down_test),
    ]
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NoRecreate {
  no_recreate_strands_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct IgnoreInhabitants {
  ignore_inhabitants_shuts_busy_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ForgetSchedule {
  forget_schedule_keeps_idle_test: Vec<State>,
}

fn schedule_code(schedule: ShutdownSchedule) -> i64 {
  match schedule {
    | ShutdownSchedule::Unscheduled => 0,
    | ShutdownSchedule::Scheduled => 1,
    | ShutdownSchedule::Rescheduled => 2,
  }
}

/// The first step a run parts from its trace at.
#[derive(Debug)]
struct Divergence {
  expected: State,
  seen: State,
}

/// Does each action of `states` on a fresh dispatcher, and returns the first
/// step the dispatcher does not match, or `None`.
fn divergence(states: &[State]) -> Option<Divergence> {
  let mut rig = Rig::new();
  let mut inhabitants: Vec<PoolAttachment> = Vec::new();
  let mut terminated = false;
  let mut stranded = false;
  for state in states {
    match state.action.as_str() {
      | "init" | "initNoRecreate" | "initIgnoreInhabitants" | "initForgetSchedule" => {},
      | "arrive" => inhabitants.push(PoolAttachment::shared(&rig.dispatcher)),
      | "use" if terminated => {
        if rig.dispatcher.execute(Runnable::new(|| {})).is_ok() {
          rig.factory.latest().run_all();
        } else {
          stranded = true;
        }
      },
      | "use" => stranded |= rig.dispatcher.executor().is_none(),
      | "leave" => drop(inhabitants.pop().expect("an inhabitant to leave")),
      | "fire" => rig.pass_timeout(),
      // The scheduler drops the action unrun when it goes away.
      | "dropTimer" => drop(rig.scheduler.take()),
      | "closeScheduler" => rig.close_scheduler(),
      | "terminate" => {
        rig.dispatcher.terminate();
        terminated = true;
      },
      | other => panic!("the replay has no action {other}"),
    }
    let lifecycle = rig.dispatcher.lifecycle();
    let scheduler = rig.scheduler.as_deref();
    let seen = State {
      action: state.action.clone(),
      inhabitants: i64::try_from(lifecycle.inhabitants()).expect("a small count"),
      schedule: schedule_code(lifecycle.schedule()),
      live: rig.dispatcher.current_executor().is_some(),
      timers: i64::from(scheduler.is_some_and(|scheduler| scheduler.time_until_next_tick().is_some())),
      scheduler_open: scheduler.is_some_and(|scheduler| !scheduler.is_closed()),
      shutdowns: i64::try_from(rig.factory.shutdowns()).expect("a small count"),
      stranded,
    };
    if &seen != state {
      return Some(Divergence { expected: state.clone(), seen });
    }
  }
  None
}

#[test]
fn dispatcher_lifecycle_replays_on_the_dispatcher() {
  let traces = itf::from_str::<Traces>(include_str!("../../../../../bundle/tests/dispatcher_lifecycle_traces.json"))
    .expect("decode the dispatcher lifecycle traces");
  for (name, states) in traces.runs() {
    if let Some(divergence) = divergence(&states) {
      panic!("{name}: {divergence:?}");
    }
  }
}

// Negative controls: each broken mode of the spec, written by
// scripts/quint_run_fixtures.py, does what the real dispatcher does not.
#[test]
fn dispatcher_lifecycle_replay_rejects_each_broken_mode() {
  let no_recreate = itf::from_str::<NoRecreate>(include_str!(
    "../../../../../bundle/tests/dispatcher_lifecycle_no_recreate_traces.json"
  ))
  .expect("decode the noRecreate traces");
  let ignore_inhabitants = itf::from_str::<IgnoreInhabitants>(include_str!(
    "../../../../../bundle/tests/dispatcher_lifecycle_ignore_inhabitants_traces.json"
  ))
  .expect("decode the ignoreInhabitants traces");
  let forget_schedule = itf::from_str::<ForgetSchedule>(include_str!(
    "../../../../../bundle/tests/dispatcher_lifecycle_forget_schedule_traces.json"
  ))
  .expect("decode the forgetSchedule traces");
  // Not made again, the executor leaves the arriving inhabitant stranded.
  let parted = divergence(&no_recreate.no_recreate_strands_test).expect("noRecreate parts");
  assert_eq!(parted.expected.action, "use", "{parted:?}");
  assert_eq!((parted.expected.live, parted.seen.live), (false, true), "{parted:?}");
  assert_eq!((parted.expected.stranded, parted.seen.stranded), (true, false), "{parted:?}");

  // The timer shuts a busy executor down; the real one finds the inhabitant.
  let parted = divergence(&ignore_inhabitants.ignore_inhabitants_shuts_busy_test).expect("ignoreInhabitants parts");
  assert_eq!(parted.expected.action, "fire", "{parted:?}");
  assert_eq!((parted.expected.live, parted.seen.live), (false, true), "{parted:?}");
  assert_eq!((parted.expected.shutdowns, parted.seen.shutdowns), (1, 0), "{parted:?}");

  // The last inhabitant leaves without a shutdown scheduled.
  let parted = divergence(&forget_schedule.forget_schedule_keeps_idle_test).expect("forgetSchedule parts");
  assert_eq!(parted.expected.action, "leave", "{parted:?}");
  assert_eq!((parted.expected.schedule, parted.seen.schedule), (0, 1), "{parted:?}");
  assert_eq!((parted.expected.timers, parted.seen.timers), (0, 1), "{parted:?}");
}
