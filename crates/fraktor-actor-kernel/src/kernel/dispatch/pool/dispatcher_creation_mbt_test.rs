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

//! #1513: replays `crates/fraktor-actor/specs/dispatcher_creation.qnt`
//! traces (written by scripts/quint_run_fixtures.py) on a real
//! [`LazyDispatcherExecutor`](super::super::LazyDispatcherExecutor).
//!
//! The spec's two callers, `first` and `second`, are threads that ask the
//! dispatcher for its executor. The factory holds each of them until the
//! trace makes it return or panic, so a caller is seen in the factory,
//! registered as the waiter of the creation, or done with what it got. The
//! dispatcher's inhabitants, its executor, the executors shut down and where
//! each caller is are compared with the trace after every step. The kernel's
//! test host can block a caller, so the runs on a host that cannot
//! (`initRacingHost`) are replayed by
//! tools/no-std-reentry-verify/tests/dispatcher_creation_racing_mbt.rs.

use alloc::{boxed::Box, string::String, vec::Vec};
use core::cell::Cell;
use core::ptr;
use core::time::Duration;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::thread_local;
use std::time::Instant;

use portable_atomic::{AtomicBool, Ordering};
use serde::Deserialize;
use spin::Mutex;

use super::{dilated, Rig};
use crate::kernel::dispatch::pool::PoolAttachment;
use crate::kernel::sync::Arc;
use fraktor_actor_port::DispatcherExecutor;

/// How long a caller stays in the factory at most, and how long a step may
/// take to settle.
const LIMIT: Duration = Duration::from_secs(10);
const SETTLE: Duration = Duration::from_secs(1);

#[derive(Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  inhabitants: i64,
  live: bool,
  shutdowns: i64,
  stranded: bool,
  first: String,
  second: String,
  reentry: String,
}

/// What the replay sees after a step.
#[derive(PartialEq, Debug)]
struct Seen {
  inhabitants: i64,
  live: bool,
  shutdowns: i64,
  stranded: bool,
  first: &'static str,
  second: &'static str,
  reentry: &'static str,
  /// A creation is reserved.
  reserved: bool,
}

/// The first step a run parts from its trace at.
#[derive(Debug)]
struct Divergence {
  action: String,
  expected: Seen,
  seen: Seen,
}

const IN_FACTORY: &str = "in factory";
const WAITING: &str = "waiting";
const RUNNING: &str = "running";

/// Where a caller of the trace is, as the replay sees it: a call of the
/// factory, current or stale, racing or not, is in the factory.
fn caller_seen(caller: &str) -> &'static str {
  match caller {
    | "idle" => "idle",
    | "creating" | "racing" | "stale" => IN_FACTORY,
    | "waiting" => WAITING,
    | "got" => "got",
    | "refused" => "refused",
    | "panicked" => "panicked",
    | other => panic!("the trace has no caller state {other}"),
  }
}

impl State {
  fn expected(&self) -> Seen {
    Seen {
      inhabitants: self.inhabitants,
      live: self.live,
      shutdowns: self.shutdowns,
      stranded: self.stranded,
      first: caller_seen(&self.first),
      second: caller_seen(&self.second),
      reentry: caller_seen(&self.reentry),
      reserved: self.first == "creating" || self.second == "creating",
    }
  }
}

thread_local! {
  /// The caller of the trace the current thread plays.
  static CALLER: Cell<Option<usize>> = const { Cell::new(None) };
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Release {
  Make,
  Panic,
  /// The factory calls back into the dispatcher, and goes on waiting.
  Reenter,
}

/// A caller that got an executor got the one the dispatcher holds.
const GOT_ANOTHER: &str = "got another executor";

/// Result returned by a caller thread: either an executor lookup or a task
/// submission via `LazyDispatcherExecutor::execute`.
enum CallerOutcome {
  Executor(Option<Arc<dyn DispatcherExecutor>>),
  Submitted(bool),
}

/// A caller's thread, ending with the outcome of its dispatcher call.
type CallerThread = JoinHandle<CallerOutcome>;

/// The two callers: their threads, how the factory ends for each, and
/// whether each is inside the factory.
struct Callers {
  threads: [Option<CallerThread>; 2],
  outcomes: [&'static str; 2],
  releases: [mpsc::Sender<Release>; 2],
  in_factory: Arc<[AtomicBool; 2]>,
  /// What the factory's call back into the dispatcher got.
  reentry: Arc<Mutex<&'static str>>,
}

impl Callers {
  /// Makes the callers, each held in `rig`'s factory until released.
  fn new(rig: &Rig) -> Self {
    let (first, first_release) = mpsc::channel();
    let (second, second_release) = mpsc::channel();
    let receivers = Arc::new([Mutex::new(first_release), Mutex::new(second_release)]);
    let in_factory = Arc::new([AtomicBool::new(false), AtomicBool::new(false)]);
    let inside = Arc::clone(&in_factory);
    let reentry = Arc::new(Mutex::new("idle"));
    let reentered = Arc::clone(&reentry);
    let dispatcher = Arc::downgrade(&rig.dispatcher);
    *rig.factory.gate.lock() = Some(Arc::new(move || {
      let Some(caller) = CALLER.with(Cell::get) else {
        return;
      };
      inside[caller].store(true, Ordering::SeqCst);
      let release = loop {
        let release = receivers[caller].lock().recv_timeout(dilated(LIMIT)).unwrap_or(Release::Make);
        if release != Release::Reenter {
          break release;
        }
        let got = dispatcher.upgrade().and_then(|dispatcher| dispatcher.executor());
        *reentered.lock() = if got.is_some() { "got" } else { "refused" };
      };
      inside[caller].store(false, Ordering::SeqCst);
      assert!(release == Release::Make, "the factory failed");
    }));
    Self { threads: [None, None], outcomes: ["idle", "idle"], releases: [first, second], in_factory, reentry }
  }

  /// `caller` asks the dispatcher for its executor on a thread of its own.
  fn ask(&mut self, rig: &Rig, caller: usize) {
    let dispatcher = Arc::clone(&rig.dispatcher);
    self.outcomes[caller] = RUNNING;
    self.threads[caller] = Some(thread::spawn(move || {
      CALLER.with(|slot| slot.set(Some(caller)));
      CallerOutcome::Executor(dispatcher.executor())
    }));
  }

  /// `caller` submits a task through `LazyDispatcherExecutor::execute` on a
  /// thread of its own, attaching its inhabitant and retrying once on
  /// retirement.
  fn submit(&mut self, rig: &Rig, caller: usize) {
    let dispatcher = Arc::clone(&rig.dispatcher);
    self.outcomes[caller] = RUNNING;
    self.threads[caller] = Some(thread::spawn(move || {
      CALLER.with(|slot| slot.set(Some(caller)));
      CallerOutcome::Submitted(dispatcher.execute(Box::new(|| {})).is_ok())
    }));
  }

  fn release(&self, caller: usize, release: Release) {
    self.releases[caller].send(release).expect("the caller's factory call listens");
  }

  /// Where `caller` is: done with what it got, in the factory, registered as
  /// the waiter, or between the two.
  fn seen(&mut self, rig: &Rig, caller: usize, waiters: usize) -> &'static str {
    if self.threads[caller].as_ref().is_some_and(JoinHandle::is_finished) {
      let thread = self.threads[caller].take().expect("a finished thread");
      self.outcomes[caller] = match thread.join() {
        | Ok(CallerOutcome::Executor(Some(executor))) => {
          let held = rig.dispatcher.current_executor();
          if held.is_some_and(|held| ptr::addr_eq(Arc::as_ptr(&held), Arc::as_ptr(&executor))) {
            "got"
          } else {
            GOT_ANOTHER
          }
        },
        | Ok(CallerOutcome::Executor(None)) | Ok(CallerOutcome::Submitted(false)) => "refused",
        | Ok(CallerOutcome::Submitted(true)) => {
          if rig.dispatcher.current_executor().is_some() {
            "got"
          } else {
            GOT_ANOTHER
          }
        },
        | Err(_) => "panicked",
      };
    }
    if self.threads[caller].is_none() {
      return self.outcomes[caller];
    }
    if self.in_factory[caller].load(Ordering::SeqCst) {
      IN_FACTORY
    } else if waiters > 0 {
      WAITING
    } else {
      RUNNING
    }
  }

  /// Lets every factory call return, and names the callers that do not end
  /// within `SETTLE`: a caller the dispatcher never wakes is left behind.
  fn finish(self) -> Vec<usize> {
    for release in &self.releases {
      release.send(Release::Make).unwrap_or_default();
    }
    let deadline = Instant::now() + dilated(SETTLE);
    let mut stuck = Vec::new();
    for (caller, thread) in self.threads.into_iter().enumerate() {
      let Some(thread) = thread else {
        continue;
      };
      while !thread.is_finished() && Instant::now() < deadline {
        thread::sleep(dilated(Duration::from_millis(1)));
      }
      if thread.is_finished() {
        drop(thread.join());
      } else {
        stuck.push(caller);
      }
    }
    stuck
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  concurrent_caller_waits_for_creation_test: Vec<State>,
  waiter_creates_after_factory_panic_test: Vec<State>,
  last_leave_retires_creation_test: Vec<State>,
  stale_panic_leaves_creation_free_test: Vec<State>,
  new_creation_beside_stale_call_test: Vec<State>,
  terminate_retires_creation_test: Vec<State>,
  task_retries_after_terminate_test: Vec<State>,
  task_panic_releases_inhabitant_test: Vec<State>,
  task_panic_with_actor_wakes_waiter_test: Vec<State>,
  reentry_is_refused_test: Vec<State>,
}

impl Traces {
  fn runs(self) -> [(&'static str, Vec<State>); 10] {
    [
      ("concurrentCallerWaitsForCreationTest", self.concurrent_caller_waits_for_creation_test),
      ("waiterCreatesAfterFactoryPanicTest", self.waiter_creates_after_factory_panic_test),
      ("lastLeaveRetiresCreationTest", self.last_leave_retires_creation_test),
      ("stalePanicLeavesCreationFreeTest", self.stale_panic_leaves_creation_free_test),
      ("newCreationBesideStaleCallTest", self.new_creation_beside_stale_call_test),
      ("terminateRetiresCreationTest", self.terminate_retires_creation_test),
      ("taskRetriesAfterTerminateTest", self.task_retries_after_terminate_test),
      ("taskPanicReleasesInhabitantTest", self.task_panic_releases_inhabitant_test),
      ("taskPanicWithActorWakesWaiterTest", self.task_panic_with_actor_wakes_waiter_test),
      ("reentryIsRefusedTest", self.reentry_is_refused_test),
    ]
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ForgetWaiters {
  forget_waiters_strands_waiter_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RacingCreate {
  racing_create_makes_two_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReentryWaits {
  reentry_waits_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetainOldGeneration {
  retain_old_generation_strands_retry_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LeaveDropsTask {
  leave_drops_task_inhabitant_test: Vec<State>,
}

/// A caller holding an inhabitant is never refused in its generation, so
/// the dispatcher strands no caller.
fn see(rig: &Rig, callers: &mut Callers) -> Seen {
  let waiters = rig.dispatcher.creation_waiters();
  Seen {
    inhabitants: i64::try_from(rig.dispatcher.inhabitants()).expect("a small count"),
    live: rig.dispatcher.current_executor().is_some(),
    shutdowns: i64::try_from(rig.factory.shutdowns()).expect("a small count"),
    stranded: false,
    first: callers.seen(rig, 0, waiters.unwrap_or(0)),
    second: callers.seen(rig, 1, waiters.unwrap_or(0)),
    reentry: *callers.reentry.lock(),
    reserved: waiters.is_some(),
  }
}

/// Does each action of `states` on a fresh dispatcher, and returns the first
/// step the dispatcher does not match, or `None`. A caller's thread moves on
/// its own, so a step may take until `SETTLE` to match.
fn divergence(states: &[State]) -> Option<Divergence> {
  let rig = Rig::new();
  let mut callers = Callers::new(&rig);
  let mut inhabitants: Vec<PoolAttachment> = Vec::new();
  let mut found = None;
  for state in states {
    match state.action.as_str() {
      | "initWaitingHost"
      | "initForgetWaiters"
      | "initRacingCreate"
      | "initReentryWaits"
      | "initRetainOldGeneration"
      | "initLeaveDropsTask" => {},
      | "arrive" => inhabitants.push(PoolAttachment::shared(&rig.dispatcher)),
      | "leave" => {
        let Some(attachment) = inhabitants.pop() else {
          found = Some(Divergence {
            action: state.action.clone(),
            expected: state.expected(),
            seen: see(&rig, &mut callers),
          });
          break;
        };
        drop(attachment);
      },
      | "terminate" => rig.dispatcher.terminate(),
      | "firstSubmits" => callers.submit(&rig, 0),
      | "firstCreates" => callers.ask(&rig, 0),
      | "secondCreates" | "secondJoins" => callers.ask(&rig, 1),
      | "firstMakes" | "firstRetriesAfterTerminate" => callers.release(0, Release::Make),
      | "secondMakes" => callers.release(1, Release::Make),
      | "firstPanics" => callers.release(0, Release::Panic),
      | "firstReenters" => callers.release(0, Release::Reenter),
      | "secondPanics" => callers.release(1, Release::Panic),
      | other => panic!("the replay has no action {other}"),
    }
    let expected = state.expected();
    let deadline = Instant::now() + dilated(SETTLE);
    let seen = loop {
      let seen = see(&rig, &mut callers);
      if seen == expected || Instant::now() >= deadline {
        break seen;
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    };
    if seen != expected {
      found = Some(Divergence { action: state.action.clone(), expected, seen });
      break;
    }
  }
  let stuck = callers.finish();
  assert!(stuck.is_empty(), "callers {stuck:?} did not end");
  found
}

#[test]
fn dispatcher_creation_replays_on_the_dispatcher() {
  let traces =
    itf::from_str::<Traces>(include_str!("../../../../../fraktor-actor/tests/dispatcher_creation_traces.json"))
      .expect("decode the dispatcher creation traces");
  for (name, states) in traces.runs() {
    if let Some(divergence) = divergence(&states) {
      panic!("{name}: {divergence:?}");
    }
  }
}

// Negative controls: each broken mode of the spec, written by
// scripts/quint_run_fixtures.py, does what the real dispatcher does not.
#[test]
fn dispatcher_creation_replay_rejects_each_broken_mode() {
  let forget_waiters = itf::from_str::<ForgetWaiters>(include_str!(
    "../../../../../fraktor-actor/tests/dispatcher_creation_forget_waiters_traces.json"
  ))
  .expect("decode the forgetWaiters traces");
  let racing_create = itf::from_str::<RacingCreate>(include_str!(
    "../../../../../fraktor-actor/tests/dispatcher_creation_racing_create_traces.json"
  ))
  .expect("decode the racingCreate traces");
  let reentry_waits = itf::from_str::<ReentryWaits>(include_str!(
    "../../../../../fraktor-actor/tests/dispatcher_creation_reentry_waits_traces.json"
  ))
  .expect("decode the reentryWaits traces");
  let retain_old_generation = itf::from_str::<RetainOldGeneration>(include_str!(
    "../../../../../fraktor-actor/tests/dispatcher_creation_retain_old_generation_traces.json"
  ))
  .expect("decode the retainOldGeneration traces");
  let leave_drops_task = itf::from_str::<LeaveDropsTask>(include_str!(
    "../../../../../fraktor-actor/tests/dispatcher_creation_leave_drops_task_traces.json"
  ))
  .expect("decode the leaveDropsTask traces");

  // The panicking factory leaves its waiter asleep; the real dispatcher
  // wakes it, and it makes the executor.
  let parted = divergence(&forget_waiters.forget_waiters_strands_waiter_test).expect("forgetWaiters parts");
  assert_eq!(parted.action, "firstPanics", "{parted:?}");
  assert_eq!((parted.expected.second, parted.seen.second), (WAITING, IN_FACTORY), "{parted:?}");
  assert_eq!((parted.expected.reserved, parted.seen.reserved), (false, true), "{parted:?}");

  // The second caller reserves a creation too; the real one waits for the first.
  let parted = divergence(&racing_create.racing_create_makes_two_test).expect("racingCreate parts");
  assert_eq!(parted.action, "secondJoins", "{parted:?}");
  assert_eq!((parted.expected.second, parted.seen.second), (IN_FACTORY, WAITING), "{parted:?}");

  // The factory's call back waits for itself; the real one is refused.
  let parted = divergence(&reentry_waits.reentry_waits_test).expect("reentryWaits parts");
  assert_eq!(parted.action, "firstReenters", "{parted:?}");
  assert_eq!((parted.expected.reentry, parted.seen.reentry), (WAITING, "refused"), "{parted:?}");

  // Retaining the retired generation strands the retry; the real dispatcher
  // retries in the new generation and enters the factory again.
  let parted =
    divergence(&retain_old_generation.retain_old_generation_strands_retry_test).expect("retainOldGeneration parts");
  assert_eq!(parted.action, "firstRetriesAfterTerminate", "{parted:?}");
  assert_eq!((parted.expected.first, parted.seen.first), ("refused", IN_FACTORY), "{parted:?}");
  assert_eq!((parted.expected.stranded, parted.seen.stranded), (true, false), "{parted:?}");
  assert_eq!((parted.expected.reserved, parted.seen.reserved), (false, true), "{parted:?}");

  // Detaching without an actor attachment removes the task's own inhabitant;
  // the real dispatcher has no attachment to detach, so the task keeps its
  // inhabitant and reservation.
  let parted = divergence(&leave_drops_task.leave_drops_task_inhabitant_test).expect("leaveDropsTask parts");
  assert_eq!(parted.action, "leave", "{parted:?}");
  assert_eq!((parted.expected.inhabitants, parted.seen.inhabitants), (0, 1), "{parted:?}");
  assert_eq!((parted.expected.reserved, parted.seen.reserved), (false, true), "{parted:?}");
}
