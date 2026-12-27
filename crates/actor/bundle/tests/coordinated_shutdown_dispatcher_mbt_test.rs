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

//! Replays `../kernel/specs/interface/coordinated_shutdown_dispatcher_contract.qnt`
//! against a real `ActorSystem` whose default dispatcher has one thread (#2608).
//!
//! The tasks of two phases and the termination callback tell the thread they ran
//! on. The time of the phases passes only where the model says so.

mod support {
  mod replay_trail;
  mod replay_walks;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use replay_walks::walks;
}

use std::cell::RefCell;
use std::future;
use std::io;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Poll, Waker};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{CoordinatedShutdownId, UnknownReason};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::manual_scheduler::ManualScheduler;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::run_test;
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, walks, Compared, Differences, Fields, Trail};

const MODEL: (&str, &str, &str) = (
  "../kernel/specs/interface/coordinated_shutdown_dispatcher_contract.qnt",
  "coordinated_shutdown_dispatcher",
  "0x2608",
);
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (30, 8);
const SYSTEM_NAME: &str = "ShutdownDispatcherMbt";
/// Longer than the timeout of a phase (`default-phase-timeout`, 5 seconds).
const PHASE_TIMEOUT_PASSED: Duration = Duration::from_secs(6);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Place {
  Nowhere,
  OnDefault,
  OnInternal,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  work_on: Place,
  next_phase_on: Place,
  callbacks_on: Place,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("workOn", format!("{:?}", self.work_on)),
      ("nextPhaseOn", format!("{:?}", self.next_phase_on)),
      ("callbacksOn", format!("{:?}", self.callbacks_on)),
    ]
  }
}

/// Tells once where it ran.
struct Report(mpsc::Receiver<String>);

impl Report {
  fn new() -> (impl Fn() + Clone + Send + Sync + 'static, Self) {
    let (report, reported) = mpsc::channel();
    let tell = move || {
      let _ = report.send(thread::current().name().unwrap_or("").to_string());
    };
    (tell, Self(reported))
  }

  /// Waits for the report, and returns the dispatcher of its thread.
  fn wait(&self) -> Place {
    let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    match self.0.recv_timeout(limit) {
      | Ok(name) if name.starts_with(&format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-")) => Place::OnInternal,
      | Ok(name) if name.starts_with(&format!("{SYSTEM_NAME}-{DEFAULT_DISPATCHER_ID}-")) => Place::OnDefault,
      | Ok(name) => panic!("the thread {name:?} belongs to no dispatcher"),
      | Err(_) => Place::Nowhere,
    }
  }

  fn has_come(&self) -> bool {
    self.0.try_recv().is_ok()
  }
}

/// The end of a task, which the test decides.
#[derive(Clone, Default)]
struct TaskEnd(Arc<Mutex<(bool, Option<Waker>)>>);

impl TaskEnd {
  fn complete(&self) {
    let waker = {
      let mut state = self.0.lock().unwrap();
      state.0 = true;
      state.1.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

/// Blocks its thread until the test lets it go.
struct Blocker {
  entered: Arc<Mutex<mpsc::Sender<()>>>,
  release: Arc<Mutex<mpsc::Receiver<()>>>,
}

impl Actor for Blocker {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.entered.lock().unwrap().send(()).expect("the test waits for the actor");
    let _ = self.release.lock().unwrap().recv();
    Ok(())
  }
}

struct Bench {
  release: Option<mpsc::Sender<()>>,
  system: ActorSystem,
  time: ManualScheduler,
  task_end: TaskEnd,
  work: Report,
  next_phase: Report,
  callback: Report,
  over: bool,
  seen: Observed,
}

impl Bench {
  fn new() -> Self {
    let one_thread = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap()));
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one_thread, Throughput::new(5));
    let time = ManualScheduler::new();
    let scheduler = time.clone();
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers)
      .with_setup(SchedulerSetup::new(move |_, _, _| Arc::new(scheduler.clone()) as Arc<dyn Scheduler>));
    let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);

    let task_end = TaskEnd::default();
    let (tell_work, work) = Report::new();
    let (tell_next, next_phase) = Report::new();
    let (tell_callback, callback) = Report::new();
    let shutdown = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
    let end = task_end.clone();
    shutdown
      .add_task("service-stop", "work", move || {
        tell_work();
        Box::pin(future::poll_fn(move |context| {
          let mut state = end.0.lock().unwrap();
          if state.0 {
            return Poll::Ready(Ok(()));
          }
          state.1 = Some(context.waker().clone());
          Poll::Pending
        }))
      })
      .expect("the task is added");
    shutdown
      .add_task("before-cluster-shutdown", "next-phase", move || {
        tell_next();
        future::ready(Ok(()))
      })
      .expect("the task is added");
    system.register_on_termination(tell_callback).expect("the callback is registered");
    let nowhere = Observed { work_on: Place::Nowhere, next_phase_on: Place::Nowhere, callbacks_on: Place::Nowhere };
    Self { release: None, system, time, task_end, work, next_phase, callback, over: false, seen: nowhere }
  }

  fn block_default(&mut self) {
    let ((entered, has_entered), (release, released)) = (mpsc::channel(), mpsc::channel());
    let (entered, released) = (Arc::new(Mutex::new(entered)), Arc::new(Mutex::new(released)));
    let blocker = Blocker { entered: Arc::clone(&entered), release: Arc::clone(&released) };
    let blocker = Mutex::new(Some(blocker));
    let actor = self.system.actor_of(Props::new(move || blocker.lock().unwrap().take().expect("one incarnation")));
    actor.tell("block", actor.no_sender());
    has_entered
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
      .expect("the actor blocks the only thread of the default dispatcher");
    self.release = Some(release);
  }

  /// Waits for what the end of the first phase starts. The end of the system
  /// waits for a blocked actor.
  fn see_the_phase_end(&mut self) {
    self.over = true;
    self.seen.next_phase_on = self.next_phase.wait();
    if self.release.is_none() {
      self.seen.callbacks_on = self.callback.wait();
    } else {
      assert!(!self.callback.has_come(), "the system ends while an actor runs");
    }
  }
}

impl Drop for Bench {
  /// The drop of the system waits for the blocked actor, and for a shutdown whose
  /// first phase the trace has left open.
  fn drop(&mut self) {
    drop(self.release.take());
    self.task_end.complete();
  }
}

struct ShutdownDriver {
  trail: Rc<RefCell<Trail>>,
  bench: Option<Bench>,
}

impl ShutdownDriver {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    Self { trail, bench: None }
  }
}

impl State<ShutdownDriver> for Compared<Observed> {
  fn from_driver(driver: &ShutdownDriver) -> QuintResult<Self> {
    let bench = driver.bench.as_ref().ok_or_else(|| io::Error::other("the trace starts with `init`"))?;
    Ok(Self::observed(bench.seen, &driver.trail))
  }
}

impl ReplayDriver for ShutdownDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if !self.trail.borrow_mut().begin(step.action_taken()) {
      return Ok(());
    }
    if step.action_taken() == "init" {
      self.bench = Some(Bench::new());
      return Ok(());
    }
    let bench = self.bench.as_mut().ok_or_else(|| io::Error::other("the trace starts with `init`"))?;
    match step.action_taken() {
      | "blockDefault" => bench.block_default(),
      | "unblockDefault" => {
        drop(bench.release.take());
        if bench.over {
          bench.seen.callbacks_on = bench.callback.wait();
        }
      },
      | "startShutdown" | "mutantWorkWaitsForDefault" | "mutantWorkOnDefault" => {
        let shutdown = bench.system.register_extension(&CoordinatedShutdownId).expect("the extension is there");
        drop(shutdown.run(UnknownReason));
        bench.seen.work_on = bench.work.wait();
      },
      | "phaseCompletes" | "mutantCallbacksOnInternal" => {
        bench.task_end.complete();
        bench.see_the_phase_end();
      },
      | "phaseTimesOut" | "mutantTimeoutWaitsForDefault" => {
        bench.time.time_passes(PHASE_TIMEOUT_PASSED);
        bench.see_the_phase_end();
      },
      | "stayOver" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ShutdownDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays walks that take the steps of the action `step`.
fn replay(step: &str) -> (usize, Differences) {
  let trail = Rc::default();
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(walks(MODEL, step, WALKS)),
        ShutdownDriver::new(Rc::clone(&trail)),
      )
    } else {
      run_test(ShutdownDriver::new(Rc::clone(&trail)), walks(MODEL, step, WALKS))
    }
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn coordinated_shutdown_dispatcher_matches_quint_spec() {
  let (steps, differences) = replay("step");
  assert!(steps > WALKS.0, "the walks take steps");
  assert_eq!(differences, Differences::new(), "the system follows the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn coordinated_shutdown_dispatcher_rejects_default_dispatcher_mutant() {
  let mutants = [
    ("stepMutantWorkWaitsForDefault", "mutantWorkWaitsForDefault", &[("workOn", "Nowhere", "OnInternal")][..]),
    ("stepMutantWorkOnDefault", "mutantWorkOnDefault", &[("workOn", "OnDefault", "OnInternal")][..]),
    (
      "stepMutantTimeoutWaitsForDefault",
      "mutantTimeoutWaitsForDefault",
      &[("nextPhaseOn", "Nowhere", "OnInternal")][..],
    ),
    ("stepMutantCallbacksOnInternal", "mutantCallbacksOnInternal", &[("callbacksOn", "OnInternal", "OnDefault")][..]),
  ];
  for (step, action, found) in mutants {
    let (_, differences) = replay(step);
    assert_eq!(differences, differences_after(action, found), "{step} differs after `{action}`");
  }
}
