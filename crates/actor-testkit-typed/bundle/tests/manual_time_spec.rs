// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko v2.0.0
//! `actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/ManualTimeSpec.scala`.

use std::{
  any::Any,
  panic::{self, AssertUnwindSafe},
  sync::{
    mpsc::{self, Sender},
    Arc, Condvar, Mutex, PoisonError,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_kernel::kernel::{
  actor::scheduler::FnSchedulerTask,
  dispatch::{Dispatchers, Throughput},
};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_actor_typed_kernel::{
  behavior::Behaviors,
  props::{DispatcherSelector, Props},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, ManualTime, TestKitSettings};

const DISPATCHER: &str = "manual-time-test-dispatcher";
const SYSTEM_NAME: &str = "ManualTimeSpec";

struct Latch {
  ready: Mutex<bool>,
  condvar: Condvar,
}

impl Latch {
  fn new() -> Self {
    Self { ready: Mutex::new(false), condvar: Condvar::new() }
  }

  fn count_down(&self) {
    let mut ready = self.ready.lock().unwrap_or_else(PoisonError::into_inner);
    *ready = true;
    self.condvar.notify_all();
  }

  fn await_timeout(&self, timeout: Duration) -> bool {
    let guard = self.ready.lock().unwrap_or_else(PoisonError::into_inner);
    let (guard, _) =
      self.condvar.wait_timeout_while(guard, timeout, |ready| !*ready).unwrap_or_else(PoisonError::into_inner);
    *guard
  }
}

/// One worker thread that runs the tasks in the order they come, as
/// `manual-time-test-dispatcher` with `thread-pool-executor.fixed-pool-size = 1`
/// (`ManualTimeSpec.scala:36-41`).
struct SingleThreadExecutor {
  tasks: Mutex<Option<Sender<Runnable>>>,
}

impl SingleThreadExecutor {
  fn new(name: &str) -> Self {
    let (tasks, queue) = mpsc::channel::<Runnable>();
    thread::Builder::new()
      .name(name.to_owned())
      .spawn(move || {
        for task in queue {
          task.run();
        }
      })
      .expect("the dispatcher thread starts");
    Self { tasks: Mutex::new(Some(tasks)) }
  }
}

impl DispatcherExecutor for SingleThreadExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let tasks = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
    match tasks.as_ref() {
      | Some(sender) => sender.send(task).map_err(|refused| RejectedExecution::new(refused.0).into()),
      | None => Err(RejectedExecution::new(task).into()),
    }
  }

  fn shutdown(&self) {
    self.tasks.lock().unwrap_or_else(PoisonError::into_inner).take();
  }
}

struct SingleThreadExecutorFactory;

impl DispatcherExecutorFactory for SingleThreadExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(SingleThreadExecutor::new(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(SingleThreadExecutor::new(name))
  }
}

fn manual_time_spec_kit() -> (ActorTestKit, TestKitSettings) {
  let settings = TestKitSettings::new().with_expect_no_message_default_timeout(Duration::from_secs(3));
  let executors = Arc::new(SingleThreadExecutorFactory);
  let setup = ManualTime::config()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DISPATCHER, executors, Throughput::new(1)));
  let kit = ActorTestKit::with_setup_and_settings(SYSTEM_NAME, setup, settings);
  (kit, settings)
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
  if let Some(text) = payload.downcast_ref::<String>() {
    text.clone()
  } else if let Some(text) = payload.downcast_ref::<&'static str>() {
    (*text).to_owned()
  } else {
    String::new()
  }
}

/// Port of `ManualTimeSpec.scala:112-114`:
/// `"ManualTime.expectNoMessageFor" must { "detect a delayed message with the Scala DSL" }`.
fn verify_delayed_message_is_detected(
  kit: &ActorTestKit,
  settings: TestKitSettings,
  expect_no_message_for: impl FnOnce(&TestProbe<String>),
) {
  let target = kit.create_test_probe::<String>();
  let timer_started = kit.create_test_probe::<()>();
  let dispatcher_props = Props::from(DispatcherSelector::from_config(DISPATCHER));

  let target_ref = target.actor_ref().clone();
  let timer_started_ref = timer_started.actor_ref().clone();
  kit.spawn_with_props(
    Behaviors::with_timers(move |timers| {
      timers
        .start_single_timer("unexpected", "unexpected".to_owned(), Duration::from_millis(1))
        .expect("the scheduler takes the timer");
      timer_started_ref.tell(());
      let target_ref = target_ref.clone();
      Behaviors::receive_message(move |message: String| {
        target_ref.tell(message);
        Behaviors::same()
      })
    }),
    dispatcher_props.clone(),
  );
  timer_started.expect_message(());

  let dispatcher_blocked = Arc::new(Latch::new());
  let release_dispatcher = Arc::new(Latch::new());
  let blocked_signal = Arc::clone(&dispatcher_blocked);
  let release_wait = Arc::clone(&release_dispatcher);
  let blocker_wait_timeout = settings.dilated(Duration::from_secs(5));
  let blocker = kit.spawn_with_props(
    Behaviors::receive_message(move |(): ()| {
      blocked_signal.count_down();
      let _released = release_wait.await_timeout(blocker_wait_timeout);
      Behaviors::stopped()
    }),
    dispatcher_props,
  );
  blocker.tell(());
  assert!(
    dispatcher_blocked.await_timeout(settings.dilated(Duration::from_secs(3))),
    "blocker actor must occupy the single-threaded dispatcher"
  );

  // The timer only queues the release. The probe's wait drives this actor
  // on the calling thread, so a queue-only check cannot release the dispatcher.
  let release = Arc::clone(&release_dispatcher);
  let watcher = kit.spawn(Behaviors::receive_message(move |(): ()| {
    release.count_down();
    Behaviors::stopped()
  }));
  let task = Arc::new(FnSchedulerTask::new(move || watcher.tell(())));
  let _scheduled = kit
    .system()
    .scheduler()
    .schedule_once(Duration::from_millis(2), task, kit.system().execution_context())
    .expect("manual scheduler must accept schedule_once");

  let outcome = panic::catch_unwind(AssertUnwindSafe(|| expect_no_message_for(&target)));
  release_dispatcher.count_down();

  let err = outcome.expect_err("expect_no_message_for must fail when a delayed message arrives");
  let message = panic_message(err.as_ref());
  assert!(
    message.contains("Received unexpected message") && message.contains("unexpected"),
    "expected unexpected-message assertion error, got: {message}"
  );
}

#[test]
fn manual_time_expect_no_message_for_detects_a_delayed_message_with_the_scala_dsl() {
  let (mut kit, settings) = manual_time_spec_kit();
  let manual_time = ManualTime::from_system(kit.system());
  verify_delayed_message_is_detected(&kit, settings, |probe| {
    manual_time.expect_no_message_for(Duration::from_millis(2), probe);
  });
  kit.shutdown_test_kit();
}
