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

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::LazyLock;
use std::sync::{mpsc, Arc};
use std::task::Poll;
use std::thread::{self, ThreadId};
use std::time::Duration;
use std::time::Instant;

use fraktor_actor_adaptor_std::StdThreadSpawner;
use fraktor_actor_adaptor_tokio::TokioChannel;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::system_driver::{DriveStep, SystemDriver};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::thread::ThreadSpawner;
use fraktor_actor_port::{AsyncWakeSignal, Transport, WakeSignal};
use tokio::runtime::Builder;
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;
use tokio::time::timeout;

pub(super) const DRIVER_TIMEOUT: Duration = Duration::from_secs(10);
const CALLBACK_REPLY_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) struct ObservedBoundary {
  transport: TokioChannel<Envelope>,
  idle: Notify,
}

impl ObservedBoundary {
  pub(super) fn new() -> Self {
    Self { transport: TokioChannel::new(), idle: Notify::new() }
  }

  pub(super) async fn wait_until_idle(&self) {
    self.idle.notified().await;
  }
}

impl ShardBoundary for ObservedBoundary {
  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(self.transport.wake_signal())
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::new(StdThreadSpawner))
  }

  fn close(&self) {
    self.transport.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

impl WakeSignal for ObservedBoundary {
  fn notify(&self) {
    self.transport.signal().notify();
  }

  fn wait(&self, max: Duration) -> bool {
    self.transport.signal().wait(max)
  }
}

impl AsyncWakeSignal for ObservedBoundary {
  async fn wait_async(&self, limit: Option<Duration>) {
    let signal = self.transport.signal();
    let mut wait = pin!(signal.wait_async(limit));
    poll_fn(|context| {
      let result = wait.as_mut().poll(context);
      if result.is_pending() {
        self.idle.notify_one();
      }
      result
    })
    .await;
  }
}

pub(super) struct CallbackProbe {
  pub(super) started: oneshot::Receiver<ThreadId>,
  pub(super) reply: mpsc::Sender<()>,
  pub(super) outcome: oneshot::Receiver<Result<(), mpsc::RecvTimeoutError>>,
}

impl CallbackProbe {
  pub(super) fn register(system: &ActorSystem) -> Self {
    let (started, observed_start) = oneshot::channel();
    let (reply, receive_reply) = mpsc::channel();
    let (outcome, observed_outcome) = oneshot::channel();
    system
      .register_on_termination(move || {
        let _started = started.send(thread::current().id());
        let _reported =
          outcome.send(receive_reply.recv_timeout(TestTimeFactor::from_env().dilated(CALLBACK_REPLY_TIMEOUT)));
      })
      .expect("the system registers the callback");
    Self { started: observed_start, reply, outcome: observed_outcome }
  }
}

/// Spawns a Tokio task that owns `system` and drives it through `SystemDriver`
/// until finished or aborted.
pub(super) fn spawn_driven_system(
  runtime: &tokio::runtime::Runtime,
  system: ActorSystem,
  boundary: Arc<ObservedBoundary>,
) -> JoinHandle<()> {
  let mut driver = SystemDriver::attach(&system).expect("attach system driver");
  runtime.spawn(async move {
    let _owner = system;
    loop {
      match driver.step() {
        | DriveStep::Finished(_) => return,
        | DriveStep::Ready => tokio::task::yield_now().await,
        | DriveStep::Idle(limit) => {
          let mut wait = pin!(boundary.wait_async(limit));
          poll_fn(|context| match driver.poll_end(context) {
            | Poll::Ready(_) => Poll::Ready(()),
            | Poll::Pending => wait.as_mut().poll(context),
          })
          .await;
        },
      }
    }
  })
}

#[test]
fn aborting_an_idle_driver_leaves_the_runtime_free_for_termination_callbacks() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let boundary = Arc::new(ObservedBoundary::new());
  let system = ActorSystem::new("DriveCancellation", boundary.clone());
  let CallbackProbe { started, reply, outcome } = CallbackProbe::register(&system);
  let driver = spawn_driven_system(&runtime, system, boundary.clone());

  runtime.block_on(async {
    timeout(TestTimeFactor::from_env().dilated(DRIVER_TIMEOUT), async {
      let answer = tokio::spawn(async move {
        started.await.expect("the callback asks for a reply");
        let _answered = reply.send(());
      });
      boundary.wait_until_idle().await;
      driver.abort();
      assert!(matches!(driver.await, Err(error) if error.is_cancelled()));
      assert_eq!(outcome.await.unwrap(), Ok(()), "the callback must get a reply from the same runtime");
      answer.await.unwrap();
    })
    .await
    .expect("the idle wait and cancellation finish");
  });
}

#[test]
fn a_callback_can_finish_after_the_idle_runtime_stops() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let boundary = Arc::new(ObservedBoundary::new());
  let system = ActorSystem::new("RuntimeShutdown", boundary.clone());
  let (reply, receive_reply) = mpsc::channel();
  let (outcome, observed) = mpsc::channel();
  system
    .register_on_termination(move || {
      let _reported = outcome.send(receive_reply.recv_timeout(TestTimeFactor::from_env().dilated(DRIVER_TIMEOUT)));
    })
    .expect("the system registers the callback");
  let driver = spawn_driven_system(&runtime, system, boundary.clone());

  runtime.block_on(async {
    timeout(TestTimeFactor::from_env().dilated(DRIVER_TIMEOUT), boundary.wait_until_idle()).await.unwrap()
  });
  drop(runtime);
  assert!(driver.is_finished());
  reply.send(()).expect("the callback can still take a reply after runtime shutdown");
  assert_eq!(observed.recv_timeout(TestTimeFactor::from_env().dilated(DRIVER_TIMEOUT)), Ok(Ok(())));
}
