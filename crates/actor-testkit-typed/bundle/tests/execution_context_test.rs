// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Regression tests for typed `ActorSystem::execution_context` (#1913).

use fraktor_testkit_typed::TestKitSettings;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors};

#[test]
fn execution_context_runs_task_on_dispatcher_thread_without_blocking_caller() {
  let sys = ActorSystem::new(Behaviors::empty::<String>(), "ec-off-thread", Arc::new(ChannelBoundary::new()));
  let caller_thread = thread::current().id();
  let (started_tx, started_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let (done_tx, done_rx) = mpsc::channel();

  sys
    .execution_context()
    .execute(Box::new(move || {
      let worker_thread = thread::current().id();
      let worker_name = thread::current().name().unwrap_or("").to_string();
      started_tx.send((worker_thread, worker_name)).expect("send worker info");
      release_rx.recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(3))).expect("caller releases gate");
      done_tx.send(()).expect("send completion");
    }))
    .expect("the executor takes the task");

  let (worker_thread, worker_name) =
    started_rx.recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(3))).expect("task started off-thread");
  assert_ne!(worker_thread, caller_thread, "task must not run on the caller thread");
  assert!(
    worker_name.starts_with("ec-off-thread-pekko.actor.default-dispatcher-"),
    "unexpected worker thread name: {worker_name:?}"
  );
  release_tx.send(()).expect("release worker");
  done_rx.recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(3))).expect("task completed");

  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

#[test]
fn execution_context_catches_task_panic_and_reports_task_invocation_error() {
  let sys = ActorSystem::new(Behaviors::empty::<String>(), "ec-panic", Arc::new(ChannelBoundary::new()));
  let (errors_tx, errors_rx) = mpsc::channel();
  let listener =
    sys.classic().downgrade().function_ref("ec-panic-errors", move |_: Option<&ClassicActorRef>, message: Message| {
      if let Some(error) = message.downcast_ref::<Error>() {
        let _ = errors_tx
          .send((error.log_source().to_string(), error.message().expect("the event carries a message").to_string()));
      }
    });
  assert!(sys.classic().event_stream().subscribe(Some(listener), EventClass::of::<Error>()));

  sys
    .execution_context()
    .execute(Box::new(|| panic!("boom from execution context")))
    .expect("the executor takes the task");

  let (source, message) =
    errors_rx.recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(3))).expect("panic reported as Error");
  assert_eq!(source, "TaskInvocation");
  assert_eq!(message, "boom from execution context");

  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}

#[test]
fn execution_context_report_failure_uses_dispatcher_class_name() {
  let sys = ActorSystem::new(Behaviors::empty::<String>(), "ec-report-failure", Arc::new(ChannelBoundary::new()));
  let (errors_tx, errors_rx) = mpsc::channel();
  let listener = sys.classic().downgrade().function_ref(
    "ec-report-failure-errors",
    move |_: Option<&ClassicActorRef>, message: Message| {
      if let Some(error) = message.downcast_ref::<Error>() {
        let _ = errors_tx
          .send((error.log_source().to_string(), error.message().expect("the event carries a message").to_string()));
      }
    },
  );
  assert!(sys.classic().event_stream().subscribe(Some(listener), EventClass::of::<Error>()));

  sys.execution_context().report_failure(Some("explicit failure"));

  let (source, message) =
    errors_rx.recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(3))).expect("failure reported as Error");
  assert_eq!(source, "org.apache.pekko.dispatch.Dispatcher");
  assert_eq!(message, "explicit failure");

  let _termination = sys.terminate();
  sys.classic().downgrade().run_until_idle();
}
