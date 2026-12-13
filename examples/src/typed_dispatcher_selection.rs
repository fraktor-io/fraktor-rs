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

//! Reports where a parent and its children handle messages.

use std::{
  collections::BTreeMap,
  sync::{mpsc, Arc},
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{logging::LogLevel, setup::ActorSystemSetup, LoggingSettings},
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{DispatcherExecutorFactory, WakeSignalFactory};
use fraktor_actor_typed::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  props::{DispatcherSelector, Props},
};

const NAMED_DISPATCHER: &str = "your-dispatcher";
type WorkerReport = mpsc::Sender<(&'static str, ThreadId)>;

/// Reports the threads that ran one task on the system default dispatcher
/// and handled one message in the parent and in each of its four children.
/// The `single_worker` factory must create a separate one-thread pool for each dispatcher.
///
/// # Errors
/// Returns a channel receive error if a report cannot be read. Each receive waits up to `timeout`.
pub fn observe_dispatcher_selection(
  boundary: Arc<dyn ShardBoundary>,
  signals: Arc<dyn WakeSignalFactory>,
  single_worker: Arc<dyn DispatcherExecutorFactory>,
  timeout: Duration,
) -> Result<BTreeMap<&'static str, ThreadId>, mpsc::RecvTimeoutError> {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::clone(&single_worker), Throughput::new(5))
    .with_executor(NAMED_DISPATCHER, single_worker, Throughput::new(1));
  let setup = ActorSystemSetup::empty()
    .and(DispatcherPrerequisites::new(signals))
    .and(dispatchers)
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off).with_log_level(LogLevel::Off));
  let parent_props = Props::from(DispatcherSelector::from_config(NAMED_DISPATCHER));
  let system = ActorSystem::with_setup_and_props(parent(), "dispatcher-selection", boundary, setup, parent_props);
  let (report, replies) = mpsc::channel();
  let default_report = report.clone();
  system.execution_context().execute(Box::new(move || report_worker(&default_report, "system-default")));
  system.tell(report);

  let workers = (0..6).map(|_| replies.recv_timeout(timeout)).collect();
  let _termination = system.terminate();
  workers
}

fn parent() -> Behavior<WorkerReport> {
  Behaviors::setup(|ctx| {
    let implicit = ctx.spawn(worker("implicit-default"), "implicit-default");
    let explicit =
      ctx.spawn_with_props(worker("explicit-default"), "explicit-default", DispatcherSelector::default_dispatcher());
    let inherited =
      ctx.spawn_with_props(worker("same-as-parent"), "same-as-parent", DispatcherSelector::same_as_parent());
    let configured =
      ctx.spawn_with_props(worker("from-config"), "from-config", DispatcherSelector::from_config(NAMED_DISPATCHER));

    Behaviors::receive(move |_, report: WorkerReport| {
      report_worker(&report, "parent");
      implicit.tell(report.clone());
      explicit.tell(report.clone());
      inherited.tell(report.clone());
      configured.tell(report);
      Behaviors::same()
    })
  })
}

fn worker(name: &'static str) -> Behavior<WorkerReport> {
  Behaviors::receive_message(move |report: WorkerReport| {
    report_worker(&report, name);
    Behaviors::same()
  })
}

fn report_worker(report: &WorkerReport, name: &'static str) {
  let _sent = report.send((name, thread::current().id()));
}
