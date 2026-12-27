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

//! A classic parent and its children, each created with a different dispatcher choice.

mod parent;
mod worker;

use std::{
  collections::BTreeMap,
  sync::{mpsc, Arc},
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::DispatcherPrerequisites;
use fraktor_actor_kernel::kernel::dispatch::Dispatchers;
use fraktor_actor_kernel::kernel::dispatch::Throughput;
use fraktor_actor_kernel::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::{DispatcherExecutorFactory, WakeSignalFactory};
pub use parent::Parent;
pub use worker::Worker;

/// The dispatcher name that the parent and the `from-config` child select.
pub const NAMED_DISPATCHER: &str = "my-dispatcher";

/// The message that asks an actor to report its name and the thread handling it.
pub type WorkerReport = mpsc::Sender<(&'static str, ThreadId)>;

/// Reports the threads that ran one task on the system default dispatcher
/// and handled one message in the parent and in each of its three children.
/// The parent runs on [`NAMED_DISPATCHER`]. The `single_worker` factory must
/// create a separate one-thread pool for each dispatcher.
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
  let mut system = ActorSystem::with_setup("classic-dispatcher-selection", boundary, setup);
  let parent = system.actor_of(Props::new(Parent::default).with_dispatcher(NAMED_DISPATCHER));
  let (report, replies) = mpsc::channel();
  let default_report = report.clone();
  let task = Box::new(move || report_worker(&default_report, "system-default"));
  if let Err(failure) = system.execution_context().execute(task) {
    eprintln!("the default dispatcher did not take the task: {failure}");
  }
  parent.tell(report, parent.no_sender());

  let workers = (0..5).map(|_| replies.recv_timeout(timeout)).collect();
  let _termination = system.terminate();
  workers
}

fn report_worker(report: &WorkerReport, name: &'static str) {
  let _sent = report.send((name, thread::current().id()));
}
