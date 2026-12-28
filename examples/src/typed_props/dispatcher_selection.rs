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

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::CapacityLimit;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxDefinition;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxKind;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::PushTimeout;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::DispatcherPrerequisites;
use fraktor_actor_kernel::kernel::dispatch::Dispatchers;
use fraktor_actor_kernel::kernel::dispatch::Throughput;
use fraktor_actor_kernel::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::{DispatcherExecutorFactory, WakeSignalFactory};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  props::{DispatcherSelector, Props},
};

const NAMED_DISPATCHER: &str = "your-dispatcher";
const NAMED_MAILBOX: &str = "your-mailbox";
type WorkerReport = mpsc::Sender<(&'static str, ThreadId)>;
type DeliveryReport = mpsc::Sender<(&'static str, u32, ThreadId)>;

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
  let task = Box::new(move || report_worker(&default_report, "system-default"));
  if let Err(failure) = system.execution_context().execute(task) {
    eprintln!("the default dispatcher did not take the task: {failure}");
  }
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

/// Reports what a child selected with both a dispatcher and a mailbox receives
/// (`#interoperability-with-mailbox`).
///
/// The parent runs on the one-thread `your-dispatcher`. Its child runs on the same dispatcher
/// (`DispatcherSelector::same_as_parent`) with `your-mailbox`, a bounded mailbox of capacity one.
/// The parent first sends the child 1, 2 and 3 while it holds the only thread. Once the child has
/// handled a number, the parent sends it 4. Returns the four reports in order: the parent, the
/// child, the parent, the child, each as `(name, number, thread)`.
///
/// # Errors
/// Returns a channel receive error if a report cannot be read. Each receive waits up to `timeout`.
pub fn observe_dispatcher_with_mailbox(
  boundary: Arc<dyn ShardBoundary>,
  signals: Arc<dyn WakeSignalFactory>,
  single_worker: Arc<dyn DispatcherExecutorFactory>,
  timeout: Duration,
) -> Result<Vec<(&'static str, u32, ThreadId)>, mpsc::RecvTimeoutError> {
  let mut mailboxes = DispatchSettings::new();
  let definition =
    MailboxDefinition::new(Some(CapacityLimit::from_count(1)), None).with_push_timeout(PushTimeout::ZERO);
  mailboxes.define_mailbox(NAMED_MAILBOX, definition).set_mailbox_kind(NAMED_MAILBOX, MailboxKind::Bounded);
  let dispatchers = Dispatchers::with_defaults().with_executor(NAMED_DISPATCHER, single_worker, Throughput::new(1));
  let setup = ActorSystemSetup::empty()
    .and(DispatcherPrerequisites::new(signals))
    .and(dispatchers)
    .and(mailboxes)
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off).with_log_level(LogLevel::Off));
  let parent_props = Props::from(DispatcherSelector::from_config(NAMED_DISPATCHER));
  let system =
    ActorSystem::with_setup_and_props(mailbox_parent(), "dispatcher-with-mailbox", boundary, setup, parent_props);
  let (report, replies) = mpsc::channel();

  system.tell(report.clone());
  let mut reports = vec![replies.recv_timeout(timeout)?, replies.recv_timeout(timeout)?];
  system.tell(report);
  reports.push(replies.recv_timeout(timeout)?);
  reports.push(replies.recv_timeout(timeout)?);
  let _termination = system.terminate();
  Ok(reports)
}

fn mailbox_parent() -> Behavior<DeliveryReport> {
  Behaviors::setup(|ctx| {
    let props = Props::from(DispatcherSelector::same_as_parent()).with_mailbox_from_config(NAMED_MAILBOX);
    let child = ctx.spawn_with_props(mailbox_child(), "same-as-parent-with-mailbox", props);
    sending_to(child, &[1, 2, 3])
  })
}

fn sending_to(child: ActorRef<(u32, DeliveryReport)>, numbers: &'static [u32]) -> Behavior<DeliveryReport> {
  Behaviors::receive_message(move |report: DeliveryReport| {
    let _sent = report.send(("parent", 0, thread::current().id()));
    for number in numbers {
      child.tell((*number, report.clone()));
    }
    sending_to(child.clone(), &[4])
  })
}

fn mailbox_child() -> Behavior<(u32, DeliveryReport)> {
  Behaviors::receive_message(|(number, report): (u32, DeliveryReport)| {
    let _sent = report.send(("child", number, thread::current().id()));
    Behaviors::same()
  })
}
