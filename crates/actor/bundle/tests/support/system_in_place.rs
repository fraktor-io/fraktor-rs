// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An actor system that runs every task in place.

use std::sync::Arc;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::scheduler::{Scheduler, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::dispatch::{DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use fraktor_actor_port::ExecutionFailure;

use super::stepped_scheduler::SteppedScheduler;

/// Runs each task at once.
struct InPlace;

impl TaskExecutor for InPlace {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }
}

/// Returns a system that a replay runs one step at a time: every task runs in place, on the thread that
/// gives it, and the time is the one of `scheduler`.
pub fn system_in_place(name: &str, scheduler: &Arc<SteppedScheduler>) -> ActorSystem {
  let supplied = Arc::clone(scheduler);
  // The guardians run in place too: from a thread of their own they would start the resolver during the walk.
  let mut dispatchers = DispatchSettings::new();
  dispatchers.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty()
    .with_setup(dispatchers)
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InPlace)))
    .with_setup(SchedulerSetup::new(move |_, _, _| Arc::<SteppedScheduler>::clone(&supplied) as Arc<dyn Scheduler>));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}
