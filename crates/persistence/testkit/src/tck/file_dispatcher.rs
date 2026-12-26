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

//! The dispatcher of an actor system for tests that open a file store without a plugin actor.

use std::{num::NonZeroUsize, sync::Arc};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, scheduler::TaskExecutor, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
};
use fraktor_persistence_kernel::extension::PersistenceDispatchers;

/// Returns the default stream dispatcher of a new system, so that no test takes the threads of another.
/// The dispatcher outlives the system (`AbstractDispatcher.scala:142, 208-218`).
///
/// # Panics
///
/// Panics when the system does not start.
#[must_use]
pub fn file_dispatcher() -> Arc<dyn TaskExecutor> {
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(PersistenceDispatchers::define_in(dispatchers));
  ActorSystem::with_setup("FileDispatcher", Arc::new(ChannelBoundary::new()), setup)
    .dispatcher_execution_context(PersistenceDispatchers::DEFAULT_STREAM_DISPATCHER_ID)
    .expect("the default stream dispatcher")
}
