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

//! The dispatchers of a system whose actors run on named threads, as a JVM
//! system's actors do.

use std::{sync::Arc, thread};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::DispatcherExecutorFactory;

/// A factory of the executors of the standard boundary, whose threads are
/// named `<system name>-<dispatcher id>-<n>`.
pub(crate) fn executors() -> Arc<dyn DispatcherExecutorFactory> {
  ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary runs dispatchers")
}

/// Pekko's default and blocking dispatchers, each on threads of its own.
pub(crate) fn dispatchers() -> Dispatchers {
  Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, executors(), Throughput::new(5)).with_executor(
    DEFAULT_BLOCKING_IO_DISPATCHER_ID,
    executors(),
    Throughput::new(1),
  )
}

/// The setup of a system whose dispatchers are `dispatchers`.
pub(crate) fn setup(dispatchers: Dispatchers) -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
}

/// The name of the thread the caller runs on.
pub(crate) fn thread_name() -> String {
  thread::current().name().unwrap_or_default().to_owned()
}
