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

//! The setup that runs a system on threads of the standard library.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_kernel::kernel::dispatch::DispatcherPrerequisites;
#[cfg(not(any(target_os = "none", target_os = "unknown")))]
use fraktor_actor_kernel::kernel::runtime_setup::DEFAULT_RUNTIMES;
use fraktor_actor_kernel::kernel::runtime_setup::{PreparedBoundary, RuntimeSource};
#[cfg(not(any(target_os = "none", target_os = "unknown")))]
use linkme::distributed_slice;

use super::channel_boundary::ChannelBoundary;
use super::std_dispatcher_prerequisites::std_dispatcher_prerequisites;

/// Runs an actor system on threads of its own, as Pekko does when its `ActorSystem` is
/// given no `ExecutionContext`: the default dispatcher runs on a fork-join pool
/// (`reference.conf:388-400`, `reference.conf:476-486`).
///
/// Nobody drives the system. So `run_until_idle` and `run_one` panic on it. Wait for what
/// the actors do instead, and for the end with `when_terminated`. Termination overtakes the
/// messages that wait in a mailbox, as in Pekko. A drop of the system terminates it. The
/// drop waits for the end only on a thread that the host knows may wait.
///
/// The setup adds [`std_dispatcher_prerequisites`], unless the application brings
/// prerequisites of its own.
///
/// One setup can start several systems.
///
/// A system whose caller chose no runtime runs on this one too, as a system created by
/// `ActorSystem::create` does. For that the binary must link this crate. One that names
/// only the crates of the kernels links it with `use fraktor_actor as _;`, or with
/// `use fraktor_actor_typed as _;`.
#[derive(Clone, Copy, Debug, Default)]
pub struct StdRuntimeSetup;

/// Runs the systems whose caller chose no runtime. The `tokio` feature does not change it,
/// because any dependency can turn that feature on.
#[cfg(not(any(target_os = "none", target_os = "unknown")))]
#[distributed_slice(DEFAULT_RUNTIMES)]
static DEFAULT: fn() -> Arc<dyn RuntimeSource> = || Arc::new(StdRuntimeSetup);

impl RuntimeSource for StdRuntimeSetup {
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    let setup = if setup.get::<DispatcherPrerequisites>().is_none() {
      setup.with_setup(std_dispatcher_prerequisites())
    } else {
      setup
    };
    Ok(PreparedBoundary::new(Arc::new(ChannelBoundary::running_default_dispatcher()), setup).running_itself())
  }
}

impl Setup for StdRuntimeSetup {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}
