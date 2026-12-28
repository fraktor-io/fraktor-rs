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

//! The extension id of the coordinated shutdown.

use alloc::boxed::Box;
use alloc::string::String;

use crate::kernel::actor::actor_system::coordinated_shutdown::coordinated_shutdown_value::ShutdownLog;
use crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown;
use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::actor::extension::{ExtensionError, ExtensionId};
use crate::kernel::actor::logging::{Debug, Info, LogLevel, Warning};
use crate::kernel::executor::Executor;
use crate::kernel::sync::{Arc, SpinLockFactory};

/// The source the log lines of the coordinated shutdown name.
const LOG_SOURCE: &str = "CoordinatedShutdown";

/// The class the log lines of the coordinated shutdown carry, which is
/// not an actor's.
const LOG_CLASS: i32 = 0;

/// The id of the [`CoordinatedShutdown`] extension of a system.
///
/// Mirrors the `CoordinatedShutdown` extension id
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:191-201`):
/// `system.register_extension(&CoordinatedShutdownId)` is `CoordinatedShutdown(system)`.
/// The extension reads the [`CoordinatedShutdownSettings`](super::settings::CoordinatedShutdownSettings) of the system's
/// setup, or the defaults when the setup has none, and runs the phase
/// timeouts on the system's scheduler. It publishes its log lines to the
/// system's event stream. Creating it adds the task that terminates the
/// system in the `actor-system-terminate` phase, as `init` does
/// (`CoordinatedShutdown.scala:216-236`).
#[derive(Clone, Copy, Debug, Default)]
pub struct CoordinatedShutdownId;

impl ExtensionId for CoordinatedShutdownId {
  type Ext = CoordinatedShutdown;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    Ok(Self::create(system))
  }
}

impl CoordinatedShutdownId {
  pub(crate) fn create(system: &ActorSystem) -> CoordinatedShutdown {
    Self::create_from_weak(&system.downgrade(), &system.executor)
  }

  pub(crate) fn create_from_weak(system: &WeakActorSystem, executor: &Executor) -> CoordinatedShutdown {
    let settings = executor.coordinated_shutdown_settings().cloned().unwrap_or_default();
    let stream = executor.event_stream().map(|stream| stream.downgrade());
    let log: ShutdownLog = Arc::from(Box::new(move |level: LogLevel, message: String| {
      let Some(stream) = &stream else {
        return;
      };
      match level {
        | LogLevel::Warning => stream.publish(Warning::new(String::from(LOG_SOURCE), LOG_CLASS, &message)),
        | LogLevel::Debug => stream.publish(Debug::new(String::from(LOG_SOURCE), LOG_CLASS, &message)),
        | _ => stream.publish(Info::new(String::from(LOG_SOURCE), LOG_CLASS, &message)),
      }
    }) as Box<dyn Fn(LogLevel, String) + Send + Sync>);
    let coordinated = CoordinatedShutdown::new(
      settings,
      system.scheduler(),
      executor.internal_task_executor(),
      log,
      system.clone(),
      executor.platform().clone(),
      &SpinLockFactory,
    );
    coordinated.init(executor);
    coordinated
  }
}
