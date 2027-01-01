// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The settings of an actor system and the log line that shows them.

use alloc::format;
use alloc::string::{String, ToString};

use super::Settings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{LogClass, LogLevel, LogPublisher};
use crate::kernel::executor::Executor;
use crate::kernel::sync::Arc;

/// The log source of the system's own log lines without the system's name:
/// Pekko's `getClass.getName` of `ActorSystemImpl`
/// (`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:992-993`).
const LOG_SOURCE_PREFIX: &str = "org.apache.pekko.actor.ActorSystemImpl";

/// The class the system's own log lines carry, which is not an actor's.
pub(crate) const SYSTEM_LOG_CLASS: i32 = 0;

/// Returns the log source of the lines the system `name` logs itself: Pekko's
/// `getClass.getName + "(" + name + ")"` (`ActorSystem.scala:992-993`).
pub(crate) fn system_log_source(name: &str) -> String {
  format!("{LOG_SOURCE_PREFIX}({name})")
}

impl ActorSystem {
  /// Returns the settings the system was created with.
  ///
  /// Mirrors `ActorSystem.settings` (`ActorSystem.scala:541`). Their text
  /// replaces the name of the user the shard boundary reports with
  /// `<username>`, as Pekko reads `user.name` when it renders them.
  pub fn settings(&self) -> Settings {
    let user_name = self.boundary.upgrade().and_then(|boundary| boundary.user_name());
    Settings::new(self.name().to_string(), self.setup().clone(), user_name)
  }

  /// Publishes the text of the system's [`settings`](Self::settings) as an
  /// `Info` event on its event stream, unless the logging filter of the system
  /// refuses it.
  ///
  /// Mirrors `ActorSystem.logConfiguration` (`ActorSystem.scala:937`), which
  /// logs `settings.toString` at `INFO` with the system's log source,
  /// `org.apache.pekko.actor.ActorSystemImpl(<name>)`.
  pub fn log_configuration(&self) {
    let source = system_log_source(self.name());
    let filter = Executor::lend(&self.executor, |executor| Arc::clone(executor.logging_filter()));
    let log = LogPublisher::with_filter(&self.event_stream(), &source, LogClass::new(SYSTEM_LOG_CLASS), filter);
    log.publish_event(LogLevel::Info, &self.settings().to_string(), None, None, || None);
  }
}
