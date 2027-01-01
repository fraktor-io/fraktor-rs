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

//! The name of the SLF4J logger of an event (`event/slf4j/Slf4jLogger.scala:51-54`).

#[cfg(test)]
#[path = "logger_name_source_test.rs"]
mod tests;

/// Where the name of the logger comes from that logs an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoggerNameSource {
  /// The name that a typed actor set with `ActorContext.setLoggerName`.
  Explicit,
  /// The class of the source.
  LogClass,
  /// The text of the source itself.
  LogSource,
}

impl LoggerNameSource {
  /// Returns the source of the name for an event that has a name of its own when
  /// `has_name`, and the class of its source when `has_class`.
  ///
  /// `Logger.apply` takes the class unless it is `DummyClassForStringSources`,
  /// which stands for a source without a class, and the text of the source then
  /// (`Slf4jLogger.scala:51-54`). A typed actor logs through the logger of the name
  /// it set (`actor/typed/internal/ActorContextImpl.scala:184-187`).
  pub const fn of(has_name: bool, has_class: bool) -> Self {
    match (has_name, has_class) {
      | (true, _) => Self::Explicit,
      | (false, true) => Self::LogClass,
      | (false, false) => Self::LogSource,
    }
  }
}
