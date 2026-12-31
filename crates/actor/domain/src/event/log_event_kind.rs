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

//! The class of a log event that a logger receives.

/// The class of a log event of `event/Logging.scala`, which `Slf4jLogger.receive`
/// matches on (`event/slf4j/Slf4jLogger.scala:94-128`).
#[derive(Clone, Copy)]
pub enum LogEventKind {
  /// `Logging.Error` (`event/Logging.scala:823-828`).
  Error,
  /// `Logging.Warning` (`event/Logging.scala:876-898`).
  Warning,
  /// `Logging.Info` (`event/Logging.scala:914-916`).
  Info,
  /// `Logging.Debug` (`event/Logging.scala:937-939`).
  Debug,
}
