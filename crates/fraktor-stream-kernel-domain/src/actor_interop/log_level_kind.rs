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

//! Pure log level classification for stream logging (`Ops.scala:1718,1749-1750`).

/// Severity level configured on a stream logging operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevelKind {
  /// Logging disabled (`Attributes.LogLevels.Off`).
  Off,
  /// Error level (`Logging.ErrorLevel`).
  Error,
  /// Warning level (`Logging.WarningLevel`).
  Warning,
  /// Info level (`Logging.InfoLevel`).
  Info,
  /// Debug level (`Logging.DebugLevel`).
  Debug,
}
