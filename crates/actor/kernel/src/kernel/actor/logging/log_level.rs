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

//! The severity of a log event.

/// The severity setting of a stream or a logger.
///
/// Mirrors the `OffLevel`, `ErrorLevel`, `WarningLevel`, `InfoLevel`, and
/// `DebugLevel` values of `org.apache.pekko.event.Logging.LogLevel`. The order
/// is the one Pekko gives them: a smaller value is more severe, and `OffLevel`
/// is `Int.MinValue`, so `Off < Error < Warning < Info < Debug`. `Off` is a
/// setting, not the level of an event: a stream set to it accepts no event.
/// [`EventLogLevel`](crate::kernel::event::EventLogLevel) is the level of an
/// event.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
  /// No event: the setting `loglevel = "OFF"`.
  Off,
  /// An error event.
  Error,
  /// A warning event.
  Warning,
  /// An informational event.
  Info,
  /// A debug event.
  Debug,
}
