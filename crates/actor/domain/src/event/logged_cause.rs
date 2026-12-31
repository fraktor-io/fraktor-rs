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

//! The cause that a log event has.

/// What a logger has to know of the cause of a log event.
///
/// The event records it when it is made. The name of a cause does not decide it.
#[derive(Clone, Copy)]
pub enum LoggedCause {
  /// The event has no cause.
  Absent,
  /// `Error.NoCause` (`event/Logging.scala:869`).
  NoCause,
  /// Any other cause.
  Real,
}
