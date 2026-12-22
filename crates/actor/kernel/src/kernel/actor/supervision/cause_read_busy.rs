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

//! The answer when a failure's cause value is lent out.

use core::fmt;

/// Returned when the cause value of the requested type is already borrowed.
///
/// Pekko hands every subscriber the same `Throwable` on a `LogEventWithCause`.
/// The port keeps a captured panic payload that only promises `Send` behind a
/// loan, because a shared reference to a value that is not `Sync` cannot cross
/// threads safely. A value of the requested type that is present but lent to
/// another call is reported with this error, so a subscriber can tell it
/// apart from a value that is absent or has another type.
///
/// Mirrors the cause read of `org.apache.pekko.event.Logging.LogEventWithCause`
/// for a cause that Rust cannot share.
use core::error;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CauseReadBusy;

impl fmt::Display for CauseReadBusy {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("cause value is already borrowed")
  }
}

impl error::Error for CauseReadBusy {}
