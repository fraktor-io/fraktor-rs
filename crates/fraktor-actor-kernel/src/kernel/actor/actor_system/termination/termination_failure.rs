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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure a root guardian reports when it terminates the system.

use alloc::string::String;
use core::fmt;

/// The failure that ended a root guardian, carried by a terminated system.
///
/// Mirrors the `Throwable` Pekko stores in `causeOfTermination` when
/// `theOneWhoWalksTheBubblesOfSpaceTime` receives `Failed`
/// (`ActorRefProvider.scala:483-488`). The port records the two facts the
/// executor already knows at that point: the cause name and the message it
/// publishes with the failure event. A failure of `/user` or `/system` is
/// handled by the root guardian's `SupervisorStrategy.Stop` and is not
/// reported here, as in the original (`ActorRefProvider.scala:525-529`).
use core::error;
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct TerminationFailure {
  cause_name: String,
  message: Option<String>,
}

impl TerminationFailure {
  pub(crate) fn new(cause_name: impl Into<String>, message: Option<&str>) -> Self {
    Self { cause_name: cause_name.into(), message: message.map(String::from) }
  }

  /// Returns the name of the failure's cause, such as `ActorKilledException`.
  pub fn cause_name(&self) -> &str {
    &self.cause_name
  }

  /// Returns the message the failure carried, such as `Kill`, or `None`
  /// when it carried none (Pekko's `getMessage` is `null`).
  pub fn message(&self) -> Option<&str> {
    self.message.as_deref()
  }
}

impl fmt::Display for TerminationFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.message {
      | Some(message) => write!(formatter, "actor system root guardian failed: {} ({message})", self.cause_name),
      | None => write!(formatter, "actor system root guardian failed: {}", self.cause_name),
    }
  }
}

impl error::Error for TerminationFailure {}
