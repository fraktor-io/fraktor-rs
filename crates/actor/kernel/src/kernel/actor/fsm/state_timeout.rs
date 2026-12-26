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

//! The event a state machine receives when its state timeout fires.

use core::fmt;

/// The event the machine delivers to itself when the timeout of the state
/// it is in fires.
///
/// Mirrors `FSM.StateTimeout`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateTimeout;

impl fmt::Display for StateTimeout {
  /// Prints `StateTimeout`, the `toString` of the original's case object,
  /// which the debug line of a `LoggingFSM` and the unhandled-event
  /// warning print for the event.
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("StateTimeout")
  }
}
