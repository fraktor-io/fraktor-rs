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

//! The failure of a recovery that takes too long (`PersistentActor.scala:116`).

use core::{error::Error, fmt, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::NoStackTrace;

/// What did not arrive within the time that a recovery allows.
///
/// Mirrors `RecoveryTimedOut` (`PersistentActor.scala:116`), which the typed persistence raises as
/// well. Pekko gives the exception its text where it raises it; here each variant has one of these
/// texts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryTimedOutError {
  /// The snapshot store did not answer (`Eventsourced.scala:725`, `ReplayingSnapshot.scala:139-140`).
  Snapshot {
    /// The time that the actor waited.
    timeout: Duration,
  },
  /// The journal sent no further event (`Eventsourced.scala:813-816`).
  Event {
    /// The time that the actor waited.
    timeout: Duration,
    /// The last event that arrived.
    highest_sequence_nr: u64,
  },
  /// The journal sent no further event to a typed event-sourced behavior
  /// (`ReplayingEvents.scala:244-246`).
  Replay {
    /// The time that the actor waited.
    timeout: Duration,
    /// The last event that arrived.
    highest_sequence_nr: u64,
  },
  /// The durable state store did not answer (`Recovering.scala:153`).
  State {
    /// The time that the actor waited.
    timeout: Duration,
  },
}

impl fmt::Display for RecoveryTimedOutError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Snapshot { timeout } => write!(f, "Recovery timed out, didn't get snapshot within {timeout:?}"),
      | Self::Event { timeout, highest_sequence_nr } => write!(
        f,
        "Recovery timed out, didn't get event within {timeout:?}, highest sequence number seen {highest_sequence_nr}"
      ),
      | Self::Replay { timeout, highest_sequence_nr } => write!(
        f,
        "Replay timed out, didn't get event within [{timeout:?}], highest sequence number seen [{highest_sequence_nr}]"
      ),
      | Self::State { timeout } => write!(f, "Recovery timed out, didn't get state within {timeout:?}"),
    }
  }
}

impl Error for RecoveryTimedOutError {}

impl NoStackTrace for RecoveryTimedOutError {}
