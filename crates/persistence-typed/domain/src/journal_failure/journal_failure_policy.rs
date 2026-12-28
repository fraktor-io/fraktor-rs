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

use super::{JournalFailureBackoff, PendingRestart};

/// What a persistent actor does when it is uncertain whether the journal stored a write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JournalFailurePolicy {
  /// Stop the actor, as Pekko does after `onPersistFailure`.
  #[default]
  Stop,
  /// Wait, then recover again from the journal. The failed write itself is never repeated.
  RestartWithBackoff(JournalFailureBackoff),
}

impl JournalFailurePolicy {
  /// Returns the restart to wait for after a failed write, or `None` if the actor must stop.
  ///
  /// `restarts` counts the restarts since the last successful write. An actor that was asked to stop
  /// never restarts.
  #[must_use]
  pub const fn next_restart(self, restarts: u32, stop_requested: bool) -> Option<PendingRestart> {
    match self {
      | Self::RestartWithBackoff(backoff) if !stop_requested => backoff.next_restart(restarts),
      | _ => None,
    }
  }
}
