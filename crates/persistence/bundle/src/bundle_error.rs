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

use std::{error::Error, fmt};

use fraktor_persistence_domain::effector::EffectorPhase;
use fraktor_persistence_domain::journal_failure::PendingRestart;
use fraktor_persistence_kernel::lifecycle::{PersistenceCommand, PersistenceOutcome, PersistentActor};

/// Reason why a bundle could not recover an actor or persist its events.
///
/// `E` is the error of the driver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BundleError<M, E> {
  /// The wait for the storage ended early, and the actor stops or waits for a restart.
  Interrupted {
    /// Why the wait ended.
    cause: E,
    /// Everything the actor reported during the call. The last outcome says what failed.
    outcomes: Vec<PersistenceOutcome<M>>,
    /// What the caller must do: [`PersistenceCommand::StopActor`] or
    /// [`PersistenceCommand::ScheduleBackoff`].
    commands: Vec<PersistenceCommand>,
  },
  /// The actor waits for a restart after a failed write. Nothing was done.
  RestartPending(PendingRestart),
  /// The actor has stopped or was asked to stop. Nothing was done.
  Stopped,
}

impl<M, E> BundleError<M, E> {
  /// Returns the error for an actor that can neither recover nor persist any more.
  pub(crate) fn refusal(actor: &PersistentActor<M>) -> Option<Self> {
    if let Some(pending) = actor.pending_restart() {
      return Some(Self::RestartPending(pending));
    }
    matches!(actor.phase(), EffectorPhase::Stopping | EffectorPhase::Stopped).then_some(Self::Stopped)
  }

  /// Tells `actor` that its operation was interrupted, and reports how it reacts.
  pub(crate) fn interrupt(actor: &mut PersistentActor<M>, session_id: u64, batch_id: u64, cause: E) -> Self {
    let (outcomes, commands) = actor.on_timeout(session_id, batch_id);
    Self::Interrupted { cause, outcomes, commands }
  }

  /// Puts the outcomes of the earlier steps of the same call first.
  pub(crate) fn after(self, mut earlier: Vec<PersistenceOutcome<M>>) -> Self {
    match self {
      | Self::Interrupted { cause, outcomes, commands } => {
        earlier.extend(outcomes);
        Self::Interrupted { cause, outcomes: earlier, commands }
      },
      | other => other,
    }
  }
}

impl<M, E: fmt::Display> fmt::Display for BundleError<M, E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Interrupted { cause, .. } => write!(f, "the persistent actor failed: {cause}"),
      | Self::RestartPending(pending) => write!(f, "the persistent actor waits for restart {}", pending.attempt),
      | Self::Stopped => f.write_str("the persistent actor has stopped"),
    }
  }
}

impl<M: fmt::Debug, E: Error + 'static> Error for BundleError<M, E> {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::Interrupted { cause, .. } => Some(cause),
      | Self::RestartPending(_) | Self::Stopped => None,
    }
  }
}
