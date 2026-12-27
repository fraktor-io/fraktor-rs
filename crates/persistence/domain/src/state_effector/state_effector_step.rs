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

//! What the host has to do after an event.

use crate::DurableStateRevision;

/// The effects of one [`StateEffectorMachine::step`](super::StateEffectorMachine::step).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateEffectorStep {
  /// Whether the phase knows the event. Another one changes neither the phase nor a revision.
  pub accepted: bool,
  /// The revision that the write has to name.
  pub proposed_revision: Option<DurableStateRevision>,
  /// Whether a recovery permit goes back to the permitter.
  pub return_permit: bool,
  /// Whether the recovery timer ends.
  pub cancel_timer: bool,
  /// Whether the signal handler learns that the recovery completed.
  pub emit_recovery_completed: bool,
  /// Whether the signal handler learns that the recovery failed.
  pub emit_recovery_failed: bool,
  /// Whether the actor fails with a store error.
  pub fail_actor: bool,
  /// Whether the actor stops.
  pub stop_actor: bool,
}

impl StateEffectorStep {
  /// An event that the phase does not know.
  pub(super) const IGNORED: Self = Self {
    accepted: false,
    proposed_revision: None,
    return_permit: false,
    cancel_timer: false,
    emit_recovery_completed: false,
    emit_recovery_failed: false,
    fail_actor: false,
    stop_actor: false,
  };

  /// An event without any effect outside the machine.
  pub(super) const ACCEPTED: Self = Self { accepted: true, ..Self::IGNORED };
}
