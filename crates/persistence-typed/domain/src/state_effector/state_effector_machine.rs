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

//! The lifecycle of one incarnation of a state-sourced aggregate.

use super::{StateCommandAdmit, StateEffectorEvent, StateEffectorPhase, StateEffectorStep};
use crate::StateRevision;

/// Decides the phase, the revisions and the permit of one incarnation.
///
/// A restarted actor begins with a new machine, so a poison pill that waited goes with the machine
/// that failed, as `receivedPoisonPill` does (`RequestingRecoveryPermit.scala:80`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateEffectorMachine {
  phase: StateEffectorPhase,
  committed: StateRevision,
  current: StateRevision,
  holding_permit: bool,
  poisoned: bool,
}

impl StateEffectorMachine {
  /// Returns the machine of an actor that has just asked for a recovery permit.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      phase: StateEffectorPhase::RequestingPermit,
      committed: StateRevision::ZERO,
      current: StateRevision::ZERO,
      holding_permit: false,
      poisoned: false,
    }
  }

  /// Returns the phase.
  #[must_use]
  pub const fn phase(self) -> StateEffectorPhase {
    self.phase
  }

  /// Returns the revision that the store has confirmed last.
  #[must_use]
  pub const fn committed_revision(self) -> StateRevision {
    self.committed
  }

  /// Returns the revision of the open write, or else the confirmed one (`Running.scala:208,222`).
  #[must_use]
  pub const fn current_revision(self) -> StateRevision {
    self.current
  }

  /// Returns whether the actor stops as soon as no command waits.
  #[must_use]
  pub const fn is_poisoned(self) -> bool {
    self.poisoned
  }

  /// Decides what happens to a command while `stashed` of `capacity` commands wait
  /// (`StashManagement.scala:54-72`, `Running.scala:310-317`).
  #[must_use]
  pub const fn admit_command(self, stashed: u64, capacity: u64) -> StateCommandAdmit {
    match self.phase {
      | StateEffectorPhase::Running => StateCommandAdmit::HandleNow,
      | StateEffectorPhase::Stopped => StateCommandAdmit::Stopped,
      | StateEffectorPhase::RequestingPermit | StateEffectorPhase::Recovering | StateEffectorPhase::Persisting => {
        if self.poisoned {
          StateCommandAdmit::Unhandled
        } else if stashed < capacity {
          StateCommandAdmit::Stash
        } else {
          StateCommandAdmit::Overflow
        }
      },
    }
  }

  /// The same for a question of a test kit, which the aggregate answers by itself.
  ///
  /// A poison pill refuses it only while the actor has no permit
  /// (`RequestingRecoveryPermit.scala:59-66`). Later it waits as a command did before the pill, and
  /// takes a place in the stash (`Recovering.scala:101-103`, `Running.scala:299-301`).
  #[must_use]
  pub const fn admit_question(self, stashed: u64, capacity: u64) -> StateCommandAdmit {
    match self.phase {
      | StateEffectorPhase::Recovering | StateEffectorPhase::Persisting => {
        if stashed < capacity {
          StateCommandAdmit::Stash
        } else {
          StateCommandAdmit::Overflow
        }
      },
      | StateEffectorPhase::RequestingPermit | StateEffectorPhase::Running | StateEffectorPhase::Stopped => {
        self.admit_command(stashed, capacity)
      },
    }
  }

  /// Returns the machine after `event`, and what the host has to do.
  #[must_use]
  pub const fn step(self, event: StateEffectorEvent) -> (Self, StateEffectorStep) {
    match event {
      | StateEffectorEvent::PermitGranted => self.permit_granted(),
      | StateEffectorEvent::GetSucceeded { revision } => self.recovered(revision),
      | StateEffectorEvent::GetFailed | StateEffectorEvent::RecoveryTimedOut => self.recovery_failed(),
      | StateEffectorEvent::BeginPersist | StateEffectorEvent::BeginDelete => self.begin_write(),
      | StateEffectorEvent::WriteSucceeded => self.written(),
      | StateEffectorEvent::WriteFailed | StateEffectorEvent::RevisionConflict => self.write_failed(),
      | StateEffectorEvent::PoisonPill { idle } => self.poison_pill(idle),
      | StateEffectorEvent::StashDrained => self.stash_drained(),
      | StateEffectorEvent::Ended => self.ended(),
    }
  }

  // A permit that this phase does not wait for goes back, or nobody else could use it.
  const fn permit_granted(self) -> (Self, StateEffectorStep) {
    match self.phase {
      | StateEffectorPhase::RequestingPermit => {
        let next = Self { phase: StateEffectorPhase::Recovering, holding_permit: true, ..self };
        (next, StateEffectorStep::ACCEPTED)
      },
      | _ => (self, StateEffectorStep { return_permit: true, ..StateEffectorStep::IGNORED }),
    }
  }

  // Recovering.scala:155-205
  const fn recovered(self, revision: StateRevision) -> (Self, StateEffectorStep) {
    match self.phase {
      | StateEffectorPhase::Recovering => {
        let next = Self {
          phase: StateEffectorPhase::Running,
          committed: revision,
          current: revision,
          holding_permit: false,
          poisoned: self.poisoned,
        };
        let step = StateEffectorStep {
          return_permit: self.holding_permit,
          cancel_timer: true,
          emit_recovery_completed: true,
          ..StateEffectorStep::ACCEPTED
        };
        (next, step)
      },
      | _ => (self, StateEffectorStep::IGNORED),
    }
  }

  // Recovering.scala:124-149
  const fn recovery_failed(self) -> (Self, StateEffectorStep) {
    match self.phase {
      | StateEffectorPhase::Recovering => {
        let next = Self { phase: StateEffectorPhase::Stopped, holding_permit: false, ..self };
        let step = StateEffectorStep {
          return_permit: self.holding_permit,
          cancel_timer: true,
          emit_recovery_failed: true,
          fail_actor: true,
          ..StateEffectorStep::ACCEPTED
        };
        (next, step)
      },
      | _ => (self, StateEffectorStep::IGNORED),
    }
  }

  // Running.scala:204-226. No revision follows the last one, so that write does not begin.
  const fn begin_write(self) -> (Self, StateEffectorStep) {
    match (self.phase, self.committed.next()) {
      | (StateEffectorPhase::Running, Some(proposed)) => {
        let next = Self { phase: StateEffectorPhase::Persisting, current: proposed, ..self };
        (next, StateEffectorStep { proposed_revision: Some(proposed), ..StateEffectorStep::ACCEPTED })
      },
      | _ => (self, StateEffectorStep::IGNORED),
    }
  }

  // Running.scala:319-349
  const fn written(self) -> (Self, StateEffectorStep) {
    match self.phase {
      | StateEffectorPhase::Persisting => {
        let next = Self { phase: StateEffectorPhase::Running, committed: self.current, ..self };
        (next, StateEffectorStep::ACCEPTED)
      },
      | _ => (self, StateEffectorStep::IGNORED),
    }
  }

  // Running.scala:331-354
  const fn write_failed(self) -> (Self, StateEffectorStep) {
    match self.phase {
      | StateEffectorPhase::Persisting => {
        let next = Self { phase: StateEffectorPhase::Stopped, ..self };
        (next, StateEffectorStep { fail_actor: true, ..StateEffectorStep::ACCEPTED })
      },
      | _ => (self, StateEffectorStep::IGNORED),
    }
  }

  // Running.scala:125-128,357-363
  const fn poison_pill(self, idle: bool) -> (Self, StateEffectorStep) {
    let stops = match self.phase {
      | StateEffectorPhase::Running => idle,
      | StateEffectorPhase::Stopped => true,
      | StateEffectorPhase::RequestingPermit | StateEffectorPhase::Recovering | StateEffectorPhase::Persisting => false,
    };
    if stops {
      let next = Self { phase: StateEffectorPhase::Stopped, poisoned: true, ..self };
      (next, StateEffectorStep { stop_actor: true, ..StateEffectorStep::ACCEPTED })
    } else {
      (Self { poisoned: true, ..self }, StateEffectorStep::ACCEPTED)
    }
  }

  // Recovering.scala:190-191, Running.scala:379-382
  const fn stash_drained(self) -> (Self, StateEffectorStep) {
    match (self.phase, self.poisoned) {
      | (StateEffectorPhase::Running, true) => {
        let next = Self { phase: StateEffectorPhase::Stopped, ..self };
        (next, StateEffectorStep { stop_actor: true, ..StateEffectorStep::ACCEPTED })
      },
      | _ => (self, StateEffectorStep::IGNORED),
    }
  }

  // DurableStateBehaviorImpl.scala:165-170, DurableStateStoreInteractions.scala:96-104
  const fn ended(self) -> (Self, StateEffectorStep) {
    let next = Self { phase: StateEffectorPhase::Stopped, holding_permit: false, ..self };
    let step =
      StateEffectorStep { return_permit: self.holding_permit, cancel_timer: true, ..StateEffectorStep::ACCEPTED };
    (next, step)
  }
}

impl Default for StateEffectorMachine {
  fn default() -> Self {
    Self::new()
  }
}
