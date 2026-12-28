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

//! Pure connection port state and transitions (`GraphInterpreter.scala:46-58,646-728,884-935`).

use super::{transitions::PortTransition, PortEvent, PortPhase, PortProtocolError};

#[cfg(test)]
#[path = "port_state_test.rs"]
mod tests;

/// Connection port state mirroring `Connection.portState` in Pekko `GraphInterpreter`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortState {
  /// Exclusive active phase (`InReady | Pulling | OutReady | Pushing`).
  pub phase: PortPhase,
  /// Whether the input side is closed (`InClosed`).
  pub in_closed: bool,
  /// Whether the output side is closed (`OutClosed`).
  pub out_closed: bool,
  /// Whether the output side failed (`InFailed`).
  pub in_failed: bool,
}

impl PortState {
  /// Creates an initial open connection in `InReady`.
  #[must_use]
  pub const fn new() -> Self {
    Self { phase: PortPhase::InReady, in_closed: false, out_closed: false, in_failed: false }
  }

  /// Downstream calls `pull(in)` (`GraphStage.scala:735-752`).
  ///
  /// # Errors
  ///
  /// Returns [`PortProtocolError::CannotPullClosedPort`] when the inlet is closed, and otherwise
  /// [`PortProtocolError::CannotPullTwice`] when the phase is not [`PortPhase::InReady`].
  pub fn pull_in(self) -> Result<PortTransition, PortProtocolError> {
    if self.in_closed {
      return Err(PortProtocolError::CannotPullClosedPort);
    }
    if self.phase != PortPhase::InReady {
      return Err(PortProtocolError::CannotPullTwice);
    }
    let next = Self { phase: PortPhase::Pulling, ..self };
    Ok(PortTransition { state: next, enqueue: !self.out_closed, closed_port: false })
  }

  /// Upstream calls `push(out, elem)` (`GraphStage.scala:872-893`).
  ///
  /// A push to a cancelled inlet is not enqueued, but it uses up the demand like any other push,
  /// so the outlet is no longer available.
  ///
  /// # Errors
  ///
  /// Returns [`PortProtocolError::CannotPushClosedPort`] when the outlet is closed, and otherwise
  /// [`PortProtocolError::CannotPushWithoutPull`] when the phase is not [`PortPhase::OutReady`].
  pub fn push_out(self) -> Result<PortTransition, PortProtocolError> {
    if self.out_closed {
      return Err(PortProtocolError::CannotPushClosedPort);
    }
    if self.phase != PortPhase::OutReady {
      return Err(PortProtocolError::CannotPushWithoutPull);
    }
    let next = Self { phase: PortPhase::Pushing, ..self };
    Ok(PortTransition { state: next, enqueue: !self.in_closed, closed_port: false })
  }

  /// Upstream calls `complete(out)` (`GraphInterpreter.scala:884-897`).
  #[must_use]
  pub fn complete_out(self) -> PortTransition {
    if self.out_closed {
      return PortTransition { state: self, enqueue: false, closed_port: false };
    }
    let idle_phase = matches!(self.phase, PortPhase::InReady | PortPhase::OutReady);
    let enqueue = if self.in_closed { false } else { idle_phase };
    let next = Self { out_closed: true, ..self };
    PortTransition { state: next, enqueue, closed_port: true }
  }

  /// Upstream calls `fail(out, ex)` (`GraphInterpreter.scala:900-917`).
  #[must_use]
  pub fn fail_out(self) -> PortTransition {
    if self.out_closed {
      return PortTransition { state: self, enqueue: false, closed_port: false };
    }
    let idle_phase = matches!(self.phase, PortPhase::InReady | PortPhase::OutReady);
    if self.in_closed {
      let next = Self { out_closed: true, ..self };
      PortTransition { state: next, enqueue: false, closed_port: true }
    } else {
      let next = Self { out_closed: true, in_failed: true, ..self };
      PortTransition { state: next, enqueue: idle_phase, closed_port: true }
    }
  }

  /// Downstream calls `cancel(in, cause)` (`GraphInterpreter.scala:920-935`).
  #[must_use]
  pub fn cancel_in(self) -> PortTransition {
    if self.in_closed {
      return PortTransition { state: self, enqueue: false, closed_port: false };
    }
    let idle_phase = matches!(self.phase, PortPhase::InReady | PortPhase::OutReady);
    let enqueue = if self.out_closed { false } else { idle_phase };
    let next = Self { in_closed: true, ..self };
    PortTransition { state: next, enqueue, closed_port: true }
  }

  /// Whether a cancellation of the inlet discards an element that was not grabbed yet
  /// (`GraphInterpreter.scala:924-925`).
  ///
  /// An element of an upstream that has ended stays available. A second cancellation while the
  /// first one is still on its way answers the same.
  #[must_use]
  pub fn cancel_discards_element(self) -> bool {
    !self.out_closed
  }

  /// Decodes the next event to process for this connection (`GraphInterpreter.scala:651-695`).
  #[must_use]
  pub fn decode_event(self) -> PortEvent {
    if self.phase == PortPhase::Pushing && !self.in_closed && !self.out_closed {
      PortEvent::Push
    } else if self.phase == PortPhase::Pulling && !self.in_closed && !self.out_closed {
      PortEvent::Pull
    } else if self.in_closed && !self.out_closed {
      PortEvent::Cancel
    } else if self.out_closed && !self.in_closed {
      if self.phase == PortPhase::Pushing {
        PortEvent::PushThenClose
      } else if self.in_failed {
        PortEvent::Fail
      } else {
        PortEvent::Complete
      }
    } else {
      PortEvent::NoEvent
    }
  }

  /// Delivers `PULL` to upstream (`GraphInterpreter.scala:720-728`).
  #[must_use]
  pub fn deliver_pull(self) -> Option<Self> {
    if self.phase == PortPhase::Pulling && !self.in_closed && !self.out_closed {
      Some(Self { phase: PortPhase::OutReady, ..self })
    } else {
      None
    }
  }

  /// Delivers `PUSH` to downstream (`GraphInterpreter.scala:655-656,688-692,709-717`).
  #[must_use]
  pub fn deliver_push(self) -> Option<PortTransition> {
    if self.phase == PortPhase::Pushing && !self.in_closed {
      let next = Self { phase: PortPhase::InReady, ..self };
      Some(PortTransition { state: next, enqueue: self.out_closed, closed_port: false })
    } else {
      None
    }
  }

  /// Delivers `CANCEL` to upstream (`GraphInterpreter.scala:663-673`).
  #[must_use]
  pub fn deliver_cancel(self) -> Option<PortTransition> {
    if self.in_closed && !self.out_closed {
      let next = Self { out_closed: true, ..self };
      Some(PortTransition { state: next, enqueue: false, closed_port: true })
    } else {
      None
    }
  }

  /// Delivers `COMPLETE` or `FAIL` to downstream once no push is pending
  /// (`GraphInterpreter.scala:674-687`).
  #[must_use]
  pub fn deliver_complete_or_fail(self) -> Option<PortTransition> {
    if self.out_closed && !self.in_closed && self.phase != PortPhase::Pushing {
      let next = Self { in_closed: true, ..self };
      Some(PortTransition { state: next, enqueue: false, closed_port: true })
    } else {
      None
    }
  }
}

impl Default for PortState {
  fn default() -> Self {
    Self::new()
  }
}
