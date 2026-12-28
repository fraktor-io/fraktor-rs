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

//! Pure port state with event-chasing slot tracking (`GraphInterpreter.scala:870-935`).

use super::{transitions::PortChaseTransition, PortProtocolError, PortState};

#[cfg(test)]
#[path = "port_chase_state_test.rs"]
mod tests;

/// Combines [`PortState`] with whether the connection currently occupies `chasedPush` or
/// `chasedPull` (`GraphInterpreter.scala:295-296,870-935`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortChaseState {
  /// Underlying connection port state.
  pub port: PortState,
  /// Whether this connection is currently held in `chasedPush`.
  pub chased_push: bool,
  /// Whether this connection is currently held in `chasedPull`.
  pub chased_pull: bool,
}

impl PortChaseState {
  /// Creates an open connection with empty chase slots.
  #[must_use]
  pub const fn new() -> Self {
    Self { port: PortState::new(), chased_push: false, chased_pull: false }
  }

  /// Downstream pulls into `chasedPull` when eligible (`GraphInterpreter.scala:877-882`).
  ///
  /// # Errors
  ///
  /// Returns [`PortProtocolError::CannotPullClosedPort`] when the inlet is closed, and otherwise
  /// [`PortProtocolError::CannotPullTwice`] when the inlet has already been pulled.
  pub fn pull_in_chased(self) -> Result<PortChaseTransition, PortProtocolError> {
    let tr = self.port.pull_in()?;
    if tr.enqueue {
      let next = Self { port: tr.state, chased_push: false, chased_pull: true };
      Ok(PortChaseTransition { state: next, enqueue: false, closed_port: false })
    } else {
      let next = Self { port: tr.state, chased_push: self.chased_push, chased_pull: self.chased_pull };
      Ok(PortChaseTransition { state: next, enqueue: false, closed_port: false })
    }
  }

  /// Upstream pushes into `chasedPush` when eligible (`GraphInterpreter.scala:870-875`).
  ///
  /// # Errors
  ///
  /// Returns [`PortProtocolError::CannotPushClosedPort`] when the outlet is closed, and otherwise
  /// [`PortProtocolError::CannotPushWithoutPull`] when the outlet has no outstanding pull.
  pub fn push_out_chased(self) -> Result<PortChaseTransition, PortProtocolError> {
    let tr = self.port.push_out()?;
    if tr.enqueue {
      let next = Self { port: tr.state, chased_push: true, chased_pull: false };
      Ok(PortChaseTransition { state: next, enqueue: false, closed_port: false })
    } else {
      let next = Self { port: tr.state, chased_push: self.chased_push, chased_pull: self.chased_pull };
      Ok(PortChaseTransition { state: next, enqueue: false, closed_port: false })
    }
  }

  /// Upstream completes outlet; aborts `chasedPush` and re-enqueues
  /// (`GraphInterpreter.scala:884-897`).
  #[must_use]
  pub fn complete_out_with_chase(self) -> PortChaseTransition {
    let tr = self.port.complete_out();
    let enqueue = if self.chased_push { true } else { tr.enqueue };
    let next = Self { port: tr.state, chased_push: false, chased_pull: self.chased_pull };
    PortChaseTransition { state: next, enqueue, closed_port: tr.closed_port }
  }

  /// Upstream fails outlet; aborts `chasedPush` and re-enqueues (`GraphInterpreter.scala:900-917`).
  #[must_use]
  pub fn fail_out_with_chase(self) -> PortChaseTransition {
    let tr = self.port.fail_out();
    let enqueue = if self.chased_push && !self.port.in_closed { true } else { tr.enqueue };
    let next = Self { port: tr.state, chased_push: false, chased_pull: self.chased_pull };
    PortChaseTransition { state: next, enqueue, closed_port: tr.closed_port }
  }

  /// Downstream cancels inlet; aborts `chasedPull` and re-enqueues
  /// (`GraphInterpreter.scala:920-935`).
  #[must_use]
  pub fn cancel_in_with_chase(self) -> PortChaseTransition {
    let tr = self.port.cancel_in();
    let enqueue = if self.chased_pull && !self.port.out_closed { true } else { tr.enqueue };
    let next = Self { port: tr.state, chased_push: self.chased_push, chased_pull: false };
    PortChaseTransition { state: next, enqueue, closed_port: tr.closed_port }
  }
}

impl Default for PortChaseState {
  fn default() -> Self {
    Self::new()
  }
}
