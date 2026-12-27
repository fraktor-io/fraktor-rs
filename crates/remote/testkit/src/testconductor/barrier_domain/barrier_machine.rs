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

use super::{BarrierEffect, BarrierInput, BarrierPhase, BarrierTransition, CoordinationFault};

/// The state of the barrier coordinator, without its clients (`Conductor.scala:548-692`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::testconductor) struct BarrierMachine {
  pub(in crate::testconductor) phase: BarrierPhase,
  /// The number of the open barrier.
  pub(in crate::testconductor) barrier: u32,
  pub(in crate::testconductor) deadline_nanos: u64,
  /// Whether all barriers fail, because the coordinator was restarted.
  pub(in crate::testconductor) failed: bool,
}

impl BarrierMachine {
  /// `Conductor.scala:605,612`.
  pub(in crate::testconductor) const fn new() -> Self {
    Self { phase: BarrierPhase::Idle, barrier: 0, deadline_nanos: 0, failed: false }
  }

  /// `Conductor.scala:607-612`.
  pub(in crate::testconductor) const fn after_restart() -> Self {
    Self { phase: BarrierPhase::Idle, barrier: 0, deadline_nanos: 0, failed: true }
  }

  pub(in crate::testconductor) const fn step(self, input: BarrierInput) -> BarrierTransition {
    match input {
      | BarrierInput::RegisterNode { is_known } => self.register_node(is_known),
      | BarrierInput::EnterBarrier { barrier, is_known, registered, arrived, deadline_nanos } => match self.phase {
        | BarrierPhase::Idle => self.open(barrier, is_known, registered == arrived, deadline_nanos),
        | BarrierPhase::Waiting => self.join(barrier, registered, arrived, deadline_nanos),
      },
      | BarrierInput::FailBarrier { barrier } => match self.phase {
        | BarrierPhase::Idle => self.stay(BarrierEffect::Unhandled),
        | BarrierPhase::Waiting => {
          if barrier != self.barrier {
            self.raise(CoordinationFault::WrongBarrier)
          } else {
            self.raise(CoordinationFault::FailedBarrier)
          }
        },
      },
      | BarrierInput::RemoveClient { is_known, registered, arrived } => {
        self.remove_client(is_known, registered, arrived)
      },
      | BarrierInput::ClientDisconnected { is_known } => self.client_disconnected(is_known),
      | BarrierInput::StateTimeout => match self.phase {
        | BarrierPhase::Idle => self.stay(BarrierEffect::Unhandled),
        | BarrierPhase::Waiting => self.raise(CoordinationFault::BarrierTimeout),
      },
    }
  }

  /// `Conductor.scala:615-617`.
  const fn register_node(self, is_known: bool) -> BarrierTransition {
    if is_known {
      self.raise(CoordinationFault::DuplicateNode)
    } else {
      self.stay(BarrierEffect::Noop)
    }
  }

  /// `Conductor.scala:618-625`. Clients have arrived only while a barrier is open.
  const fn client_disconnected(self, is_known: bool) -> BarrierTransition {
    match self.phase {
      | BarrierPhase::Idle => self.stay(BarrierEffect::Noop),
      | BarrierPhase::Waiting => {
        if is_known {
          self.raise(CoordinationFault::ClientLost)
        } else {
          self.stay(BarrierEffect::Noop)
        }
      },
    }
  }

  /// `Conductor.scala:630-639`.
  const fn open(self, barrier: u32, is_known: bool, is_alone: bool, deadline_nanos: u64) -> BarrierTransition {
    if self.failed || !is_known {
      self.stay(BarrierEffect::ReplyBarrierResult { success: false })
    } else if is_alone {
      self.stay(BarrierEffect::ReplyBarrierResult { success: true })
    } else {
      let next = Self { phase: BarrierPhase::Waiting, barrier, deadline_nanos, ..self };
      BarrierTransition { next, effect: BarrierEffect::ArmTimeout { deadline_nanos } }
    }
  }

  /// `Conductor.scala:651-660`. A deadline only gets shorter.
  const fn join(self, barrier: u32, registered: u64, arrived: u64, deadline_nanos: u64) -> BarrierTransition {
    if barrier != self.barrier {
      self.raise(CoordinationFault::WrongBarrier)
    } else if deadline_nanos < self.deadline_nanos {
      let shorter = Self { deadline_nanos, ..self };
      shorter.handle_barrier(registered, arrived, BarrierEffect::ReArmTimeout { deadline_nanos })
    } else {
      self.handle_barrier(registered, arrived, BarrierEffect::Noop)
    }
  }

  /// `Conductor.scala:640-642,661-666`.
  const fn remove_client(self, is_known: bool, registered: u64, arrived: u64) -> BarrierTransition {
    match self.phase {
      | BarrierPhase::Idle => {
        if !is_known && registered == 0 {
          self.raise(CoordinationFault::BarrierEmpty)
        } else {
          self.stay(BarrierEffect::Noop)
        }
      },
      | BarrierPhase::Waiting => {
        if is_known {
          self.handle_barrier(registered, arrived, BarrierEffect::Noop)
        } else {
          self.stay(BarrierEffect::Noop)
        }
      },
    }
  }

  /// `Conductor.scala:676-686`. `otherwise` is the effect while clients are still missing.
  const fn handle_barrier(self, registered: u64, arrived: u64, otherwise: BarrierEffect) -> BarrierTransition {
    let closed = Self { phase: BarrierPhase::Idle, ..self };
    if arrived == 0 {
      BarrierTransition { next: closed, effect: BarrierEffect::CancelTimeout }
    } else if registered == arrived {
      BarrierTransition { next: closed, effect: BarrierEffect::CompleteBarrier }
    } else {
      self.stay(otherwise)
    }
  }

  const fn stay(self, effect: BarrierEffect) -> BarrierTransition {
    BarrierTransition { next: self, effect }
  }

  const fn raise(self, fault: CoordinationFault) -> BarrierTransition {
    self.stay(BarrierEffect::RaiseFault { fault })
  }
}
