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

//! The pure lifecycle state machine of an ask and its piped recipients.

use crate::pattern::{AskCompletionAction, AskOutcomeKind, AskPipeDelivery};

#[cfg(test)]
#[path = "ask_lifecycle_test.rs"]
mod tests;

/// Tracks an ask's settlement outcome and whether the asked actor's system has
/// terminated, deciding once-only completion and pipe delivery.
///
/// Mirrors `crates/actor/kernel/specs/interface/ask_pipe_timeout_contract.qnt` (Pekko
/// `AskSupport.scala` L727-745, `PipeToSupport.scala` L32-35, and
/// `LightArrayRevolverScheduler.scala` L188-210): an ask settles at most once,
/// a pipe before settlement queues for the flush while a pipe after settlement
/// delivers immediately, and terminating the asked actor's system discards a
/// pending deadline so later expiries are ignored while a later reply can still
/// settle the ask.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub struct AskLifecycle {
  outcome: AskOutcomeKind,
  system_terminated: bool,
}

impl AskLifecycle {
  /// Creates a pending ask whose asked actor's system is still live.
  pub fn new() -> Self {
    Self { outcome: AskOutcomeKind::Pending, system_terminated: false }
  }

  /// Creates a lifecycle with the given outcome and a live system.
  pub fn settled(outcome: AskOutcomeKind) -> Self {
    Self { outcome, system_terminated: false }
  }

  /// Returns whether the ask has settled.
  pub fn is_completed(self) -> bool {
    match self.outcome {
      | AskOutcomeKind::Pending => false,
      | AskOutcomeKind::Replied | AskOutcomeKind::Failed | AskOutcomeKind::TimedOut => true,
    }
  }

  /// Returns whether the ask can still expire on its deadline.
  ///
  /// Once the ask has settled or the asked actor's system has terminated, its
  /// deadline no longer fires.
  pub fn can_expire(self) -> bool {
    if self.system_terminated {
      return false;
    }
    match self.outcome {
      | AskOutcomeKind::Pending => true,
      | AskOutcomeKind::Replied | AskOutcomeKind::Failed | AskOutcomeKind::TimedOut => false,
    }
  }

  /// Decides whether `pipe_to` queues a recipient or delivers immediately.
  pub fn pipe(self) -> AskPipeDelivery {
    match self.outcome {
      | AskOutcomeKind::Pending => AskPipeDelivery::Queue,
      | AskOutcomeKind::Replied => AskPipeDelivery::DeliverReply,
      | AskOutcomeKind::Failed => AskPipeDelivery::DeliverFailure,
      | AskOutcomeKind::TimedOut => AskPipeDelivery::DeliverTimeout,
    }
  }

  /// Attempts to settle the ask with a successful reply.
  ///
  /// Only a pending ask transitions to [`AskOutcomeKind::Replied`] and flushes
  /// queued recipients; a reply after settlement is ignored.
  pub fn reply(&mut self) -> AskCompletionAction {
    match self.outcome {
      | AskOutcomeKind::Pending => {
        self.outcome = AskOutcomeKind::Replied;
        AskCompletionAction::FlushReply
      },
      | AskOutcomeKind::Replied | AskOutcomeKind::Failed | AskOutcomeKind::TimedOut => AskCompletionAction::Ignored,
    }
  }

  /// Settles a pending ask with a failure reply and flushes queued recipients.
  pub fn fail_reply(&mut self) -> AskCompletionAction {
    match self.outcome {
      | AskOutcomeKind::Pending => {
        self.outcome = AskOutcomeKind::Failed;
        AskCompletionAction::FlushFailure
      },
      | AskOutcomeKind::Replied | AskOutcomeKind::Failed | AskOutcomeKind::TimedOut => AskCompletionAction::Ignored,
    }
  }

  /// Attempts to settle the ask with a timeout.
  ///
  /// If the asked actor's system has terminated or the ask has already settled,
  /// the expiry is ignored; otherwise the ask transitions to
  /// [`AskOutcomeKind::TimedOut`] and flushes queued recipients.
  pub fn expire(&mut self) -> AskCompletionAction {
    if self.system_terminated {
      return AskCompletionAction::Ignored;
    }
    match self.outcome {
      | AskOutcomeKind::Pending => {
        self.outcome = AskOutcomeKind::TimedOut;
        AskCompletionAction::FlushTimeout
      },
      | AskOutcomeKind::Replied | AskOutcomeKind::Failed | AskOutcomeKind::TimedOut => AskCompletionAction::Ignored,
    }
  }

  /// Records that the asked actor's system has terminated.
  ///
  /// Returns `true` when this transition discards a still-pending deadline.
  pub fn terminate_system(&mut self) -> bool {
    if self.system_terminated {
      return false;
    }
    self.system_terminated = true;
    match self.outcome {
      | AskOutcomeKind::Pending => true,
      | AskOutcomeKind::Replied | AskOutcomeKind::Failed | AskOutcomeKind::TimedOut => false,
    }
  }
}

impl Default for AskLifecycle {
  fn default() -> Self {
    Self::new()
  }
}
