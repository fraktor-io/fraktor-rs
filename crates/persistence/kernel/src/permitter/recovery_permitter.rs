// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! System actor that bounds concurrent recoveries (`RecoveryPermitter.scala:46-97`).

use alloc::{collections::VecDeque, format, string::ToString};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{LogLevel, LogPublisher},
    supervision::ActorError,
    Actor, ActorContext, DiagnosticActorLogging, Props, Terminated,
  },
  message::Message,
};

use super::{RecoveryPermitGranted, RecoveryPermitterError, RequestRecoveryPermit, ReturnRecoveryPermit};

/// Protects the journal and its data store from being overloaded by limiting the number
/// of recoveries that can be in progress at the same time (`RecoveryPermitter.scala:46-97`).
pub struct RecoveryPermitter {
  max_permits: usize,
  used_permits: usize,
  pending_buffer: VecDeque<ActorRef>,
  max_pending_stats: usize,
  log: LogPublisher,
}

impl RecoveryPermitter {
  /// Returns the recipe for a permitter allowing at most `max_permits` concurrent recoveries
  /// (`RecoveryPermitter.scala:29-30`).
  #[must_use]
  pub fn props(max_permits: usize) -> Props {
    Props::diagnostic(move |log| Self {
      max_permits,
      used_permits: 0,
      pending_buffer: VecDeque::new(),
      max_pending_stats: 0,
      log,
    })
  }

  fn on_request_recovery_permit(
    &mut self,
    context: &mut ActorContext<'_>,
    requester: ActorRef,
  ) -> Result<(), ActorError> {
    context.watch(&requester)?;
    if self.used_permits >= self.max_permits {
      if self.pending_buffer.is_empty() {
        let max = format!("{}", self.max_permits);
        let first = format!("{requester}");
        self.log.log(LogLevel::Debug, "Exceeded max-concurrent-recoveries [{}]. First pending {}", &[&max, &first]);
      }
      self.pending_buffer.push_back(requester);
      if self.pending_buffer.len() > self.max_pending_stats {
        self.max_pending_stats = self.pending_buffer.len();
      }
    } else {
      self.recovery_permit_granted(context, requester);
    }
    Ok(())
  }

  fn on_return_recovery_permit(&mut self, context: &mut ActorContext<'_>, actor: &ActorRef) -> Result<(), ActorError> {
    drop(context.unwatch(actor));
    if self.used_permits == 0 {
      return Err(RecoveryPermitterError::NegativePermits { returned_by: actor.to_string() }.into());
    }
    self.used_permits -= 1;
    if let Some(next) = self.pending_buffer.pop_front() {
      self.recovery_permit_granted(context, next);
    }
    if self.pending_buffer.is_empty() && self.max_pending_stats > 0 {
      let max_in_progress = format!("{}", self.used_permits + self.max_pending_stats);
      let still_in_progress = format!("{}", self.used_permits);
      self.log.log(
        LogLevel::Debug,
        "Drained pending recovery permit requests, max in progress was [{}], still [{}] in progress",
        &[&max_in_progress, &still_in_progress],
      );
      self.max_pending_stats = 0;
    }
    Ok(())
  }

  fn recovery_permit_granted(&mut self, context: &ActorContext<'_>, actor: ActorRef) {
    self.used_permits += 1;
    actor.tell(RecoveryPermitGranted, context.self_ref());
  }
}

impl Actor for RecoveryPermitter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<RequestRecoveryPermit>() {
      let sender = context.sender();
      self.on_request_recovery_permit(context, sender)?;
    } else if message.is::<ReturnRecoveryPermit>() {
      let sender = context.sender();
      self.on_return_recovery_permit(context, &sender)?;
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let actor = terminated.target().clone();
      let before = self.pending_buffer.len();
      self.pending_buffer.retain(|pending| pending != &actor);
      if before == self.pending_buffer.len() {
        self.on_return_recovery_permit(context, &actor)?;
      }
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}

impl DiagnosticActorLogging for RecoveryPermitter {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}
