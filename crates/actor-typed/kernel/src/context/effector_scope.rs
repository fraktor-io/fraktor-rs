// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What an effector and the code of its aggregate tell each other while that code runs.

use alloc::{boxed::Box, vec::Vec};
use core::{any::Any, mem};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne, message::Message};

use crate::{
  behavior::Behavior,
  context::ActorContext,
  internal::{adapter::actor::TypeMismatchMessage, context::erased::ErasedContextView},
  stash::EffectorUnstash,
};

/// Tells supervisors and stashes that they run inside an effector.
///
/// Only for `EventSourcedEffector` of `fraktor-persistence-typed-kernel`. The scope of every other actor
/// never runs. While it runs:
///
/// - When restart admission is disabled, no supervisor restarts.
/// - A stash hands its unstash to the effector instead of handling the messages. The effector
///   handles them one by one, each after the write of the one before, as Pekko does
///   (`StashManagement.scala:77-105`).
#[doc(hidden)]
#[derive(Default)]
pub struct EffectorScope {
  running: Option<Box<Running>>,
}

#[derive(Default)]
struct Running {
  allow_restart: bool,
  refused_restart: bool,
  /// Each holds a stash and a function of the user.
  unstashes: DropOneByOne<Vec<EffectorUnstash>>,
}

impl EffectorScope {
  /// Returns the scope of an effector that runs the code of its aggregate and refuses inner restarts.
  pub fn running() -> Self {
    Self { running: Some(Box::default()) }
  }

  /// Returns the scope of an effector that runs the code of its aggregate while permitting inner
  /// restart supervisors (state is owned by the effector host and plugin actors live under `/system`).
  pub fn running_allowing_restart() -> Self {
    Self {
      running: Some(Box::new(Running {
        allow_restart: true,
        refused_restart: false,
        unstashes: DropOneByOne::default(),
      })),
    }
  }

  /// Extracts the classic [`Message`] carried inside an incoming type-mismatched message delivered
  /// from a classic `/system` actor (such as the journal, snapshot store, or recovery permitter).
  #[must_use]
  pub fn as_classic_message(message: &(dyn Any + Send)) -> Option<&Message> {
    message.downcast_ref::<TypeMismatchMessage>().map(TypeMismatchMessage::message)
  }

  /// Converts a type-mismatched classic message into the standard typed-actor mismatch [`ActorError`],
  /// or returns the original boxed value when it is not a classic mismatch wrapper.
  ///
  /// # Errors
  ///
  /// Returns the original `message` unchanged when it is not a classic mismatch wrapper.
  pub fn into_type_mismatch_error(message: Box<dyn Any + Send>) -> Result<ActorError, Box<dyn Any + Send>> {
    message.downcast::<TypeMismatchMessage>().map(|mismatch| mismatch.into_error())
  }

  /// Runs `body` with a context whose `current_behavior` is `current`.
  ///
  /// The actor runs the behavior of the effector. If the aggregate got that one and returned it, the
  /// effector would run inside itself.
  pub fn with_current<M: Send + 'static, R>(
    ctx: &mut dyn ActorContext<M>,
    current: &Behavior<M>,
    body: impl FnOnce(&mut dyn ActorContext<M>) -> R,
  ) -> R {
    match ctx.as_erased_context() {
      | Some(erased) => body(&mut ErasedContextView::with_current(erased, current)),
      | None => body(ctx),
    }
  }

  /// Returns whether a supervisor tried to restart.
  pub fn has_refused_restart(&self) -> bool {
    self.running.as_ref().is_some_and(|running| running.refused_restart)
  }

  /// Takes the unstashes that the code of the aggregate asked for, oldest first. Whoever takes them
  /// still drops them one at a time.
  pub fn take_unstashes(&mut self) -> DropOneByOne<Vec<EffectorUnstash>> {
    self.running.as_mut().map(|running| mem::take(&mut running.unstashes)).unwrap_or_default()
  }

  /// Returns whether a supervisor that decided to restart may do so, and records a refusal.
  pub(crate) fn admits_restart(&mut self) -> bool {
    match &mut self.running {
      | Some(running) if !running.allow_restart => {
        running.refused_restart = true;
        false
      },
      | _ => true,
    }
  }

  /// Returns whether an unstash waits for the effector.
  pub(crate) const fn defers_unstash(&self) -> bool {
    self.running.is_some()
  }

  /// Hands `unstash` to the effector.
  pub(crate) fn defer_unstash(&mut self, unstash: EffectorUnstash) {
    if let Some(running) = &mut self.running {
      running.unstashes.push(unstash);
    }
  }
}
