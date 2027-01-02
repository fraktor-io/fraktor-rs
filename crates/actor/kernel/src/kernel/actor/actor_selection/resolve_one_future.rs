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

//! Waiting for the [`ActorRef`] resolved by [`ActorSelection::resolve_one`].

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorNotFound;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::actor_selection::ResolveOneError;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::ActorIdentity;
use crate::kernel::actor::Identify;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFuture};
use crate::kernel::timing::timeout::Timeout;

/// The pending result of [`ActorSelection::resolve_one`].
///
/// Mirrors the `Future[ActorRef]` returned by
/// `org.apache.pekko.actor.ActorSelection.resolveOne`: sends `Identify(None)`
/// through `ask_with_timeout`, resolves `ActorIdentity(_, Some(ref))` to
/// `Ok(ref)`, and maps a negative identity, unexpected reply, or timeout to
/// [`ActorNotFound`].
///
/// It can be read from the thread that waits for it or `.await`ed from a
/// task, which the identification wakes once it settles, as for the
/// [`AskFuture`] it is built on. Awaiting drives no actor system, and
/// dropping the future does not cancel the identification.
#[derive(Debug)]
pub struct ResolveOneFuture {
  ask: AskFuture,
  path: ActorPath,
}

impl ResolveOneFuture {
  /// Returns whether the underlying identification ask has completed.
  pub fn is_completed(&self) -> bool {
    self.ask.is_completed()
  }

  /// Waits up to `max` for the resolved [`ActorRef`].
  ///
  /// # Errors
  ///
  /// Returns [`ResolveOneError::NotFound`] when no actor matches, the reply is
  /// not a positive [`ActorIdentity`], the resolve timeout expires, or `max`
  /// elapses, and [`ResolveOneError::Refused`] when the identification could
  /// not be asked because the system's scheduler has shut down, which Pekko's
  /// `resolveOne` throws instead of completing with `ActorNotFound` (#1799).
  pub fn try_await_result(&self, max: Duration) -> Result<ActorRef, ResolveOneError> {
    self.resolved(self.ask.try_await_result(max))
  }

  /// Maps the identification's outcome to the resolved [`ActorRef`], as the
  /// `onComplete` of `ActorSelection.resolveOne` does.
  fn resolved(&self, outcome: Result<Message, AskError>) -> Result<ActorRef, ResolveOneError> {
    match outcome {
      | Ok(reply) => reply
        .downcast_ref::<ActorIdentity>()
        .and_then(|identity| identity.actor_ref().cloned())
        .ok_or_else(|| ResolveOneError::NotFound(ActorNotFound::new(self.path.clone()))),
      | Err(AskError::Failed(cause)) if cause.downcast_ref::<ScheduleError>().is_some() => Err(
        ResolveOneError::Refused(cause.downcast_ref::<ScheduleError>().cloned().expect("the cause is a ScheduleError")),
      ),
      | Err(_) => Err(ResolveOneError::NotFound(ActorNotFound::new(self.path.clone()))),
    }
  }
}

impl Future for ResolveOneFuture {
  type Output = Result<ActorRef, ResolveOneError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    Pin::new(&mut this.ask).poll(cx).map(|outcome| this.resolved(outcome))
  }
}

impl ActorSelection {
  /// Resolves a single [`ActorRef`] matching this selection within `timeout`.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSelection.resolveOne`: sends
  /// `Identify(None)` via [`ActorSelection::ask_with_timeout`] and returns a
  /// [`ResolveOneFuture`] that yields the identified actor or a
  /// [`ResolveOneError`].
  pub fn resolve_one(&self, timeout: Timeout) -> ResolveOneFuture {
    let ask = self.ask_with_timeout(Identify::new(Option::<Message>::None), timeout);
    ResolveOneFuture { ask, path: self.path() }
  }
}
