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

//! The parent of `/`, which decides whether the termination of a system
//! completes.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};
use core::time::Duration;

use fraktor_actor_kernel_domain::actor::actor_ref_provider::{BubbleWalkerAction, BubbleWalkerState};
use fraktor_actor_kernel_domain::dispatch::mailbox::ClosedSystemMessageKind;
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef, SystemRoute};
use crate::kernel::actor::logging::Error;
use crate::kernel::actor::supervision::FailureKind;
use crate::kernel::dispatch::{Failure, SystemMessage};
use crate::kernel::executor::{ShardBoundary, SharedTables, ACTOR_LOG_CLASS};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, LockCell, Weak};

/// The name of the walker below the root path (`ActorRefProvider.scala:458`).
const NAME: &str = "bubble-walker";

/// The source of the events that the provider logs
/// (`ActorRefProvider.scala:411-412`).
const LOG_SOURCE: &str = "LocalActorRefProvider";

/// The top of the supervision of a system: the parent of `/`.
///
/// Mirrors `theOneWhoWalksTheBubblesOfSpaceTime`
/// (`ActorRefProvider.scala:455-494`). `/` tells it that it has failed or has
/// ended, and the first of the two decides. After an end the termination of
/// the system completes. After a failure the walker logs it and stops `/`, and
/// the termination never completes.
///
/// The walker is no actor. It has no mailbox, and takes a message on the thread
/// of the sender, as Pekko's `MinimalActorRef` does.
///
/// Each clone stands for the same walker. The system owns it, and the walker
/// holds the system weakly.
///
/// The state changes in one step before anything else happens. Pekko logs a
/// failure first, and nothing can come in between there: the log goes to
/// mailboxes, and `/` sends one message after the other. Here a subscriber may
/// run inside the publication and fail `/` again, and another thread may end
/// the system meanwhile.
#[derive(Clone)]
pub(crate) struct BubbleWalker {
  path: ActorPath,
  system: Weak<SharedTables>,
  state: Arc<LockCell<BubbleWalkerState>>,
}

impl BubbleWalker {
  /// Creates the walker of the `system` whose root path is `root`.
  pub(crate) fn new(root: &ActorPath, system: Weak<SharedTables>, locks: &dyn LockFactory) -> Self {
    let state = LockCell::new(locks.new_lock(), "BubbleWalker::state", BubbleWalkerState::Walking);
    Self { path: root.with_child(NAME), system, state: Arc::new(state) }
  }

  /// Creates the reference that `/` has for its parent.
  pub(crate) fn reference(&self) -> ActorRef {
    let boundary = Arc::from(Box::new(self.clone()) as Box<dyn ShardBoundary>);
    let walker = self.clone();
    let route: SystemRoute = Arc::from(Box::new(move |message, _| walker.receive_system_message(message))
      as Box<dyn Fn(SystemMessage, ActorRef) + Send + Sync>);
    next_actor_ref(self.path.clone(), boundary).with_system_route(route)
  }

  /// Returns whether `/` has ended without a failure, so that the termination
  /// of the system completes.
  pub(crate) fn has_ended(&self) -> bool {
    self.state() == BubbleWalkerState::Ended
  }

  /// Returns whether `/` has failed, so that the termination of the system
  /// never completes.
  pub(crate) fn has_failed(&self) -> bool {
    self.state() == BubbleWalkerState::Failed
  }

  /// Advances the walker on a forced system close as if `/` ended, without
  /// scheduling termination callbacks: `Walking -> Ended`, while `Failed`
  /// stays `Failed` so `when_terminated` remains incomplete.
  pub(crate) fn mark_forced_close(&self) {
    self.state.with(|state| {
      let (next, _) = state.receive(ClosedSystemMessageKind::DeathWatchNotification);
      *state = next;
    });
  }

  fn state(&self) -> BubbleWalkerState {
    self.state.with(|state| *state)
  }

  fn receive_system_message(&self, message: SystemMessage) {
    let action = self.state.with(|state| {
      let (next, action) = state.receive(message.closed_kind());
      *state = next;
      action
    });
    let Some(system) = self.system.upgrade() else {
      return;
    };
    match (action, message) {
      | (BubbleWalkerAction::StopRoot, SystemMessage::Failed { failure, .. }) => {
        system.publish_failure_event(Self::failure_of_the_root(&failure));
        system.stop(&failure.child);
      },
      | (BubbleWalkerAction::CompleteTermination, _) => system.root_guardian_ended(),
      | (BubbleWalkerAction::ReportUnexpected, message) => {
        self.report(&system, &format!("received unexpected system message [{message:?}]"));
      },
      | (BubbleWalkerAction::Ignore, SystemMessage::DeathWatchNotification { .. }) => {
        system.check_abandoned_root_failure();
      },
      | (BubbleWalkerAction::Ignore | BubbleWalkerAction::StopRoot, _) => {},
    }
  }

  fn report(&self, system: &SharedTables, text: &str) {
    let text = format!("Actor[{}] {text}", self.path);
    system.publish_failure_event(Error::new(LOG_SOURCE.to_string(), ACTOR_LOG_CLASS, &text));
  }

  /// The event that tells of the `failure` of `/`.
  ///
  /// When `/` has escalated the failure of a child, the event keeps the
  /// exception wrapper of that failure.
  fn failure_of_the_root(failure: &Failure) -> Error {
    let text = format!("guardian Actor[{}] failed, shutting down!", failure.child.path());
    let cause_message = failure.original_actor.as_ref().map(|origin| Self::cause_message(failure, origin));
    let event = Error::with_cause_and_message(
      failure.cause_name.to_string(),
      cause_message,
      LOG_SOURCE.to_string(),
      ACTOR_LOG_CLASS,
      Some(&text),
    );
    let event = match failure.logged_value() {
      | Some(cause) => event.with_captured_cause_of(failure.kind.to_domain(), cause),
      | None => event,
    };
    event.with_nested_cause(SharedTables::nested_cause(failure))
  }

  fn cause_message(failure: &Failure, escalated_from: &ActorPath) -> String {
    match failure.kind {
      | FailureKind::PostRestart => SharedTables::post_restart_cause_message(failure),
      | kind => {
        let origin = failure.initialization_origin().unwrap_or(escalated_from);
        if kind == FailureKind::Initialization {
          failure.initialization_wrapper().cause_message(origin, failure.message.as_deref())
        } else {
          format!("{origin}: {}", failure.message.as_deref().unwrap_or_default())
        }
      },
    }
  }
}

impl ShardBoundary for BubbleWalker {
  fn post(&self, envelope: Envelope) {
    let Some(system) = self.system.upgrade().filter(|_| self.state().is_walking()) else {
      return;
    };
    let (_, message, _) = envelope.into_parts();
    self.report(&system, &format!("received unexpected message [{}]", message.display_text()));
  }

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}

  fn is_closed(&self) -> bool {
    !self.state().is_walking()
  }
}
