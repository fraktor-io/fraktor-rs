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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Child supervision and delayed pointing for [`SharedTables`].

use alloc::{boxed::Box, format, string::ToString};
use core::any::type_name;

use super::super::{
  executor_value::{SharedTables, CONFIGURATION_CAUSE},
  ActorCell,
};
use super::first_panic::FirstPanic;
use super::start_failure::StartFailure;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::RejectedExecutionError,
    error::ConfigurationError,
    supervision::{ErrorCause, FailureKind},
  },
  dispatch::{mailbox::Mailbox, Failure},
  execution_host::{catch_unwind, DropBoth},
};

impl SharedTables {
  /// Handles a child's `Supervise` in the run of its parent `cell`
  /// (`ActorCell.scala:712-733`): a parent that stops leaves the child
  /// unstarted. Any other puts it in its place, starts it and logs
  /// `now supervising`.
  ///
  /// A start that panics fails the parent (`ActorCell.scala:541-544`). The child
  /// then keeps its name and never starts, and the parent does not wait for it
  /// (`dungeon/Children.scala:132-146`).
  pub(in super::super) fn handle_supervise(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    child: &ActorRef,
  ) {
    let parent = cell.self_ref();
    if self.is_terminating(&parent) {
      self.abort_unstarted_child(child);
      return;
    }
    let registered = parent.children_hub().is_some_and(|hub| hub.init_or_has_child(child));
    if !registered {
      self
        .publish_error(&parent, &format!("received Supervise from unregistered child {child}, this will not end well"));
      return;
    }
    let started = self.point_child(child);
    if started.is_err() && child.mailbox_endpoint().is_some_and(|mailbox| !mailbox.is_started()) {
      if let Some(node) = child.actor_node() {
        node.mark_start_refused();
      }
    }
    match started {
      | Ok(()) => self.publish_now_supervising(&parent, child),
      | Err(StartFailure::Rejected(rejected)) => {
        let message = rejected.to_string();
        let failure = Failure {
          child: parent,
          kind: FailureKind::MessageHandling,
          cause_name: "RejectedExecutionException",
          message: Some(message),
          cause_type: type_name::<RejectedExecutionError>(),
          causes: DropBoth::new(Some(ErrorCause::from_payload(Box::new(rejected))), None),
          original_actor: None,
          initialization_path: None,
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, failure, &[]);
      },
      | Err(StartFailure::Configuration(error)) => {
        let message = error.to_string();
        let failure = Failure {
          child: parent,
          kind: FailureKind::MessageHandling,
          cause_name: CONFIGURATION_CAUSE,
          message: Some(message),
          cause_type: type_name::<ConfigurationError>(),
          causes: DropBoth::new(Some(ErrorCause::from_payload(Box::new(error))), None),
          original_actor: None,
          initialization_path: None,
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, failure, &[]);
      },
      | Err(StartFailure::Thrown(payload)) => self.fail_with_panic(cell, mailbox, payload),
    }
  }

  /// Publishes `now supervising` for `parent` when lifecycle debugging is on
  /// (`ActorCell.supervise`).
  pub(super) fn publish_now_supervising(&self, parent: &ActorRef, child: &ActorRef) {
    if self.is_debug_lifecycle() {
      self.publish_debug(parent, &format!("now supervising {child}"));
    }
  }

  /// Starts `child` and sends on what it and its router have kept meanwhile, as
  /// `RepointableActorRef.point` does (`RepointableActorRef.scala:112-133`).
  ///
  /// Nothing that was kept is sent before the dispatcher has taken the first run. So a start that
  /// it refuses fails the parent with that refusal, and a log handler that panics at the report of
  /// one of the sends fails the parent of an actor that has started (`:129-131, 224-250`, #3991).
  pub(in super::super) fn point_child(&self, child: &ActorRef) -> Result<(), StartFailure> {
    catch_unwind(|| self.point_child_inner(child)).unwrap_or_else(|payload| Err(StartFailure::Thrown(payload)))
  }

  fn point_child_inner(&self, child: &ActorRef) -> Result<(), StartFailure> {
    let Some(node) = child.actor_node().filter(|node| node.is_active()) else {
      return Ok(());
    };
    let Some(mailbox) = child.mailbox_endpoint() else {
      return Ok(());
    };
    let pool = node.take_deferred_pool();
    // The guardian builds the queue before it starts the head's routees,
    // as `newCell` runs before `cell.start()` (`RepointableActorRef.scala:112-131`).
    // A queue that throws leaves the actor a plain cell whose `Create`
    // fails (`initWithFailure`): a router head gets no routees and routes
    // nothing, so what is sent to it dies with it.
    let creation_failure = mailbox.make_unstarted_queue(child);
    let is_plain = creation_failure.is_some();
    if is_plain {
      Self::hold_creation_failure(mailbox, creation_failure);
      drop(pool);
      child.clear_routed_routees();
    } else {
      // `cell.start()` is outside the `try` of `point`. When it throws, the child stays
      // unstarted and nobody starts it again (`RepointableActorRef.scala:112-135`, #3039).
      pool.map(|plan| self.start_planned_pool(child, *plan)).transpose()?;
    }
    // Only the end of the start may send on what this child has kept, each message with a run of
    // its own. A send that fails is reported, and costs neither the start nor the next message.
    // Only a log handler that panics at such a report ends that. The actor and its routees go on,
    // nobody gets what was kept behind that send, and the parent fails with what was thrown
    // (`RepointableActorRef.scala:129-131,224-250`, `dungeon/Dispatch.scala:172-179`, #4012, #3991).
    let by_handler = FirstPanic::default();
    let hand_on_system = |_: &_| by_handler.keep(|| child.hand_on_waiting_system(mailbox));
    let replace = || {
      if by_handler.has_come() {
        return mailbox.drop_kept();
      }
      let refused = |refused| mailbox.route_refused_all(refused, child);
      let failed = |payload| self.report_failed_send_payload(child, payload);
      if let Err(thrown) = Mailbox::hand_on_kept(mailbox, |_| child.hand_on_waiting(mailbox), refused, failed) {
        mailbox.refuse_late(child);
        by_handler.put(thrown);
      }
    };
    // The routing of what a pool has held may throw as well, and ends in the same way (#2652).
    let mut routed = Ok(());
    let rest = child.routed_endpoint().map(|endpoint| {
      let (by_handler, routed) = (&by_handler, &mut routed);
      move || {
        let thrown = by_handler.take();
        *routed = if is_plain { endpoint.hand_on_held(thrown) } else { endpoint.finish_start(thrown) };
      }
    });
    // An actor or a pool that the dispatcher refuses keeps what it was sent, as the `UnstartedCell`
    // that nobody replaces does (`:130-131`).
    let is_attached = match rest {
      | Some(rest) => Mailbox::start_and_then(mailbox, replace, hand_on_system, Some(rest)),
      | None => Mailbox::start(mailbox, replace, hand_on_system),
    };
    if !is_attached {
      return Err(StartFailure::Rejected(RejectedExecutionError::execution_rejected()));
    }
    routed.and_then(|()| by_handler.take().map_or(Ok(()), Err)).map_err(StartFailure::Thrown)
  }
}
