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
  message::Envelope,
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

  /// Starts `child` and routes what a router held meanwhile, as
  /// `RepointableActorRef.point` does (`RepointableActorRef.scala:112-133`).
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
    let refused = |envelope: Envelope| {
      let (own, message, sender) = envelope.into_parts();
      self.route_undeliverable(message, sender, own.unwrap_or_else(|| child.clone()));
    };
    let build =
      || mailbox.build_unstarted_queue(child, refused, |payload| self.report_failed_send_payload(child, payload));
    let hand_on = |_: &_| child.hand_on_waiting(mailbox);
    // The queue of a team is there already, and nothing but the end of the start may put on it
    // what this child has kept. A queue that throws then fails that send alone
    // (`RepointableActorRef.scala:242-243`, `dungeon/Dispatch.scala:172-179`).
    let is_in_team = mailbox.has_team();
    let replace = || {
      if is_in_team {
        if let Err(payload) = catch_unwind(|| mailbox.refuse_late_on_unwind(child, build)) {
          self.report_failed_send_payload(child, payload);
        }
      }
    };
    if let Some(failure) = (!is_in_team).then(|| mailbox.refuse_late_on_unwind(child, build)).flatten() {
      Self::hold_creation_failure(mailbox, Some(failure));
      drop(pool);
      child.clear_routed_routees();
      let attached = match child.routed_endpoint() {
        | Some(routed) => {
          let attached = Mailbox::start_and_then(mailbox, || {}, hand_on, Some(|| routed.return_held_to_head()));
          if !attached {
            routed.return_held_to_head();
          }
          attached
        },
        | None => Mailbox::point_and_enqueue_create(mailbox, hand_on),
      };
      return if attached { Ok(()) } else { Err(StartFailure::Rejected(RejectedExecutionError::execution_rejected())) };
    }
    // `cell.start()` is outside the `try` of `point`. When it throws, the child stays
    // unstarted and nobody starts it again (`RepointableActorRef.scala:112-135`, #3039).
    pool.map(|plan| self.start_planned_pool(child, *plan)).transpose()?;
    let Some(endpoint) = child.routed_endpoint() else {
      let attached = Mailbox::start(mailbox, replace, hand_on);
      return if attached { Ok(()) } else { Err(StartFailure::Rejected(RejectedExecutionError::execution_rejected())) };
    };
    // Only route held messages after the head is scheduled. When the routing
    // throws, the head and its routees go on and the parent fails with what was
    // thrown (`RepointableActorRef.scala:129-131, 224-250`, #2652).
    let mut routed = Ok(());
    let rest = || routed = endpoint.finish_start();
    let attached = catch_unwind(|| Mailbox::start_and_then(mailbox, replace, hand_on, Some(rest)));
    if !matches!(attached, Ok(true)) {
      endpoint.return_held_to_head();
    }
    if !attached.map_err(StartFailure::Thrown)? {
      return Err(StartFailure::Rejected(RejectedExecutionError::execution_rejected()));
    }
    routed.map_err(StartFailure::Thrown)
  }
}
