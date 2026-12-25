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

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};
use core::any::type_name;

use super::super::{
  executor_value::SharedTables,
  guardian::Guardian,
  routing::{DeferredPool, PoolPlan},
  ActorCell,
};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::RejectedExecutionException,
    supervision::{ErrorCause, FailureKind},
  },
  dispatch::{mailbox::Mailbox, Failure},
  execution_host::{catch_unwind, describe_panic_payload},
  message::Envelope,
  routing::routed_endpoint::RoutedEndpoint,
  sync::Arc,
};

impl SharedTables {
  /// Handles a child's `Supervise` in the turn of the built-in `guardian`
  /// (Pekko's `ActorCell.supervise`, `ActorCell.scala:712-733`): a guardian that
  /// has begun to stop leaves the child unstarted. Any other puts it in its
  /// place, starts it and logs `now supervising`.
  pub(in super::super) fn supervise_attached(&self, guardian: &ActorRef, child: &ActorRef) {
    let which = if guardian == self.user_guardian() { Guardian::User } else { Guardian::System };
    // One section, because a guardian that begins to stop finds the children it
    // has to wait for in its `ChildrenHub`.
    let takes_child = self.inner.with(|s| {
      let takes_child = !self.is_terminated() && !s.lifecycle.refuses_children(which);
      if takes_child {
        if let Some(hub) = guardian.children_hub() {
          hub.init_child(child);
        }
      }
      takes_child
    });
    if !takes_child {
      self.abort_unstarted_child(child);
      return;
    }
    match catch_unwind(|| self.point_child(child)) {
      | Ok(Ok(())) => {},
      | Ok(Err(rejected)) => {
        // The guardian fails with the rejection, and waits only for actors
        // that have started (`dungeon/Children.scala:132-146`,
        // `ActorRefProvider.scala:525-529`).
        self.abort_unstarted_child(child);
        let message = rejected.to_string();
        self.guardian_failed(
          guardian,
          "RejectedExecutionException",
          Some(&message),
          Some(ErrorCause::from_payload(Box::new(rejected))),
        );
        return;
      },
      | Err(payload) => {
        // The guardian fails with it, and waits only for actors that have started
        // (`dungeon/Children.scala:132-146`).
        self.abort_unstarted_child(child);
        let (cause_name, message) = describe_panic_payload(payload.as_ref());
        self.guardian_failed(guardian, cause_name, message.as_deref(), Some(ErrorCause::from_payload(payload)));
        return;
      },
    }
    // A pool whose routee was refused failed the guardian inside the turn,
    // as Pekko's `handleSupervise` throws before the log.
    if !self.guardian_is_down(guardian) {
      self.publish_now_supervising(guardian, child);
    }
  }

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
    match catch_unwind(|| self.point_child(child)) {
      | Ok(Ok(())) => self.publish_now_supervising(&parent, child),
      | Ok(Err(rejected)) => {
        let message = rejected.to_string();
        let failure = Failure {
          child: parent,
          kind: FailureKind::MessageHandling,
          cause_name: "RejectedExecutionException",
          message: Some(message),
          cause_type: type_name::<RejectedExecutionException>(),
          cause_payload: Some(ErrorCause::from_payload(Box::new(rejected))),
          original_actor: None,
          initialization_path: None,
          restart_cause: None,
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, failure, &[]);
      },
      | Err(payload) => self.fail_with_panic(cell, mailbox, payload),
    }
  }

  /// Publishes `now supervising` for `parent` when lifecycle debugging is on
  /// (`ActorCell.supervise`).
  pub(super) fn publish_now_supervising(&self, parent: &ActorRef, child: &ActorRef) {
    if self.is_debug_lifecycle() {
      self.publish_debug(parent, &format!("now supervising {child}"));
    }
  }

  pub(in super::super) fn point_child(&self, child: &ActorRef) -> Result<(), RejectedExecutionException> {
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
    let build = || mailbox.build_unstarted_queue(refused, || child.report_unless(false, mailbox));
    if let Some(failure) = mailbox.refuse_late_on_unwind(child, build) {
      Self::hold_creation_failure(mailbox, Some(failure));
      if let Some(pool) = pool {
        pool.abandon();
      }
      child.clear_routed_routees();
      if !Mailbox::point_and_enqueue_create(mailbox) {
        return Err(RejectedExecutionException::execution_rejected());
      }
      return Ok(());
    }
    enum PendingPool {
      Prepared(Arc<RoutedEndpoint>, String, Box<PoolPlan>),
      OnSupervise(Arc<RoutedEndpoint>, String, ActorRef),
    }

    let mut pending_pool = None;
    match pool {
      | Some(DeferredPool::Prepared(pool, retry)) => {
        // A routee that the initial resize cannot create fails the head's
        // creation, as a queue that throws does. Keep the plan so a parent's
        // `Restart` retries pool initialization once the failed attempt's
        // children have stopped.
        match self.start_pool_routees_holding(child, pool) {
          | Ok((endpoint, problem)) => pending_pool = Some(PendingPool::Prepared(endpoint, problem, retry)),
          | Err(error) => {
            Self::hold_creation_failure(mailbox, Some(Box::new(error)));
            child.clear_routed_routees();
            node.replace_deferred_pool(DeferredPool::Retry(retry));
            if !Mailbox::point_and_enqueue_create(mailbox) {
              return Err(RejectedExecutionException::execution_rejected());
            }
            return Ok(());
          },
        }
      },
      | Some(DeferredPool::OnSupervise(plan)) => {
        let guardian = plan.guardian.clone();
        match self.start_planned_pool_holding(child, *plan) {
          | Ok((endpoint, problem)) => pending_pool = Some(PendingPool::OnSupervise(endpoint, problem, guardian)),
          | Err(error) => {
            self.fail_guardian_for_routees(&guardian, child, error);
            return Ok(());
          },
        }
      },
      | Some(DeferredPool::Retry(plan)) => {
        node.replace_deferred_pool(DeferredPool::Retry(plan));
      },
      | None => {},
    }
    let attached = child.open_routing_if_empty_after(|| Mailbox::point_and_enqueue_create(mailbox));
    if !attached {
      return Err(RejectedExecutionException::execution_rejected());
    }
    // Only route held messages after the head is scheduled
    // (`RepointableActorRef.scala:129-131, 224-250`, #2652).
    match pending_pool {
      | Some(PendingPool::Prepared(endpoint, problem, retry)) => {
        if let Err(error) = self.finish_pool_routees_start(child, &endpoint, problem) {
          Self::hold_creation_failure(mailbox, Some(Box::new(error)));
          child.clear_routed_routees();
          node.replace_deferred_pool(DeferredPool::Retry(retry));
        }
      },
      | Some(PendingPool::OnSupervise(endpoint, problem, guardian)) => {
        if let Err(error) = self.finish_pool_routees_start(child, &endpoint, problem) {
          self.fail_guardian_for_routees(&guardian, child, error);
        }
      },
      | None => {},
    }
    Ok(())
  }
}
