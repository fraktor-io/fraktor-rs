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

//! What the queue factory of an attached actor has thrown stays with the actor when the
//! report of a message that it was sent before breaks the start off (#4012).
//!
//! Pekko makes the cell with `initWithFailure` before `replaceWith` sends that message
//! (`RepointableActorRef.scala:112-133`, `dungeon/Dispatch.scala:117-125`). So the actor has
//! its failed `Create`, a router is a plain cell without routees, and the parent fails with
//! what has left `replaceWith`.
//!
//! The host here has no failure catcher. So what a router holds and then sends on throws at the
//! parent itself (`ActorRef::catch_send`), and no report comes in between.

use super::fatal_end_test::executor_with;
use super::*;
use crate::kernel::actor::logging::{EventSink, LogEvent};
use crate::kernel::dispatch::message_queue::MessageQueueFactory;
use crate::kernel::executor::cell::CreationFailure;
use crate::kernel::executor::spawn::StartFailure;
use crate::kernel::message::MessageEnvelope;
use crate::kernel::routing::router_config::{PoolKind, RouterConfig};
use core::any::TypeId;
use std::panic::panic_any;

const FAILED_SEND: &str = "swallowing exception during message send";
const LOG_PANIC: &str = "the log handler panics";
const NO_QUEUE: &str = "no queue for the actor";
const NO_TYPE: &str = "no message type";

/// Throws for every actor, whose mailbox somebody else begins to close meanwhile. So the
/// start finds a closed mailbox that has not given up what it keeps.
struct NoQueue;

impl MessageQueueFactory for NoQueue {
  fn create_queue(
    &self,
    owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    _locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let mailbox = owner.and_then(ActorRef::mailbox_endpoint).expect("the queue is for an actor");
    mailbox.begin_to_close();
    panic_any(NO_QUEUE)
  }
}

/// Panics when the dead letters ask for the type of its message.
struct Nameless;

impl MessageEnvelope for Nameless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    panic_any(NO_TYPE)
  }
}

/// Panics at the report of a failed send.
struct PanickingLog;

impl EventSink for PanickingLog {
  fn publish(&self, event: &dyn LogEvent) {
    if event.message() == Some(FAILED_SEND) {
      panic_any(LOG_PANIC);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// What the start of an attached actor leaves behind.
#[derive(Debug, PartialEq)]
struct Left {
  /// What the parent fails with.
  thrown: Option<&'static str>,
  /// What `Create` raises.
  creation_failure: Option<&'static str>,
  has_routee: bool,
}

fn text_of(payload: &(dyn Any + Send)) -> Option<&'static str> {
  payload.downcast_ref::<&'static str>().copied()
}

fn left_by_start(is_router: bool) -> Left {
  let locks = Arc::new(StdLockFactory);
  let executor = executor_with("FailedCreation", None, locks, SupervisorStrategy::default_strategy());
  let no_queue = MailboxKind::Custom(Arc::new(NoQueue), MailboxSemantics::Unbounded);
  executor.inner.with(|tables| {
    tables.dispatch_settings.set_mailbox_kind("no-queue", no_queue);
  });
  executor.set_event_sink(Arc::new(PanickingLog));
  let props = Props::empty().with_mailbox("no-queue");
  let props = if is_router { props.with_router(RouterConfig::new(PoolKind::RoundRobin, 1)) } else { props };
  let actor = executor.try_attach_user(props, Some("actor")).unwrap();
  actor.tell(Message::from_envelope(Nameless), actor.no_sender());

  let tables = executor.dead_letters().system_tables().expect("the system has tables");
  let thrown = match tables.point_child(&actor) {
    | Err(StartFailure::Thrown(thrown)) => text_of(thrown.as_ref()),
    | _ => None,
  };
  let mailbox = actor.mailbox_endpoint().expect("the actor has its mailbox");
  let creation_failure = match mailbox.with_cell_mut(|cell| cell.take_creation_failure()).flatten() {
    | Some(CreationFailure::Queue(payload)) => text_of(payload.as_ref()),
    | _ => None,
  };
  let left = Left { thrown, creation_failure, has_routee: actor.child_by_name("$a").is_some() };
  executor.force_release();
  left
}

#[test]
fn a_start_that_breaks_off_leaves_the_failed_creation_to_the_actor() {
  let left = |thrown| Left { thrown: Some(thrown), creation_failure: Some(NO_QUEUE), has_routee: false };
  assert_eq!(left_by_start(false), left(LOG_PANIC), "a plain actor");
  assert_eq!(left_by_start(true), left(NO_TYPE), "a router");
}
