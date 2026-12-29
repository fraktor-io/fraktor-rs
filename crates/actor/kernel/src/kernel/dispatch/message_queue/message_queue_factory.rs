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

//! The port that makes the queue of each mailbox.

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::{
  actor::{actor_ref::ActorRef, actor_system::WeakActorSystem},
  dispatch::message_queue::MessageQueue,
  sync::Arc,
};

/// Makes the queue of normal messages for a mailbox.
///
/// Mirrors `org.apache.pekko.dispatch.MailboxType` (`Mailbox.scala:668-670`). A
/// dispatcher's settings hold one and call it for each mailbox
/// (`Dispatcher.scala:123-124`). A balancing dispatcher calls it once and gives
/// the same queue to every mailbox of its team (`BalancingDispatcher.scala:73`).
/// The adaptor may pass a queue that takes no lock (std, tokio) or one of fixed
/// length (embassy).
pub trait MessageQueueFactory: Send + Sync {
  /// Returns a new, empty queue.
  ///
  /// `owner` is the actor whose mailbox gets the queue, and `system` is the system
  /// that the actor lives in. Both are `None` for the queue that a balancing team
  /// shares, because it belongs to no single actor. `locks` is the factory of the
  /// system, for a queue that guards itself with a lock.
  ///
  /// The owner exists when this is called, but its mailbox has no queue yet. A
  /// top-level actor and a router keep a message sent to them from here until they
  /// have started. Any other actor loses it, and the loss is reported as an error.
  /// The queue of the user guardian is made while the system starts, so `system`
  /// does not lead anywhere yet then.
  ///
  /// The queue may keep `owner`: the mailbox lets go of its queue when it closes.
  /// A queue must not keep the system alive, so it gets a handle that does not.
  ///
  /// # Panics
  ///
  /// An implementation may panic when it cannot make a queue, for example without
  /// an owner. The creation of the actor then fails.
  fn create_queue(
    &self,
    owner: Option<&ActorRef>,
    system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue>;
}
