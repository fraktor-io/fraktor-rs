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

//! What a thread pool dispatcher reports as it serves its actors (#1750).

use crate::kernel::actor::actor_ref::ActorRef;

#[cfg(test)]
#[path = "message_dispatcher_interceptor_test.rs"]
mod tests;

/// Watches what one thread pool dispatcher does for its actors.
///
/// Pekko lets a dispatcher configurator make a `Dispatcher` that overrides
/// `register`, `unregister`, `dispatch`, `suspend`, `resume` and `shutdown`
/// (`AbstractDispatcher.scala:269-386`, `Dispatcher.scala:80-140`), as the
/// `MessageDispatcherInterceptor` of `ActorModelSpec` does. A fraktor
/// dispatcher is made by the system, so it takes an interceptor through
/// [`Dispatchers::with_interceptor`](super::Dispatchers::with_interceptor)
/// instead, and calls it at the same points. Each method runs on the thread
/// that does the work, outside every lock of the dispatcher, and must not
/// block. The default methods do nothing.
pub trait MessageDispatcherInterceptor: Send + Sync {
  /// An actor attached to the dispatcher (`MessageDispatcher.register`),
  /// once per actor.
  fn register(&self, _actor: &ActorRef) {}

  /// An actor detached from the dispatcher (`MessageDispatcher.unregister`),
  /// once per actor, however many times it was asked to stop.
  fn unregister(&self, _actor: &ActorRef) {}

  /// A message for `receiver` is about to go onto its mailbox
  /// (`Dispatcher.dispatch`). A suspended actor receives it too.
  fn dispatch(&self, _receiver: &ActorRef) {}

  /// The actor's mailbox is about to be suspended
  /// (`MessageDispatcher.suspend`): it fails, stops with children, or its
  /// parent suspends it.
  fn suspend(&self, _actor: &ActorRef) {}

  /// The actor's mailbox was resumed (`MessageDispatcher.resume`).
  fn resume(&self, _actor: &ActorRef) {}

  /// The dispatcher shut its executor down, after it stayed without actors
  /// and tasks for its `shutdown-timeout` or because the system terminated
  /// (`Dispatcher.shutdown`).
  fn shutdown(&self) {}
}
