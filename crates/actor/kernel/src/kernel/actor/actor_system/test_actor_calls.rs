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
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The calls of [`WeakActorSystem`] that the test kit makes on an actor directly, outside its mailbox.

use alloc::string::String;
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::error::{ActorCreationError, WatchMessageMismatchError};
use crate::kernel::actor::test_support::fsm::SyncSetStateReply;
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::actor::Props;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::executor::Executor;
use crate::kernel::message::Message;
use crate::kernel::sync;
use crate::kernel::sync::LockCell;
use fraktor_actor_port::supervision::RunOutcome;

impl WeakActorSystem {
  /// Starts an actor a test wraps, attaching `handle` to its cell.
  ///
  /// Mirrors the creation `TestActorRef` performs: `supervisor` is the
  /// parent the actor is started under, or the user guardian when it is
  /// omitted. The checks are the ones a top-level creation runs, and
  /// the strategy the child is placed under follows the supervisor, as
  /// the executor's entry documents.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name, the parent's state,
  /// or the configuration is refused.
  ///
  /// # Panics
  ///
  /// Panics when the supervisor is an actor that has not started yet.
  #[doc(hidden)]
  pub fn try_spawn_test_actor(
    &self,
    supervisor: Option<&ActorRef>,
    props: Props,
    name: Option<&str>,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    Executor::lend(&self.upgrade(), |executor| executor.try_spawn_test_actor(supervisor, props, name, handle))
  }

  /// Runs `target`'s behaviour once with `message`, outside its
  /// mailbox, naming `sender` as the sender.
  ///
  /// Mirrors `TestActorRef.receive`. A failure of the behaviour is
  /// returned as [`RunOutcome::Failed`] instead of reaching the
  /// supervisor. While another thread runs an actor of the calling-thread
  /// dispatcher, the call waits for that run to end.
  ///
  /// # Panics
  ///
  /// Panics when the actor has stopped or its cell is out of its mailbox.
  /// A call from the actor's own receive handler panics before running
  /// the behaviour because the handler already holds the cell.
  #[doc(hidden)]
  pub fn receive_directly(&self, target: &ActorRef, message: Message, sender: ActorRef) -> RunOutcome {
    // The message belongs to this call until the behaviour takes it, also while the call fails.
    let message = DropOneByOne(Some(message));
    Executor::lend(&self.upgrade(), |executor| executor.receive_directly(target, message, sender))
  }

  /// Makes `watcher` watch `target` on the thread of the caller, as `TestActorRef.watch`
  /// does, also while `watcher` handles a message.
  ///
  /// # Errors
  ///
  /// Returns [`WatchMessageMismatchError`] when `watcher` already watches `target` with a
  /// message of its own. That watch stays.
  #[doc(hidden)]
  pub fn watch_directly(&self, watcher: &ActorRef, target: &ActorRef) -> Result<(), WatchMessageMismatchError> {
    Executor::lend(&self.upgrade(), |executor| executor.watch_directly(watcher, target))
  }

  /// Makes `watcher` stop watching `target` on the thread of the caller, as
  /// `TestActorRef.unwatch` does, also while `watcher` handles a message.
  #[doc(hidden)]
  pub fn unwatch_directly(&self, watcher: &ActorRef, target: &ActorRef) {
    Executor::lend(&self.upgrade(), |executor| executor.unwatch_directly(watcher, target));
  }

  /// Reads `target`'s retained instance into its test handle while the
  /// actor waits for its parent's decision on a failure, and returns
  /// whether it did. A `false` means the read must go through a probe.
  #[doc(hidden)]
  pub fn read_failed_directly(&self, target: &ActorRef) -> bool {
    Executor::lend(&self.upgrade(), |executor| executor.read_failed_directly(target))
  }

  /// Runs one synchronous `set_state` request on `target` in a single
  /// borrow of the executor: the borrow checks that the machine has
  /// not stopped and that this call's own probe was acknowledged, runs
  /// the direct receive, and settles the result from the request's own
  /// reply slot before the borrow ends.
  pub(crate) fn run_sync_set_state(
    &self,
    target: &ActorRef,
    ack: &portable_atomic::AtomicBool,
    message: Message,
    reply: sync::Arc<LockCell<SyncSetStateReply>>,
  ) -> Result<Option<Duration>, String> {
    Executor::lend(&self.upgrade(), |executor| executor.receive_sync_set_state(target, ack, message, reply))
  }

  /// Borrows the executor to run `set_state` on a suspended instance.
  /// Returns the untouched request when the caller needs the mailbox probe.
  pub(crate) fn run_sync_set_state_on_suspended(
    &self,
    target: &ActorRef,
    message: Message,
    reply: sync::Arc<LockCell<SyncSetStateReply>>,
  ) -> Result<Result<Option<Duration>, String>, Message> {
    Executor::lend(&self.upgrade(), |executor| executor.receive_sync_set_state_on_suspended(target, message, reply))
  }
}
