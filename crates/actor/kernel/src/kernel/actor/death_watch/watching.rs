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

//! What an actor does to watch others (`dungeon/DeathWatch.scala`).

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::death_watch::WatchNotice;
use crate::kernel::actor::error::WatchMessageMismatchError;
use crate::kernel::actor::ActorContext;
use core::any::Any;
use core::fmt;

impl ActorContext<'_> {
  /// Registers this actor as a watcher of `target` and returns `target`'s
  /// handle.
  ///
  /// Mirrors `ActorContext.watch(ref)`, which returns `ref` so a caller can
  /// watch and keep the handle in one expression. The watcher receives a
  /// `Terminated` for `target` once it stops. Watching this actor itself does
  /// nothing, as Pekko's `watch` does.
  ///
  /// # Errors
  ///
  /// Returns [`WatchMessageMismatchError`] when the pair already carries a
  /// custom message from [`watch_with`](Self::watch_with), as Pekko's
  /// `checkWatchingSame` throws (`DeathWatch.scala:126-132`). The first
  /// registration stays.
  pub fn watch(&mut self, target: &ActorRef) -> Result<ActorRef, WatchMessageMismatchError> {
    self.watch_inner(target, None)
  }

  /// Registers this actor as a watcher of `target`, with `message` as
  /// the notice instead of the plain [`Terminated`](crate::kernel::actor::Terminated).
  ///
  /// Mirrors `ActorContext.watchWith(ref, message)`, which returns `ref`.
  /// `receive` gets `message` whatever it is, so a
  /// [`PoisonPill`](crate::kernel::actor::PoisonPill) does not stop this actor.
  /// Once stashed and unstashed, it is a message like any other: that
  /// `PoisonPill` stops the actor.
  /// One (watcher, target) pair carries one notice: calling `watch_with`
  /// with a different message for a target this actor already watches,
  /// or calling [`watch`](Self::watch) for a target watched with a
  /// custom message, is refused, as Pekko's
  /// `checkWatchingSame` throws `IllegalStateException`. Repeating the
  /// same registration is idempotent. Two messages are the same when they
  /// have one type and are equal by its `PartialEq`, as Pekko compares
  /// them with `!=`.
  ///
  /// # Errors
  ///
  /// Returns [`WatchMessageMismatchError`] when the pair already carries a
  /// different notice. The first registration stays. Returned from `receive`,
  /// the error reaches the supervisor's decider with its type.
  pub fn watch_with<M: Any + Send + Sync + PartialEq>(
    &mut self,
    target: &ActorRef,
    message: M,
  ) -> Result<ActorRef, WatchMessageMismatchError> {
    self.watch_inner(target, Some(WatchNotice::new(message)))
  }

  /// Watches `target` as [`watch_with`](Self::watch_with) does, keeping the
  /// `Display` text of `message`.
  ///
  /// The failure of a second registration renders each message as Pekko
  /// renders its `toString`: with this text, where `watch_with` renders a
  /// message of a type it cannot print by the name of the type.
  ///
  /// # Errors
  ///
  /// Fails as [`watch_with`](Self::watch_with) does.
  pub fn watch_with_display<M: Any + Send + Sync + PartialEq + fmt::Display>(
    &mut self,
    target: &ActorRef,
    message: M,
  ) -> Result<ActorRef, WatchMessageMismatchError> {
    self.watch_inner(target, Some(WatchNotice::with_display(message)))
  }

  /// Watches `target` as [`watch_with`](Self::watch_with) does, with a
  /// `message` whose type has no `PartialEq`.
  ///
  /// Mirrors `ActorContext.watchWith(ref, message: Any)` for a class that does
  /// not define `equals` (`DeathWatch.scala:52-66`): such an object is equal
  /// only to itself. Each value given to this method is an object of its own,
  /// so a second one is refused, whatever it holds. To repeat a registration,
  /// give clones of one [`Message`](crate::kernel::message::Message): they are
  /// one object, and `receive` gets the value inside. A type with `PartialEq` belongs to `watch_with`.
  ///
  /// # Errors
  ///
  /// Fails as [`watch_with`](Self::watch_with) does. The failure renders the
  /// message by the name of its type, or by its `Display` text when it is a
  /// `Message` made by [`Message::with_display`](crate::kernel::message::Message::with_display).
  pub fn watch_with_any<M: Any + Send + Sync>(
    &mut self,
    target: &ActorRef,
    message: M,
  ) -> Result<ActorRef, WatchMessageMismatchError> {
    self.watch_inner(target, Some(WatchNotice::by_identity(message)))
  }

  fn watch_inner(
    &mut self,
    target: &ActorRef,
    notice: Option<WatchNotice>,
  ) -> Result<ActorRef, WatchMessageMismatchError> {
    let (watcher, watching) = (self.self_ref(), self.local.death_watch.watching());
    self.shared.register_watch(Some(watching), &watcher, target, notice.as_ref())?;
    Ok(target.clone())
  }

  /// Returns whether this actor watches `target`.
  ///
  /// Mirrors `ActorContext.isWatching(ref)`.
  pub fn is_watching(&self, target: &ActorRef) -> bool {
    self.local.death_watch.watching().contains(&target.watch_key())
  }

  /// Stops this actor from watching `target`.
  ///
  /// Mirrors `ActorContext.unwatch(ref)`, which returns `ref`. Removing a watch
  /// that was never registered changes nothing, as Pekko's `unwatch` is
  /// idempotent. Cancels a DeathWatch notice that is still queued for delivery
  /// to this actor.
  pub fn unwatch(&mut self, target: &ActorRef) -> ActorRef {
    self.shared.remove_watch(Some(self.local.death_watch.watching()), &self.self_ref(), target);
    target.clone()
  }
}
