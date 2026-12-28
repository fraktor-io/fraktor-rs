// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The operations a classic actor context gains from the adapter.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;

use crate::{
  actor_ref::ActorRef, adapter::PropsAdapter, behavior::Behavior, internal::adapter::classic::ClassicRef, props::Props,
};

/// Spawns, watches and stops typed actors from a classic actor.
///
/// Mirrors `ClassicActorContextOps` of Pekko's adapter package
/// (`package.scala:101-136`). A typed child started this way stops on any
/// failure of its behavior, and on a failure to adapt a message, which its
/// behavior is signalled with as
/// [`MessageAdaptionFailure`](crate::behavior::MessageAdaptionFailure)
/// (`ActorAdapter.scala:202-215`), without failing to its parent. It takes
/// a message of type `T` that a classic actor sends it as it is, which is
/// why `T` must be `Clone + Sync` (see [`PropsAdapter::props`]). The classic
/// context has its own `watch`, `unwatch` and `stop`, which Rust would pick
/// by name, so the typed variants are named `watch_typed`, `unwatch_typed`
/// and `stop_typed`.
pub trait ClassicActorContextOps {
  /// Spawns `behavior` as a child of this actor, under a name the kernel
  /// generates.
  ///
  /// Mirrors `ClassicActorContextOps.spawnAnonymous(behavior, props)`.
  ///
  /// # Panics
  ///
  /// Panics when this actor is stopping, or when the kernel refuses `props`,
  /// as Pekko throws.
  /// Also panics if [`PropsAdapter::props`] cannot supervise the behavior.
  /// Construct mutable instances inside `Behaviors::setup`.
  fn spawn_anonymous<T: Clone + Send + Sync + 'static>(&mut self, behavior: Behavior<T>, props: &Props) -> ActorRef<T>;

  /// Spawns `behavior` as a child of this actor named `name`.
  ///
  /// Mirrors `ClassicActorContextOps.spawn(behavior, name, props)`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the kernel refuses the child, as
  /// Pekko throws: the name is invalid or taken, this actor is stopping, or
  /// `props` are not configured.
  ///
  /// # Panics
  ///
  /// Panics if [`PropsAdapter::props`] cannot supervise the behavior, including a
  /// mutable instance supplied directly. Construct it inside `Behaviors::setup`.
  fn spawn<T: Clone + Send + Sync + 'static>(
    &mut self,
    behavior: Behavior<T>,
    name: &str,
    props: &Props,
  ) -> Result<ActorRef<T>, ActorCreationError>;

  /// Watches `other`, to be sent `Terminated` when it stops.
  ///
  /// Mirrors `ClassicActorContextOps.watch(other)`.
  ///
  /// # Panics
  ///
  /// Panics when no kernel actor is behind `other`, as Pekko's
  /// `ActorRefAdapter.toClassic` throws `UnsupportedOperationException`.
  fn watch_typed<U: 'static>(&mut self, other: &ActorRef<U>);

  /// Stops watching `other`.
  ///
  /// Mirrors `ClassicActorContextOps.unwatch(other)`.
  ///
  /// # Panics
  ///
  /// Panics as [`watch_typed`](Self::watch_typed) does.
  fn unwatch_typed<U: 'static>(&mut self, other: &ActorRef<U>);

  /// Stops `child`.
  ///
  /// Mirrors `ClassicActorContextOps.stop(child)`.
  ///
  /// # Panics
  ///
  /// Panics as [`watch_typed`](Self::watch_typed) does.
  fn stop_typed<U: 'static>(&mut self, child: &ActorRef<U>);
}

/// Returns the kernel's reference to `other`.
///
/// Mirrors `ActorRefAdapter.toClassic` (`ActorRefAdapter.scala:62-70`).
fn to_classic<U>(other: &ActorRef<U>) -> ClassicActorRef {
  match other.classic_ref() {
    | Some(classic) => classic,
    | None => panic!("Only adapted classic ActorRefs permissible ({other:?})"),
  }
}

impl ClassicActorContextOps for ClassicActorContext<'_> {
  fn spawn_anonymous<T: Clone + Send + Sync + 'static>(&mut self, behavior: Behavior<T>, props: &Props) -> ActorRef<T> {
    let child = self.actor_of_anonymous(PropsAdapter::props(behavior, props));
    ActorRef::new(Arc::new(ClassicRef::new(child)))
  }

  fn spawn<T: Clone + Send + Sync + 'static>(
    &mut self,
    behavior: Behavior<T>,
    name: &str,
    props: &Props,
  ) -> Result<ActorRef<T>, ActorCreationError> {
    let child = self.actor_of(PropsAdapter::props(behavior, props), name)?;
    Ok(ActorRef::new(Arc::new(ClassicRef::new(child))))
  }

  fn watch_typed<U: 'static>(&mut self, other: &ActorRef<U>) {
    let target = to_classic(other);
    self.watch(&target).unwrap_or_else(|error| panic!("{error}"));
  }

  fn unwatch_typed<U: 'static>(&mut self, other: &ActorRef<U>) {
    let target = to_classic(other);
    self.unwatch(&target);
  }

  fn stop_typed<U: 'static>(&mut self, child: &ActorRef<U>) {
    let target = to_classic(child);
    self.stop(&target);
  }
}
