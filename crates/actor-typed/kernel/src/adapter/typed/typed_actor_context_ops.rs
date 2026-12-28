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

//! The operations a typed actor context gains from the adapter.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;

use crate::context::ActorContext;

/// Starts classic children from a typed actor, and reaches its classic
/// context.
///
/// Mirrors `TypedActorContextOps` of Pekko's adapter package
/// (`package.scala:136-147`). Each operation answers `None` when no kernel
/// actor runs the behavior, as in the test kit, where Pekko's
/// `ActorContextAdapter.toClassic` throws `UnsupportedOperationException`.
/// A classic child is supervised by the typed parent, which restarts it
/// after an exception and stops it after a failure to start, as the classic
/// default decider does.
pub trait TypedActorContextOps {
  /// Starts a classic child that `props` describe, under a name the kernel
  /// generates.
  ///
  /// Mirrors `TypedActorContextOps.actorOf(props)`.
  ///
  /// # Panics
  ///
  /// Panics when the actor is stopping, or when the kernel refuses `props`,
  /// as Pekko throws.
  fn actor_of(&mut self, props: ClassicProps) -> Option<ClassicActorRef>;

  /// Starts a classic child that `props` describe, named `name`.
  ///
  /// Mirrors `TypedActorContextOps.actorOf(props, name)`, with the refusal
  /// Pekko throws returned as the inner error.
  fn actor_of_named(&mut self, props: ClassicProps, name: &str) -> Option<Result<ClassicActorRef, ActorCreationError>>;

  /// Lends the classic context of the actor to `use_classic`, and returns
  /// what it returns.
  ///
  /// Mirrors `TypedActorContextOps.toClassic`. The kernel lends its context
  /// only while the actor handles one delivery, so the context is lent to a
  /// function instead of being returned.
  fn to_classic<R>(&mut self, use_classic: impl FnOnce(&mut ClassicActorContext<'_>) -> R) -> Option<R>;
}

impl<T: 'static> TypedActorContextOps for dyn ActorContext<T> + '_ {
  fn actor_of(&mut self, props: ClassicProps) -> Option<ClassicActorRef> {
    self.classic_actor_of(props, None).map(|child| child.unwrap_or_else(|error| panic!("{error}")))
  }

  fn actor_of_named(&mut self, props: ClassicProps, name: &str) -> Option<Result<ClassicActorRef, ActorCreationError>> {
    self.classic_actor_of(props, Some(name))
  }

  fn to_classic<R>(&mut self, use_classic: impl FnOnce(&mut ClassicActorContext<'_>) -> R) -> Option<R> {
    let mut pending = Some(use_classic);
    let mut result = None;
    self.lend_classic(&mut |classic| {
      if let Some(use_classic) = pending.take() {
        result = Some(use_classic(classic));
      }
    });
    result
  }
}
