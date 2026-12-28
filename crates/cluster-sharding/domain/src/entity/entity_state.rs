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

use super::{AckTargets, InvalidEntityTransitionError};

/// The state of an entity in its shard (`Shard.scala:141-287`). `A` is the reference of an actor.
#[derive(Clone, Debug)]
pub enum EntityState<A> {
  /// The shard does not know the entity. No entity is kept in this state. It is the start and the end of the
  /// transitions.
  NoState,
  /// The store has the entity, but the shard has not started it since its own start.
  RememberedButNotCreated,
  /// The store is recording the start of the entity, or will do so with its next batch.
  RememberingStart(AckTargets<A>),
  /// The store is recording the stop of the entity, or will do so with its next batch.
  RememberingStop,
  /// The entity runs.
  Active(A),
  /// The entity was asked to stop.
  Passivating(A),
  /// The entity stopped by itself and starts again after a while.
  WaitingForRestart,
}

impl<A: PartialEq> EntityState<A> {
  /// The state after a change to `next`.
  ///
  /// It is `next` itself, except when a start is asked for while the store is still recording one: then the targets
  /// of both starts wait for the answer (`Shard.scala:235-247`).
  ///
  /// # Errors
  ///
  /// Returns [`InvalidEntityTransitionError`] with both states when the change is not one of `Shard.scala:141-287`.
  pub fn transition(self, next: Self, remember_entities: bool) -> Result<Self, InvalidEntityTransitionError<A>> {
    match (self, next) {
      | (Self::RememberingStart(waiting), Self::RememberingStart(asking)) => {
        Ok(Self::RememberingStart(waiting.union(asking)))
      },
      | (from, requested) if from.allows(&requested, remember_entities) => Ok(requested),
      | (from, requested) => Err(InvalidEntityTransitionError { from, requested, remember_entities }),
    }
  }

  const fn allows(&self, next: &Self, remember_entities: bool) -> bool {
    match (self, next) {
      | (Self::NoState, Self::RememberedButNotCreated) => remember_entities,
      | (Self::NoState, Self::Active(_)) | (Self::Active(_) | Self::Passivating(_), Self::NoState) => {
        !remember_entities
      },
      | (Self::NoState | Self::RememberingStart(_) | Self::WaitingForRestart, Self::RememberingStart(_))
      | (Self::RememberedButNotCreated | Self::RememberingStart(_) | Self::WaitingForRestart, Self::Active(_))
      | (Self::RememberedButNotCreated | Self::Passivating(_), Self::RememberingStop)
      | (Self::RememberingStop, Self::NoState)
      | (Self::Active(_), Self::Passivating(_) | Self::WaitingForRestart) => true,
      | _ => false,
    }
  }
}
