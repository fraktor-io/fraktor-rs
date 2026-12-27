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

use core::{
  error::Error,
  fmt::{self, Debug},
};

use super::EntityState;

/// An entity cannot go from one state to the other (`Shard.scala:179-190`).
///
/// With `fail-on-invalid-entity-state-transition` the shard fails with it. Without that setting, which is the
/// default, the shard logs it and the entity goes to the requested state all the same. That state is in
/// [`requested`](Self::requested).
#[derive(Clone, Debug)]
pub struct InvalidEntityTransitionError<A> {
  /// The state of the entity.
  pub from: EntityState<A>,
  /// The state that it was asked to take.
  pub requested: EntityState<A>,
  /// Whether the shard remembers its entities.
  pub remember_entities: bool,
}

impl<A: Debug> fmt::Display for InvalidEntityTransitionError<A> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let Self { from, requested, remember_entities } = self;
    write!(f, "Transition from {from:?} to {requested:?} not allowed, remember entities: {remember_entities}")
  }
}

impl<A: Debug> Error for InvalidEntityTransitionError<A> {}
