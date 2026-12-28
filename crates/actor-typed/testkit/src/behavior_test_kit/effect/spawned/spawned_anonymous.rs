// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The effect of spawning a child under a generated name.

use std::convert::Infallible;

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior, context::ChildBehavior, props::Props};

/// A child the behavior spawned under a generated name.
///
/// Mirrors `Effect.SpawnedAnonymous`. Two of them are equal when they spawned
/// the same behavior with equal [`Props`]; the reference of the child does not
/// count, as in Pekko.
#[derive(Clone, Debug)]
pub struct SpawnedAnonymous {
  behavior: ChildBehavior,
  props: Props,
  child: Option<ActorRef<Infallible>>,
}

impl SpawnedAnonymous {
  /// Expects a child that runs `behavior` with [`Props::empty`].
  ///
  /// Mirrors `Effect.SpawnedAnonymous(behavior)`, which has no reference.
  pub fn new<U: Send + 'static>(behavior: Behavior<U>) -> Self {
    Self::with_props(behavior, Props::empty())
  }

  /// Expects a child that runs `behavior` with `props`.
  ///
  /// Mirrors `Effect.SpawnedAnonymous(behavior, props)`, which has no
  /// reference.
  pub fn with_props<U: Send + 'static>(behavior: Behavior<U>, props: impl Into<Props>) -> Self {
    Self { behavior: ChildBehavior::new(behavior), props: props.into(), child: None }
  }

  /// Records that the child `child` runs `behavior` with `props`.
  pub(crate) fn of(behavior: ChildBehavior, props: Props, child: ActorRef<Infallible>) -> Self {
    Self { behavior, props, child: Some(child) }
  }

  /// Returns the behavior the child runs.
  pub fn behavior(&self) -> &ChildBehavior {
    &self.behavior
  }

  /// Returns the [`Props`] the child was spawned with.
  ///
  /// Mirrors `Effect.SpawnedAnonymous.props`.
  pub fn props(&self) -> &Props {
    &self.props
  }

  /// Returns the reference of the child, when the effect was recorded.
  ///
  /// Mirrors `SpawnedAnonymous.ref`, which is `null` in an expected effect.
  pub fn child_ref(&self) -> Option<&ActorRef<Infallible>> {
    self.child.as_ref()
  }
}

impl PartialEq for SpawnedAnonymous {
  fn eq(&self, other: &Self) -> bool {
    self.behavior == other.behavior && self.props == other.props
  }
}

impl Eq for SpawnedAnonymous {}
