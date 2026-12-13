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

//! The effect of spawning a named child.

use std::convert::Infallible;

use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behavior, context::ChildBehavior, props::Props};

/// A named child the behavior spawned.
///
/// Mirrors `Effect.Spawned`. Two of them are equal when they spawned the same
/// behavior under the same name with equal [`Props`]; the reference of the
/// child does not count, as in Pekko.
#[derive(Clone, Debug)]
pub struct Spawned {
  behavior: ChildBehavior,
  child_name: String,
  props: Props,
  child: Option<ActorRef<Infallible>>,
}

impl Spawned {
  /// Expects a child named `child_name` that runs `behavior` with
  /// [`Props::empty`].
  ///
  /// Mirrors `Effect.Spawned(behavior, childName)`, which has no reference.
  pub fn new<U: Send + 'static>(behavior: Behavior<U>, child_name: &str) -> Self {
    Self::with_props(behavior, child_name, Props::empty())
  }

  /// Expects a child named `child_name` that runs `behavior` with `props`.
  ///
  /// Mirrors `Effect.Spawned(behavior, childName, props)`, which has no
  /// reference.
  pub fn with_props<U: Send + 'static>(behavior: Behavior<U>, child_name: &str, props: impl Into<Props>) -> Self {
    Self { behavior: ChildBehavior::new(behavior), child_name: child_name.to_owned(), props: props.into(), child: None }
  }

  /// Records that the child `child`, named `child_name`, runs `behavior` with
  /// `props`.
  pub(crate) fn of(behavior: ChildBehavior, child_name: &str, props: Props, child: ActorRef<Infallible>) -> Self {
    Self { behavior, child_name: child_name.to_owned(), props, child: Some(child) }
  }

  /// Returns the behavior the child runs.
  pub fn behavior(&self) -> &ChildBehavior {
    &self.behavior
  }

  /// Returns the name of the child.
  pub fn child_name(&self) -> &str {
    &self.child_name
  }

  /// Returns the [`Props`] the child was spawned with.
  ///
  /// Mirrors `Effect.Spawned.props`.
  pub fn props(&self) -> &Props {
    &self.props
  }

  /// Returns the reference of the child, when the effect was recorded.
  ///
  /// Mirrors `Spawned.ref`, which is `null` in an expected effect.
  pub fn child_ref(&self) -> Option<&ActorRef<Infallible>> {
    self.child.as_ref()
  }
}

impl PartialEq for Spawned {
  fn eq(&self, other: &Self) -> bool {
    self.behavior == other.behavior && self.child_name == other.child_name && self.props == other.props
  }
}

impl Eq for Spawned {}
