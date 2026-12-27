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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The classic recipe of a typed actor.

use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;

use crate::{
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  internal::adapter::actor::ActorAdapter,
  props::Props,
};

/// Wraps a typed behavior in a classic recipe, to start a typed child from a
/// classic parent through an API that takes a classic recipe.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.adapter.PropsAdapter`.
/// The behavior is supervised to stop on any failure, and the actor stops
/// itself when it fails instead of failing to its classic parent, as Pekko
/// passes `rethrowTypedFailure = false`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PropsAdapter;

impl PropsAdapter {
  /// Returns the classic recipe of an actor that runs `behavior` as `deploy`
  /// chooses.
  ///
  /// Mirrors `PropsAdapter.apply(behavior, deploy)`; Pekko's default
  /// `deploy` is [`Props::empty`]. The actor also takes a message of type
  /// `T` that a classic actor sends it as it is, as Pekko's typed actor
  /// takes every message its classic reference is sent. The kernel shares a
  /// message among its readers, so the actor clones the message out of it,
  /// and `T` must be `Clone + Sync`.
  ///
  /// # Panics
  ///
  /// Panics for `same`, `unhandled`, or a mutable behavior supplied directly.
  /// The adapter installs stop supervision, so create mutable state inside
  /// [`Behaviors::setup`].
  pub fn props<T: Clone + Send + Sync + 'static>(behavior: Behavior<T>, deploy: &Props) -> ClassicProps {
    ActorAdapter::adapted_props(Self::stop_on_failure(behavior), deploy)
  }

  /// Returns the recipe for a typed system actor with the default deployment.
  pub(crate) fn system_actor_props<T: Send + 'static>(behavior: Behavior<T>) -> ClassicProps {
    ActorAdapter::system_actor_props(move || Self::stop_on_failure(behavior.clone()))
  }

  fn stop_on_failure<T: Send + 'static>(behavior: Behavior<T>) -> Behavior<T> {
    Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::stop())
  }
}
