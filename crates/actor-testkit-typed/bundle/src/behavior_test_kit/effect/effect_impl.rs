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

//! What a behavior did through its context, as a test kit records it.

use std::any::Any;

use super::{Effect, WatchedWithErased};

impl Effect<Box<dyn Any + Send>> {
  /// Returns this effect of a child that started, typed with the child's message type `U`.
  ///
  /// A behavior under `transform_messages` in the child records messages of its own type. Pekko's effects hold
  /// them as they are (`EffectfulActorContext.scala:138-209`), so such a message stays erased here, as in the
  /// test kit of an actor whose own behavior is transformed.
  pub(crate) fn into_typed<U: Send + 'static>(self) -> Effect<U> {
    match self {
      | Self::NoEffects => Effect::NoEffects,
      | Self::Spawned(spawned) => Effect::Spawned(spawned),
      | Self::SpawnedAnonymous(spawned) => Effect::SpawnedAnonymous(spawned),
      | Self::SpawnedAdapter(spawned) => Effect::SpawnedAdapter(spawned),
      | Self::SpawnedAnonymousAdapter(spawned) => Effect::SpawnedAnonymousAdapter(spawned),
      | Self::MessageAdapter(adapter) => Effect::MessageAdapter(adapter.retype()),
      | Self::AskInitiated(ask) => Effect::AskInitiated(ask.retype()),
      | Self::Stopped(name) => Effect::Stopped(name),
      | Self::Watched(other) => Effect::Watched(other),
      | Self::Unwatched(other) => Effect::Unwatched(other),
      | Self::WatchedWith(other, message) => {
        WatchedWithErased::new(other, message, WatchedWithErased::never_equal).into_effect()
      },
      | Self::WatchedWithErased(watched) => watched.into_effect(),
      | Self::ReceiveTimeoutSet(set) => Effect::ReceiveTimeoutSet(set.into_typed()),
      | Self::ReceiveTimeoutCancelled => Effect::ReceiveTimeoutCancelled,
      | Self::Scheduled(scheduled) => Effect::Scheduled(scheduled),
      | Self::TimerScheduled(timer) => Effect::TimerScheduled(timer.into_typed()),
      | Self::TimerCancelled(key) => Effect::TimerCancelled(key),
    }
  }
}
