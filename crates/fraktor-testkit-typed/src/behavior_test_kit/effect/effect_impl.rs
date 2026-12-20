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

use super::Effect;

impl<T: 'static> Effect<T> {
  /// Returns this effect with the message it carries mapped by `map`.
  pub(crate) fn map_message<U: 'static>(self, map: impl Fn(T) -> U + Send + Sync + 'static) -> Effect<U> {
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
      | Self::WatchedWith(other, message) => Effect::WatchedWith(other, map(message)),
      | Self::WatchedWithErased(watched) => Effect::WatchedWithErased(watched),
      | Self::ReceiveTimeoutSet(set) => Effect::ReceiveTimeoutSet(set.map_message(map)),
      | Self::ReceiveTimeoutCancelled => Effect::ReceiveTimeoutCancelled,
      | Self::Scheduled(scheduled) => Effect::Scheduled(scheduled),
      | Self::TimerScheduled(timer) => Effect::TimerScheduled(timer.map_message(map)),
      | Self::TimerCancelled(key) => Effect::TimerCancelled(key),
    }
  }
}
