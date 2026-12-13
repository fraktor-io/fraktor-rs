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

use std::convert::Infallible;

use fraktor_actor_typed::{actor_ref::ActorRef, timer::TimerKey};

use crate::behavior_test_kit::{
  ask_initiated::AskInitiated, message_adapter::MessageAdapter, receive_timeout_set::ReceiveTimeoutSet,
  scheduled::Scheduled, spawned::Spawned, spawned_adapter::SpawnedAdapter, spawned_anonymous::SpawnedAnonymous,
  spawned_anonymous_adapter::SpawnedAnonymousAdapter, timer_scheduled::TimerScheduled,
  watched_with_erased::WatchedWithErased,
};

/// Something observable a behavior did through its context, which a
/// [`BehaviorTestKit`](crate::behavior_test_kit::BehaviorTestKit) records for
/// the test to check in order.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.Effect`. `T` is the message
/// type of the behavior, which [`Effect::WatchedWith`] carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect<T: 'static> {
  /// The behavior did nothing observable.
  ///
  /// Mirrors `Effect.NoEffects`, which a test expects in place of an effect
  /// when none was recorded.
  NoEffects,
  /// The behavior spawned a named child.
  ///
  /// Mirrors `Effect.Spawned`.
  Spawned(Spawned),
  /// The behavior spawned a child under a generated name.
  ///
  /// Mirrors `Effect.SpawnedAnonymous`.
  SpawnedAnonymous(SpawnedAnonymous),
  /// The behavior stopped the child of this name.
  ///
  /// Mirrors `Effect.Stopped`.
  Stopped(String),
  /// The behavior started watching the actor.
  ///
  /// Mirrors `Effect.Watched`.
  Watched(ActorRef<Infallible>),
  /// The behavior stopped watching the actor.
  ///
  /// Mirrors `Effect.Unwatched`.
  Unwatched(ActorRef<Infallible>),
  /// The behavior started watching the actor, to be sent the message when it
  /// stops.
  ///
  /// Mirrors `Effect.WatchedWith`.
  WatchedWith(ActorRef<Infallible>, T),
  /// A nested heterogeneous behavior started watching the actor with a message
  /// whose type differs from the outer test kit's message type `T`.
  WatchedWithErased(WatchedWithErased),
  /// The behavior set a receive timeout.
  ///
  /// Mirrors `Effect.ReceiveTimeoutSet`.
  ReceiveTimeoutSet(ReceiveTimeoutSet<T>),
  /// The behavior cancelled its receive timeout.
  ///
  /// Mirrors `Effect.ReceiveTimeoutCancelled`.
  ReceiveTimeoutCancelled,
  /// The behavior scheduled a one-shot message through `schedule_once`.
  ///
  /// Mirrors `Effect.Scheduled`.
  Scheduled(Scheduled),
  /// The behavior started a timer through `TimerScheduler`.
  ///
  /// Mirrors `Effect.TimerScheduled`.
  TimerScheduled(TimerScheduled<T>),
  /// The behavior cancelled an active timer through `TimerScheduler`.
  ///
  /// Mirrors `Effect.TimerCancelled`.
  TimerCancelled(TimerKey),
  /// The behavior spawned a named message adapter.
  ///
  /// Mirrors `Effect.SpawnedAdapter`.
  SpawnedAdapter(SpawnedAdapter),
  /// The behavior spawned an anonymous message adapter.
  ///
  /// Mirrors `Effect.SpawnedAnonymousAdapter`.
  SpawnedAnonymousAdapter(SpawnedAnonymousAdapter),
  /// The behavior registered a message adapter.
  ///
  /// Mirrors `Effect.MessageAdapter`.
  MessageAdapter(MessageAdapter<T>),
  /// The behavior initiated an `ask`.
  ///
  /// Mirrors `Effect.AskInitiated`.
  AskInitiated(AskInitiated<T>),
}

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
