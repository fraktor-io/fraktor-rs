// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `ActorRefImpl` for spawned message adapters in `StubbedActorContext`.

use std::any::Any;

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  context::ErasedMessageAdapter,
  internal::actor_ref::{ActorRefImpl, ErasedMessage},
};

/// Transforms each erased message with `adapt` and forwards the result to
/// `self_ref`.
///
/// Mirrors the `FunctionRef` created by
/// `StubbedActorContext.internalSpawnMessageAdapter`.
pub(crate) struct FunctionRef<T: 'static> {
  path: ActorPath,
  uid: i32,
  self_ref: ActorRef<T>,
  adapt: ErasedMessageAdapter<T>,
}

impl<T: 'static> FunctionRef<T> {
  /// Creates a `FunctionRef` at `path` with `uid` forwarding to `self_ref`.
  pub(crate) fn new(path: ActorPath, uid: i32, self_ref: ActorRef<T>, adapt: ErasedMessageAdapter<T>) -> Self {
    Self { path, uid, self_ref, adapt }
  }
}

impl<T: Send + 'static> ActorRefImpl<Box<dyn Any + Send>> for FunctionRef<T> {
  fn tell(&self, message: Box<dyn Any + Send>) {
    let adapted = (self.adapt)(message);
    self.self_ref.tell(adapted);
  }

  /// Adapts a message of any type. One that `adapt` does not take fails the sender, as the cast in `f(message)`
  /// does in Pekko (`StubbedActorContext.scala:182-188`).
  fn tell_any(&self, message: ErasedMessage) {
    let (message, _) = message.into_parts();
    self.tell(message);
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.uid
  }
}
