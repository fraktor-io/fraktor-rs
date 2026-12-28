// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed actor reference implementation that ignores all incoming messages.

use alloc::boxed::Box;
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef};

use crate::internal::actor_ref::ActorRefImpl;

/// A typed reference backed by the singleton kernel ignore reference.
///
/// Mirrors Pekko's `IgnoreActorRef` wrapped by `ActorRefAdapter`
/// (`ActorSystemAdapter.scala:93-94`, `ActorRef.scala:501-526`): all messages
/// are silently dropped without forwarding to dead letters, and adapting to
/// classic returns the shared singleton kernel handle.
pub(crate) struct IgnoreRef<T> {
  classic: ClassicActorRef,
  path: ActorPath,
  _message: PhantomData<fn(T)>,
}

impl<T> IgnoreRef<T> {
  /// Creates a typed view over the singleton kernel ignore reference.
  pub(crate) fn new() -> Self {
    let classic = ClassicActorRef::ignore();
    let path = classic.path();
    Self { classic, path, _message: PhantomData }
  }
}

impl<T> ActorRefImpl<T> for IgnoreRef<T> {
  fn tell(&self, _message: T) {}

  fn tell_any(&self, _message: Box<dyn Any + Send>) {}

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.classic.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.classic.clone())
  }
}
