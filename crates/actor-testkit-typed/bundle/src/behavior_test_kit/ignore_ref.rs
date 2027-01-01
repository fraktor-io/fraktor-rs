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

//! No-op `ActorRefImpl` used as the `reply_to` reference in stubbed `ask`.

use std::any::Any;

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_typed_kernel::internal::actor_ref::{ActorRefImpl, ErasedMessage};

/// Discards every message told to it.
///
/// Mirrors `ignoreRef` in `EffectfulActorContext.scala:55`.
pub(crate) struct IgnoreRef {
  path: ActorPath,
  uid: i32,
}

impl IgnoreRef {
  /// Creates an `IgnoreRef` at `path` with `uid`.
  pub(crate) fn new(path: ActorPath, uid: i32) -> Self {
    Self { path, uid }
  }
}

impl ActorRefImpl<Box<dyn Any + Send>> for IgnoreRef {
  fn tell(&self, _message: Box<dyn Any + Send>) {}

  fn tell_any(&self, _message: ErasedMessage) {}

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.uid
  }
}
