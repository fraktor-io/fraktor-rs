// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Dynamic adapter created on demand from a direct classic typed reference.

use fraktor_actor_kernel::kernel::actor::{
  actor_path::ActorPath,
  actor_ref::{ActorRef as ClassicActorRef, ErasedClassicRefHandle},
};

use crate::internal::actor_ref::{ActorRefImpl, ErasedMessage};

/// Dynamic [`ActorRefImpl`] adapter created when a direct classic typed
/// reference is narrowed or upcast.
pub(crate) struct ErasedClassicHandleRef<T> {
  target: ErasedClassicRefHandle,
  tell: fn(&ErasedClassicRefHandle, T),
}

impl<T> ErasedClassicHandleRef<T> {
  /// Wraps `target` with its already-monomorphized delivery function.
  pub(crate) const fn new(target: ErasedClassicRefHandle, tell: fn(&ErasedClassicRefHandle, T)) -> Self {
    Self { target, tell }
  }
}

impl<T: 'static> ActorRefImpl<T> for ErasedClassicHandleRef<T> {
  fn tell(&self, message: T) {
    (self.tell)(&self.target, message);
  }

  fn tell_boxed(&self, message: ErasedMessage) {
    message.deliver(&self.target.to_classic());
  }

  fn tell_any(&self, message: ErasedMessage) {
    message.deliver(&self.target.to_classic());
  }

  fn path(&self) -> &ActorPath {
    self.target.path_ref()
  }

  fn uid(&self) -> i32 {
    self.target.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.target.to_classic())
  }
}
