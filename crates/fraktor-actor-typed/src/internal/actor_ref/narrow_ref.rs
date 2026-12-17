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

//! A narrowed actor reference that accepts a subtype of the actor's messages.

use alloc::{boxed::Box, sync::Arc};
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef};

use crate::internal::actor_ref::ActorRefImpl;

/// Wraps an [`ActorRefImpl<T>`] to accept messages of type `U` and deliver
/// each one as `T::from(message)`.
pub(crate) struct NarrowRef<T: 'static, U: 'static> {
  inner: Arc<dyn ActorRefImpl<T>>,
  _message: PhantomData<fn(U)>,
}

impl<T: 'static, U: 'static> NarrowRef<T, U> {
  pub(crate) fn new(inner: Arc<dyn ActorRefImpl<T>>) -> Self {
    Self { inner, _message: PhantomData }
  }
}

impl<T: From<U> + 'static, U: 'static> ActorRefImpl<U> for NarrowRef<T, U> {
  fn tell(&self, message: U) {
    self.inner.tell(T::from(message));
  }

  fn tell_any(&self, message: Box<dyn Any + Send>) {
    self.inner.tell_any(message);
  }

  fn path(&self) -> &ActorPath {
    self.inner.path()
  }

  fn uid(&self) -> i32 {
    self.inner.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    self.inner.classic_ref()
  }
}
