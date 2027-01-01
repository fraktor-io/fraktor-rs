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

//! An upcast actor reference that delivers messages type-erased.

use alloc::sync::Arc;
use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef},
  message::Message,
};

use crate::internal::actor_ref::{ActorRefImpl, ErasedMessage};

/// Wraps an [`ActorRefImpl<T>`] to accept messages of type `U` and deliver
/// them through [`ActorRefImpl::tell_any`].
pub(crate) struct UpcastRef<T: 'static, U: Send + 'static> {
  inner: Arc<dyn ActorRefImpl<T>>,
  _message: PhantomData<fn(U)>,
}

impl<T: 'static, U: Send + 'static> UpcastRef<T, U> {
  pub(crate) fn new(inner: Arc<dyn ActorRefImpl<T>>) -> Self {
    Self { inner, _message: PhantomData }
  }
}

impl<T: 'static, U: Send + 'static> ActorRefImpl<U> for UpcastRef<T, U> {
  fn tell(&self, message: U) {
    self.inner.tell_any(ErasedMessage::new(message));
  }

  fn envelope(&self, message: U) -> Option<Message> {
    self.inner.envelope_any(ErasedMessage::new(message))
  }

  fn envelope_boxed(&self, message: ErasedMessage) -> Option<Message> {
    self.inner.envelope_any(message)
  }

  fn envelope_any(&self, message: ErasedMessage) -> Option<Message> {
    self.inner.envelope_any(message)
  }

  fn tell_boxed(&self, message: ErasedMessage) {
    self.inner.tell_any(message);
  }

  fn tell_any(&self, message: ErasedMessage) {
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
