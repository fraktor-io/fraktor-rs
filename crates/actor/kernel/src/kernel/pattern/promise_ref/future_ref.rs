// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A future with the address of the actor that completes it.

use super::{PromiseFuture, PromiseRef, PromiseRefError};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::timing::timeout::Timeout;

/// A [`PromiseFuture`] and the address of an actor that completes it in the end.
///
/// Mirrors `FutureRef[T]` (`PromiseRef.scala:26-37`).
pub struct FutureRef<T> {
  actor_ref: ActorRef,
  future: PromiseFuture<T>,
}

impl FutureRef<Message> {
  /// Makes a future and a temporary address, which completes it with the first message it
  /// gets. See [`PromiseRef::new`].
  ///
  /// Mirrors `FutureRef(system, timeout)` (`PromiseRef.scala:131-133`).
  ///
  /// # Errors
  ///
  /// Returns the error of [`PromiseRef::new`].
  pub fn new(system: &ActorSystem, timeout: Timeout) -> Result<Self, PromiseRefError> {
    PromiseRef::new(system, timeout).map(|promise_ref| promise_ref.to_future_ref())
  }
}

impl<T> FutureRef<T> {
  /// Mirrors `FutureRef.wrap`, which is `private[pekko]` as well (`PromiseRef.scala:115-117`).
  pub(super) fn wrap(actor_ref: ActorRef, future: PromiseFuture<T>) -> Self {
    Self { actor_ref, future }
  }

  /// Returns the address, `ref` of Pekko.
  pub fn actor_ref(&self) -> &ActorRef {
    &self.actor_ref
  }

  /// Returns the future.
  pub fn future(&self) -> PromiseFuture<T> {
    self.future.clone()
  }
}

impl<T> Clone for FutureRef<T> {
  fn clone(&self) -> Self {
    Self::wrap(self.actor_ref.clone(), self.future())
  }
}
