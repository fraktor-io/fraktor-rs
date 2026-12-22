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

//! The operation a classic actor reference gains from the adapter.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;

use crate::{actor_ref::ActorRef, internal::adapter::classic::ClassicMessageRef};

/// Adapts a classic reference to a typed one.
///
/// Mirrors `ClassicActorRefOps` and the implicit `actorRefAdapter`
/// conversion of Pekko's adapter package (`package.scala:157-174`), which
/// both build an `ActorRefAdapter`.
pub trait ClassicActorRefOps {
  /// Returns the typed reference to the same actor, which sends each
  /// message as it is, without a sender.
  ///
  /// Mirrors `ClassicActorRefOps.toTyped[T]`. A classic actor reads the
  /// message by its type. Any typed actor reads a uniquely owned raw message
  /// of its own type `T` (without requiring `T: Clone`), and an actor started
  /// through [`PropsAdapter`](crate::adapter::PropsAdapter) can also clone a shared
  /// message; a message of another type fails the typed actor, as a Pekko
  /// behavior fails on a message of another class. The kernel carries a
  /// message across threads and shares it among its readers, so `T` must be
  /// `Send + Sync`.
  fn to_typed<T: Send + Sync + 'static>(&self) -> ActorRef<T>;
}

impl ClassicActorRefOps for ClassicActorRef {
  fn to_typed<T: Send + Sync + 'static>(&self) -> ActorRef<T> {
    ActorRef::new(Arc::new(ClassicMessageRef::new(self.clone())))
  }
}
