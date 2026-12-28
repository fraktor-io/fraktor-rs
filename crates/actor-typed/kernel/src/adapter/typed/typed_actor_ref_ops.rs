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

//! The operation a typed actor reference gains from the adapter.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;

use crate::actor_ref::ActorRef;

/// Converts a typed reference to a classic one.
///
/// Mirrors `TypedActorRefOps` of Pekko's adapter package
/// (`package.scala:149-152`).
pub trait TypedActorRefOps {
  /// Returns the kernel's reference to the actor, or `None` when no kernel
  /// actor is behind this reference, as with a reference of the test kit.
  ///
  /// Mirrors `TypedActorRefOps.toClassic`, which throws
  /// `UnsupportedOperationException` where this answers `None`. A classic
  /// actor sends through it a message the typed actor reads when the adapter
  /// started the typed actor (see [`ClassicActorRefOps::to_typed`](crate::adapter::classic::ClassicActorRefOps::to_typed)).
  fn to_classic(&self) -> Option<ClassicActorRef>;
}

impl<T> TypedActorRefOps for ActorRef<T> {
  fn to_classic(&self) -> Option<ClassicActorRef> {
    self.classic_ref()
  }
}
