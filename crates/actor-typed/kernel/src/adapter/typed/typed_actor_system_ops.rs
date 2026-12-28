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

//! The operation a typed actor system gains from the adapter.

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem as ClassicActorSystem;

use crate::actor_system::ActorSystem;

/// Converts a typed actor system to the classic one it runs on.
///
/// Mirrors `TypedActorSystemOps` of Pekko's adapter package
/// (`package.scala:87-99`). Pekko's `internalSystemActorOf` is internal and
/// is reached through [`ActorSystem::system_actor_of`].
pub trait TypedActorSystemOps {
  /// Returns the classic system behind this one.
  ///
  /// Mirrors `TypedActorSystemOps.toClassic`, which is
  /// `ActorSystemAdapter.classicSystem`.
  fn to_classic(&self) -> &ClassicActorSystem;
}

impl<T: Send + 'static> TypedActorSystemOps for ActorSystem<T> {
  fn to_classic(&self) -> &ClassicActorSystem {
    self.classic()
  }
}
