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

//! The common entry to the classic actor system behind a classic or a typed
//! actor system.

use crate::kernel::actor::actor_system::ActorSystem;

/// Gives access to the classic actor system behind a classic or a typed
/// actor system, so that a library such as streams takes either kind.
///
/// Mirrors `org.apache.pekko.actor.ClassicActorSystemProvider`, which the
/// classic `ActorSystem` and the typed `ActorSystem` implement. Pekko marks
/// it `@DoNotInherit`: only the actor systems are meant to implement it.
///
/// Pekko's `classicSystem` never answers `null`, so both methods return a
/// reference rather than an `Option`. The port adds
/// [`classic_system_mut`](Self::classic_system_mut) because registering an
/// extension and starting an actor below `/system` take the classic system
/// as `&mut`, where Pekko shares one mutable object.
pub trait ClassicActorSystemProvider {
  /// Returns the classic actor system behind this one.
  ///
  /// Mirrors `classicSystem`: the classic system answers itself, and the
  /// typed system answers the classic system it was created around.
  fn classic_system(&self) -> &ActorSystem;

  /// Returns the classic actor system behind this one, for the operations
  /// that change it.
  ///
  /// The same system [`classic_system`](Self::classic_system) returns.
  fn classic_system_mut(&mut self) -> &mut ActorSystem;
}

impl ClassicActorSystemProvider for ActorSystem {
  fn classic_system(&self) -> &ActorSystem {
    self
  }

  fn classic_system_mut(&mut self) -> &mut ActorSystem {
    self
  }
}
