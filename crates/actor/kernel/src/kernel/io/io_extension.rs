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

//! The entry to the I/O extensions of an actor system.

use crate::kernel::actor::{
  actor_ref::ActorRef,
  extension::{Extension, ExtensionError, ExtensionId},
  ClassicActorSystemProvider,
};

/// An extension whose users talk to its manager.
///
/// Mirrors `IO.Extension`. The extension starts the manager as an actor below `/system` when it is
/// created, with [`ActorSystem::system_actor_of`](crate::kernel::actor::actor_system::ActorSystem::system_actor_of).
pub trait IoExtension: Extension {
  /// The actor that takes the commands of this extension.
  fn manager_ref(&self) -> ActorRef;
}

/// The manager of the I/O extension `id`. The first request creates the extension.
///
/// Mirrors `IO(key)`.
///
/// # Errors
///
/// Returns why the extension could not be created.
pub fn manager_ref<E>(id: &E, system: &mut dyn ClassicActorSystemProvider) -> Result<ActorRef, ExtensionError>
where
  E: ExtensionId,
  E::Ext: IoExtension,
{
  id.get(system).map(|extension| extension.manager_ref())
}
