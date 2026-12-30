// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Serialization and deserialization of typed [`ActorRef`] handles.

use alloc::{string::String, sync::Arc};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef as ClassicActorRef, actor_system::WeakActorSystem, address::AddressDisplay, extension::Extension,
  ClassicActorSystemProvider,
};

use crate::{
  actor_ref::{resolver_id::ActorRefResolverId, ActorRef},
  internal::adapter::classic::ClassicRef,
};

/// System extension for serializing and deserializing typed [`ActorRef`] values.
///
/// Mirrors `org.apache.pekko.actor.typed.ActorRefResolver`
/// (`ActorRefResolver.scala:20-93`).
pub struct ActorRefResolver {
  system: WeakActorSystem,
}

impl Extension for ActorRefResolver {}

impl ActorRefResolver {
  /// Returns the [`ActorRefResolver`] extension for `system`.
  ///
  /// Mirrors `ActorRefResolver.get(system)` (`ActorRefResolver.scala:21`).
  ///
  /// # Panics
  ///
  /// Panics when the extension cannot be registered on `system`.
  pub fn get(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Arc<Self> {
    Self::for_system(&system.classic_system().downgrade())
  }

  pub(crate) fn for_system(system: &WeakActorSystem) -> Arc<Self> {
    system
      .register_typed_extension_with(&ActorRefResolverId, |s| Ok(Self::create(s)))
      .unwrap_or_else(|error| panic!("{error}"))
  }

  pub(super) fn create(system: &WeakActorSystem) -> Self {
    Self { system: system.clone() }
  }

  /// Produces the full serialization string for `reference`, including its uid
  /// fragment when non-zero, replacing the root address with the default address
  /// of this system's provider unless the path already carries a host.
  ///
  /// Mirrors `ActorRefResolver.toSerializationFormat`
  /// (`ActorRefResolver.scala:61-84`).
  ///
  /// # Panics
  ///
  /// Panics when `reference` is backed by an actor cell belonging to a
  /// different actor system, matching Pekko's `IllegalArgumentException`.
  #[must_use]
  pub fn to_serialization_format<T>(&self, reference: &ActorRef<T>) -> String {
    let address = self.system.default_address();
    let origin = reference.classic_ref().and_then(|classic| self.system.foreign_cell_origin_address(&classic));
    if let Some(origin) = origin {
      panic!(
        "ActorRefResolver for ActorSystem [{}] shouldn't be used for serialization of ActorRef that originates from another ActorSystem [{}]. Use the ActorRefResolver for that system instead.",
        AddressDisplay::new(&address),
        AddressDisplay::new(&origin),
      );
    }
    reference.path().with_uid(reference.uid()).to_serialization_format_with_address(&address)
  }

  /// Resolves a serialized actor reference string produced by
  /// [`to_serialization_format`](Self::to_serialization_format) back to a typed
  /// [`ActorRef`].
  ///
  /// Mirrors `ActorRefResolver.resolveActorRef`
  /// (`ActorRefResolver.scala:86-92`): the
  /// [`ActorRefProvider`](fraktor_actor_kernel::kernel::actor::actor_ref_provider::ActorRefProvider)
  /// of this system resolves the text, and its ignore reference becomes
  /// [`ActorRef::ignore`].
  #[must_use]
  pub fn resolve_actor_ref<T: Send + 'static>(&self, serialized_actor_ref: &str) -> ActorRef<T> {
    let resolved = self.system.resolve_actor_ref_str(serialized_actor_ref);
    if resolved == ClassicActorRef::ignore() {
      return ActorRef::ignore();
    }
    ActorRef::new(Arc::new(ClassicRef::new(resolved)))
  }
}
