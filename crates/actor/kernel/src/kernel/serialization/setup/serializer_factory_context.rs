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

//! The actor system and type registry available during construction.

use crate::kernel::actor::actor_system::ActorSystem;

use super::super::{SerializableTypes, SerializationSettings, SerializerId};

/// The resources a factory can use while constructing a serializer.
pub struct SerializerFactoryContext<'a> {
  pub(in super::super) system: &'a mut ActorSystem,
  pub(in super::super) types: &'a mut SerializableTypes,
  pub(in super::super) settings: &'a SerializationSettings,
}

impl SerializerFactoryContext<'_> {
  /// Borrows the starting actor system.
  pub fn system(&mut self) -> &mut ActorSystem {
    self.system
  }

  /// Returns the wire identifier configured under `key` in
  /// `serialization-identifiers`, as Pekko's `BaseSerializer` reads its own.
  pub fn identifier_from_config(&self, key: &str) -> Option<SerializerId> {
    self.settings.identifier(key)
  }

  /// Returns the serializer alias configured for `type_name` in `serialization-bindings`. The alias
  /// `"none"` says that the binding is removed.
  ///
  /// A setting replaces a binding that comes from the `reference.conf` of a module. A factory that
  /// binds its own defaults directly must therefore leave out the types that have a setting.
  pub fn binding_from_config(&self, type_name: &str) -> Option<&str> {
    self.settings.binding(type_name)
  }

  /// Borrows the type registry so a factory can declare its message types.
  pub fn types(&mut self) -> &mut SerializableTypes {
    self.types
  }
}
