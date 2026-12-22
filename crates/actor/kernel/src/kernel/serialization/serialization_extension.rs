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

//! The actor system extension id for serialization.

use crate::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId},
};

use super::{serialization_builder::SerializationBuilder, Serialization};

/// The key for a system's startup-created serialization extension.
pub struct SerializationExtension;

impl ExtensionId for SerializationExtension {
  type Ext = Serialization;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Serialization, ExtensionError> {
    SerializationBuilder::build(system)
  }

  fn fail_on_creation_access(&self) -> Option<ExtensionError> {
    Some(ExtensionError::new(
      "IllegalStateException",
      "A serializer must not access the SerializationExtension from its constructor. Use lazy init.",
    ))
  }
}
