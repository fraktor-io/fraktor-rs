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

//! Extension identity for [`SystemMaterializer`](super::SystemMaterializer)
//! (`SystemMaterializer.scala:40-48`).

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId},
};

use super::SystemMaterializer;

/// Lookup identity for the [`SystemMaterializer`] extension
/// (`SystemMaterializer.lookup`, `SystemMaterializer.scala:44`).
pub struct SystemMaterializerId;

impl ExtensionId for SystemMaterializerId {
  type Ext = SystemMaterializer;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    SystemMaterializer::create(&system.downgrade())
  }
}
