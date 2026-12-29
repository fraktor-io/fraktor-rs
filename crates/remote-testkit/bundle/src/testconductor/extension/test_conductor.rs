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

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId},
};

use super::{TestConductorExt, TestConductorSetup};

/// The id of the test conductor of an actor system (`Extension.scala:33-46`).
///
/// The setup of the actor system has to have a [`TestConductorSetup`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TestConductor;

impl ExtensionId for TestConductor {
  type Ext = TestConductorExt;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    let setup = system.setup().get::<TestConductorSetup>().cloned();
    let setup = setup.ok_or_else(|| {
      ExtensionError::new("ConfigurationException", "the setup of the actor system has no TestConductorSetup")
    })?;
    Ok(TestConductorExt::new(system.downgrade(), setup))
  }
}
