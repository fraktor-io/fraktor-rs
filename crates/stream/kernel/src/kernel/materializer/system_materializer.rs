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

//! System-wide materializer extension (`SystemMaterializer.scala:40-115`, `reference.conf:8`).

use alloc::string::ToString;

use fraktor_actor_kernel::{
  kernel::{
    actor::{
      actor_ref::ActorRef,
      actor_system::WeakActorSystem,
      deploy::{Deploy, Scope},
      error::ActorCreationError,
      extension::{Extension, ExtensionError},
      ClassicActorSystemProvider, Props,
    },
    dispatch::INTERNAL_DISPATCHER_ID,
    sync::Arc,
  },
  library_extension,
};

use super::{MaterializerGuardian, StreamMaterializer, SystemMaterializerId};
use crate::kernel::{attributes::Attributes, stage_actor::StreamSupervisor};

#[cfg(test)]
#[path = "system_materializer_test.rs"]
mod tests;

library_extension!(pub SYSTEM_MATERIALIZER => SystemMaterializerId);

/// System extension owning `/system/Materializers` (`MaterializerGuardian`), the default
/// system-wide [`StreamMaterializer`], and factory methods for additional system-level
/// materializers (`SystemMaterializer.scala:40-115`).
///
/// Registered eagerly via `library_extension!` (`reference.conf:8`,
/// `SystemMaterializerSpec.scala:50-53`).
pub struct SystemMaterializer {
  system: WeakActorSystem,
  guardian: ActorRef,
  default_materializer: StreamMaterializer,
}

impl Extension for SystemMaterializer {}

impl SystemMaterializer {
  /// Returns the [`SystemMaterializer`] extension for `system`, registering it on first access
  /// (`SystemMaterializer.scala:41-42`).
  ///
  /// # Panics
  ///
  /// Panics if the underlying actor system cannot register the extension (for example, once it
  /// has terminated).
  #[must_use]
  pub fn get(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Arc<Self> {
    Self::try_get(system).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Fallible variant of [`Self::get`], returning [`ExtensionError`] if registration fails.
  ///
  /// # Errors
  ///
  /// Returns [`ExtensionError`] when the system refuses to register the extension or start
  /// `/system/Materializers`.
  pub fn try_get(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Result<Arc<Self>, ExtensionError> {
    system.classic_system().downgrade().register_extension_with(&SystemMaterializerId, Self::create)
  }

  pub(super) fn create(system: &WeakActorSystem) -> Result<Self, ExtensionError> {
    Self::create_with_attributes(system, Attributes::defaults())
  }

  fn guardian_props() -> Props {
    let local_deploy = Deploy { scope: Scope::Local.into(), ..Deploy::default() };
    Props::new(MaterializerGuardian::new).with_dispatcher(INTERNAL_DISPATCHER_ID).with_deploy(&local_deploy)
  }

  fn create_with_attributes(system: &WeakActorSystem, default_attributes: Attributes) -> Result<Self, ExtensionError> {
    let guardian = system
      .system_actor_of(Self::guardian_props(), "Materializers")
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    let supervisor = match StreamSupervisor::start_under_guardian(system, &guardian, &default_attributes) {
      | Ok(supervisor) => supervisor,
      | Err(error) => {
        system.stop(&guardian);
        return Err(ExtensionError::new("ActorCreationError", error.to_string()));
      },
    };
    let default_materializer = StreamMaterializer::from_attributes(default_attributes).with_supervisor(&supervisor);
    Ok(Self { system: system.clone(), guardian, default_materializer })
  }

  /// Returns the default system-wide [`StreamMaterializer`]
  /// (`SystemMaterializer.materializer`, `SystemMaterializer.scala:104`).
  #[must_use]
  pub const fn materializer(&self) -> &StreamMaterializer {
    &self.default_materializer
  }

  /// Creates an additional independent system-level [`StreamMaterializer`] parented under
  /// `/system/Materializers` with default attributes
  /// (`SystemMaterializer.scala:77-81`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when `/system/Materializers` refuses the child supervisor,
  /// for example after system termination.
  pub fn create_additional_system_materializer(&self) -> Result<StreamMaterializer, ActorCreationError> {
    self.create_additional_system_materializer_with_attributes(Attributes::none())
  }

  /// Creates an additional independent system-level [`StreamMaterializer`] parented under
  /// `/system/Materializers`, overriding defaults with `default_attributes`
  /// (`SystemMaterializer.scala:86-90`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when `/system/Materializers` refuses the child supervisor or
  /// rejects its dispatcher or mailbox configuration.
  pub fn create_additional_system_materializer_with_attributes(
    &self,
    default_attributes: Attributes,
  ) -> Result<StreamMaterializer, ActorCreationError> {
    let merged = Attributes::defaults().and(&default_attributes);
    let supervisor = StreamSupervisor::start_under_guardian(&self.system, &self.guardian, &merged)?;
    Ok(StreamMaterializer::from_attributes(merged).with_supervisor(&supervisor))
  }
}
