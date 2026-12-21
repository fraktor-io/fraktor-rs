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

//! System-wide materializer extension (`SystemMaterializer.scala`, `Materializer.scala:195-290`).

use alloc::{format, string::ToString, sync::Arc};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::extension::Extension;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_kernel::kernel::actor::ClassicActorSystemProvider;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_stream_kernel::kernel::{attributes::Attributes, materializer::StreamMaterializer};

use super::{
  bound_materializer_actor::BoundMaterializerActor, system_materializer_id::SystemMaterializerId, TypedMaterializer,
};

static ADDITIONAL_MATERIALIZER_COUNTER: AtomicUsize = AtomicUsize::new(1);

/// System extension owning the default system-wide [`StreamMaterializer`] and factory for
/// additional system-level materializers.
///
/// Mirrors `org.apache.pekko.stream.SystemMaterializer` (`Materializer.scala:195-290`).
pub struct SystemMaterializer {
  system: WeakActorSystem,
  default_materializer: TypedMaterializer,
}

impl Extension for SystemMaterializer {}

impl SystemMaterializer {
  /// Returns the [`SystemMaterializer`] extension for `system`, registering it on first access.
  ///
  /// Mirrors `SystemMaterializer(provider: ClassicActorSystemProvider)`
  /// (`Materializer.scala:195-196`).
  ///
  /// # Panics
  ///
  /// Panics if the underlying actor system cannot register the extension (for example, if it has
  /// already terminated).
  #[must_use]
  pub fn get(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Arc<Self> {
    Self::try_get(system).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Fallible variant of [`Self::get`], returning [`ExtensionError`] if registration fails.
  ///
  /// # Errors
  ///
  /// Returns [`ExtensionError`] when the system refuses to register the extension or start its
  /// `/system` lifecycle actor.
  pub fn try_get(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Result<Arc<Self>, ExtensionError> {
    system.classic_system().downgrade().register_typed_extension_with(&SystemMaterializerId, Self::create)
  }

  pub(super) fn create(system: &WeakActorSystem) -> Result<Self, ExtensionError> {
    let materializer = Arc::new(StreamMaterializer::defaults());
    let stopped = Arc::new(AtomicBool::new(false));
    let actor_mat = materializer.clone();
    let actor_stopped = stopped.clone();
    let actor = system
      .system_actor_of(
        Props::new(move || BoundMaterializerActor::new(actor_mat.clone(), actor_stopped.clone())),
        "SystemMaterializer",
      )
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    Ok(Self {
      system: system.clone(),
      default_materializer: TypedMaterializer::from_parts(materializer, stopped, actor.downgrade()),
    })
  }

  /// Returns the default system-wide [`StreamMaterializer`]
  /// (`SystemMaterializer.materializer`, `Materializer.scala:196`).
  #[must_use]
  pub fn materializer(&self) -> &StreamMaterializer {
    self.default_materializer.stream_materializer()
  }

  /// Returns the default system-wide [`TypedMaterializer`] handle.
  #[must_use]
  pub const fn typed_materializer(&self) -> &TypedMaterializer {
    &self.default_materializer
  }

  /// Creates an additional independent system-level materializer with default attributes
  /// (`SystemMaterializer.createAdditionalSystemMaterializer`, `Materializer.scala:260`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] if the actor system refuses the `/system` lifecycle actor.
  pub fn create_additional_system_materializer(&self) -> Result<TypedMaterializer, ActorCreationError> {
    self.create_additional_system_materializer_with_attributes(Attributes::none())
  }

  /// Creates an additional independent system-level materializer overriding defaults with
  /// `default_attributes` (`Materializer.scala:284`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] if the actor system refuses the `/system` lifecycle actor.
  pub fn create_additional_system_materializer_with_attributes(
    &self,
    default_attributes: Attributes,
  ) -> Result<TypedMaterializer, ActorCreationError> {
    let materializer = Arc::new(StreamMaterializer::from_attributes(default_attributes));
    let stopped = Arc::new(AtomicBool::new(false));
    let actor_mat = materializer.clone();
    let actor_stopped = stopped.clone();
    let id = ADDITIONAL_MATERIALIZER_COUNTER.fetch_add(1, Ordering::Relaxed);
    let name = format!("StreamMaterializer-{id}");
    let actor = self.system.system_actor_of(
      Props::new(move || BoundMaterializerActor::new(actor_mat.clone(), actor_stopped.clone())),
      &name,
    )?;
    Ok(TypedMaterializer::from_parts(materializer, stopped, actor.downgrade()))
  }
}
