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

//! Typed `Materializer` factories bound to a typed `ActorSystem` or `ActorContext`
//! (`Materializer.scala:200-295`).

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::ClassicActorSystemProvider;
use fraktor_actor_typed_kernel::{adapter::typed::TypedActorContextOps, context::ActorContext};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  materializer::{StreamMaterializer, SystemMaterializer, SystemMaterializerError},
};

/// Handle to a [`StreamMaterializer`] whose lifecycle is bound either to a typed/classic
/// `ActorSystem` (under `/system/Materializers/StreamSupervisor-*`) or to a specific typed
/// [`ActorContext`] (under `<actor_path>/StreamSupervisor-*`).
///
/// Stopping the owning actor (for context-bound instances) or calling [`Self::shutdown`] shuts
/// down the underlying materializer and its `StreamSupervisor` idempotently at most once, aborting
/// all active streams (`PhasedFusingActorMaterializer.scala:111-133,447-450`).
#[derive(Clone)]
pub struct TypedMaterializer {
  materializer: Arc<StreamMaterializer>,
}

impl TypedMaterializer {
  fn from_stream_materializer(materializer: StreamMaterializer) -> Self {
    Self { materializer: Arc::new(materializer) }
  }

  /// Creates an additional system-level materializer for `system`
  /// (`Materializer(system)` / `Materializer.createMaterializer(system)`,
  /// `Materializer.scala:259-272`).
  ///
  /// # Errors
  ///
  /// Returns [`SystemMaterializerError`] if the actor system refuses the `/system/Materializers` child
  /// supervisor, for example because it has terminated.
  pub fn from_system(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Result<Self, SystemMaterializerError> {
    system_materializer(system)?.create_additional_system_materializer().map(Self::from_stream_materializer)
  }

  /// Creates an additional system-level materializer for `system` with `default_attributes`
  /// (`Materializer(system, defaultAttributes)`, `Materializer.scala:283-295`).
  ///
  /// # Errors
  ///
  /// Returns [`SystemMaterializerError`] if the actor system refuses the `/system/Materializers` child
  /// supervisor, for example because it has terminated. A dispatcher in `default_attributes` that is not
  /// registered ends every system materializer, see
  /// [`SystemMaterializer::create_additional_system_materializer_with_attributes`].
  pub fn from_system_with_attributes(
    system: &(impl ClassicActorSystemProvider + ?Sized),
    default_attributes: Attributes,
  ) -> Result<Self, SystemMaterializerError> {
    system_materializer(system)?
      .create_additional_system_materializer_with_attributes(default_attributes)
      .map(Self::from_stream_materializer)
  }

  /// Creates a materializer whose lifecycle is tied to the typed actor of `context`
  /// (`Materializer(context)` / `Materializer.createMaterializer(context)`,
  /// `Materializer.scala:205-215`).
  ///
  /// When the owning actor stops, its child `StreamSupervisor` stops, shutting down this
  /// materializer and aborting all streams materialized on it.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if `context` is not backed by a kernel actor (for example, a
  /// synchronous `BehaviorTestKit`) or if the child `StreamSupervisor` cannot be spawned.
  pub fn from_context<T: 'static>(context: &mut dyn ActorContext<T>) -> Result<Self, StreamError> {
    Self::from_context_with_attributes(context, Attributes::none())
  }

  /// Creates an actor-context-bound materializer overriding defaults with `default_attributes`
  /// (`Materializer(context, defaultAttributes)`, `Materializer.scala:228-246`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if `context` is not backed by a kernel actor or if the child
  /// `StreamSupervisor` cannot be spawned.
  pub fn from_context_with_attributes<T: 'static>(
    context: &mut dyn ActorContext<T>,
    default_attributes: Attributes,
  ) -> Result<Self, StreamError> {
    let spawn_result = context
      .to_classic(|classic_ctx| StreamMaterializer::from_context_with_attributes(classic_ctx, default_attributes))
      .ok_or_else(|| {
        StreamError::from_message("UnsupportedOperationException: typed ActorContext has no classic backing actor")
      })?;
    let materializer = spawn_result.map_err(StreamError::from_error)?;
    Ok(Self::from_stream_materializer(materializer))
  }

  /// Returns a derived materializer overriding default attributes with `attributes` while sharing
  /// this materializer's shutdown lifecycle (`Materializer.withAttributes`).
  #[must_use]
  pub fn with_attributes(&self, attributes: Attributes) -> Self {
    Self::from_stream_materializer(self.materializer.with_attributes(attributes))
  }

  /// Returns the underlying [`StreamMaterializer`] for running `Source` / `Sink` / `RunnableGraph`
  /// and `ClosedGraph`.
  #[must_use]
  pub fn stream_materializer(&self) -> &StreamMaterializer {
    &self.materializer
  }

  /// Shuts down this materializer idempotently, stopping its `StreamSupervisor` via `PoisonPill`
  /// and aborting all active streams at most once (`PhasedFusingActorMaterializer.scala:447-448`).
  ///
  /// Re-entrant or repeated calls after the first shutdown are no-ops.
  pub fn shutdown(&self) {
    self.materializer.shutdown();
  }

  /// Returns `true` once this materializer has been shut down (explicitly or because its owning
  /// actor / system stopped).
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.materializer.is_shutdown()
  }

  /// Returns the number of currently active stream boundaries retained by this materializer.
  #[must_use]
  pub fn retained_count(&self) -> usize {
    self.materializer.retained_count()
  }
}

/// Looks up the [`SystemMaterializer`] extension, refusing a terminated system with an error as
/// `systemActorOf` does (`actor/dungeon/Children.scala:313-314`).
fn system_materializer(
  system: &(impl ClassicActorSystemProvider + ?Sized),
) -> Result<Arc<SystemMaterializer>, SystemMaterializerError> {
  SystemMaterializer::try_get(system).map_err(SystemMaterializerError::from)
}
