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

//! Entry point that wires `fraktor-stream` and `fraktor-stream-typed-kernel` together.

use fraktor_actor_kernel::kernel::actor::ClassicActorSystemProvider;
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_stream_kernel::kernel::{error::StreamError, materializer::SystemMaterializerError};
use fraktor_stream_typed_kernel::materializer::TypedMaterializer;
#[cfg(feature = "config")]
use {
  fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup, fraktor_config_kernel::Config,
  fraktor_stream::MaterializerSettingsConfigExt, fraktor_stream_kernel::kernel::materializer::MaterializerSettings,
};

/// Entry point for streams on typed actors: the setup that configures them, and the materializers
/// that run them.
#[derive(Debug, Clone, Copy, Default)]
pub struct StreamTypedBundle;

impl StreamTypedBundle {
  /// Builds the setup of a typed actor system whose streams follow the `pekko.stream.materializer.*`
  /// keys of `config`. A missing key gives the default.
  ///
  /// Start the system with it, after adding the other setups with [`ActorSystemSetup::and`]. Every
  /// materializer of that system reads these settings.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when a key holds a value of the wrong kind, such as a
  /// `stage-errors-default-log-level` that names no log level.
  #[cfg(feature = "config")]
  pub fn actor_system_setup(config: &Config) -> Result<ActorSystemSetup, StreamError> {
    Ok(ActorSystemSetup::empty().with_setup(MaterializerSettings::from_config(config)?))
  }

  /// Creates a materializer that lives as long as `system`
  /// (`Materializer(system)`, `Materializer.scala:259-272`).
  ///
  /// # Errors
  ///
  /// Returns [`SystemMaterializerError`] when `system` refuses it, for example because it has
  /// terminated.
  pub fn system_materializer(
    system: &(impl ClassicActorSystemProvider + ?Sized),
  ) -> Result<TypedMaterializer, SystemMaterializerError> {
    TypedMaterializer::from_system(system)
  }

  /// Creates a materializer that lives as long as the actor of `context`: when the actor stops, its
  /// streams are aborted (`Materializer(context)`, `Materializer.scala:205-215`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when no running actor is behind `context`, as in a `BehaviorTestKit`, or
  /// when the actor cannot spawn the supervisor of its streams.
  pub fn actor_materializer<T: 'static>(context: &mut dyn ActorContext<T>) -> Result<TypedMaterializer, StreamError> {
    TypedMaterializer::from_context(context)
  }
}
