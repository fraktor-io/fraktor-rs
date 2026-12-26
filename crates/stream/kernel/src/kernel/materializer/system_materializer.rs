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

use alloc::{
  format,
  string::{String, ToString},
};
use core::{any::Any, time::Duration};

use fraktor_actor_kernel::{
  kernel::{
    actor::{
      actor_ref::ActorRef,
      actor_system::WeakActorSystem,
      deploy::{Deploy, Scope},
      error::{ActorCreationError, IllegalStateException},
      extension::{Extension, ExtensionError},
      ClassicActorSystemProvider, Props,
    },
    dispatch::INTERNAL_DISPATCHER_ID,
    message::Message,
    sync::Arc,
    timing::timeout::Timeout,
  },
  library_extension,
};

use super::{
  MaterializerGuardian, MaterializerPromise, MaterializerSettings, MaterializerStarted, StartMaterializer,
  StartMaterializerWithAttributes, StreamMaterializer, SystemMaterializerId,
};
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
///
/// Where threads of its own run the system's internal dispatcher, the guardian starts every
/// supervisor and the caller blocks until it has. On `no_std` and in a system that its caller drives
/// by hand nobody would run the guardian meanwhile, so the caller attaches the supervisor to the
/// guardian and does not wait (#3022,
/// `docs/pekko-differences/2787-materializer-guardian-nonblocking-attach.yaml`).
///
/// A Tokio `spawn_system` without `DispatcherPrerequisites` does the same for now. That is not approved
/// as a lasting difference (#3032,
/// `docs/pekko-differences/3032-tokio-spawn-system-materializer-attach.yaml`).
pub struct SystemMaterializer {
  system: WeakActorSystem,
  guardian: ActorRef,
  creation_timeout: Duration,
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

  fn guardian_props(default_attributes: Attributes, system_materializer: Option<Arc<MaterializerPromise>>) -> Props {
    let local_deploy = Deploy { scope: Scope::Local.into(), ..Deploy::default() };
    Props::new(move || MaterializerGuardian::new(default_attributes.clone(), system_materializer.clone()))
      .with_dispatcher(INTERNAL_DISPATCHER_ID)
      .with_deploy(&local_deploy)
  }

  fn create_with_attributes(system: &WeakActorSystem, default_attributes: Attributes) -> Result<Self, ExtensionError> {
    let creation_timeout = Self::configured_creation_timeout(system);
    let promise = Self::promise_of_guardian(system);
    let guardian = system
      .system_actor_of(Self::guardian_props(default_attributes.clone(), promise.clone()), "Materializers")
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    let started = match promise {
      | Some(promise) => Self::await_materializer(&promise, creation_timeout),
      | None => Self::attach_materializer(system, &guardian, default_attributes),
    };
    match started {
      | Ok(default_materializer) => {
        Ok(Self { system: system.clone(), guardian, creation_timeout, default_materializer })
      },
      | Err(error) => {
        system.stop(&guardian);
        Err(ExtensionError::new("ActorCreationError", error.to_string()))
      },
    }
  }

  /// Reads `pekko.stream.materializer.creation-timeout` from the setup of `system`
  /// (`SystemMaterializer.scala:61-62`).
  fn configured_creation_timeout(system: &WeakActorSystem) -> Duration {
    let settings = system.read_setup(|setup| setup.get::<MaterializerSettings>().copied()).flatten();
    settings.unwrap_or_default().creation_timeout()
  }

  fn await_materializer(
    promise: &MaterializerPromise,
    creation_timeout: Duration,
  ) -> Result<StreamMaterializer, ActorCreationError> {
    promise
      .await_started(creation_timeout)
      .unwrap_or_else(|| Err(not_created(format!("/system/Materializers did not answer within {creation_timeout:?}"))))
  }

  /// Returns the promise that the guardian of `system` completes, or `None` when nobody but the
  /// caller could run the guardian.
  fn promise_of_guardian(system: &WeakActorSystem) -> Option<Arc<MaterializerPromise>> {
    system.dispatcher_has_executor(INTERNAL_DISPATCHER_ID).then(MaterializerPromise::new).flatten()
  }

  fn attach_materializer(
    system: &WeakActorSystem,
    guardian: &ActorRef,
    attributes: Attributes,
  ) -> Result<StreamMaterializer, ActorCreationError> {
    let supervisor = StreamSupervisor::start_under_guardian(system, guardian, &attributes)?;
    Ok(StreamMaterializer::from_attributes(attributes).with_supervisor(&supervisor))
  }

  /// Asks the guardian `question` and blocks for its answer (`SystemMaterializer.scala:77-91`).
  fn ask_guardian<Q: Any + Send + Sync>(
    &self,
    question: Q,
    promise: &Arc<MaterializerPromise>,
  ) -> Result<StreamMaterializer, ActorCreationError> {
    let answered = Arc::clone(promise);
    self.guardian.ask_with_timeout(question, Timeout::new(self.creation_timeout)).into_on_complete(move |answer| {
      answered.complete(match answer.map(Message::try_into_inner::<MaterializerStarted>) {
        | Ok(Ok(MaterializerStarted(started))) => started,
        | Ok(Err(other)) => Err(not_created(format!("unexpected answer {}", other.payload_type_name()))),
        | Err(error) => Err(not_created(error.to_string())),
      });
    });
    Self::await_materializer(promise, self.creation_timeout)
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
  /// Returns [`ActorCreationError`] when `/system/Materializers` refuses the child supervisor or
  /// does not answer within [`MaterializerSettings::creation_timeout`], for example after system
  /// termination.
  pub fn create_additional_system_materializer(&self) -> Result<StreamMaterializer, ActorCreationError> {
    match Self::promise_of_guardian(&self.system) {
      | Some(promise) => self.ask_guardian(StartMaterializer, &promise),
      | None => Self::attach_materializer(&self.system, &self.guardian, Attributes::defaults()),
    }
  }

  /// Creates an additional independent system-level [`StreamMaterializer`] parented under
  /// `/system/Materializers`, overriding defaults with `default_attributes`
  /// (`SystemMaterializer.scala:86-90`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when `/system/Materializers` refuses the child supervisor,
  /// rejects its dispatcher or mailbox configuration, or does not answer within
  /// [`MaterializerSettings::creation_timeout`].
  pub fn create_additional_system_materializer_with_attributes(
    &self,
    default_attributes: Attributes,
  ) -> Result<StreamMaterializer, ActorCreationError> {
    match Self::promise_of_guardian(&self.system) {
      | Some(promise) => {
        self.ask_guardian(StartMaterializerWithAttributes { attributes: default_attributes }, &promise)
      },
      | None => {
        Self::attach_materializer(&self.system, &self.guardian, Attributes::defaults().and(&default_attributes))
      },
    }
  }
}

fn not_created(reason: String) -> ActorCreationError {
  IllegalStateException::new(format!("no system materializer was created: {reason}")).into()
}
