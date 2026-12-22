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
//! (`Materializer.scala:200-290`).

use alloc::{format, string::ToString, sync::Arc};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use fraktor_actor_kernel::kernel::actor::actor_ref::WeakActorRef;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::IllegalStateException;
use fraktor_actor_kernel::kernel::actor::ClassicActorSystemProvider;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_typed::{adapter::typed::TypedActorContextOps, context::ActorContext};
use fraktor_stream_kernel::kernel::{attributes::Attributes, error::StreamError, materializer::StreamMaterializer};

use super::{bound_materializer_actor::BoundMaterializerActor, SystemMaterializer};

static CONTEXT_MATERIALIZER_COUNTER: AtomicUsize = AtomicUsize::new(1);

/// Handle to a [`StreamMaterializer`] whose lifecycle is bound either to a typed/classic
/// `ActorSystem` or to a specific typed [`ActorContext`].
///
/// Stopping the owning actor (for context-bound instances) or calling [`Self::shutdown`] shuts
/// down the underlying materializer idempotently at most once, aborting all active streams.
/// [`Self::shutdown`] also stops the lifecycle actor, as `PhasedFusingActorMaterializer.shutdown`
/// stops its supervisor.
#[derive(Clone)]
pub struct TypedMaterializer {
  materializer: Arc<StreamMaterializer>,
  stopped: Arc<AtomicBool>,
  lifecycle_actor: WeakActorRef,
}

impl TypedMaterializer {
  pub(super) const fn from_parts(
    materializer: Arc<StreamMaterializer>,
    stopped: Arc<AtomicBool>,
    lifecycle_actor: WeakActorRef,
  ) -> Self {
    Self { materializer, stopped, lifecycle_actor }
  }

  /// Creates an additional system-level materializer for `system`
  /// (`Materializer(system)` / `Materializer.createMaterializer(system)`,
  /// `Materializer.scala:259-272`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] if the actor system refuses the `/system` lifecycle actor, for
  /// example because it has terminated.
  pub fn from_system(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Result<Self, ActorCreationError> {
    system_materializer(system)?.create_additional_system_materializer()
  }

  /// Creates an additional system-level materializer for `system` with `default_attributes`
  /// (`Materializer(system, defaultAttributes)`, `Materializer.scala:283-295`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] if the actor system refuses the `/system` lifecycle actor, for
  /// example because it has terminated.
  pub fn from_system_with_attributes(
    system: &(impl ClassicActorSystemProvider + ?Sized),
    default_attributes: Attributes,
  ) -> Result<Self, ActorCreationError> {
    system_materializer(system)?.create_additional_system_materializer_with_attributes(default_attributes)
  }

  /// Creates a materializer whose lifecycle is tied to the typed actor of `context`
  /// (`Materializer(context)` / `Materializer.createMaterializer(context)`,
  /// `Materializer.scala:205-215`).
  ///
  /// When the owning actor stops, this materializer shuts down and aborts all streams materialized
  /// on it.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if `context` is not backed by a kernel actor (for example, a
  /// synchronous `BehaviorTestKit`) or if the child lifecycle actor cannot be spawned.
  pub fn from_context<T: 'static>(context: &mut dyn ActorContext<T>) -> Result<Self, StreamError> {
    Self::from_context_with_attributes(context, Attributes::none())
  }

  /// Creates an actor-context-bound materializer overriding defaults with `default_attributes`
  /// (`Materializer(context, defaultAttributes)`, `Materializer.scala:228-246`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if `context` is not backed by a kernel actor or if the child
  /// lifecycle actor cannot be spawned.
  pub fn from_context_with_attributes<T: 'static>(
    context: &mut dyn ActorContext<T>,
    default_attributes: Attributes,
  ) -> Result<Self, StreamError> {
    let materializer = Arc::new(StreamMaterializer::from_attributes(default_attributes));
    let stopped = Arc::new(AtomicBool::new(false));
    let actor_mat = materializer.clone();
    let actor_stopped = stopped.clone();
    let id = CONTEXT_MATERIALIZER_COUNTER.fetch_add(1, Ordering::Relaxed);
    let name = format!("StreamMaterializer-{id}");
    let props = Props::new(move || BoundMaterializerActor::new(actor_mat.clone(), actor_stopped.clone()));
    let spawn_result = context.actor_of_named(props, &name).ok_or_else(|| {
      StreamError::from_message("UnsupportedOperationException: typed ActorContext has no classic backing actor")
    })?;
    let child = spawn_result.map_err(StreamError::from_error)?;
    Ok(Self::from_parts(materializer, stopped, child.downgrade()))
  }

  /// Returns a derived materializer overriding default attributes with `attributes` while sharing
  /// this materializer's shutdown lifecycle (`Materializer.withAttributes`).
  #[must_use]
  pub fn with_attributes(&self, attributes: Attributes) -> Self {
    Self::from_parts(
      Arc::new(self.materializer.with_attributes(attributes)),
      self.stopped.clone(),
      self.lifecycle_actor.clone(),
    )
  }

  /// Returns the underlying [`StreamMaterializer`] for running `Source` / `Sink` / `RunnableGraph`.
  #[must_use]
  pub fn stream_materializer(&self) -> &StreamMaterializer {
    &self.materializer
  }

  /// Shuts down this materializer idempotently, aborting all active streams at most once, and
  /// stops its lifecycle actor (`PhasedFusingActorMaterializer.shutdown` sends `PoisonPill` to its
  /// supervisor).
  ///
  /// Re-entrant or repeated calls after the first shutdown are no-ops.
  pub fn shutdown(&self) {
    if !self.stopped.swap(true, Ordering::AcqRel) {
      if let Some(lifecycle_actor) = self.lifecycle_actor.upgrade() {
        lifecycle_actor.tell(PoisonPill, lifecycle_actor.no_sender());
      }
      self.materializer.shutdown();
    }
  }

  /// Returns `true` once this materializer has been shut down (explicitly or because its owning
  /// actor / system stopped).
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.stopped.load(Ordering::Acquire) || self.materializer.is_shutdown()
  }

  /// Returns the number of currently active stream boundaries retained by this materializer.
  #[must_use]
  pub fn retained_count(&self) -> usize {
    self.materializer.retained_count()
  }
}

/// Looks up the [`SystemMaterializer`] extension, refusing a terminated system with an error as
/// `systemActorOf` throws `IllegalStateException`.
fn system_materializer(
  system: &(impl ClassicActorSystemProvider + ?Sized),
) -> Result<Arc<SystemMaterializer>, ActorCreationError> {
  SystemMaterializer::try_get(system).map_err(|error| IllegalStateException::new(error.message().to_string()).into())
}
