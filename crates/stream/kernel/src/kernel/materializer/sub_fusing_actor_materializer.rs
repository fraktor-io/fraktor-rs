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

//! Sub-fusing materializer fusing nested graphs into an existing
//! [`ActorGraphInterpreter`](crate::kernel::fusing::ActorGraphInterpreter)
//! (`SubFusingActorMaterializerImpl`, `ActorMaterializerImpl.scala:102-171`,
//! `PhasedFusingActorMaterializer.scala:855-859`).

use alloc::boxed::Box;
use core::fmt;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

use super::StreamMaterializer;
use crate::{
  async_time::StageTimerRegistry,
  kernel::{
    attributes::Attributes,
    error::StreamError,
    fusing::GraphInterpreterShell,
    graph_ops::ClosedGraph,
    interpreter::GraphInterpreter,
    stage_actor::StreamSupervisor,
    sync::{Arc, LockCell},
  },
};

pub(crate) type RegisterShellFn = Arc<dyn Fn(GraphInterpreterShell) -> ActorRef + Send + Sync>;

/// Materializer exposed inside a running [`GraphInterpreter`] so substreams (such as
/// `FlatMapPrefixStage` or `FlattenStage`) fuse their default island into the enclosing
/// [`ActorGraphInterpreter`](crate::kernel::fusing::ActorGraphInterpreter) rather than spawning
/// a new actor, while preserving explicit `.async` child islands
/// (`ActorMaterializerImpl.scala:102-171`).
#[derive(Clone)]
pub struct SubFusingActorMaterializer {
  delegate: StreamMaterializer,
  host_actor: Arc<LockCell<Option<ActorRef>>>,
  register_shell: RegisterShellFn,
}

impl fmt::Debug for SubFusingActorMaterializer {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SubFusingActorMaterializer").finish_non_exhaustive()
  }
}

impl SubFusingActorMaterializer {
  /// Creates a sub-fusing materializer backed by `delegate` and `register_shell`.
  pub(crate) fn new(
    delegate: StreamMaterializer,
    host_actor: Arc<LockCell<Option<ActorRef>>>,
    register_shell: impl Fn(GraphInterpreterShell) -> ActorRef + Send + Sync + 'static,
  ) -> Self {
    let boxed: Box<dyn Fn(GraphInterpreterShell) -> ActorRef + Send + Sync> = Box::new(register_shell);
    Self { delegate, host_actor, register_shell: Arc::from(boxed) }
  }

  /// Materializes `graph`, fusing its root island into the enclosing
  /// [`ActorGraphInterpreter`](crate::kernel::fusing::ActorGraphInterpreter) via `registerShell`
  /// while spawning any explicit `.async` child islands on the delegate materializer
  /// (`ActorMaterializerImpl.scala:117-136`, `PhasedFusingActorMaterializer.scala:855-859`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if the delegate materializer is shut down, has no supervisor, or
  /// fails to materialize any stage or spawn an async child island.
  pub fn materialize_graph<M: Send + 'static>(&self, graph: &ClosedGraph<M>) -> Result<M, StreamError> {
    self.delegate.materialize_graph_subfused(graph, &self.register_shell)
  }

  /// Registers a pre-built [`GraphInterpreter`] directly into the enclosing
  /// [`ActorGraphInterpreter`](crate::kernel::fusing::ActorGraphInterpreter) as a subfused shell
  /// (`PhasedFusingActorMaterializer.scala:855-859`).
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if the delegate materializer is shut down or rejects the interpreter.
  pub fn materialize_interpreter(
    &self,
    interpreter: GraphInterpreter,
    timers: Option<StageTimerRegistry>,
  ) -> Result<ActorRef, StreamError> {
    self.delegate.materialize_interpreter_subfused(
      interpreter,
      timers,
      self.delegate.default_attributes(),
      &self.register_shell,
    )
  }

  /// Returns a derived sub-fusing materializer with `name` as its flow name prefix
  /// (`ActorMaterializerImpl.scala:154-155`).
  #[must_use]
  pub fn with_name_prefix(&self, name: &str) -> Self {
    Self {
      delegate: self.delegate.with_name_prefix(name),
      host_actor: self.host_actor.clone(),
      register_shell: self.register_shell.clone(),
    }
  }

  /// Returns a derived sub-fusing materializer overriding default attributes with `attributes`.
  #[must_use]
  pub fn with_attributes(&self, attributes: Attributes) -> Self {
    Self {
      delegate: self.delegate.with_attributes(attributes),
      host_actor: self.host_actor.clone(),
      register_shell: self.register_shell.clone(),
    }
  }

  /// Returns the hosting [`ActorGraphInterpreter`](crate::kernel::fusing::ActorGraphInterpreter)
  /// actor reference once the island actor has started.
  #[must_use]
  pub fn host_actor(&self) -> Option<ActorRef> {
    self.host_actor.with(|slot| slot.clone())
  }

  /// Returns the materializer that gives an actor to every island of its own.
  pub(crate) const fn delegate(&self) -> &StreamMaterializer {
    &self.delegate
  }

  /// Returns the underlying [`StreamSupervisor`], if any.
  #[must_use]
  pub fn supervisor(&self) -> Option<&StreamSupervisor> {
    self.delegate.supervisor()
  }

  /// Returns the effective default [`Attributes`].
  #[must_use]
  pub const fn default_attributes(&self) -> &Attributes {
    self.delegate.default_attributes()
  }

  /// Returns whether the delegate materializer has been shut down.
  #[must_use]
  pub fn is_shutdown(&self) -> bool {
    self.delegate.is_shutdown()
  }

  /// Shuts down the delegate materializer (`ActorMaterializerImpl.scala:157`).
  pub fn shutdown(&self) {
    self.delegate.shutdown();
  }
}
