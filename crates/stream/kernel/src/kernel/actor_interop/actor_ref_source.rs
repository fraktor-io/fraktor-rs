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

//! `Source.actorRef` (`ActorRefSource.scala:34-203`).

use alloc::{boxed::Box, string::String, vec};
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};

use super::{CompletionMatcher, FailureMatcher, SourceCore};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{OverflowStrategy, SharedCore, SourceStage},
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::{ActorRefName, StreamSupervisor},
};

/// A reusable source whose materialized value is a fresh `ActorRef` per materialization: messages
/// sent to it are emitted, buffered up to `buffer_size` under `overflow_strategy`, and the
/// matchers complete or fail it.
pub struct ActorRefSource<T> {
  completion_matcher: CompletionMatcher,
  failure_matcher: FailureMatcher,
  buffer_size: u32,
  overflow_strategy: OverflowStrategy,
  attributes: Attributes,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for ActorRefSource<T> {
  fn clone(&self) -> Self {
    Self {
      completion_matcher: self.completion_matcher.clone(),
      failure_matcher: self.failure_matcher.clone(),
      buffer_size: self.buffer_size,
      overflow_strategy: self.overflow_strategy,
      attributes: self.attributes.clone(),
      _element: PhantomData,
    }
  }
}

struct SourceOutHandler<T> {
  core: SharedCore<SourceCore<T>>,
}

impl<T: Any + Send + Sync + Clone> OutHandler for SourceOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.try_push(cx))
  }
}

impl<T: Any + Send + Sync + Clone> ActorRefSource<T> {
  /// Creates `Source.actorRef(completionMatcher, failureMatcher, bufferSize, overflowStrategy)`;
  /// `buffer_size == 0` disables the buffer.
  ///
  /// # Panics
  ///
  /// Panics when `overflow_strategy` is `OverflowStrategy::Backpressure`.
  #[must_use]
  pub fn new(
    completion_matcher: CompletionMatcher,
    failure_matcher: FailureMatcher,
    buffer_size: u32,
    overflow_strategy: OverflowStrategy,
  ) -> Self {
    assert!(overflow_strategy != OverflowStrategy::Backpressure, "Backpressure overflowStrategy not supported");
    Self {
      completion_matcher,
      failure_matcher,
      buffer_size,
      overflow_strategy,
      attributes: Attributes::none(),
      _element: PhantomData,
    }
  }

  /// Adds `attributes`, for example a name the actor reference carries.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Materializes the stage wired to outlet connection `out_conn` and returns it with the
  /// `ActorRef` that feeds it, registered on `supervisor`'s cell
  /// (`createLogicAndMaterializedValue(inheritedAttributes, eagerMaterializer)`,
  /// `ActorRefSource.scala:73-88`).
  ///
  /// The registration is refused once the supervisor has begun to stop, so the stage is never
  /// handed a reference that is already stopped. This entry replaces the former `create_logic`,
  /// which returned the pair without a `Result` and registered even on a stopping supervisor;
  /// callers propagate the error, as the factory of a traversal does with `?`.
  ///
  /// # Errors
  ///
  /// Returns [`MaterializerError::ShutDown`](crate::kernel::error::MaterializerError::ShutDown) when
  /// the supervisor has begun to stop or has stopped, and
  /// [`StageActorError::SupervisorTimedOut`](crate::kernel::stage_actor::StageActorError::SupervisorTimedOut)
  /// when it has not started within `pekko.actor.creation-timeout`.
  ///
  /// # Examples
  ///
  /// ```
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
  /// use fraktor_stream_kernel::kernel::{
  ///   actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  ///   attributes::Attributes,
  ///   error::StreamError,
  ///   operators::OverflowStrategy,
  ///   stage::StageLogic,
  ///   stage_actor::StreamSupervisor,
  /// };
  ///
  /// fn source_logic(supervisor: &StreamSupervisor) -> Result<(StageLogic, ActorRef), StreamError> {
  ///   // Was: `Ok(ActorRefSource::<i32>::new(..).create_logic(0, &Attributes::none(), supervisor))`
  ///   ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 8, OverflowStrategy::Fail)
  ///     .try_create_logic(0, &Attributes::none(), supervisor)
  /// }
  /// ```
  pub fn try_create_logic(
    &self,
    out_conn: usize,
    inherited: &Attributes,
    supervisor: &StreamSupervisor,
  ) -> Result<(StageLogic, ActorRef), StreamError> {
    let env = MaterializationEnv::empty().with_supervisor(supervisor.clone());
    self.create_logic_and_materialized_value(out_conn, &CreateContext::new(inherited, &env))
  }
}

impl<T: Any + Send + Sync + Clone> SourceStage for ActorRefSource<T> {
  type Mat = ActorRef;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("actorRefSource")
  }

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let supervisor = cx
      .env()
      .supervisor()
      .ok_or_else(|| StreamError::from_message("ActorRefSource requires a StreamSupervisor in MaterializationEnv"))?;
    let effective = cx.inherited().and(&self.attributes);
    let name = effective.name_lifted();
    let stream_name = name.clone().unwrap_or_else(|| String::from("actorRefSource"));
    let core = SharedCore::new(
      SourceCore::<T>::new(
        self.buffer_size,
        self.overflow_strategy,
        self.completion_matcher.clone(),
        self.failure_matcher.clone(),
        stream_name,
        supervisor.event_stream(),
      ),
      "actorRefSource",
    );
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_label("actorRefSource");
    logic.set_attributes(&effective);
    let handler_core = core.clone();
    let callback =
      logic.async_callback(move |cx, message: Message| handler_core.run(|core| core.on_message(cx, message)));
    let actor_name = ActorRefName::for_actor_ref(name.as_deref(), "");
    let function_ref = supervisor.try_register_function_ref("ActorRefSource", &actor_name, move |_, message| {
      callback.invoke(message);
    })?;
    logic.set_out_handler(0, Box::new(SourceOutHandler { core }));
    let reference = function_ref.as_actor_ref();
    // ActorRefSource.scala:92-96 — postStop removes the function reference.
    logic.own_function_ref(supervisor, function_ref);
    Ok((logic, reference))
  }
}
