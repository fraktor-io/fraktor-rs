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

//! `Source.actorRefWithBackpressure` (`ActorRefBackpressureSource.scala:31-104`).

use alloc::{boxed::Box, vec};
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message, UserValue};

use super::{BackpressureSourceCore, CompletionMatcher, FailureMatcher, StageTarget};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{SharedCore, SourceStage},
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::{StageActorReceive, StreamSupervisor},
};

/// A reusable source whose materialized value is a fresh `ActorRef` per materialization that
/// accepts one element at a time: each element is acked with `ack_message` once it is pushed
/// downstream, and a second element before the ack fails the stage.
pub struct ActorRefBackpressureSource<T> {
  ack_to: Option<StageTarget>,
  ack_message: UserValue<Message>,
  completion_matcher: CompletionMatcher,
  failure_matcher: FailureMatcher,
  attributes: Attributes,
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for ActorRefBackpressureSource<T> {
  fn clone(&self) -> Self {
    Self {
      ack_to: self.ack_to.clone(),
      ack_message: UserValue::new(self.ack_message.clone()),
      completion_matcher: self.completion_matcher.clone(),
      failure_matcher: self.failure_matcher.clone(),
      attributes: self.attributes.clone(),
      _element: PhantomData,
    }
  }
}

struct BackpressureSourceOutHandler<T> {
  core: SharedCore<BackpressureSourceCore<T>>,
}

impl<T: Any + Send + Sync + Clone> OutHandler for BackpressureSourceOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.try_push(cx))
  }
}

impl<T: Any + Send + Sync + Clone> ActorRefBackpressureSource<T> {
  /// Creates `Source.actorRefWithBackpressure(ackTo, ackMessage, completionMatcher, failureMatcher)`;
  /// `ack_to == None` acks the sender of each element.
  #[must_use]
  pub fn new(
    ack_to: Option<ActorRef>,
    ack_message: Message,
    completion_matcher: CompletionMatcher,
    failure_matcher: FailureMatcher,
  ) -> Self {
    Self::acking(ack_to.map(StageTarget::from), ack_message, completion_matcher, failure_matcher)
  }

  /// Creates `Source.actorRefWithAck` (`Source.scala:766-772`), which may ack an actor of the
  /// materialization.
  pub(crate) fn acking(
    ack_to: Option<StageTarget>,
    ack_message: Message,
    completion_matcher: CompletionMatcher,
    failure_matcher: FailureMatcher,
  ) -> Self {
    Self {
      ack_to,
      ack_message: UserValue::new(ack_message),
      completion_matcher,
      failure_matcher,
      attributes: Attributes::none(),
      _element: PhantomData,
    }
  }

  /// Adds `attributes`, for example a name the stage actor carries.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }

  /// Materializes the stage wired to `out_conn` and returns it with its eager stage actor's
  /// `ActorRef` (`getEagerStageActor(eagerMaterializer)`).
  ///
  /// # Errors
  ///
  /// Returns an error when the stage actor cannot be registered on `supervisor`.
  pub fn create_logic(
    &self,
    out_conn: usize,
    inherited: &Attributes,
    supervisor: &StreamSupervisor,
  ) -> Result<(StageLogic, ActorRef), StreamError> {
    let env = MaterializationEnv::empty().with_supervisor(supervisor.clone());
    self.create_logic_and_materialized_value(out_conn, &CreateContext::new(inherited, &env))
  }
}

impl<T: Any + Send + Sync + Clone> SourceStage for ActorRefBackpressureSource<T> {
  type Mat = ActorRef;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("actorRefWithBackpressureSource")
  }

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    match &self.ack_to {
      | Some(target) => target.materialize(cx, |ack_to| self.create(Some(ack_to), out_conn, cx)),
      | None => self.create(None, out_conn, cx),
    }
  }
}

impl<T: Any + Send + Sync + Clone> ActorRefBackpressureSource<T> {
  fn create(
    &self,
    ack_to: Option<ActorRef>,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, ActorRef), StreamError> {
    let supervisor = cx.env().supervisor().ok_or_else(|| {
      StreamError::from_message("ActorRefBackpressureSource requires a StreamSupervisor in MaterializationEnv")
    })?;
    let effective = cx.inherited().and(&self.attributes);
    let core = SharedCore::new(
      BackpressureSourceCore::<T>::new(
        ack_to,
        self.ack_message.clone(),
        self.completion_matcher.clone(),
        self.failure_matcher.clone(),
      ),
      "actorRefWithBackpressureSource",
    );
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_label("actorRefWithBackpressureSource");
    logic.set_attributes(&effective);
    if let Some(name) = effective.name_lifted() {
      logic.set_stage_actor_name(name);
    }
    let receive_core = core.clone();
    let receive =
      StageActorReceive::new(move |cx, sender, message| receive_core.run(|core| core.on_message(cx, sender, message)));
    let reference = logic.eager_stage_actor(supervisor, receive)?;
    logic.set_out_handler(0, Box::new(BackpressureSourceOutHandler { core }));
    Ok((logic, reference))
  }
}
