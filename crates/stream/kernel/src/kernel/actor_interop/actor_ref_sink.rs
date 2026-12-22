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

//! `Sink.actorRef` (`ActorRefSinkStage.scala:30-82`).

use alloc::{boxed::Box, vec};
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{LogClass, LogLevel, LogPublisher},
    Terminated,
  },
  message::Message,
};

use super::PlainSinkCore;
use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  operators::{SharedCore, SinkStage},
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  stage_actor::StageActorReceive,
  sync::Arc,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const LABEL: &str = "ActorRefSink";

type FailureMessageFn = Arc<dyn Fn(StreamError) -> Message + Send + Sync>;

/// A reusable sink that sends each element to `target` with no sender, then the completion or
/// failure message; it completes when `target` terminates.
pub struct ActorRefSink<T> {
  target: ActorRef,
  on_complete_message: Message,
  on_failure_message: FailureMessageFn,
  _element: PhantomData<fn(T)>,
}

impl<T> Clone for ActorRefSink<T> {
  fn clone(&self) -> Self {
    Self {
      target: self.target.clone(),
      on_complete_message: self.on_complete_message.clone(),
      on_failure_message: self.on_failure_message.clone(),
      _element: PhantomData,
    }
  }
}

struct PlainSinkInHandler<T> {
  core: SharedCore<PlainSinkCore>,
  _element: PhantomData<fn(T)>,
}

impl<T: Any + Send + Sync> InHandler for PlainSinkInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    self.core.run(|core| {
      core.forward(Message::new(element));
      Ok(())
    })?;
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.signal_complete();
      Ok(())
    })?;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.signal_failure(error.clone());
      Ok(())
    })?;
    cx.fail_stage(error);
    Ok(())
  }
}

impl<T: Any + Send + Sync> ActorRefSink<T> {
  /// Creates `Sink.actorRef(ref, onCompleteMessage, onFailureMessage)`.
  #[must_use]
  pub fn new(
    target: ActorRef,
    on_complete_message: Message,
    on_failure_message: impl Fn(StreamError) -> Message + Send + Sync + 'static,
  ) -> Self {
    let boxed: Box<dyn Fn(StreamError) -> Message + Send + Sync> = Box::new(on_failure_message);
    Self { target, on_complete_message, on_failure_message: Arc::from(boxed), _element: PhantomData }
  }
}

impl<T: Any + Send + Sync> SinkStage for ActorRefSink<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let on_failure = self.on_failure_message.clone();
    let core = SharedCore::new(
      PlainSinkCore::new(self.target.clone(), self.on_complete_message.clone(), Box::new(move |err| on_failure(err))),
      LABEL,
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_label(LABEL);
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    let start_core = core.clone();
    // ActorRefSinkStage.scala:46-54 — watch the target through the stage actor, then pull.
    logic.set_pre_start(move |cx| {
      let target = start_core.run(|core| Ok(core.target().clone()))?;
      let watched = target.clone();
      let log = cx.supervisor().map(|supervisor| LogPublisher::new(supervisor.event_stream(), LABEL, LogClass::new(0)));
      cx.get_stage_actor(StageActorReceive::new(move |cx, _sender, message| {
        if message.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &watched) {
          cx.complete_stage();
        } else if let Some(log) = &log {
          log.log(LogLevel::Error, "Unexpected message to stage actor {}", &[message.payload_type_name()]);
        }
        Ok(())
      }))?;
      if let Some(actor) = cx.stage_actor() {
        actor.watch(&target);
      }
      cx.pull(IN).map_err(StreamError::from_protocol)
    });
    let stop_core = core.clone();
    logic.set_post_stop(move || {
      let abrupt = StreamError::from_error(AbruptStageTerminationError::new(LABEL));
      let _outcome = stop_core.run(|core| {
        core.post_stop(abrupt);
        Ok(())
      });
    });
    logic.set_in_handler(0, Box::new(PlainSinkInHandler::<T> { core, _element: PhantomData }));
    Ok((logic, NotUsed))
  }
}
