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
use core::any::Any;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{LogClass, LogLevel, LogPublisher},
    Terminated,
  },
  message::Message,
  UserValue,
};

use super::{PlainSinkCore, PlainSinkSignal, SinkDelivery, StageTarget};
use crate::kernel::{
  attributes::Attributes,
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

/// A reusable sink that sends each element to `target`, then the completion or failure message; it
/// completes when `target` terminates.
pub struct ActorRefSink<T> {
  target: StageTarget,
  deliver: SinkDelivery<T>,
}

impl<T> Clone for ActorRefSink<T> {
  fn clone(&self) -> Self {
    Self { target: self.target.clone(), deliver: self.deliver.clone() }
  }
}

struct PlainSinkInHandler<T> {
  core: SharedCore<PlainSinkCore<T>>,
}

impl<T: Any + Send + Sync> InHandler for PlainSinkInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    self.core.run(|core| {
      core.forward(element);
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
    // A panic of the failure function unwinds through the error, whose drop may panic as well.
    let error = UserValue::new(error);
    self.core.run(|core| {
      core.signal_failure(error.clone());
      Ok(())
    })?;
    cx.fail_stage(error.into_inner());
    Ok(())
  }
}

impl<T: Any + Send + Sync> ActorRefSink<T> {
  /// Creates `Sink.actorRef(ref, onCompleteMessage, onFailureMessage)`, which sends every message
  /// with no sender.
  #[must_use]
  pub fn new(
    target: ActorRef,
    on_complete_message: Message,
    on_failure_message: impl Fn(StreamError) -> Message + Send + Sync + 'static,
  ) -> Self {
    // The last owner drops the captures in one go, so each of them keeps the panic of its drop inside.
    let on_complete_message = UserValue::new(on_complete_message);
    let on_failure_message = UserValue::new(on_failure_message);
    let recipient = target.clone();
    Self::from_delivery(StageTarget::from(target), move |signal| {
      let message = match signal {
        | PlainSinkSignal::Element(element) => Message::new(element),
        | PlainSinkSignal::Complete => on_complete_message.clone(),
        | PlainSinkSignal::Failure(error) => on_failure_message(error),
      };
      recipient.tell(message, recipient.no_sender());
    })
  }

  /// Creates the same sink for a target whose protocol is `T`: the stage watches `target`, and
  /// `tell` sends it every element and terminal message.
  ///
  /// Pekko's typed `ActorSink.actorRef` passes `ref.toClassic` to `Sink.actorRef`
  /// (`ActorSink.scala:43-44`), because both references send the same object. Here a typed reference
  /// puts its messages in an envelope or converts them, so its own `tell` has to send them.
  #[must_use]
  pub fn with_delivery(
    target: impl Into<StageTarget>,
    tell: impl Fn(T) + Send + Sync + 'static,
    on_complete_message: T,
    on_failure_message: impl Fn(StreamError) -> T + Send + Sync + 'static,
  ) -> Self
  where
    T: Clone,
  {
    // The last owner drops the captures in one go, so each of them keeps the panic of its drop inside.
    let tell = UserValue::new(tell);
    let on_complete_message = UserValue::new(on_complete_message);
    let on_failure_message = UserValue::new(on_failure_message);
    Self::from_delivery(target.into(), move |signal| {
      tell(match signal {
        | PlainSinkSignal::Element(element) => element,
        | PlainSinkSignal::Complete => on_complete_message.clone(),
        | PlainSinkSignal::Failure(error) => on_failure_message(error),
      });
    })
  }

  fn from_delivery(target: StageTarget, deliver: impl Fn(PlainSinkSignal<T>) + Send + Sync + 'static) -> Self {
    let boxed: Box<dyn Fn(PlainSinkSignal<T>) + Send + Sync> = Box::new(deliver);
    Self { target, deliver: Arc::from(boxed) }
  }
}

impl<T: Any + Send + Sync> SinkStage for ActorRefSink<T> {
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("actorRefSink")
  }

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.target.materialize(cx, |target| Ok((self.create_logic(target, in_conn, cx), NotUsed)))
  }
}

impl<T: Any + Send + Sync> ActorRefSink<T> {
  fn create_logic(&self, target: ActorRef, in_conn: usize, cx: &CreateContext<'_>) -> StageLogic {
    let core = SharedCore::new(PlainSinkCore::new(target, self.deliver.clone()), LABEL);
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_label(LABEL);
    logic.set_attributes(cx.inherited());
    let start_core = core.clone();
    // ActorRefSinkStage.scala:46-54 — watch the target through the stage actor, then pull.
    logic.set_pre_start(move |cx| {
      let target = start_core.run(|core| Ok(core.target().clone()))?;
      let watched = target.clone();
      let log = cx.supervisor().map(|supervisor| LogPublisher::new(supervisor.event_stream(), LABEL, LogClass::new(0)));
      cx.get_stage_actor(StageActorReceive::new(move |cx, _sender, message| {
        let message = UserValue::new(message);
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
    logic.set_in_handler(0, Box::new(PlainSinkInHandler { core }));
    logic
  }
}
