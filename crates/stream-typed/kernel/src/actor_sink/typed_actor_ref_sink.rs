// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed `ActorSink::actor_ref` stage (`ActorSink.scala:43-44`).

use alloc::{boxed::Box, sync::Arc, vec};
use core::any::Any;

use fraktor_actor_kernel::kernel::actor::{
  logging::{LogClass, LogLevel, LogPublisher},
  Terminated,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::SinkStage,
  shape::InletId,
  stage::{CreateContext, StageLogic},
  stage_actor::StageActorReceive,
  traversal::NotUsed,
};

use super::typed_actor_ref_sink_core::TypedActorRefSinkCore;

const LABEL: &str = "TypedActorRefSink";

pub(super) type FailureFn<T> = Arc<dyn Fn(StreamError) -> T + Send + Sync>;

/// Reusable typed `SinkStage` forwarding elements and terminal messages to an [`ActorRef<T>`].
#[derive(Clone)]
pub struct TypedActorRefSink<T> {
  target: ActorRef<T>,
  on_complete_message: T,
  on_failure_message: FailureFn<T>,
}

impl<T: Any + Clone + Send + Sync + 'static> TypedActorRefSink<T> {
  pub(super) fn new(
    target: ActorRef<T>,
    on_complete_message: T,
    on_failure_message: impl Fn(StreamError) -> T + Send + Sync + 'static,
  ) -> Self {
    let boxed: Box<dyn Fn(StreamError) -> T + Send + Sync> = Box::new(on_failure_message);
    Self { target, on_complete_message, on_failure_message: Arc::from(boxed) }
  }
}

impl<T: Any + Clone + Send + Sync + 'static> SinkStage for TypedActorRefSink<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_label(LABEL);
    logic.set_attributes(cx.inherited());
    let target = self.target.classic_ref();
    logic.set_pre_start(move |cx| {
      if let Some(target) = &target {
        let watched = target.clone();
        let log = cx.supervisor().map(|sup| LogPublisher::new(sup.event_stream(), LABEL, LogClass::new(0)));
        cx.get_stage_actor(StageActorReceive::new(move |cx, _sender, message| {
          if message.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &watched) {
            cx.complete_stage();
          } else if let Some(log) = &log {
            log.log(LogLevel::Error, "Unexpected message to stage actor {}", &[message.payload_type_name()]);
          }
          Ok(())
        }))?;
        if let Some(actor) = cx.stage_actor() {
          actor.watch(target);
        }
      }
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
    });
    let core = TypedActorRefSinkCore::new(
      self.target.clone(),
      self.on_complete_message.clone(),
      self.on_failure_message.clone(),
    );
    logic.set_post_stop(core.stop_handler(LABEL));
    logic.set_in_handler(0, Box::new(core));
    Ok((logic, NotUsed))
  }
}
