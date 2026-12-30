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

use core::any::Any;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  actor_interop::ActorRefSink,
  error::StreamError,
  operators::SinkStage,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Reusable typed `SinkStage` forwarding elements and terminal messages to an [`ActorRef<T>`].
///
/// It is the classic `Sink.actorRef` on the target's classic reference. A target without one fails
/// the materialization, as `toClassic` refuses it in Pekko (`ActorRefAdapter.scala:60-68`).
#[derive(Clone)]
pub struct TypedActorRefSink<T> {
  classic: Option<ActorRefSink<T>>,
}

impl<T: Any + Clone + Send + Sync + 'static> TypedActorRefSink<T> {
  pub(super) fn new(
    target: ActorRef<T>,
    on_complete_message: T,
    on_failure_message: impl Fn(StreamError) -> T + Send + Sync + 'static,
  ) -> Self {
    let classic = target.classic_ref().map(|watched| {
      ActorRefSink::with_delivery(watched, move |message| target.tell(message), on_complete_message, on_failure_message)
    });
    Self { classic }
  }
}

impl<T: Any + Clone + Send + Sync + 'static> SinkStage for TypedActorRefSink<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let sink = self
      .classic
      .as_ref()
      .ok_or_else(|| StreamError::from_message("ActorSink requires a target with a classic actor address"))?;
    sink.create_logic_and_materialized_value(in_conn, cx)
  }
}
