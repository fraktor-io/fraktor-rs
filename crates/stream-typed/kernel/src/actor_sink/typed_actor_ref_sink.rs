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

use alloc::vec::Vec;
use core::any::Any;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_domain::graph_ops::PortName;
use fraktor_stream_kernel::kernel::{
  actor_interop::ActorRefSink,
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::SinkStage,
  shape::Inlet,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Reusable typed stage forwarding elements and terminal messages to an [`ActorRef<T>`].
///
/// It is the classic `Sink.actorRef` on the target's classic reference. A target without one fails
/// the materialization, as `toClassic` refuses it in Pekko (`ActorRefAdapter.scala:60-68`).
pub(super) struct TypedActorRefSink<T> {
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

impl<T: Any + Clone + Send + Sync + 'static> GraphStage for TypedActorRefSink<T> {
  type Shape = Inlet<T>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("actorRefSink")
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn inlet_name(&self, _port: usize) -> PortName {
    PortName::new("ActorRefSink", "in")
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let sink = self
      .classic
      .as_ref()
      .ok_or_else(|| StreamError::from_message("ActorSink requires a target with a classic actor address"))?;
    sink.create_logic_and_materialized_value(in_connections[0], cx)
  }
}
