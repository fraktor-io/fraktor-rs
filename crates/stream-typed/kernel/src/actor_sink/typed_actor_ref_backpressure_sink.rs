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

//! Typed `ActorSink::actor_ref_with_backpressure` stage (`ActorSink.scala:70-112`).

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::any::Any;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef as ClassicActorRef, message::Message};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps};
use fraktor_stream_domain::graph_ops::PortName;
use fraktor_stream_kernel::kernel::{
  actor_interop::ActorRefBackpressureSink,
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::SinkStage,
  shape::Inlet,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

use crate::typed_delivery_actor::TypedDeliveryActor;

type AdapterFn<T, M, A> = Arc<dyn Fn(ActorRef<A>, T) -> M + Send + Sync>;
type InitFn<M, A> = Arc<dyn Fn(ActorRef<A>) -> M + Send + Sync>;
type FailureFn<M> = Arc<dyn Fn(StreamError) -> M + Send + Sync>;

/// Reusable backpressured typed stage sending init, elements, and terminal messages to [`ActorRef<M>`].
pub(super) struct TypedActorRefBackpressureSink<T, M, A> {
  target: ActorRef<M>,
  message_adapter: AdapterFn<T, M, A>,
  on_init_message: InitFn<M, A>,
  ack_message: Option<A>,
  on_complete_message: M,
  on_failure_message: FailureFn<M>,
}

impl<T, M, A> TypedActorRefBackpressureSink<T, M, A>
where
  T: Any + Send + Sync + 'static,
  M: Any + Clone + Send + Sync + 'static,
  A: Any + Clone + PartialEq + Send + Sync + 'static,
{
  pub(super) fn new(
    target: ActorRef<M>,
    message_adapter: impl Fn(ActorRef<A>, T) -> M + Send + Sync + 'static,
    on_init_message: impl Fn(ActorRef<A>) -> M + Send + Sync + 'static,
    ack_message: Option<A>,
    on_complete_message: M,
    on_failure_message: impl Fn(StreamError) -> M + Send + Sync + 'static,
  ) -> Self {
    Self {
      target,
      message_adapter: Arc::from(Box::new(message_adapter) as Box<dyn Fn(ActorRef<A>, T) -> M + Send + Sync>),
      on_init_message: Arc::from(Box::new(on_init_message) as Box<dyn Fn(ActorRef<A>) -> M + Send + Sync>),
      ack_message,
      on_complete_message,
      on_failure_message: Arc::from(Box::new(on_failure_message) as Box<dyn Fn(StreamError) -> M + Send + Sync>),
    }
  }
}

impl<T, M, A> GraphStage for TypedActorRefBackpressureSink<T, M, A>
where
  T: Any + Send + Sync + 'static,
  M: Any + Clone + Send + Sync + 'static,
  A: Any + Clone + PartialEq + Send + Sync + 'static,
{
  type Shape = Inlet<T>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("actorRefWithBackpressureSink")
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn inlet_name(&self, _port: usize) -> PortName {
    PortName::new("ActorRefBackpressureSink", "in")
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
    let (adapter, init, failure) =
      (self.message_adapter.clone(), self.on_init_message.clone(), self.on_failure_message.clone());
    TypedDeliveryActor::materialize(cx, self.target.clone(), |bridge| {
      let inner = ActorRefBackpressureSink::<T>::new(
        bridge,
        move |ack: &ClassicActorRef, elem: T| Message::new(adapter(ack.to_typed::<A>(), elem)),
        move |ack: &ClassicActorRef| Message::new(init(ack.to_typed::<A>())),
        self.ack_message.clone(),
        Message::new(self.on_complete_message.clone()),
        move |e| Message::new(failure(e)),
      );
      inner.create_logic_and_materialized_value(in_connections[0], cx)
    })
  }
}
