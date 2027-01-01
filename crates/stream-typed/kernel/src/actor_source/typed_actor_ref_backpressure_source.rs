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

//! Typed `ActorSource::actor_ref_with_backpressure` stage (`ActorSource.scala:93-107`).

use alloc::vec::Vec;
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps};
use fraktor_stream_domain::graph_ops::PortName;
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::SourceStage,
  shape::Outlet,
  stage::{CreateContext, StageLogic},
};

use crate::typed_delivery_actor::TypedDeliveryActor;

/// Reusable backpressured typed stage materializing a fresh [`ActorRef<T>`].
pub(super) struct TypedActorRefBackpressureSource<T, A> {
  ack_to: ActorRef<A>,
  ack_message: A,
  completion_matcher: CompletionMatcher,
  failure_matcher: FailureMatcher,
  _element: PhantomData<fn() -> T>,
}

impl<T: Any + Send + Sync + Clone + 'static, A: Any + Clone + Send + Sync + 'static>
  TypedActorRefBackpressureSource<T, A>
{
  pub(super) fn new(
    ack_to: ActorRef<A>,
    ack_message: A,
    completion_matcher: impl Fn(&T) -> Option<CompletionStrategy> + Send + Sync + 'static,
    failure_matcher: impl Fn(&T) -> Option<StreamError> + Send + Sync + 'static,
  ) -> Self {
    let completion_matcher =
      CompletionMatcher::new(move |m: &Message| m.downcast_ref::<T>().and_then(&completion_matcher));
    let failure_matcher = FailureMatcher::new(move |m: &Message| m.downcast_ref::<T>().and_then(&failure_matcher));
    Self { ack_to, ack_message, completion_matcher, failure_matcher, _element: PhantomData }
  }
}

impl<T: Any + Send + Sync + Clone + 'static, A: Any + Clone + Send + Sync + 'static> GraphStage
  for TypedActorRefBackpressureSource<T, A>
{
  type Shape = Outlet<T>;
  type Mat = ActorRef<T>;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("actorRefWithBackpressureSource")
  }

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn outlet_name(&self, _port: usize) -> PortName {
    PortName::new("actorRefSource", "out")
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, classic_ref) = TypedDeliveryActor::materialize(cx, self.ack_to.clone(), |ack| {
      let inner = ActorRefBackpressureSource::<T>::new(
        Some(ack),
        Message::new(self.ack_message.clone()),
        self.completion_matcher.clone(),
        self.failure_matcher.clone(),
      );
      inner.create_logic_and_materialized_value(out_connections[0], cx)
    })?;
    Ok((logic, classic_ref.to_typed::<T>()))
  }
}
