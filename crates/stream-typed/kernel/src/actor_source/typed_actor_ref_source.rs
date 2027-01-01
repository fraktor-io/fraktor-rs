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

//! Typed `ActorSource::actor_ref` stage (`ActorSource.scala:59-70`).

use alloc::vec::Vec;
use core::any::Any;

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps};
use fraktor_stream_domain::graph_ops::PortName;
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::{OverflowStrategy, SourceStage},
  shape::Outlet,
  stage::{CreateContext, StageLogic},
};

/// Reusable typed stage materializing a fresh [`ActorRef<T>`] per materialization.
pub(super) struct TypedActorRefSource<T> {
  inner: ActorRefSource<T>,
}

impl<T: Any + Send + Sync + Clone + 'static> TypedActorRefSource<T> {
  pub(super) fn new(
    completion_matcher: impl Fn(&T) -> bool + Send + Sync + 'static,
    failure_matcher: impl Fn(&T) -> Option<StreamError> + Send + Sync + 'static,
    buffer_size: u32,
    overflow_strategy: OverflowStrategy,
  ) -> Self {
    let completion = CompletionMatcher::new(move |m: &Message| {
      m.downcast_ref::<T>().and_then(|v| completion_matcher(v).then_some(CompletionStrategy::Draining))
    });
    let failure = FailureMatcher::new(move |m: &Message| m.downcast_ref::<T>().and_then(&failure_matcher));
    Self { inner: ActorRefSource::new(completion, failure, buffer_size, overflow_strategy) }
  }
}

impl<T: Any + Send + Sync + Clone + 'static> GraphStage for TypedActorRefSource<T> {
  type Shape = Outlet<T>;
  type Mat = ActorRef<T>;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("actorRefSource")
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
    let (logic, classic_ref) = self.inner.create_logic_and_materialized_value(out_connections[0], cx)?;
    Ok((logic, classic_ref.to_typed::<T>()))
  }
}
