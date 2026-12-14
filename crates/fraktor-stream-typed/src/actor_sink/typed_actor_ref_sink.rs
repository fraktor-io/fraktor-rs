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

use alloc::{boxed::Box, sync::Arc};
use core::any::Any;

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  actor_interop::ActorRefSink,
  error::StreamError,
  operators::SinkStage,
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

use crate::typed_delivery_actor::TypedDeliveryActor;

type FailureFn<T> = Arc<dyn Fn(StreamError) -> T + Send + Sync>;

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
    let on_failure = self.on_failure_message.clone();
    TypedDeliveryActor::materialize(cx, self.target.clone(), |bridge| {
      let inner = ActorRefSink::<T>::new(bridge, Message::new(self.on_complete_message.clone()), move |e| {
        Message::new(on_failure(e))
      });
      inner.create_logic_and_materialized_value(in_conn, cx)
    })
  }
}
