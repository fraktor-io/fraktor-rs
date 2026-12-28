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

use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  operators::SourceStage,
  stage::{CreateContext, StageLogic},
};

use crate::typed_delivery_actor::TypedDeliveryActor;

/// Reusable backpressured typed `SourceStage` materializing a fresh [`ActorRef<T>`].
#[derive(Clone)]
pub struct TypedActorRefBackpressureSource<T, A> {
  ack_to: ActorRef<A>,
  ack_message: A,
  completion_matcher: CompletionMatcher,
  failure_matcher: FailureMatcher,
  attributes: Attributes,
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
    Self {
      ack_to,
      ack_message,
      completion_matcher,
      failure_matcher,
      attributes: Attributes::none(),
      _element: PhantomData,
    }
  }

  /// Adds `attributes` to this source.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

impl<T: Any + Send + Sync + Clone + 'static, A: Any + Clone + Send + Sync + 'static> SourceStage
  for TypedActorRefBackpressureSource<T, A>
{
  type Mat = ActorRef<T>;
  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (logic, classic_ref) = TypedDeliveryActor::materialize(cx, self.ack_to.clone(), |ack| {
      let inner = ActorRefBackpressureSource::<T>::new(
        Some(ack),
        Message::new(self.ack_message.clone()),
        self.completion_matcher.clone(),
        self.failure_matcher.clone(),
      )
      .with_attributes(self.attributes.clone());
      inner.create_logic_and_materialized_value(out_conn, cx)
    })?;
    Ok((logic, classic_ref.to_typed::<T>()))
  }
}
