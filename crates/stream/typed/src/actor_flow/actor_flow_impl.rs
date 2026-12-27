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

use super::ActorFlow;
use alloc::string::ToString;

use fraktor_actor_kernel::kernel::{pattern::AskError, routing::TimeoutException, timing::timeout::Timeout};
use fraktor_actor_typed::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps, pattern::StatusReply};
use fraktor_stream_kernel::{
  async_map::map_async::MapAsyncStage,
  kernel::{
    actor_interop::WatchStage,
    error::{StreamError, WatchedActorTerminatedError},
    graph_ops::GraphFlow,
    operators::{MapErrorStage, MapStage},
    traversal::NotUsed,
  },
};

type ContextFlow<I, A, C> = GraphFlow<(I, C), (A, C), NotUsed>;

impl ActorFlow {
  /// Asks at most `parallelism` questions at once and emits replies in input order.
  /// Use 2 for Pekko's default parallelism.
  ///
  /// # Errors
  /// Returns an error when the target has no classic actor address, or
  /// [`IllegalArgumentError`](fraktor_stream_kernel::kernel::io::IllegalArgumentError) when
  /// `parallelism < 1`.
  pub fn ask<I: Send + 'static, Q: Send + Sync + 'static, A: Send + Sync + Clone + 'static>(
    parallelism: i32,
    target: &ActorRef<Q>,
    timeout: Timeout,
    make_message: impl Fn(I, ActorRef<A>) -> Q + Send + Sync + 'static,
  ) -> Result<GraphFlow<I, A, NotUsed>, StreamError> {
    Self::ordered(parallelism, target, timeout, make_message, |input| (input, ()), |answer, ()| answer)
  }

  /// Carries each context alongside its ask without sending it to the actor.
  ///
  /// # Errors
  /// Returns an error when the target has no classic actor address, or
  /// [`IllegalArgumentError`](fraktor_stream_kernel::kernel::io::IllegalArgumentError) when
  /// `parallelism < 1`.
  pub fn ask_with_context<
    I: Send + 'static,
    Q: Send + Sync + 'static,
    A: Send + Sync + Clone + 'static,
    C: Send + 'static,
  >(
    parallelism: i32,
    target: &ActorRef<Q>,
    timeout: Timeout,
    make_message: impl Fn(I, ActorRef<A>) -> Q + Send + Sync + 'static,
  ) -> Result<ContextFlow<I, A, C>, StreamError> {
    Self::ordered(parallelism, target, timeout, make_message, |pair| pair, |answer, ctx| (answer, ctx))
  }

  /// Unwraps status replies at the ordered head, supervising errors there.
  ///
  /// # Errors
  /// Returns an error when the target has no classic actor address, or
  /// [`IllegalArgumentError`](fraktor_stream_kernel::kernel::io::IllegalArgumentError) when
  /// `parallelism < 1`.
  pub fn ask_with_status<I: Send + 'static, Q: Send + Sync + 'static, A: Send + Sync + Clone + 'static>(
    parallelism: i32,
    target: &ActorRef<Q>,
    timeout: Timeout,
    make_message: impl Fn(I, ActorRef<StatusReply<A>>) -> Q + Send + Sync + 'static,
  ) -> Result<GraphFlow<I, A, NotUsed>, StreamError> {
    let ask = Self::ask(parallelism, target, timeout, make_message)?;
    let unwrap = MapStage::try_new(|reply: StatusReply<A>| reply.into_result().map_err(StreamError::from_shared));
    Ok(ask.via(GraphFlow::from_flow_stage(unwrap)))
  }

  /// Pairs each successful status value with its original context in input order.
  ///
  /// # Errors
  /// Returns an error when the target has no classic actor address, or
  /// [`IllegalArgumentError`](fraktor_stream_kernel::kernel::io::IllegalArgumentError) when
  /// `parallelism < 1`.
  pub fn ask_with_status_and_context<
    I: Send + 'static,
    Q: Send + Sync + 'static,
    A: Send + Sync + Clone + 'static,
    C: Send + 'static,
  >(
    parallelism: i32,
    target: &ActorRef<Q>,
    timeout: Timeout,
    make_message: impl Fn(I, ActorRef<StatusReply<A>>) -> Q + Send + Sync + 'static,
  ) -> Result<ContextFlow<I, A, C>, StreamError> {
    let ask = Self::ask_with_context(parallelism, target, timeout, make_message)?;
    let unwrap = MapStage::try_new(|(reply, ctx): (StatusReply<A>, C)| {
      reply.into_result().map(|answer| (answer, ctx)).map_err(StreamError::from_shared)
    });
    Ok(ask.via(GraphFlow::from_flow_stage(unwrap)))
  }

  fn ordered<
    T: Send + 'static,
    I: Send + 'static,
    Q: Send + Sync + 'static,
    A: Send + Sync + Clone + 'static,
    C: Send + 'static,
    O: Send + 'static,
  >(
    parallelism: i32,
    target: &ActorRef<Q>,
    timeout: Timeout,
    make: impl Fn(I, ActorRef<A>) -> Q + Send + Sync + 'static,
    split: fn(T) -> (I, C),
    output: fn(A, C) -> O,
  ) -> Result<GraphFlow<T, O, NotUsed>, StreamError> {
    let actor =
      target.classic_ref().ok_or_else(|| StreamError::from_message("ActorFlow requires a classic actor address"))?;
    let watch = WatchStage::<T>::new(actor.clone());
    let ask = MapAsyncStage::new(parallelism, move |input| {
      let (element, context) = split(input);
      let future = StreamError::catching(|| actor.ask_with_reply_to(|to| make(element, to.to_typed()), timeout))?;
      Ok(async move {
        let reply = future.await.map_err(|error| match error {
          | AskError::AskTimedOut(cause) => StreamError::from_error(TimeoutException::new(cause.to_string())),
          | AskError::Failed(cause) => StreamError::from_shared(cause),
          | other => StreamError::from_error(other),
        })?;
        let answer = reply.try_into_inner::<A>().or_else(|shared| {
          shared
            .downcast_ref::<A>()
            .cloned()
            .ok_or_else(|| StreamError::from_message("unexpected ActorFlow reply type"))
        })?;
        Ok(output(answer, context))
      })
    })?;
    let errors = MapErrorStage::<O>::new(|err| {
      err
        .downcast_ref::<WatchedActorTerminatedError>()
        .map(|cause| StreamError::from_error(WatchedActorTerminatedError::new("ask()", cause.target().clone())))
    });
    Ok(
      GraphFlow::from_flow_stage(watch)
        .via(GraphFlow::from_flow_stage(ask))
        .via(GraphFlow::from_flow_stage(errors))
        .named("ask"),
    )
  }
}
