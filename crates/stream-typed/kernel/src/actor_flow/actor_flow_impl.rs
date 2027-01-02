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
use alloc::{format, string::ToString};
use core::any::{type_name, TypeId};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  message::Message,
  pattern::{AskError, AskFuture, StatusReply},
  routing::{AskTimeoutError, TimeoutError},
  timing::timeout::Timeout,
  UserValue,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps};
use fraktor_stream_kernel::kernel::{
  actor_interop::WatchStage,
  async_map::map_async::MapAsyncStage,
  error::{StreamError, WatchedActorTerminatedError},
  graph_ops::GraphFlow,
  operators::{MapErrorStage, MapStage},
  traversal::NotUsed,
};

use crate::classic_target::ClassicTarget;

type ContextFlow<I, A, C> = GraphFlow<(I, C), (A, C), NotUsed>;

/// Reads a reply, or an acknowledgement in the other of its two types.
fn read_reply<A: Clone + 'static>(reply: Message) -> Option<A> {
  let shared = match StatusReply::retyped(TypeId::of::<A>(), reply).try_into_inner::<A>() {
    | Ok(answer) => return Some(answer),
    // A panic of the `Clone` unwinds through the reply, whose drop may panic as well.
    | Err(shared) => UserValue::new(shared),
  };
  shared.downcast_ref::<A>().cloned()
}

/// Reads a status reply, or takes an `A` out of the `StatusReply<Message>` of a classic actor or remoting.
fn read_status_reply<A: Clone + 'static>(reply: Message) -> Option<StatusReply<A>> {
  match StatusReply::try_from_message(reply) {
    | Ok(answer) => Some(answer),
    | Err(shared) => StatusReply::typed_from_message(&UserValue::new(shared)),
  }
}

/// Asks `target` what `make` makes, as the classic `ask` does (`ActorFlow.scala:44`, `AskSupport.scala:401-417`).
///
/// The question goes out as the typed reference sends it, because a narrowed one converts it. A failure names
/// the type of the question, and not the envelope around it.
///
/// # Errors
///
/// Returns the failure of a question to a terminated target, which gets it from no sender all the same.
fn ask_target<Q: Send + Sync + 'static>(
  target: &ClassicTarget<Q>,
  make: impl FnOnce(ClassicActorRef) -> Q,
  timeout: Timeout,
) -> Result<AskFuture, AskTimeoutError> {
  let classic = target.classic();
  // Such a question is made and not sent, so nothing has to convert it.
  if timeout.duration().is_zero() && !classic.is_terminated() {
    return Ok(classic.ask_with_reply_to(make, timeout));
  }
  let dead_letters = classic.provider_dead_letters().unwrap_or_else(|| classic.no_sender());
  let mut refused = false;
  let build = |to: ClassicActorRef| (target.message(make(to.clone())), to);
  let reply = classic.ask_with_reply_to_via(timeout, type_name::<Q>(), build, |(question, to)| {
    // The ask itself looks whether the target has terminated, and only then offers dead letters for the reply.
    // So a target that stops at this very moment is told apart as well.
    refused = to == dead_letters;
    classic.tell(question, if refused { classic.no_sender() } else { to });
  });
  if refused {
    let question = type_name::<Q>();
    return Err(AskTimeoutError::new(format!(
      "Recipient [{classic}] had already been terminated. Message of type [{question}]."
    )));
  }
  Ok(reply)
}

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
    Self::ordered(parallelism, target, timeout, make_message, |input| (input, ()), |reply, _| read_reply(reply))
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
    Self::ordered(
      parallelism,
      target,
      timeout,
      make_message,
      |pair| pair,
      |reply, ctx| Some((read_reply(reply)?, ctx.into_inner())),
    )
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
    let read = |reply, _| read_status_reply(reply);
    let ask = Self::ordered(parallelism, target, timeout, make_message, |input| (input, ()), read)?;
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
    let read = |reply, ctx: UserValue<C>| Some((read_status_reply(reply)?, ctx.into_inner()));
    let ask = Self::ordered(parallelism, target, timeout, make_message, |pair| pair, read)?;
    let unwrap = MapStage::try_new(|(reply, ctx): (StatusReply<A>, C)| {
      // The context of a failed reply goes here, and only the error of the reply reaches the stream.
      let ctx = UserValue::new(ctx);
      reply.into_result().map(|answer| (answer, ctx.into_inner())).map_err(StreamError::from_shared)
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
    output: fn(Message, UserValue<C>) -> Option<O>,
  ) -> Result<GraphFlow<T, O, NotUsed>, StreamError> {
    // The conversion of the target may panic, and so may the drop of `make` that it unwinds through.
    let make = UserValue::new(make);
    let target = ClassicTarget::try_of(target.clone())
      .map_err(|_| StreamError::from_message("ActorFlow requires a classic actor address"))?;
    let watch = WatchStage::<T>::new(target.classic().clone());
    let ask = MapAsyncStage::new(parallelism, move |input| {
      let (element, context) = split(input);
      // The reply and the context lie side by side until the reply is read.
      let context = UserValue::new(context);
      let asked = StreamError::catching(|| ask_target(&target, |to| make(element, to.to_typed()), timeout))?;
      Ok(async move {
        let reply = match asked {
          | Ok(reply) => reply.await,
          | Err(terminated) => Err(AskError::AskTimedOut(terminated)),
        };
        let reply = reply.map_err(|error| match error {
          | AskError::AskTimedOut(cause) => StreamError::from_error(TimeoutError::new(cause.to_string())),
          | AskError::Failed(cause) => StreamError::from_shared(cause),
          | other => StreamError::from_error(other),
        })?;
        output(reply, context).ok_or_else(|| StreamError::from_message("unexpected ActorFlow reply type"))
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
