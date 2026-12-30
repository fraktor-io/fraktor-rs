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

//! Single-DSL type bindings corresponding to `ActorFlowCompileTest.java`.
//!
//! The upstream class has no `@Test`: it only has to compile. The two stream pipelines are built
//! but not run, and start from a finite source where upstream uses `Source.repeat`.
extern crate fraktor_actor;

use std::{fmt::Display, time::Duration};

use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, RunnableGraph, Sink, Source},
  graph_ops::GraphFlow,
  traversal::NotUsed,
};
use fraktor_stream_typed_kernel::actor_flow::ActorFlow;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone)]
struct Reply {
  msg: String,
}

/// `Asking` for `A = Reply`, `AskingWithStatus` for `A = StatusReply<String>`.
struct Question<A> {
  _payload: String,
  _reply_to: ActorRef<A>,
}

impl<A> Question<A> {
  fn new(payload: String, reply_to: ActorRef<A>) -> Self {
    Self { _payload: payload, _reply_to: reply_to }
  }

  /// Accepts more than the element type, as `Function2<Object, ..>` does upstream.
  fn from_display(payload: impl Display, reply_to: ActorRef<A>) -> Self {
    Self::new(payload.to_string(), reply_to)
  }
}

fn plain<A>(flow: GraphFlow<String, A, NotUsed>) -> GraphFlow<String, A, NotUsed> {
  flow
}

fn contextual<A>(flow: GraphFlow<(String, i64), (A, i64), NotUsed>) -> GraphFlow<(String, i64), (A, i64), NotUsed> {
  flow
}

fn timeout() -> Timeout {
  Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
}

// ActorFlowCompileTest.java:69-122
#[test]
fn actor_flow_compile_bindings() {
  let mut kit = ActorTestKit::new("ActorFlowCompile");
  let target = kit.spawn(Behaviors::ignore::<Question<Reply>>());
  let status = kit.spawn(Behaviors::ignore::<Question<StatusReply<String>>>());
  let timeout = timeout();

  // :84, :87-88, :90-92
  let ask = plain::<Reply>(ActorFlow::ask(2, &target, timeout, Question::new).unwrap());
  plain::<Reply>(ActorFlow::ask(2, &target, timeout, |msg, to| Question { _payload: msg, _reply_to: to }).unwrap());
  plain::<String>(
    ActorFlow::ask_with_status(2, &status, timeout, |msg, to| Question { _payload: msg, _reply_to: to }).unwrap(),
  );

  // :94
  let _asked: RunnableGraph<NotUsed> = Source::single("hello".to_owned())
    .via(Flow::from_graph(ask))
    .via(Flow::from_function(|reply: Reply| reply.msg))
    .to(Sink::<String, _>::ignore());

  // :100-101, :104-106, :108-114
  let ask_with_context = contextual::<Reply>(ActorFlow::ask_with_context(2, &target, timeout, Question::new).unwrap());
  contextual::<Reply>(
    ActorFlow::ask_with_context(2, &target, timeout, |msg, to| Question { _payload: msg, _reply_to: to }).unwrap(),
  );
  contextual::<String>(
    ActorFlow::ask_with_status_and_context(2, &status, timeout, |msg, to| Question { _payload: msg, _reply_to: to })
      .unwrap(),
  );

  // :116-120
  let _asked_with_context: RunnableGraph<NotUsed> = Source::single(("hello".to_owned(), 0_i64))
    .via(Flow::from_graph(ask_with_context))
    .via(Flow::from_function(|(reply, _index): (Reply, i64)| reply.msg))
    .to(Sink::<String, _>::ignore());

  kit.shutdown_test_kit();
}

// ActorFlowCompileTest.java:124-147: one factory that accepts more than the element type serves the
// flow without a context and the flow with one.
#[test]
fn actor_flow_pre_typed_message_factory_bindings() {
  let mut kit = ActorTestKit::new("ActorFlowCompileFactories");
  let target = kit.spawn(Behaviors::ignore::<Question<Reply>>());
  let status = kit.spawn(Behaviors::ignore::<Question<StatusReply<String>>>());
  let timeout = timeout();

  let make_message = Question::<Reply>::from_display;
  let make_status_message = Question::<StatusReply<String>>::from_display;

  plain::<Reply>(ActorFlow::ask(2, &target, timeout, make_message).unwrap());
  plain::<String>(ActorFlow::ask_with_status(2, &status, timeout, make_status_message).unwrap());
  contextual::<Reply>(ActorFlow::ask_with_context(2, &target, timeout, make_message).unwrap());
  contextual::<String>(ActorFlow::ask_with_status_and_context(2, &status, timeout, make_status_message).unwrap());

  kit.shutdown_test_kit();
}
