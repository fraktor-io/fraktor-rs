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

//! Single-DSL type bindings corresponding to ActorFlowCompileTest.java.
extern crate fraktor_actor;

use std::time::Duration;

use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors, pattern::StatusReply};
use fraktor_stream_kernel::kernel::{graph_ops::GraphFlow, traversal::NotUsed};
use fraktor_stream_typed_kernel::actor_flow::ActorFlow;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone)]
struct Reply;
type Question<A> = (String, ActorRef<A>);
fn question<A>(input: String, to: ActorRef<A>) -> Question<A> {
  (input, to)
}
fn plain<A>(_: GraphFlow<String, A, NotUsed>) {}
fn contextual<A>(_: GraphFlow<(String, i64), (A, i64), NotUsed>) {}

#[test]
fn actor_flow_compile_bindings() {
  let mut kit = ActorTestKit::new("ActorFlowCompile");
  let target = kit.spawn(Behaviors::ignore::<Question<Reply>>());
  let status = kit.spawn(Behaviors::ignore::<Question<StatusReply<String>>>());
  let timeout = Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  plain::<Reply>(ActorFlow::ask(2, &target, timeout, question).unwrap());
  plain::<Reply>(ActorFlow::ask(2, &target, timeout, |s, to| (s, to)).unwrap());
  contextual::<Reply>(ActorFlow::ask_with_context(2, &target, timeout, question).unwrap());
  contextual::<Reply>(ActorFlow::ask_with_context(2, &target, timeout, |s, to| (s, to)).unwrap());
  plain::<String>(ActorFlow::ask_with_status(2, &status, timeout, question).unwrap());
  contextual::<String>(ActorFlow::ask_with_status_and_context(2, &status, timeout, question).unwrap());
  kit.shutdown_test_kit();
}
