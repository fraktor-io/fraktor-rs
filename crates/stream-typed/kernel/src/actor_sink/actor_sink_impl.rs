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

//! Typed `ActorSink` builders (`ActorSink.scala:24-114`).

use super::ActorSink;
use core::any::Any;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{dsl::Sink, error::StreamError, graph_ops::GraphFragment, traversal::NotUsed};

use super::{TypedActorRefBackpressureSink, TypedActorRefSink};

impl ActorSink {
  /// Creates a [`Sink`] sending stream elements to `target` without backpressure
  /// (`ActorSink.actorRef`).
  #[must_use]
  pub fn actor_ref<T: Any + Clone + Send + Sync + 'static>(
    target: ActorRef<T>,
    on_complete_message: T,
    on_failure_message: impl Fn(StreamError) -> T + Send + Sync + 'static,
  ) -> Sink<T, NotUsed> {
    let stage = TypedActorRefSink::new(target, on_complete_message, on_failure_message);
    Sink::from_graph(GraphFragment::from_stage(stage))
  }

  /// Creates a backpressured [`Sink`] sending init, adapted elements, and terminal messages to
  /// `target` (`ActorSink.actorRefWithBackpressure`).
  #[must_use]
  pub fn actor_ref_with_backpressure<
    T: Any + Send + Sync + 'static,
    M: Any + Clone + Send + Sync + 'static,
    A: Any + Clone + PartialEq + Send + Sync + 'static,
  >(
    target: ActorRef<M>,
    message_adapter: impl Fn(ActorRef<A>, T) -> M + Send + Sync + 'static,
    on_init_message: impl Fn(ActorRef<A>) -> M + Send + Sync + 'static,
    ack_message: Option<A>,
    on_complete_message: M,
    on_failure_message: impl Fn(StreamError) -> M + Send + Sync + 'static,
  ) -> Sink<T, NotUsed> {
    let stage = TypedActorRefBackpressureSink::new(
      target,
      message_adapter,
      on_init_message,
      ack_message,
      on_complete_message,
      on_failure_message,
    );
    Sink::from_graph(GraphFragment::from_stage(stage))
  }
}
