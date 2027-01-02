// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `Source.actorRef` and `Source.actorRefWithBackpressure` (`Source.scala:753-793`).

use core::any::Any;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message, UserValue};
use fraktor_stream_domain::graph_ops::PortName;

use super::{source_stage_graph::SourceStageGraph, Source};
use crate::kernel::{
  actor_interop::{
    ActorRefBackpressureSource, ActorRefSource, CompletionMatcher, FailureMatcher, StageMessage, StageTarget,
  },
  graph_ops::GraphFragment,
  operators::{OverflowStrategy, SourceStage},
};

/// Both stages name their outlet so (`ActorRefSource.scala:42`, `ActorRefBackpressureSource.scala:39`).
const OUTLET: PortName = PortName::new("actorRefSource", "out");

impl<Out: Any + Clone + Send + Sync> Source<Out> {
  /// Creates a source that emits the messages sent to the [`ActorRef`] it materializes, and buffers up
  /// to `buffer_size` of them while there is no demand (`Source.actorRef`, `Source.scala:753-761`).
  ///
  /// A message that `completion_matcher` matches completes the stream, and one that `failure_matcher`
  /// matches fails it at once. With a `buffer_size` of 0, messages without demand are dropped.
  ///
  /// # Panics
  ///
  /// Panics if `overflow_strategy` is [`OverflowStrategy::Backpressure`].
  #[must_use]
  pub fn actor_ref(
    completion_matcher: CompletionMatcher,
    failure_matcher: FailureMatcher,
    buffer_size: u32,
    overflow_strategy: OverflowStrategy,
  ) -> Source<Out, ActorRef> {
    let stage = ActorRefSource::<Out>::new(completion_matcher, failure_matcher, buffer_size, overflow_strategy);
    Self::of_actor("actorRefSource", stage)
  }

  /// Creates a source that emits the messages sent to the [`ActorRef`] it materializes, and answers the
  /// sender of each one with `ack_message` once it is emitted (`Source.actorRefWithBackpressure`,
  /// `Source.scala:788-793`).
  ///
  /// A message that arrives before the acknowledgement of the one before it fails the stream.
  #[must_use]
  pub fn actor_ref_with_backpressure(
    ack_message: Message,
    completion_matcher: CompletionMatcher,
    failure_matcher: FailureMatcher,
  ) -> Source<Out, ActorRef> {
    Self::actor_ref_with_ack(None, ack_message, completion_matcher, failure_matcher)
  }

  /// Creates the source of [`Self::actor_ref_with_backpressure`] that sends its acknowledgements to
  /// `ack_to`, if given, instead of the sender (`Source.actorRefWithAck`, `Source.scala:766-772`).
  ///
  /// It is `private[pekko]` in Pekko, where the typed `ActorSource` calls it
  /// (`ActorSource.scala:101-107`). Here it is public, because that caller is another crate.
  #[must_use]
  pub fn actor_ref_with_ack(
    ack_to: Option<StageTarget>,
    ack_message: impl Into<StageMessage>,
    completion_matcher: CompletionMatcher,
    failure_matcher: FailureMatcher,
  ) -> Source<Out, ActorRef> {
    // The conversion of the acknowledgement may run code of the user, whose panic unwinds through the others.
    let ack_to = UserValue::new(ack_to);
    let completion_matcher = UserValue::new(completion_matcher);
    let failure_matcher = UserValue::new(failure_matcher);
    let ack_message = ack_message.into();
    let stage = ActorRefBackpressureSource::<Out>::acking(
      ack_to.into_inner(),
      ack_message,
      completion_matcher.into_inner(),
      failure_matcher.into_inner(),
    );
    Self::of_actor("actorRefWithBackpressureSource", stage)
  }

  fn of_actor(label: &'static str, stage: impl SourceStage<Mat = ActorRef>) -> Source<Out, ActorRef> {
    Source::from_graph(GraphFragment::from_stage(SourceStageGraph::new(label, OUTLET, stage)))
  }
}
