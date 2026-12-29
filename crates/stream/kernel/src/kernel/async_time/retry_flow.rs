// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Flows that retry single elements (`RetryFlow`, `RetryFlow.scala`).

use core::time::Duration;

use super::{FlowWithContext, RetryFlowCoordinator};
use crate::kernel::{
  dsl::Flow,
  graph_ops::{BidiFlow, GraphFragment},
  traversal::{Keep, NotUsed},
};

/// Wraps a flow and sends an element through it again, with a growing wait, while a decision
/// function asks for it.
///
/// The wrapped flow must emit exactly one element for each element, in order. It gets the next
/// element only after the current one is finished. A flow that drops elements blocks the stream, and
/// one that emits an element too many fails it.
pub struct RetryFlow;

impl RetryFlow {
  /// Retries the elements of `flow` at most `max_retries` times, and keeps its materialized value
  /// (`RetryFlow.withBackoff`, `RetryFlow.scala:51`).
  #[must_use]
  pub fn with_backoff<In: Clone + Send + 'static, Out: Send + 'static, Mat: Send + 'static>(
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
    max_retries: i32,
    flow: Flow<In, Out, Mat>,
    decide_retry: impl Fn(&In, &Out) -> Option<In> + Send + Sync + 'static,
  ) -> Flow<In, Out, Mat> {
    let coordinator = RetryFlowCoordinator::new(min_backoff, max_backoff, random_factor, max_retries, decide_retry);
    let coordination: BidiFlow<In, In, Out, Out, NotUsed> = GraphFragment::from_stage(coordinator);
    Flow::from_graph(coordination.join_mat(flow.into_graph(), Keep::right))
  }

  /// Retries the elements of a flow with context; `decide_retry` sees the contexts as well
  /// (`RetryFlow.withBackoffAndContext`, `RetryFlow.scala:89`).
  #[must_use]
  pub fn with_backoff_and_context<
    In: Clone + Send + 'static,
    CtxIn: Clone + Send + 'static,
    Out: Send + 'static,
    CtxOut: Send + 'static,
    Mat: Send + 'static,
  >(
    min_backoff: Duration,
    max_backoff: Duration,
    random_factor: f64,
    max_retries: i32,
    flow: FlowWithContext<(In, CtxIn), Out, CtxOut, Mat>,
    decide_retry: impl Fn(&(In, CtxIn), &(Out, CtxOut)) -> Option<(In, CtxIn)> + Send + Sync + 'static,
  ) -> FlowWithContext<(In, CtxIn), Out, CtxOut, Mat> {
    FlowWithContext::from_tuples(Self::with_backoff(
      min_backoff,
      max_backoff,
      random_factor,
      max_retries,
      flow.as_flow(),
      decide_retry,
    ))
  }
}
