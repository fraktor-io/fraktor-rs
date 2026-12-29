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

//! A flow that restarts the flow it wraps (`RestartFlow`, `RestartFlow.scala:28-143`).

use super::{BackoffStage, CancellationDelayAttribute, DelayCancellationStage, RestartSettings};
use crate::kernel::{
  dsl::{Flow, Sink, Source},
  graph_ops::GraphFragment,
  shape::{FlowShape, Inlet, Outlet},
  substream::{sink::SubSink, source::SubSource},
  traversal::NotUsed,
};

/// Wraps a [`Flow`] and starts a new one after it has ended, with a growing wait in between.
///
/// The elements that are inside a flow when it ends are lost. Once upstream or downstream has ended, the
/// running flow is the last one, and its other side goes on until it ends too.
///
/// A flow that fails cancels its input as well, and that may be heard first. A cancellation therefore
/// counts only after the time that [`CancellationDelayAttribute`] gives.
pub struct RestartFlow;

impl RestartFlow {
  /// Starts a flow from `factory` again after each completion, cancellation and failure
  /// (`RestartFlow.withBackoff`, `RestartFlow.scala:58`).
  #[must_use]
  pub fn with_backoff<In: Send + 'static, Out: Send + 'static, Mat: Send + 'static>(
    settings: RestartSettings,
    factory: impl Fn() -> Flow<In, Out, Mat> + Send + Sync + 'static,
  ) -> Flow<In, Out, NotUsed> {
    Self::restarting(settings, false, factory)
  }

  /// Starts a flow from `factory` again only after a failure (`RestartFlow.onFailuresWithBackoff`,
  /// `RestartFlow.scala:80`).
  #[must_use]
  pub fn on_failures_with_backoff<In: Send + 'static, Out: Send + 'static, Mat: Send + 'static>(
    settings: RestartSettings,
    factory: impl Fn() -> Flow<In, Out, Mat> + Send + Sync + 'static,
  ) -> Flow<In, Out, NotUsed> {
    Self::restarting(settings, true, factory)
  }

  fn restarting<In: Send + 'static, Out: Send + 'static, Mat: Send + 'static>(
    settings: RestartSettings,
    only_on_failures: bool,
    factory: impl Fn() -> Flow<In, Out, Mat> + Send + Sync + 'static,
  ) -> Flow<In, Out, NotUsed> {
    let stage = BackoffStage::new(
      "RestartWithBackoffFlow",
      (1, 1),
      |stage| FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
      settings,
      only_on_failures,
      move |attributes, elements: SubSource<In>, results: SubSink<Out>| {
        let delay = attributes.get::<CancellationDelayAttribute>().copied().unwrap_or_default().duration();
        let source = Source::from_stage("subSource", elements).via_stage(DelayCancellationStage::new(delay));
        Ok(source.via(factory()).to(Sink::from_stage(results)))
      },
    );
    Flow::from_graph(GraphFragment::from_stage(stage))
  }
}
