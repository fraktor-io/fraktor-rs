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

//! A sink that restarts the sink it wraps (`RestartSink`, `RestartSink.scala:28-74`).

use super::{BackoffStage, RestartSettings};
use crate::kernel::{
  dsl::{Sink, Source},
  graph_ops::GraphFragment,
  shape::Inlet,
  substream::{sink::SubSink, source::SubSource},
  traversal::NotUsed,
};

/// Wraps a [`Sink`] and starts a new one after it has cancelled, with a growing wait in between.
///
/// The elements that a sink has taken and not handled when it cancels are lost. Once upstream has ended,
/// no further sink is started.
pub struct RestartSink;

impl RestartSink {
  /// Starts a sink from `factory` again after each cancellation (`RestartSink.withBackoff`,
  /// `RestartSink.scala:49`).
  #[must_use]
  pub fn with_backoff<In: Send + 'static, Mat: Send + 'static>(
    settings: RestartSettings,
    factory: impl Fn() -> Sink<In, Mat> + Send + Sync + 'static,
  ) -> Sink<In, NotUsed> {
    let stage = BackoffStage::new(
      "RestartWithBackoffSink",
      (1, 0),
      |stage| Inlet::new(stage, 0),
      settings,
      false,
      move |_attributes, elements: SubSource<In>, _unused: SubSink<NotUsed>| {
        Ok(Source::from_stage("subSource", elements).to(factory()))
      },
    );
    Sink::from_graph(GraphFragment::from_stage(stage))
  }
}
