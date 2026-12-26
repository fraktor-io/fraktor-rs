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

//! A source that restarts the source it wraps (`RestartSource`, `RestartSource.scala:28-96`).

use super::{BackoffStage, RestartSettings};
use crate::kernel::{
  dsl::{Sink, Source},
  graph_ops::GraphFragment,
  shape::Outlet,
  substream::{sink::SubSink, source::SubSource},
  traversal::NotUsed,
};

/// Wraps a [`Source`] and starts a new one after it has ended, with a growing wait in between.
///
/// The elements that a source has not emitted when it fails are lost. A cancellation by downstream ends
/// the running source, and no further one is started.
pub struct RestartSource;

impl RestartSource {
  /// Starts a source from `factory` again after each completion and each failure
  /// (`RestartSource.withBackoff`, `RestartSource.scala:46`).
  #[must_use]
  pub fn with_backoff<Out: Send + 'static, Mat: Send + 'static>(
    settings: RestartSettings,
    factory: impl Fn() -> Source<Out, Mat> + Send + Sync + 'static,
  ) -> Source<Out> {
    Self::restarting(settings, false, factory)
  }

  /// Starts a source from `factory` again after each failure, and completes with the source that
  /// completes (`RestartSource.onFailuresWithBackoff`, `RestartSource.scala:64`).
  #[must_use]
  pub fn on_failures_with_backoff<Out: Send + 'static, Mat: Send + 'static>(
    settings: RestartSettings,
    factory: impl Fn() -> Source<Out, Mat> + Send + Sync + 'static,
  ) -> Source<Out> {
    Self::restarting(settings, true, factory)
  }

  fn restarting<Out: Send + 'static, Mat: Send + 'static>(
    settings: RestartSettings,
    only_on_failures: bool,
    factory: impl Fn() -> Source<Out, Mat> + Send + Sync + 'static,
  ) -> Source<Out> {
    let stage = BackoffStage::new(
      "RestartWithBackoffSource",
      (0, 1),
      |stage| Outlet::new(stage, 0),
      settings,
      only_on_failures,
      move |_attributes, _unused: SubSource<NotUsed>, elements: SubSink<Out>| {
        Ok(factory().to(Sink::from_stage(elements)).map_materialized_value(|_| NotUsed))
      },
    );
    Source::from_graph(GraphFragment::from_stage(stage))
  }
}
