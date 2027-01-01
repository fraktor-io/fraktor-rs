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

//! What a [`FlattenStage`](super::FlattenStage) gets from its upstream (`StreamOfStreams.scala:49-52`).

use alloc::boxed::Box;

use super::PresentedInner;
use crate::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  operators::value_presented::ValuePresentedSource,
  stage::StageContext,
  substream::sink::SubSink,
  traversal::TraversalBuilder,
};

/// An inner source that a [`FlattenStage`](super::FlattenStage) with elements `T` reads or runs.
pub trait FlattenInput<T>: Send + 'static {
  /// Returns what this source shows of itself. The stage reads that and does not call [`run_into`](Self::run_into)
  /// (`StreamOfStreams.scala:127-150`). By default a source shows nothing and is run.
  fn value_presented(&self) -> Option<PresentedInner<T>> {
    None
  }

  /// Runs the source into `sink` from the stage of `cx`, whose attributes are `attributes`.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] when the source cannot be run, which fails the stage.
  fn run_into(self, sink: SubSink<T>, cx: &StageContext<'_>, attributes: &Attributes) -> Result<(), StreamError>;
}

/// Runs in the island of the stage, beneath its attributes (`attachAndMaterializeSource`,
/// `StreamOfStreams.scala:229-230`, `FlattenConcat.scala:244-247`).
impl<T: Send + 'static, M: Send + 'static> FlattenInput<T> for Source<T, M> {
  /// Finds the same sources as `TraversalBuilder.getValuePresentedSource`, also beneath attributes
  /// (`TraversalBuilder.scala:396-433`).
  fn value_presented(&self) -> Option<PresentedInner<T>> {
    match TraversalBuilder::get_value_presented_source(self.graph())? {
      | ValuePresentedSource::Empty(_) => Some(PresentedInner::Empty),
      | ValuePresentedSource::Single(_) | ValuePresentedSource::Iterable(_) | ValuePresentedSource::Failed(_) => {
        self.presented().map(PresentedInner::from)
      },
    }
  }

  fn run_into(self, sink: SubSink<T>, cx: &StageContext<'_>, attributes: &Attributes) -> Result<(), StreamError> {
    let host = cx
      .sub_fusing_materializer()
      .ok_or_else(|| StreamError::from_message("a flattened source needs a materializer that runs its island"))?;
    let graph = self.to(Sink::from_stage(sink)).under(attributes).closed()?;
    host.materialize_graph(&graph).map(drop)
  }
}

/// An inner source that a function wires into the [`SubSink`] of the stage, wherever it runs.
pub type FlattenSubSource<T> = Box<dyn FnOnce(SubSink<T>) -> Result<(), StreamError> + Send>;

impl<T: 'static> FlattenInput<T> for FlattenSubSource<T> {
  fn run_into(self, sink: SubSink<T>, _: &StageContext<'_>, _: &Attributes) -> Result<(), StreamError> {
    self(sink)
  }
}
