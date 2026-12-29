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

//! `Source.lazySource` (`LazySource.scala:31-101`).

use alloc::{boxed::Box, vec, vec::Vec};

use crate::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::{NeverMaterializedError, StreamError},
  operators::{basic_sources_sinks::SinkValue, SourceStage},
  shape::OutletId,
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  substream::sink::{SubSink, SubSinkInlet, SubSinkInletHandler},
  sync::Arc,
};

const OUT: OutletId = OutletId::new(0);

type LazyFactory<T, M> = dyn Fn() -> Result<Source<T, M>, StreamError> + Send + Sync;

/// A source that calls its factory on the first downstream pull and runs the [`Source`] that the
/// factory creates in the same island, one element for each pull.
///
/// It completes or fails together with the created source, without another pull. Its materialized
/// value completes with the one of the created source. It fails with the error of the factory or of
/// the materialization, or with [`NeverMaterializedError`] when downstream cancels first.
pub struct LazySource<T, M> {
  factory: Arc<LazyFactory<T, M>>,
}

impl<T, M> LazySource<T, M> {
  /// Creates a lazy source around `factory`.
  #[must_use]
  pub fn new(factory: impl Fn() -> Result<Source<T, M>, StreamError> + Send + Sync + 'static) -> Self {
    let factory: Box<LazyFactory<T, M>> = Box::new(factory);
    Self { factory: Arc::from(factory) }
  }
}

/// Passes on what the created source gives (`LazySource.scala:77`). Its end ends the stage, as the
/// default handlers do (`GraphStage.scala:2128,2134`).
struct Elements;

impl<T: Send + 'static> SubSinkInletHandler<T> for Elements {
  fn on_push(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<T>) -> Result<(), StreamError> {
    cx.push(OUT, inlet.grab()?).map_err(StreamError::from_protocol)
  }
}

struct LazyOut<T, M> {
  factory: Arc<LazyFactory<T, M>>,
  attributes: Attributes,
  promise: SinkValue<M>,
  /// The inlet behind the created source, from the first pull on.
  inner: Option<SubSinkInlet<T>>,
}

impl<T: Send + 'static, M: Send + 'static> LazyOut<T, M> {
  /// Runs `source` in the island of this stage (`LazySource.scala:80`).
  fn materialize(&self, cx: &StageContext<'_>, source: Source<T, M>, sink: SubSink<T>) -> Result<M, StreamError> {
    let host = cx
      .sub_fusing_materializer()
      .ok_or_else(|| StreamError::from_message("lazySource needs a materializer that runs its island"))?;
    let graph = source.to(Sink::from_stage(sink)).under(&self.attributes).closed()?;
    StreamError::catching(|| host.materialize_graph(&graph)).and_then(|value| value)
  }

  /// The first pull (`LazySource.scala:53-88`).
  fn create(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = StreamError::catching(|| (self.factory)())
      .and_then(|source| source)
      .inspect_err(|error| self.promise.complete(Err(error.clone())))?;
    let inner = SubSinkInlet::new(cx, "LazySource", Elements);
    inner.pull()?;
    self.inner = Some(inner.clone());
    let materialized = self.materialize(cx, source, inner.sink());
    if let Err(error) = &materialized {
      inner.cancel(None);
      cx.fail_stage(error.clone());
    }
    self.promise.complete(materialized);
    Ok(())
  }
}

impl<T: Send + 'static, M: Send + 'static> OutHandler for LazyOut<T, M> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match &self.inner {
      | Some(inner) => inner.pull(),
      | None => self.create(cx),
    }
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    match &self.inner {
      | Some(inner) => inner.cancel(cause),
      | None => self.promise.complete(Err(StreamError::from_error(NeverMaterializedError::new(cause)))),
    }
    cx.complete_stage();
    Ok(())
  }
}

impl<T: Send + 'static, M: Send + 'static> SourceStage for LazySource<T, M> {
  type Mat = SinkValue<M>;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_label("LazySource");
    logic.set_attributes(cx.inherited());
    let promise = SinkValue::new();
    let stopped = promise.clone();
    logic.set_post_stop(move || stopped.abort("LazySource"));
    let (factory, attributes) = (self.factory.clone(), cx.inherited().clone());
    logic.set_out_handler(0, Box::new(LazyOut { factory, attributes, promise: promise.clone(), inner: None }));
    Ok((logic, promise))
  }
}
