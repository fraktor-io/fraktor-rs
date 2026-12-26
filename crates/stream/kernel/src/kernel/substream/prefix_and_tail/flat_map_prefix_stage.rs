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

//! Prefix-driven nested flow (`FlatMapPrefix`, `FlatMapPrefix.scala:28-203`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::mem;

use crate::kernel::{
  error::{NeverMaterializedError, StreamError},
  operators::{basic_sources_sinks::SinkValue, FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::{
    sink::{SubSink, SubSinkInlet, SubSinkInletHandler},
    source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
    substream_outlet::pull_in,
  },
  sync::Arc,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
/// Binds the nested flow and returns its value, or `None` when there is no flow for the prefix.
type FactoryDyn<In, Out, M> =
  dyn Fn(&StageContext<'_>, Vec<In>, SubSource<In>, SubSink<Out>) -> Result<Option<M>, StreamError> + Send + Sync;

/// Accumulates the first `n` elements, then binds a nested flow to the rest of the stream
/// (`flatMapPrefix`).
///
/// The factory receives the prefix with the [`SubSource`] of the remaining input and the
/// [`SubSink`] of the output, and materializes the nested flow between them. Its result completes
/// the stage's [`SinkValue`]. When the nested flow is never materialized, the value fails with
/// [`NeverMaterializedError`], or with `AbruptStageTerminationError` when the stage stops
/// abruptly.
pub struct FlatMapPrefixStage<In, Out, M> {
  n: usize,
  propagate_to_nested_materialization: bool,
  factory: Arc<FactoryDyn<In, Out, M>>,
}

impl<In, Out, M> FlatMapPrefixStage<In, Out, M> {
  /// Creates the stage accumulating `n` elements before calling `factory`, with the default
  /// `EagerCancellation` policy.
  #[must_use]
  pub fn new(
    n: usize,
    factory: impl Fn(Vec<In>, SubSource<In>, SubSink<Out>) -> Result<M, StreamError> + Send + Sync + 'static,
  ) -> Self {
    Self::binding(n, move |_, prefix, source, sink| factory(prefix, source, sink).map(Some))
  }

  /// Creates the stage with a `factory` that also reaches the running stage.
  pub(crate) fn binding(
    n: usize,
    factory: impl Fn(&StageContext<'_>, Vec<In>, SubSource<In>, SubSink<Out>) -> Result<Option<M>, StreamError>
      + Send
      + Sync
      + 'static,
  ) -> Self {
    let factory: Box<FactoryDyn<In, Out, M>> = Box::new(factory);
    Self { n, propagate_to_nested_materialization: false, factory: Arc::from(factory) }
  }

  /// Configures whether a downstream cancellation before materialization is deferred to the
  /// nested flow (`PropagateToNested`) instead of cancelling the stage (`EagerCancellation`).
  #[must_use]
  pub const fn with_propagate_to_nested_materialization(mut self, propagate: bool) -> Self {
    self.propagate_to_nested_materialization = propagate;
    self
  }
}

struct Core<In, Out, M> {
  left: usize,
  prefix: Vec<In>,
  nested: Option<(SubSourceOutlet<In>, SubSinkInlet<Out>)>,
  downstream_cause: Option<Option<StreamError>>,
  propagate: bool,
  factory: Arc<FactoryDyn<In, Out, M>>,
  value: SinkValue<M>,
}

impl<In: Send + 'static, Out: Send + 'static, M: Send + 'static> Core<In, Out, M> {
  fn materialize_flow(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = SubSourceOutlet::new(cx, NestedPorts);
    let sink = SubSinkInlet::new(cx, NestedPorts);
    match (self.factory)(cx, mem::take(&mut self.prefix), source.source(), sink.sink()) {
      | Ok(Some(mat)) => self.value.complete(Ok(mat)),
      | Ok(None) => self.value.complete(Err(StreamError::from_error(NeverMaterializedError::new(None)))),
      | Err(err) => {
        self.value.complete(Err(StreamError::from_error(NeverMaterializedError::new(Some(err.clone())))));
        cx.fail_stage(err);
        return Ok(());
      },
    }
    if let Some(cause) = self.downstream_cause.take() {
      sink.cancel(cause);
    }
    if cx.is_closed_in(IN) {
      source.complete();
    }
    if cx.is_available_out(OUT) {
      sink.pull()?;
    }
    self.nested = Some((source, sink));
    Ok(())
  }
}

struct Handler<In, Out, M>(SharedCore<Core<In, Out, M>>);

impl<In: Send + 'static, Out: Send + 'static, M: Send + 'static> InHandler for Handler<In, Out, M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<In>(IN)?;
    self.0.run(|core| {
      if let Some((source, _)) = &core.nested {
        return source.push(element);
      }
      core.prefix.push(element);
      core.left = core.left.saturating_sub(1);
      if core.left == 0 {
        return core.materialize_flow(cx);
      }
      pull_in(cx, IN)
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| match &core.nested {
      | Some((source, _)) => {
        source.complete();
        Ok(())
      },
      | None => core.materialize_flow(cx),
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.0.run(|core| {
      match &core.nested {
        | Some((source, _)) => source.fail(err),
        | None => {
          core.value.complete(Err(StreamError::from_error(NeverMaterializedError::new(Some(err.clone())))));
          cx.fail_stage(err);
        },
      }
      Ok(())
    })
  }
}

impl<In: Send + 'static, Out: Send + 'static, M: Send + 'static> OutHandler for Handler<In, Out, M> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.run(|core| match &core.nested {
      | Some((_, sink)) if sink.has_been_pulled() || sink.is_closed() => Ok(()),
      | Some((_, sink)) => sink.pull(),
      | None if core.left == 0 => core.materialize_flow(cx),
      | None => pull_in(cx, IN),
    })
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.run(|core| {
      if let Some((_, sink)) = &core.nested {
        sink.cancel(cause);
        return Ok(());
      }
      if !core.propagate {
        core.value.complete(Err(StreamError::from_error(NeverMaterializedError::new(cause.clone()))));
        cx.cancel_stage(cause);
        return Ok(());
      }
      core.downstream_cause = Some(cause);
      if core.left == 0 {
        return core.materialize_flow(cx);
      }
      pull_in(cx, IN)
    })
  }
}

struct NestedPorts;

impl<In: Send + 'static> SubSourceOutletHandler<In> for NestedPorts {
  fn on_pull(&mut self, cx: &mut StageContext<'_>, _outlet: &SubSourceOutlet<In>) -> Result<(), StreamError> {
    pull_in(cx, IN)
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _outlet: &SubSourceOutlet<In>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    if !cx.is_closed_in(IN) {
      cx.cancel(IN, cause);
    }
    Ok(())
  }
}

impl<Out: Send + 'static> SubSinkInletHandler<Out> for NestedPorts {
  fn on_push(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<Out>) -> Result<(), StreamError> {
    let element = inlet.grab()?;
    cx.push(OUT, element).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>, _inlet: &SubSinkInlet<Out>) -> Result<(), StreamError> {
    cx.complete(OUT);
    Ok(())
  }

  fn on_upstream_failure(
    &mut self,
    cx: &mut StageContext<'_>,
    _inlet: &SubSinkInlet<Out>,
    error: StreamError,
  ) -> Result<(), StreamError> {
    cx.fail(OUT, error);
    Ok(())
  }
}

impl<In: Send + 'static, Out: Send + 'static, M: Send + 'static> FlowStage for FlatMapPrefixStage<In, Out, M> {
  type Mat = SinkValue<M>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let value = SinkValue::new();
    let shared = SharedCore::new(
      Core {
        left: self.n,
        prefix: Vec::with_capacity(self.n),
        nested: None,
        downstream_cause: None,
        propagate: self.propagate_to_nested_materialization,
        factory: self.factory.clone(),
        value: value.clone(),
      },
      "flatMapPrefix",
    );
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("flatMapPrefix");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(IN.index(), Box::new(Handler(shared.clone())));
    logic.set_out_handler(OUT.index(), Box::new(Handler(shared)));
    let stopped = value.clone();
    logic.set_post_stop(move || stopped.abort("flatMapPrefix"));
    Ok((logic, value))
  }
}

impl<In: Send + 'static, Out: Send + 'static, M: Send + 'static> TypedFlowStage for FlatMapPrefixStage<In, Out, M> {
  type In = In;
  type Out = Out;
}
