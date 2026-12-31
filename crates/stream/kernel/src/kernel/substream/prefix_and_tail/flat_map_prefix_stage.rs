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

use fraktor_stream_domain::substream::{FlatMapPrefixCancel, FlatMapPrefixDownstreamAction, NestedCancelPolicy};

use crate::kernel::{
  attributes::{Attributes, NestedMaterializationCancellationPolicy},
  buffer::ElementBuffer,
  dsl::{Flow, Sink, Source},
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
  traversal::Keep,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
/// Creates the nested flow. An error in its value fails the value of the stage and not the stream.
type FactoryDyn<In, Out, M> =
  dyn Fn(Vec<In>) -> Result<Flow<In, Out, Result<M, StreamError>>, StreamError> + Send + Sync;

/// Accumulates the first `n` elements, then runs the rest of the stream through the flow that a
/// factory creates from them (`flatMapPrefix`).
///
/// The created flow gets the elements behind the prefix. It is fused into the island of this stage,
/// beneath the attributes of the stage, and its materialized value completes the stage's
/// [`SinkValue`]. When the flow is never materialized, the value fails with
/// [`NeverMaterializedError`], or with `AbruptStageTerminationError` when the stage stops abruptly.
///
/// The [`NestedMaterializationCancellationPolicy`] attribute decides what a downstream cancellation
/// does before the flow is materialized.
pub struct FlatMapPrefixStage<In, Out, M> {
  n: usize,
  factory: Arc<FactoryDyn<In, Out, M>>,
}

impl<In: Send + 'static, Out: Send + 'static, M: Send + 'static> FlatMapPrefixStage<In, Out, M> {
  /// Creates the stage accumulating `n` elements, or fewer when the upstream completes before,
  /// and calling `factory` with them.
  ///
  /// An error of `factory` fails the stream and is the cause of the [`NeverMaterializedError`].
  #[must_use]
  pub fn new(
    n: usize,
    factory: impl Fn(Vec<In>) -> Result<Flow<In, Out, M>, StreamError> + Send + Sync + 'static,
  ) -> Self {
    Self::flattening(n, move |prefix| factory(prefix).map(|flow| flow.map_materialized_value(Ok)))
  }

  /// Creates the stage with a flow whose materialized value may itself be a failure.
  pub(crate) fn flattening(
    n: usize,
    factory: impl Fn(Vec<In>) -> Result<Flow<In, Out, Result<M, StreamError>>, StreamError> + Send + Sync + 'static,
  ) -> Self {
    let factory: Box<FactoryDyn<In, Out, M>> = Box::new(factory);
    Self { n, factory: Arc::from(factory) }
  }
}

struct Core<In, Out, M> {
  left: usize,
  prefix: ElementBuffer<In>,
  nested: Option<(SubSourceOutlet<In>, SubSinkInlet<Out>)>,
  downstream_cause: Option<Option<StreamError>>,
  policy: NestedCancelPolicy,
  attributes: Attributes,
  factory: Arc<FactoryDyn<In, Out, M>>,
  value: SinkValue<M>,
}

impl<In: Send + 'static, Out: Send + 'static, M: Send + 'static> Core<In, Out, M> {
  /// Creates the nested flow and runs it in the island of this stage (`FlatMapPrefix.scala:165-169`).
  /// A panic of the factory or of the materialization is an error, as one `try` covers both there.
  fn run_nested(
    &mut self,
    cx: &StageContext<'_>,
    source: SubSource<In>,
    sink: SubSink<Out>,
  ) -> Result<Result<M, StreamError>, StreamError> {
    let prefix = self.prefix.take_all();
    let flow = StreamError::catching(|| (self.factory)(prefix)).and_then(|flow| flow)?;
    let graph = Source::from_stage("subSource", source).via_mat(flow, Keep::right).to(Sink::from_stage(sink));
    let host = cx
      .sub_fusing_materializer()
      .ok_or_else(|| StreamError::from_message("flatMapPrefix needs a materializer that runs its island"))?;
    let graph = graph.under(&self.attributes).closed()?;
    StreamError::catching(|| host.materialize_graph(&graph)).and_then(|value| value)
  }

  fn never_materialized(&self, cause: Option<StreamError>) {
    self.value.complete(Err(StreamError::from_error(NeverMaterializedError::new(cause))));
  }

  /// Leaves the prefix phase before the factory and the nested flow run, so that whatever they
  /// trigger already meets the nested ports (`FlatMapPrefix.scala:131-200`).
  fn materialize_flow(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = SubSourceOutlet::new(cx, "FlatMapPrefix.subSource", NestedPorts);
    let sink = SubSinkInlet::new(cx, "FlatMapPrefix.subSink", NestedPorts);
    self.nested = Some((source.clone(), sink.clone()));
    match self.run_nested(cx, source.source(), sink.sink()) {
      | Ok(mat) => self.value.complete(mat),
      | Err(err) => {
        self.nested = None;
        self.never_materialized(Some(err.clone()));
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
      core.prefix.push_back(element);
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
          core.never_materialized(Some(err.clone()));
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
      let cancel = FlatMapPrefixCancel::new(core.nested.is_some(), core.left, cx.has_been_pulled(IN));
      match cancel.on_downstream_finish(core.policy) {
        | FlatMapPrefixDownstreamAction::CancelSubSink => {
          if let Some((_, sink)) = &core.nested {
            sink.cancel(cause);
          }
          Ok(())
        },
        | FlatMapPrefixDownstreamAction::DeferAndPull => {
          core.downstream_cause = Some(cause);
          pull_in(cx, IN)
        },
        | FlatMapPrefixDownstreamAction::DeferAndAwaitInput => {
          core.downstream_cause = Some(cause);
          Ok(())
        },
        | FlatMapPrefixDownstreamAction::DeferAndMaterializeNow => {
          core.downstream_cause = Some(cause);
          core.materialize_flow(cx)
        },
        | FlatMapPrefixDownstreamAction::FailNeverMaterializedAndCancel => {
          core.never_materialized(cause.clone());
          cx.cancel_stage(cause);
          Ok(())
        },
      }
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
    let policy = cx.inherited().get::<NestedMaterializationCancellationPolicy>().copied().unwrap_or_default();
    let shared = SharedCore::new(
      Core {
        left: self.n,
        prefix: ElementBuffer::with_capacity(self.n),
        nested: None,
        downstream_cause: None,
        policy: policy.into(),
        attributes: cx.inherited().clone(),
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
