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

//! Stage behind `fromMaterializer` (`SetupSourceStage`, `SetupFlowStage`, `SetupStage.scala:34-128`).

use alloc::{boxed::Box, vec::Vec};

use super::RunnableGraph;
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  materializer::StreamMaterializer,
  operators::basic_sources_sinks::SinkValue,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::{
    sink::{SubSink, SubSinkInlet, SubSinkInletHandler},
    source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
  },
  sync::{Arc, LockCell},
};

/// Name of the stage (`DefaultAttributes`, `SetupStage.scala:41,95`).
pub(crate) const SETUP: &str = "setup";

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type ConnectFn<In, Out, M> = dyn Fn(&StreamMaterializer, &Attributes, SubSource<In>, SubSink<Out>) -> Result<RunnableGraph<M>, StreamError>
  + Send
  + Sync;

/// Creates a graph when the stage starts and runs it fused into the island of the stage.
///
/// `connect` closes the created graph with the source that carries the elements of the inlet and with
/// the sink that feeds the outlet. The materialized value of the graph completes the one of this stage.
pub(crate) struct SetupStage<S, In, Out, M> {
  inlets: usize,
  outlets: usize,
  shape: fn(usize) -> S,
  /// Name of the ports towards the created graph.
  port_name: &'static str,
  connect: Arc<ConnectFn<In, Out, M>>,
}

impl<S, In, Out, M> SetupStage<S, In, Out, M> {
  pub(crate) fn new(
    (inlets, outlets): (usize, usize),
    shape: fn(usize) -> S,
    port_name: &'static str,
    connect: impl Fn(&StreamMaterializer, &Attributes, SubSource<In>, SubSink<Out>) -> Result<RunnableGraph<M>, StreamError>
      + Send
      + Sync
      + 'static,
  ) -> Self {
    let connect: Box<ConnectFn<In, Out, M>> = Box::new(connect);
    Self { inlets, outlets, shape, port_name, connect: Arc::from(connect) }
  }
}

/// A port towards the created graph, which exists from the start of the stage.
struct InnerPort<P>(Arc<LockCell<Option<P>>>);

impl<P> Clone for InnerPort<P> {
  fn clone(&self) -> Self {
    Self(self.0.clone())
  }
}

impl<P: Clone> InnerPort<P> {
  fn new() -> Self {
    Self(Arc::new(LockCell::new(None)))
  }

  fn open(&self, port: P) {
    drop(self.0.with(|slot| slot.replace(port)));
  }

  fn get(&self) -> Result<P, StreamError> {
    self.0.with(|slot| slot.clone()).ok_or_else(|| StreamError::from_message("the setup stage has not started"))
  }
}

struct OuterIn<In>(InnerPort<SubSourceOutlet<In>>);

impl<In: Send + 'static> InHandler for OuterIn<In> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.get()?.push(cx.grab::<In>(IN)?)
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.get()?.complete();
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.get()?.fail(error);
    Ok(())
  }
}

struct OuterOut<Out>(InnerPort<SubSinkInlet<Out>>);

impl<Out: Send + 'static> OutHandler for OuterOut<Out> {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.get()?.pull()
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.0.get()?.cancel(cause);
    Ok(())
  }
}

struct InnerDemand;

impl<In: Send + 'static> SubSourceOutletHandler<In> for InnerDemand {
  fn on_pull(&mut self, cx: &mut StageContext<'_>, _outlet: &SubSourceOutlet<In>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _outlet: &SubSourceOutlet<In>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    cx.cancel(IN, cause);
    Ok(())
  }
}

struct InnerElements;

impl<Out: Send + 'static> SubSinkInletHandler<Out> for InnerElements {
  fn on_push(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<Out>) -> Result<(), StreamError> {
    cx.push(OUT, inlet.grab()?).map_err(StreamError::from_protocol)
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

impl<S, In, Out, M> GraphStage for SetupStage<S, In, Out, M>
where
  S: 'static,
  In: Send + 'static,
  Out: Send + 'static,
  M: Send + 'static,
{
  type Shape = S;
  type Mat = SinkValue<M>;

  fn inlet_count(&self) -> usize {
    self.inlets
  }

  fn outlet_count(&self) -> usize {
    self.outlets
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label(SETUP);
    let (inner_in, inner_out) = (InnerPort::new(), InnerPort::new());
    if self.inlets > 0 {
      logic.set_in_handler(0, Box::new(OuterIn(inner_in.clone())));
    }
    if self.outlets > 0 {
      logic.set_out_handler(0, Box::new(OuterOut(inner_out.clone())));
    }
    let promise = SinkValue::new();
    let (materialized, stopped) = (promise.clone(), promise.clone());
    let (connect, attributes, port_name) = (self.connect.clone(), cx.inherited().clone(), self.port_name);
    logic.set_pre_start(move |cx| {
      let result = run_created_graph(cx, port_name, connect.as_ref(), &attributes, &inner_in, &inner_out);
      let failure = result.as_ref().err().cloned();
      materialized.complete(result);
      failure.map_or(Ok(()), Err)
    });
    logic.set_post_stop(move || stopped.abort(SETUP));
    Ok((logic, promise))
  }
}

/// Runs what the factory creates. A panic of the factory or of the materialization is an error, as
/// one `try` covers both (`SetupStage.scala:72-83,116-125`).
fn run_created_graph<In: Send + 'static, Out: Send + 'static, M: Send + 'static>(
  cx: &mut StageContext<'_>,
  port_name: &'static str,
  connect: &ConnectFn<In, Out, M>,
  attributes: &Attributes,
  inner_in: &InnerPort<SubSourceOutlet<In>>,
  inner_out: &InnerPort<SubSinkInlet<Out>>,
) -> Result<M, StreamError> {
  let host = cx
    .sub_fusing_materializer()
    .cloned()
    .ok_or_else(|| StreamError::from_message("fromMaterializer needs a materializer that runs its island"))?;
  let outlet = SubSourceOutlet::new(cx, port_name, InnerDemand);
  let inlet = SubSinkInlet::new(cx, port_name, InnerElements);
  inner_in.open(outlet.clone());
  inner_out.open(inlet.clone());
  let created = StreamError::catching(|| connect(host.delegate(), attributes, outlet.source(), inlet.sink()));
  let graph = created.and_then(|graph| graph)?.under(attributes).closed()?;
  StreamError::catching(|| host.materialize_graph(&graph)).and_then(|value| value)
}
