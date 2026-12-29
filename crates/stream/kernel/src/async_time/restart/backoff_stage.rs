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

//! Stage behind the restart operators (`RestartWithBackoffSource`, `RestartWithBackoffFlow` and
//! `RestartWithBackoffSink`).

use alloc::{boxed::Box, format, vec::Vec};

use super::{BackoffCore, BackoffLog, RestartSettings};
use crate::{
  async_time::{protocol_failure, TimerHandler, TimerKey},
  kernel::{
    attributes::Attributes,
    dsl::RunnableGraph,
    error::StreamError,
    graph_ops::GraphStage,
    operators::SharedCore,
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
    substream::{
      sink::{SubSink, SubSinkInlet, SubSinkInletHandler},
      source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
    },
    sync::Arc,
    traversal::NotUsed,
  },
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type ConnectFn<In, Out> =
  dyn Fn(&Attributes, SubSource<In>, SubSink<Out>) -> Result<RunnableGraph<NotUsed>, StreamError> + Send + Sync;

/// Runs the graph that `connect` creates, and a new one after each end that leads to a restart.
///
/// `connect` closes the graph with the source that carries the elements of the inlet and with the sink
/// that feeds the outlet. An operator without an inlet or an outlet leaves that one unused.
pub(crate) struct BackoffStage<S, In, Out> {
  name: &'static str,
  inlets: usize,
  outlets: usize,
  shape: fn(usize) -> S,
  settings: RestartSettings,
  only_on_failures: bool,
  connect: Arc<ConnectFn<In, Out>>,
}

impl<S, In, Out> BackoffStage<S, In, Out> {
  pub(crate) fn new(
    name: &'static str,
    (inlets, outlets): (usize, usize),
    shape: fn(usize) -> S,
    settings: RestartSettings,
    only_on_failures: bool,
    connect: impl Fn(&Attributes, SubSource<In>, SubSink<Out>) -> Result<RunnableGraph<NotUsed>, StreamError>
      + Send
      + Sync
      + 'static,
  ) -> Self {
    let connect: Box<ConnectFn<In, Out>> = Box::new(connect);
    Self { name, inlets, outlets, shape, settings, only_on_failures, connect: Arc::from(connect) }
  }
}

/// The state with what a start of the wrapped stream needs.
struct Backoff<In, Out> {
  name: &'static str,
  core: SharedCore<BackoffCore<In, Out>>,
  connect: Arc<ConnectFn<In, Out>>,
  attributes: Attributes,
  has_outlet: bool,
}

impl<In, Out> Clone for Backoff<In, Out> {
  fn clone(&self) -> Self {
    Self {
      name: self.name,
      core: self.core.clone(),
      connect: self.connect.clone(),
      attributes: self.attributes.clone(),
      has_outlet: self.has_outlet,
    }
  }
}

impl<In: Send + 'static, Out: Send + 'static> Backoff<In, Out> {
  /// `startGraph`.
  fn start(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let host = cx
      .sub_fusing_materializer()
      .cloned()
      .ok_or_else(|| StreamError::from_message("a restart needs a materializer that runs its island"))?;
    let input = SubSourceOutlet::new(cx, format!("{}.subOut", self.name), WrappedInput(self.core.clone()));
    let output = SubSinkInlet::new(cx, format!("{}.subIn", self.name), WrappedOutput(self.core.clone()));
    let created = StreamError::catching(|| (self.connect)(&self.attributes, input.source(), output.sink()));
    let graph = created.and_then(|graph| graph)?.under(&self.attributes).closed()?;
    host.materialize_graph(&graph)?;
    if self.has_outlet && cx.is_available_out(OUT) {
      output.pull()?;
    }
    self.core.run(|core| {
      core.started((input, output));
      Ok(())
    })
  }
}

impl<In: Send + 'static, Out: Send + 'static> InHandler for Backoff<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| match core.running() {
      | Some((input, _)) if input.is_available() => input.push(cx.grab(IN)?),
      // The element stays in the port until a wrapped stream asks for it.
      | _ => Ok(()),
    })
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.finish();
      match core.running() {
        | Some((input, _)) => input.complete(),
        | None => cx.complete_stage(),
      }
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.finish();
      match core.running() {
        | Some((input, _)) => input.fail(error),
        | None => cx.fail_stage(error),
      }
      Ok(())
    })
  }
}

impl<In: Send + 'static, Out: Send + 'static> OutHandler for Backoff<In, Out> {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.running().map_or(Ok(()), |(_, output)| output.pull()))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.finish();
      match core.running() {
        | Some((_, output)) => output.cancel(cause),
        | None => cx.cancel_stage(cause),
      }
      Ok(())
    })
  }
}

impl<In: Send + 'static, Out: Send + 'static> TimerHandler for Backoff<In, Out> {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.start(cx)?;
    self.core.run(|core| {
      core.restarted();
      Ok(())
    })
  }
}

struct WrappedInput<In, Out>(SharedCore<BackoffCore<In, Out>>);

impl<In: Send + 'static, Out: Send + 'static> SubSourceOutletHandler<In> for WrappedInput<In, Out> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>, outlet: &SubSourceOutlet<In>) -> Result<(), StreamError> {
    if cx.is_available_in(IN) {
      return outlet.push(cx.grab(IN)?);
    }
    if cx.has_been_pulled(IN) {
      return Ok(());
    }
    cx.pull(IN).map_err(protocol_failure)
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _outlet: &SubSourceOutlet<In>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    if self.0.run(|core| Ok(core.ends_with_input(cause.as_ref())))? {
      cx.cancel(IN, cause);
    }
    Ok(())
  }
}

struct WrappedOutput<In, Out>(SharedCore<BackoffCore<In, Out>>);

impl<In: Send + 'static, Out: Send + 'static> SubSinkInletHandler<Out> for WrappedOutput<In, Out> {
  fn on_push(&mut self, cx: &mut StageContext<'_>, inlet: &SubSinkInlet<Out>) -> Result<(), StreamError> {
    cx.push(OUT, inlet.grab()?).map_err(protocol_failure)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>, _inlet: &SubSinkInlet<Out>) -> Result<(), StreamError> {
    if self.0.run(|core| Ok(core.ends_with_output(None)))? {
      cx.complete(OUT);
    }
    Ok(())
  }

  fn on_upstream_failure(
    &mut self,
    cx: &mut StageContext<'_>,
    _inlet: &SubSinkInlet<Out>,
    error: StreamError,
  ) -> Result<(), StreamError> {
    if self.0.run(|core| Ok(core.ends_with_output(Some(&error))))? {
      cx.fail(OUT, error);
    }
    Ok(())
  }
}

impl<S: 'static, In: Send + 'static, Out: Send + 'static> GraphStage for BackoffStage<S, In, Out> {
  type Shape = S;
  type Mat = NotUsed;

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
    let (Some(registry), Some(stage_id)) = (cx.env().timers(), cx.stage_id()) else {
      return Err(StreamError::from_message("a restart needs the stage timers of a running stream"));
    };
    let timers = registry.stage_timers(stage_id);
    let core = BackoffCore::new(self.settings.clone(), self.only_on_failures, timers, BackoffLog::of(self.name, cx));
    let backoff = Backoff {
      name: self.name,
      core: SharedCore::new(core, self.name),
      connect: self.connect.clone(),
      attributes: cx.inherited().clone(),
      has_outlet: self.outlets > 0,
    };
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label(self.name);
    logic.set_attributes(cx.inherited());
    if self.inlets > 0 {
      logic.set_in_handler(IN.index(), Box::new(backoff.clone()));
    }
    if self.outlets > 0 {
      logic.set_out_handler(OUT.index(), Box::new(backoff.clone()));
    }
    let first = backoff.clone();
    logic.set_pre_start(move |cx| first.start(cx));
    registry.install(&mut logic, stage_id, Box::new(backoff));
    Ok((logic, NotUsed))
  }
}
