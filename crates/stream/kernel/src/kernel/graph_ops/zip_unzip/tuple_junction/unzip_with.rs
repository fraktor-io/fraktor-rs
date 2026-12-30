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

//! `UnzipWith` fan-out junction (`Graph.scala:1227-1238`, `UnzipWithApply.scala.template:52-101`).

use alloc::{boxed::Box, format, vec, vec::Vec};
use core::error::Error;

use fraktor_stream_domain::graph_ops::BroadcastDemand;

use super::{ElementTuple, FanOutTupleShape};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{
    port_signals::{cancel_stage, pull_inlet, upstream_pulled},
    GraphStage,
  },
  shape::{Inlet, InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);

type Unzipper<I, T> = Arc<dyn Fn(I) -> Result<T, StreamError> + Send + Sync>;

/// Splits each element into 2 to 22 parts with a function, one for each output (`UnzipWith2` to `UnzipWith22`).
///
/// The function returns the parts as a tuple.
///
/// - **Emits when** all of the outputs stop backpressuring and there is an input element available.
/// - **Backpressures when** any of the outputs backpressures.
/// - **Completes when** upstream completes.
/// - **Cancels when** all downstreams cancel, with the cause of the last one.
///
/// A failure of the function fails the stream, whatever the supervision decider says, as in Pekko.
pub struct UnzipWith<I, T> {
  unzipper: Unzipper<I, T>,
}

impl<I: Send + 'static, T: ElementTuple> UnzipWith<I, T> {
  /// Creates a junction that emits the parts that `unzipper` returns (`UnzipWith.apply`).
  #[must_use]
  pub fn new(unzipper: impl Fn(I) -> T + Send + Sync + 'static) -> Self {
    Self::from_unzipper(move |element| Ok(unzipper(element)))
  }

  /// Creates a junction whose `unzipper` may fail; `Err` fails the stream like a thrown exception.
  #[must_use]
  pub fn try_new<E>(unzipper: impl Fn(I) -> Result<T, E> + Send + Sync + 'static) -> Self
  where
    E: Error + Send + Sync + 'static,
  {
    Self::from_unzipper(move |element| unzipper(element).map_err(StreamError::from_error))
  }

  fn from_unzipper(unzipper: impl Fn(I) -> Result<T, StreamError> + Send + Sync + 'static) -> Self {
    let boxed: Box<dyn Fn(I) -> Result<T, StreamError> + Send + Sync> = Box::new(unzipper);
    Self { unzipper: Arc::from(boxed) }
  }
}

/// `pendingCount` and `downstreamRunning`, which count as in `Broadcast`, and `pending0` to `pending21`.
struct UnzipWithState {
  demand: BroadcastDemand,
  pending: Vec<bool>,
}

struct UnzipWithInHandler<I, T> {
  unzipper: Unzipper<I, T>,
  state: Arc<LockCell<UnzipWithState>>,
}

impl<I: Send + 'static, T: ElementTuple> InHandler for UnzipWithInHandler<I, T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: I = cx.grab(IN)?;
    (self.unzipper)(element)?.push(cx)?;
    self.state.with(|state| {
      for (port, pending) in state.pending.iter_mut().enumerate() {
        *pending |= !cx.is_closed_out(OutletId::new(port));
      }
      state.demand = state.demand.on_push();
    });
    Ok(())
  }
}

struct UnzipWithOutHandler {
  port: usize,
  state: Arc<LockCell<UnzipWithState>>,
}

impl OutHandler for UnzipWithOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let demand = self.state.with(|state| {
      state.pending[self.port] = false;
      state.demand = state.demand.on_pull();
      state.demand
    });
    if demand.should_pull_upstream(false) {
      pull_inlet(cx, IN)?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let demand = self.state.with(|state| {
      let demand = state.demand.on_downstream_finish(false, state.pending[self.port]);
      if let Some(demand) = demand {
        state.demand = demand;
      }
      demand
    });
    match demand {
      | None => cancel_stage(cx, cause),
      | Some(demand) if demand.should_pull_upstream(upstream_pulled(cx, IN)) => pull_inlet(cx, IN)?,
      | Some(_) => {},
    }
    Ok(())
  }
}

impl<I: Send + 'static, T: ElementTuple> GraphStage for UnzipWith<I, T> {
  type Shape = FanOutTupleShape<I, T>;
  type Mat = NotUsed;

  fn initial_attributes(&self) -> Attributes {
    Attributes::name(format!("UnzipWith{}", T::PORTS))
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    usize::from(T::PORTS)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FanOutTupleShape::new(Inlet::new(stage, 0), T::outlets(stage))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let state = Arc::new(LockCell::new(UnzipWithState {
      demand: BroadcastDemand::new(u32::from(T::PORTS)),
      pending: vec![true; self.outlet_count()],
    }));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label(format!("UnzipWith{}", T::PORTS));
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(0, Box::new(UnzipWithInHandler { unzipper: self.unzipper.clone(), state: state.clone() }));
    for port in 0..self.outlet_count() {
      logic.set_out_handler(port, Box::new(UnzipWithOutHandler { port, state: state.clone() }));
    }
    Ok((logic, NotUsed))
  }
}
