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

//! `ZipLatest` fan-in junction (`Graph.scala:1111-1145`, `ZipLatestWithApply.scala.template:38-136`).

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use super::FanInShape2;
use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{pull_inlet, push_element, try_pull_inlet},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const IN0: InletId = InletId::new(0);
const IN1: InletId = InletId::new(1);
const OUT: OutletId = OutletId::new(0);

/// Emits the latest element of each input once both have produced one, then again whenever either
/// produces a new element (`ZipLatest`).
///
/// With `eager_complete` the stage completes when any input completes; otherwise it waits for all
/// inputs. An input that completes before producing anything completes the stage at once.
pub struct ZipLatest<A, B> {
  eager_complete: bool,
  _marker: PhantomData<fn() -> (A, B)>,
}

impl<A, B> ZipLatest<A, B> {
  /// Creates a zip-latest (`ZipLatest.apply`, `Graph.scala:1116`).
  #[must_use]
  pub const fn new(eager_complete: bool) -> Self {
    Self { eager_complete, _marker: PhantomData }
  }
}

struct ZipLatestState<A, B> {
  left: Option<A>,
  right: Option<B>,
  upstreams_to_wait: u8,
  waiting_for_tuple: bool,
  stale: bool,
}

impl<A, B> ZipLatestState<A, B> {
  const fn has_all_values(&self) -> bool {
    self.left.is_some() && self.right.is_some()
  }

  const fn will_shut_down(&self) -> bool {
    self.upstreams_to_wait == 0
  }
}

type Shared<A, B> = Arc<LockCell<ZipLatestState<A, B>>>;

fn push_output<A: Clone + Send + 'static, B: Clone + Send + 'static>(
  cx: &mut StageContext<'_>,
  state: &Shared<A, B>,
) -> Result<(), StreamError> {
  let (left, right) = state.with(|state| (state.left.take(), state.right.take()));
  let (Some(left), Some(right)) = (left, right) else {
    return Err(StreamError::from_message("ZipLatest pushed before both inputs produced an element"));
  };
  let pair = (left.clone(), right.clone());
  let will_shut_down = state.with(|state| {
    state.left = Some(left);
    state.right = Some(right);
    state.will_shut_down()
  });
  push_element(cx, OUT, pair)?;
  if will_shut_down {
    cx.complete_stage();
  }
  state.with(|state| state.stale = true);
  Ok(())
}

fn try_pull_all(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  try_pull_inlet(cx, IN0)?;
  try_pull_inlet(cx, IN1)
}

struct ZipLatestInHandler<A, B> {
  inlet: InletId,
  eager_complete: bool,
  state: Shared<A, B>,
}

impl<A: Clone + Send + 'static, B: Clone + Send + 'static> InHandler for ZipLatestInHandler<A, B> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.inlet == IN0 {
      let element: A = cx.grab(IN0)?;
      let replaced = self.state.with(|state| state.left.replace(element));
      drop(replaced);
    } else {
      let element: B = cx.grab(IN1)?;
      let replaced = self.state.with(|state| state.right.replace(element));
      drop(replaced);
    }
    let emit = self.state.with(|state| {
      state.stale = false;
      let emit = state.waiting_for_tuple && state.has_all_values();
      if emit {
        state.waiting_for_tuple = false;
      }
      emit
    });
    if emit {
      push_output(cx, &self.state)?;
      try_pull_all(cx)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let inlet = self.inlet;
    let eager_complete = self.eager_complete;
    let (has_value, shut_down_stale) = self.state.with(|state| {
      let has_value = if inlet == IN0 { state.left.is_some() } else { state.right.is_some() };
      if has_value {
        state.upstreams_to_wait = if eager_complete { 0 } else { state.upstreams_to_wait.saturating_sub(1) };
      }
      (has_value, state.will_shut_down() && state.stale)
    });
    if !has_value || shut_down_stale {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct ZipLatestOutHandler<A, B> {
  state: Shared<A, B>,
}

impl<A: Clone + Send + 'static, B: Clone + Send + 'static> OutHandler for ZipLatestOutHandler<A, B> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let emit = self.state.with(|state| {
      let emit = state.has_all_values() && !state.stale;
      if !emit {
        state.waiting_for_tuple = true;
      }
      emit
    });
    if emit {
      push_output(cx, &self.state)?;
    }
    try_pull_all(cx)
  }
}

impl<A: Clone + Send + 'static, B: Clone + Send + 'static> GraphStage for ZipLatest<A, B> {
  type Shape = FanInShape2<A, B, (A, B)>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FanInShape2::new(Inlet::new(stage, 0), Inlet::new(stage, 1), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let state: Shared<A, B> = Arc::new(LockCell::new(ZipLatestState {
      left: None,
      right: None,
      upstreams_to_wait: 2,
      waiting_for_tuple: false,
      stale: true,
    }));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("ZipLatest");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    logic.set_pre_start(|cx| {
      pull_inlet(cx, IN0)?;
      pull_inlet(cx, IN1)
    });
    for inlet in [IN0, IN1] {
      logic.set_in_handler(
        inlet.index(),
        Box::new(ZipLatestInHandler { inlet, eager_complete: self.eager_complete, state: state.clone() }),
      );
    }
    logic.set_out_handler(0, Box::new(ZipLatestOutHandler { state }));
    Ok((logic, NotUsed))
  }
}
