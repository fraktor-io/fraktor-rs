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

//! `MergePrioritized` fan-in junction (`Graph.scala:316-437`).

use alloc::{boxed::Box, vec::Vec};
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::{FanInUpstreams, PortName, PriorityDraw, PriorityPick};

use super::JunctionConfigError;
use crate::kernel::{
  error::StreamError,
  graph_ops::{
    port_signals::{push_element, try_pull_inlet},
    GraphStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId, UniformFanInShape},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

const DEFAULT_SEED: u64 = 0x5DEE_CE66_D1CE_4E5B;

/// Emits elements of all inputs, picking among waiting inputs at random weighted by priority
/// (`MergePrioritized`).
pub struct MergePrioritized<T> {
  priorities: Vec<u64>,
  eager_complete: bool,
  seed: u64,
  _marker: PhantomData<fn() -> T>,
}

impl<T> MergePrioritized<T> {
  /// Creates a prioritized merge with one input per priority (`MergePrioritized.apply`,
  /// `Graph.scala:318-320`).
  ///
  /// # Errors
  /// Returns an error for an invalid port count, a zero priority, or a sum that overflows.
  pub fn new(priorities: &[u64], eager_complete: bool) -> Result<Self, JunctionConfigError> {
    JunctionConfigError::port_count(priorities.len())?;
    if priorities.contains(&0) {
      return Err(JunctionConfigError::NonPositivePriority);
    }
    if priorities.iter().try_fold(0_u64, |total, &priority| total.checked_add(priority)).is_none() {
      return Err(JunctionConfigError::PrioritySumOverflow);
    }
    Ok(Self { priorities: priorities.to_vec(), eager_complete, seed: DEFAULT_SEED, _marker: PhantomData })
  }

  /// Seeds the random generator of the weighted selection.
  #[must_use]
  pub const fn with_seed(mut self, seed: u64) -> Self {
    self.seed = seed;
    self
  }
}

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  /// Draws until the value lies in the largest range that is a whole multiple of `total`, so
  /// `value % total` is uniform (`SplittableRandom.nextInt(bound)`, rejection sampling).
  fn next_below_multiple_of(&mut self, total: u64) -> u64 {
    let rejected_below = total.wrapping_neg() % total;
    loop {
      let value = self.next();
      if value >= rejected_below {
        return value;
      }
    }
  }

  fn next(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }
}

struct PrioritizedState {
  upstreams: FanInUpstreams,
  random: SplitMix64,
}

fn has_pending(cx: &StageContext<'_>, input_ports: usize) -> bool {
  (0..input_ports).any(|index| cx.is_available_in(InletId::new(index)))
}

struct PrioritizedInHandler<T> {
  index: usize,
  input_ports: usize,
  state: Arc<LockCell<PrioritizedState>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for PrioritizedInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let inlet = InletId::new(self.index);
    if cx.is_available_out(OutletId::new(0))
      && !(0..self.input_ports).any(|index| index != self.index && cx.is_available_in(InletId::new(index)))
    {
      let element: T = cx.grab(inlet)?;
      push_element(cx, OutletId::new(0), element)?;
      try_pull_inlet(cx, inlet)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let upstreams = self.state.with(|state| {
      state.upstreams = state.upstreams.on_upstream_finish();
      state.upstreams
    });
    if upstreams.eager_complete {
      for index in 0..self.input_ports {
        let inlet = InletId::new(index);
        if !cx.is_closed_in(inlet) {
          cx.cancel(inlet, None);
        }
      }
    }
    if upstreams.should_complete(has_pending(cx, self.input_ports)) {
      cx.complete_stage();
    }
    Ok(())
  }
}

struct PrioritizedOutHandler<T> {
  priorities: Vec<u64>,
  state: Arc<LockCell<PrioritizedState>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> PrioritizedOutHandler<T> {
  fn select(&self, cx: &StageContext<'_>) -> Option<usize> {
    let available: Vec<bool> =
      (0..self.priorities.len()).map(|index| cx.is_available_in(InletId::new(index))).collect();
    let total = available
      .iter()
      .zip(&self.priorities)
      .fold(0, |total, (&is_available, &priority)| PriorityDraw::add_available(total, is_available, priority));
    if total == 0 {
      return None;
    }
    let random = self.state.with(|state| state.random.next_below_multiple_of(total));
    let mut draw = PriorityDraw::start(random, total)?;
    for (index, (&is_available, &priority)) in available.iter().zip(&self.priorities).enumerate() {
      match draw.offer(is_available, priority) {
        | PriorityPick::Selected => return Some(index),
        | PriorityPick::Skip(rest) => draw = rest,
      }
    }
    None
  }
}

impl<T: Send + 'static> OutHandler for PrioritizedOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(index) = self.select(cx) else {
      return Ok(());
    };
    let inlet = InletId::new(index);
    let element: T = cx.grab(inlet)?;
    push_element(cx, OutletId::new(0), element)?;
    let upstreams = self.state.with(|state| state.upstreams);
    if upstreams.should_complete(has_pending(cx, self.priorities.len())) {
      cx.complete_stage();
    } else {
      try_pull_inlet(cx, inlet)?;
    }
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for MergePrioritized<T> {
  type Shape = UniformFanInShape<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    self.priorities.len()
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn inlet_name(&self, port: usize) -> PortName {
    PortName::numbered("MergePrioritized", "in", port)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    UniformFanInShape::new(
      (0..self.priorities.len()).map(|port| Inlet::new(stage, port)).collect(),
      Outlet::new(stage, 0),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let input_ports = self.priorities.len();
    let ports = JunctionConfigError::port_count(input_ports).unwrap_or(u32::MAX);
    let state = Arc::new(LockCell::new(PrioritizedState {
      upstreams: FanInUpstreams::new(ports, self.eager_complete),
      random: SplitMix64 { state: self.seed },
    }));
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("MergePrioritized");
    logic.set_attributes(cx.inherited());
    logic.set_pre_start(move |cx| {
      for index in 0..input_ports {
        try_pull_inlet(cx, InletId::new(index))?;
      }
      Ok(())
    });
    for index in 0..input_ports {
      logic.set_in_handler(
        index,
        Box::new(PrioritizedInHandler::<T> { index, input_ports, state: state.clone(), _marker: PhantomData }),
      );
    }
    logic.set_out_handler(
      0,
      Box::new(PrioritizedOutHandler::<T> { priorities: self.priorities.clone(), state, _marker: PhantomData }),
    );
    Ok((logic, NotUsed))
  }
}
