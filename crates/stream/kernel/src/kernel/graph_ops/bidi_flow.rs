// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Composition of reusable bidirectional streams (`BidiFlow.scala`).

use core::time::Duration;

use fraktor_stream_domain::{
  graph_ops::BidiTermination,
  traversal::{BidiAtopIdentity, BidiAtopStrategy},
};

use super::{bidi_pass_through::BidiPassThrough, GraphFlow, GraphFragment};
use crate::async_time::timers::IdleTimeoutBidiStage;
use crate::kernel::{
  shape::{BidiShape, FlowShape},
  traversal::{Keep, NotUsed},
};

/// A reusable bidirectional graph with two independently typed channels and a deferred
/// materialized value.
pub type BidiFlow<I1, O1, I2, O2, M> = GraphFragment<BidiShape<I1, O1, I2, O2>, M>;

impl<I1: 'static, O1: 'static, I2: 'static, O2: 'static, M: Send + 'static> BidiFlow<I1, O1, I2, O2, M> {
  /// Places two independent flows side by side and combines their materialized values.
  #[must_use]
  pub fn from_flows_mat<L: Send + 'static, R: Send + 'static>(
    top: GraphFlow<I1, O1, L>,
    bottom: GraphFlow<I2, O2, R>,
    combine: impl Fn(L, R) -> M + Send + Sync + 'static,
  ) -> Self {
    Self::new(move |builder| {
      let (top, left) = top.add_to(builder)?;
      let (bottom, right) = bottom.add_to(builder)?;
      let mat = builder.combine(left, right, combine)?;
      Ok((BidiShape::new(top, bottom), mat))
    })
  }

  /// Stacks another bidirectional flow on the right, keeping this flow's materialized value.
  ///
  /// Returns this flow itself if `next` is [`BidiFlow::identity`].
  #[must_use]
  pub fn atop<A: 'static, B: 'static, N: Send + 'static>(
    self,
    next: BidiFlow<O1, A, B, I2, N>,
  ) -> BidiFlow<I1, A, B, O2, M> {
    self.atop_mat(next, Keep::left)
  }

  /// Stacks two bidirectional flows and combines their materialized values.
  ///
  /// [`BidiFlow::identity`] on either side adds no stages: the result reuses the other flow. It is that
  /// flow itself if `combine` is the function of [`Keep`] that selects its value
  /// (`BidiFlow.scala:71-113`).
  #[must_use]
  pub fn atop_mat<A: 'static, B: 'static, N: Send + 'static, R: Send + 'static>(
    self,
    next: BidiFlow<O1, A, B, I2, N>,
    combine: impl Fn(M, N) -> R + Send + Sync + 'static,
  ) -> BidiFlow<I1, A, B, O2, R> {
    let keep = Keep::kind_of::<M, N>(&combine);
    // An identity has the same types on both sides, so `same_as` finds the flow that is reused.
    match BidiAtopIdentity::decide(self.identity_value().is_some(), next.identity_value().is_some(), keep) {
      | BidiAtopStrategy::ReturnLeft => {
        if let Some(left) = self.same_as() {
          return left;
        }
      },
      | BidiAtopStrategy::ReturnRight => {
        if let Some(right) = next.same_as() {
          return right;
        }
      },
      | BidiAtopStrategy::MapLeftToNotUsed | BidiAtopStrategy::MapLeftWithCombine => {
        if let (Some(left), Some(not_used)) = (self.same_as::<_, M>(), next.identity_value()) {
          return left.map_materialized_value(move |mat| combine(mat, not_used()));
        }
      },
      | BidiAtopStrategy::MapRightToNotUsed | BidiAtopStrategy::MapRightWithCombine => {
        if let (Some(not_used), Some(right)) = (self.identity_value(), next.same_as::<_, N>()) {
          return right.map_materialized_value(move |mat| combine(not_used(), mat));
        }
      },
      | BidiAtopStrategy::ComposeBoth => {},
    }
    BidiFlow::new(move |builder| {
      let (left, l) = self.add_to(builder)?;
      let (right, r) = next.add_to(builder)?;
      builder.connect(left.top().outlet(), right.top().inlet())?;
      builder.connect(right.bottom().outlet(), left.bottom().inlet())?;
      let top = FlowShape::new(left.top().inlet(), right.top().outlet());
      let bottom = FlowShape::new(right.bottom().inlet(), left.bottom().outlet());
      let mat = builder.combine(l, r, combine)?;
      Ok((BidiShape::new(top, bottom), mat))
    })
  }

  /// Exchanges the two channels, keeping their own directions and this flow's attributes.
  #[must_use]
  pub fn reversed(self) -> BidiFlow<I2, O2, I1, O1, M> {
    self.map_shape(BidiShape::reversed)
  }

  /// Joins the right-hand ports through a flow, keeping this flow's materialized value.
  #[must_use]
  pub fn join<N: Send + 'static>(self, flow: GraphFlow<O1, I2, N>) -> GraphFlow<I1, O2, M> {
    self.join_mat(flow, |left, _| left)
  }

  /// Joins the right-hand ports through a flow and combines the materialized values.
  #[must_use]
  pub fn join_mat<N: Send + 'static, R: Send + 'static>(
    self,
    flow: GraphFlow<O1, I2, N>,
    combine: impl Fn(M, N) -> R + Send + Sync + 'static,
  ) -> GraphFlow<I1, O2, R> {
    GraphFlow::new(move |builder| {
      let (bidi, left) = self.add_to(builder)?;
      let (flow, right) = flow.add_to(builder)?;
      builder.connect(bidi.top().outlet(), flow.inlet())?;
      builder.connect(flow.outlet(), bidi.bottom().inlet())?;
      let mat = builder.combine(left, right, combine)?;
      Ok((FlowShape::new(bidi.top().inlet(), bidi.bottom().outlet()), mat))
    })
  }
}

impl<I1: 'static, O1: 'static, I2: 'static, O2: 'static> BidiFlow<I1, O1, I2, O2, NotUsed> {
  /// Places two independent flows side by side and discards their materialized values.
  #[must_use]
  pub fn from_flows<L: Send + 'static, R: Send + 'static>(
    top: GraphFlow<I1, O1, L>,
    bottom: GraphFlow<I2, O2, R>,
  ) -> Self {
    Self::from_flows_mat(top, bottom, |_, _| NotUsed)
  }
}

impl<I: Send + 'static, O: Send + 'static> BidiFlow<I, I, O, O, NotUsed> {
  /// Passes elements in both directions through two separate stages, so each direction terminates
  /// on its own (`BidiFlow.scala:237-240`). [`BidiFlow::atop_mat`] leaves these stages out.
  #[must_use]
  pub fn identity() -> Self {
    Self::from_flows(GraphFlow::identity(), GraphFlow::identity()).into_identity(|| NotUsed)
  }

  /// Passes elements in both directions and propagates the first terminal signal.
  #[must_use]
  pub fn coupled() -> Self {
    Self::from_stage(BidiPassThrough::<I, O>::new(BidiTermination::Coupled))
  }

  /// Fails the stream with a [`StreamTimeoutError`](crate::async_time::timers::StreamTimeoutError)
  /// if the time between two elements in either direction exceeds `timeout`
  /// (`BidiFlow.scala:314-324`).
  ///
  /// Two separate idle timeouts would each watch one direction. This operator watches both
  /// together, so elements that pass in one direction are enough to keep the stream alive.
  #[must_use]
  pub fn bidirectional_idle_timeout(timeout: Duration) -> Self {
    Self::from_stage(IdleTimeoutBidiStage::new(timeout))
  }
}
