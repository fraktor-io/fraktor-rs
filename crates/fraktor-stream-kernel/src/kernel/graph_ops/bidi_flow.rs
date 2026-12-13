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

//! Composition of bidirectional streams (`BidiFlow.scala`).

use fraktor_stream_kernel_domain::graph_ops::BidiTermination;

use super::{bidi_pass_through::BidiPassThrough, BidiShape, FlowShape, GraphFlow, GraphFragment};

/// A bidirectional graph with two independently typed channels and a materialized value.
pub type BidiFlow<I1, O1, I2, O2, M> = GraphFragment<BidiShape<I1, O1, I2, O2>, M>;

impl<I1: 'static, O1: 'static, I2: 'static, O2: 'static, M: 'static> BidiFlow<I1, O1, I2, O2, M> {
  /// Places two independent flows side by side and combines their materialized values.
  #[must_use]
  pub fn from_flows_mat<L: 'static, R: 'static>(
    top: GraphFlow<I1, O1, L>,
    bottom: GraphFlow<I2, O2, R>,
    combine: impl FnOnce(L, R) -> M + 'static,
  ) -> Self {
    Self::new(move |builder, attrs| {
      let (top, left) = top.add_with_attributes(builder, attrs)?;
      let (bottom, right) = bottom.add_with_attributes(builder, attrs)?;
      Ok((BidiShape::new(top, bottom), combine(left, right)))
    })
  }

  /// Stacks another bidirectional flow on the right, keeping this flow's materialized value.
  #[must_use]
  pub fn atop<A: 'static, B: 'static, N: 'static>(self, next: BidiFlow<O1, A, B, I2, N>) -> BidiFlow<I1, A, B, O2, M> {
    self.atop_mat(next, |left, _| left)
  }

  /// Stacks two bidirectional flows and combines their materialized values.
  #[must_use]
  pub fn atop_mat<A: 'static, B: 'static, N: 'static, R: 'static>(
    self,
    next: BidiFlow<O1, A, B, I2, N>,
    combine: impl FnOnce(M, N) -> R + 'static,
  ) -> BidiFlow<I1, A, B, O2, R> {
    BidiFlow::new(move |builder, attrs| {
      let (left, l) = self.add_with_attributes(builder, attrs)?;
      let (right, r) = next.add_with_attributes(builder, attrs)?;
      builder.connect(left.top().outlet(), right.top().inlet())?;
      builder.connect(right.bottom().outlet(), left.bottom().inlet())?;
      let top = FlowShape::new(left.top().inlet(), right.top().outlet());
      let bottom = FlowShape::new(right.bottom().inlet(), left.bottom().outlet());
      Ok((BidiShape::new(top, bottom), combine(l, r)))
    })
  }

  /// Exchanges the two channels, keeping their own directions and this flow's attributes.
  #[must_use]
  pub fn reversed(self) -> BidiFlow<I2, O2, I1, O1, M> {
    self.map_result(|shape, mat| (shape.reversed(), mat))
  }

  /// Joins the right-hand ports through a flow, keeping this flow's materialized value.
  #[must_use]
  pub fn join<N: 'static>(self, flow: GraphFlow<O1, I2, N>) -> GraphFlow<I1, O2, M> {
    self.join_mat(flow, |left, _| left)
  }

  /// Joins the right-hand ports through a flow and combines the materialized values.
  #[must_use]
  pub fn join_mat<N: 'static, R: 'static>(
    self,
    flow: GraphFlow<O1, I2, N>,
    combine: impl FnOnce(M, N) -> R + 'static,
  ) -> GraphFlow<I1, O2, R> {
    GraphFlow::new(move |builder, attrs| {
      let (bidi, left) = self.add_with_attributes(builder, attrs)?;
      let (flow, right) = flow.add_with_attributes(builder, attrs)?;
      builder.connect(bidi.top().outlet(), flow.inlet())?;
      builder.connect(flow.outlet(), bidi.bottom().inlet())?;
      Ok((FlowShape::new(bidi.top().inlet(), bidi.bottom().outlet()), combine(left, right)))
    })
  }
}

impl<I1: 'static, O1: 'static, I2: 'static, O2: 'static> BidiFlow<I1, O1, I2, O2, ()> {
  /// Places two independent flows side by side and discards their materialized values.
  #[must_use]
  pub fn from_flows<L: 'static, R: 'static>(top: GraphFlow<I1, O1, L>, bottom: GraphFlow<I2, O2, R>) -> Self {
    Self::from_flows_mat(top, bottom, |_, _| ())
  }
}

impl<I: Send + 'static, O: Send + 'static> BidiFlow<I, I, O, O, ()> {
  /// Passes elements in both directions through two separate stages, so each direction terminates
  /// on its own (`BidiFlow.scala:237-240`).
  #[must_use]
  pub fn identity() -> Self {
    Self::from_flows(GraphFlow::identity(), GraphFlow::identity())
  }

  /// Passes elements in both directions and propagates the first terminal signal.
  #[must_use]
  pub fn coupled() -> Self {
    Self::new(move |builder, attrs| {
      let stage = BidiPassThrough::new(BidiTermination::Coupled, attrs.effective_cancellation_strategy());
      Ok((builder.add(stage), ()))
    })
  }
}
