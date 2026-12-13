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

//! Composition of typed linear fragments in a GraphDSL builder.

use alloc::boxed::Box;
use core::convert::identity;

use super::{linear_graph_stage::LinearGraphStage, BidiFlow, FlowShape, GraphFragment, Inlet, Outlet};
use crate::kernel::operators::{MapStage, TypedFlowStage};

/// A graph with one inlet, one outlet and a materialized value.
pub type GraphFlow<I, O, M> = GraphFragment<FlowShape<I, O>, M>;

impl<I: Send + 'static, O: Send + 'static> GraphFlow<I, O, ()> {
  /// Creates a mapping stage from a typed function.
  #[must_use]
  pub fn from_fn(map: impl FnMut(I) -> O + Send + 'static) -> Self {
    Self::from_flow_stage(MapStage::new(map))
  }

  /// Adds an existing linear stage to GraphDSL.
  ///
  /// The flow's element types come from the stage's [`TypedFlowStage`] declaration, so a stage
  /// declared for other element types does not fit:
  ///
  /// ```compile_fail
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_stream_kernel::kernel::{graph_ops::GraphFlow, operators::MapStage};
  ///
  /// let flow: GraphFlow<i32, i32, ()> = GraphFlow::from_flow_stage(MapStage::new(|x: i32| x.to_string()));
  /// # drop(flow);
  /// ```
  ///
  /// The same stage fits the flow whose element types match its declaration:
  ///
  /// ```
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_stream_kernel::kernel::{graph_ops::GraphFlow, operators::MapStage};
  ///
  /// let flow: GraphFlow<i32, String, ()> = GraphFlow::from_flow_stage(MapStage::new(|x: i32| x.to_string()));
  /// # drop(flow);
  /// ```
  ///
  /// The declaration is checked against the flow, not against the stage logic: the stage must grab
  /// and push the element types it declares.
  #[must_use]
  pub fn from_flow_stage<S: TypedFlowStage<In = I, Out = O> + 'static>(stage: S) -> Self {
    Self::new(move |builder, attrs| Ok((builder.add(LinearGraphStage::new(Box::new(stage), attrs.clone())), ())))
  }
}

impl<T: Send + 'static> GraphFlow<T, T, ()> {
  /// Passes elements through unchanged.
  #[must_use]
  pub fn identity() -> Self {
    Self::from_fn(identity)
  }
}

impl<I: 'static, O: 'static, M: 'static> GraphFlow<I, O, M> {
  /// Appends a flow, retaining this flow's materialized value.
  #[must_use]
  pub fn via<R: 'static, N: 'static>(self, next: GraphFlow<O, R, N>) -> GraphFlow<I, R, M> {
    self.via_mat(next, |left, _| left)
  }

  /// Appends a flow and combines the materialized values.
  #[must_use]
  pub fn via_mat<R: 'static, N: 'static, V: 'static>(
    self,
    next: GraphFlow<O, R, N>,
    combine: impl FnOnce(M, N) -> V + 'static,
  ) -> GraphFlow<I, R, V> {
    GraphFlow::new(move |builder, attrs| {
      let (left, l) = self.add_with_attributes(builder, attrs)?;
      let (right, r) = next.add_with_attributes(builder, attrs)?;
      builder.connect(left.outlet(), right.inlet())?;
      Ok((FlowShape::new(left.inlet(), right.outlet()), combine(l, r)))
    })
  }

  /// Joins the left-hand ports of a bidirectional flow, keeping this flow's materialized value.
  #[must_use]
  pub fn join_bidi<A: 'static, B: 'static, N: 'static>(self, bidi: BidiFlow<O, A, B, I, N>) -> GraphFlow<B, A, M> {
    self.join_bidi_mat(bidi, |left, _| left)
  }

  /// Joins the left-hand ports of a bidirectional flow and combines the materialized values.
  #[must_use]
  pub fn join_bidi_mat<A: 'static, B: 'static, N: 'static, V: 'static>(
    self,
    bidi: BidiFlow<O, A, B, I, N>,
    combine: impl FnOnce(M, N) -> V + 'static,
  ) -> GraphFlow<B, A, V> {
    GraphFlow::new(move |builder, attrs| {
      let (flow, left) = self.add_with_attributes(builder, attrs)?;
      let (bidi, right) = bidi.add_with_attributes(builder, attrs)?;
      builder.connect(bidi.bottom().outlet(), flow.inlet())?;
      builder.connect(flow.outlet(), bidi.top().inlet())?;
      Ok((FlowShape::new(bidi.bottom().inlet(), bidi.top().outlet()), combine(left, right)))
    })
  }

  /// Connects two flows in a closed cycle, combining the materialized values.
  #[must_use]
  pub fn join_mat<N: 'static, V: 'static>(
    self,
    next: GraphFlow<O, I, N>,
    combine: impl FnOnce(M, N) -> V + 'static,
  ) -> GraphFragment<(), V> {
    GraphFragment::new(move |builder, attrs| {
      let (left, l) = self.add_with_attributes(builder, attrs)?;
      let (right, r) = next.add_with_attributes(builder, attrs)?;
      builder.connect(left.outlet(), right.inlet())?;
      builder.connect(right.outlet(), left.inlet())?;
      Ok(((), combine(l, r)))
    })
  }

  /// Connects two flows in a closed cycle, keeping this flow's materialized value.
  #[must_use]
  pub fn join<N: 'static>(self, next: GraphFlow<O, I, N>) -> GraphFragment<(), M> {
    self.join_mat(next, |left, _| left)
  }
}

impl<I: Send + 'static, O: Send + 'static, M: 'static> GraphFlow<I, O, M> {
  /// Wraps a sink and a source as a flow whose sides terminate together.
  #[must_use]
  pub fn from_sink_and_source_coupled_mat<L: 'static, R: 'static>(
    sink: GraphFragment<Inlet<I>, L>,
    source: GraphFragment<Outlet<O>, R>,
    combine: impl FnOnce(L, R) -> M + 'static,
  ) -> Self {
    Self::new(move |builder, attrs| {
      let (sink, left) = sink.add_with_attributes(builder, attrs)?;
      let (source, right) = source.add_with_attributes(builder, attrs)?;
      let (bidi, ()) = BidiFlow::<I, I, O, O, ()>::coupled().add_with_attributes(builder, attrs)?;
      builder.connect(bidi.top().outlet(), sink)?;
      builder.connect(source, bidi.bottom().inlet())?;
      Ok((FlowShape::new(bidi.top().inlet(), bidi.bottom().outlet()), combine(left, right)))
    })
  }
}
