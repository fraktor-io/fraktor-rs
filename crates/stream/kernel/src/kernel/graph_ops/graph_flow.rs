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

//! Composition of reusable typed linear fragments in a GraphDSL builder.

use core::convert::identity;

use fraktor_stream_domain::traversal::{ViaIdentity, ViaStrategy};

use super::{BidiFlow, GraphFragment, StageRef, TypedFlow};
use crate::kernel::{
  operators::{MapStage, TypedFlowStage},
  shape::{FlowShape, Inlet, Outlet},
  traversal::{Keep, NotUsed},
};

/// A reusable graph with one inlet, one outlet and a deferred materialized value.
pub type GraphFlow<I, O, M> = GraphFragment<FlowShape<I, O>, M>;

impl<I: Send + 'static, O: Send + 'static> GraphFlow<I, O, NotUsed> {
  /// Creates a reusable mapping stage from a typed function.
  #[must_use]
  pub fn from_fn(map: impl Fn(I) -> O + Send + Sync + 'static) -> Self {
    Self::from_flow_stage(MapStage::new(map))
  }
}

impl<I: Send + 'static, O: Send + 'static, M: Send + 'static> GraphFlow<I, O, M> {
  /// Adds an existing linear stage to GraphDSL, deriving element and materialized-value types from
  /// its [`TypedFlowStage`] declaration.
  ///
  /// A stage declared for different element types does not compile:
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
  /// use fraktor_stream_kernel::kernel::{graph_ops::GraphFlow, operators::MapStage, traversal::NotUsed};
  ///
  /// let flow: GraphFlow<i32, i32, NotUsed> = GraphFlow::from_flow_stage(MapStage::new(|x: i32| x.to_string()));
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
  /// use fraktor_stream_kernel::kernel::{graph_ops::GraphFlow, operators::MapStage, traversal::NotUsed};
  ///
  /// let flow: GraphFlow<i32, String, NotUsed> = GraphFlow::from_flow_stage(MapStage::new(|x: i32| x.to_string()));
  /// # drop(flow);
  /// ```
  #[must_use]
  pub fn from_flow_stage<S: TypedFlowStage<In = I, Out = O, Mat = M>>(stage: impl Into<StageRef<S>>) -> Self {
    Self::from_stage(TypedFlow::new(stage))
  }
}

impl<T: Send + 'static> GraphFlow<T, T, NotUsed> {
  /// Passes elements through unchanged (`Flow.apply`, `Flow.scala:451-453`).
  ///
  /// [`via_mat`](Self::via_mat) leaves this stage out. A flow that is made from it, for example with a name,
  /// is a flow like any other.
  #[must_use]
  pub fn identity() -> Self {
    Self::from_fn(identity).into_identity(|| NotUsed)
  }
}

impl<I: 'static, O: 'static, M: Send + 'static> GraphFlow<I, O, M> {
  /// Appends a flow, retaining this flow's materialized value.
  ///
  /// Returns this flow itself if `next` is [`GraphFlow::identity`] and this flow is not.
  #[must_use]
  pub fn via<R: 'static, N: Send + 'static>(self, next: GraphFlow<O, R, N>) -> GraphFlow<I, R, M> {
    self.via_mat(next, Keep::left)
  }

  /// Appends a flow and records combining their materialized values on every materialization.
  ///
  /// [`GraphFlow::identity`] on either side adds no stage: the result reuses the other flow. It is that flow
  /// itself if `combine` is the function of [`Keep`] that selects its value (`Flow.scala:85-115`).
  #[must_use]
  pub fn via_mat<R: 'static, N: Send + 'static, V: Send + 'static>(
    self,
    next: GraphFlow<O, R, N>,
    combine: impl Fn(M, N) -> V + Send + Sync + 'static,
  ) -> GraphFlow<I, R, V> {
    let keep = Keep::kind_of::<M, N>(&combine);
    // An identity has the same types on both sides, so `same_as` finds the flow that is reused.
    match ViaIdentity::flow(self.identity_value().is_some(), next.identity_value().is_some(), keep) {
      | ViaStrategy::ReturnLeft => {
        if let Some(left) = self.same_as() {
          return left;
        }
      },
      | ViaStrategy::ReturnRight => {
        if let Some(right) = next.same_as() {
          return right;
        }
      },
      | ViaStrategy::MapLeft => {
        if let (Some(left), Some(not_used)) = (self.same_as::<_, M>(), next.identity_value()) {
          return left.map_materialized_value(move |mat| combine(mat, not_used()));
        }
      },
      | ViaStrategy::MapRight => {
        if let (Some(not_used), Some(right)) = (self.identity_value(), next.same_as::<_, N>()) {
          return right.map_materialized_value(move |mat| combine(not_used(), mat));
        }
      },
      | ViaStrategy::Compose => {},
    }
    GraphFlow::new(move |builder| {
      let (left, l) = self.add_to(builder)?;
      let (right, r) = next.add_to(builder)?;
      builder.connect(left.outlet(), right.inlet())?;
      let mat = builder.combine(l, r, combine)?;
      Ok((FlowShape::new(left.inlet(), right.outlet()), mat))
    })
  }

  /// Joins the left-hand ports of a bidirectional flow, keeping this flow's materialized value.
  #[must_use]
  pub fn join_bidi<A: 'static, B: 'static, N: Send + 'static>(
    self,
    bidi: BidiFlow<O, A, B, I, N>,
  ) -> GraphFlow<B, A, M> {
    self.join_bidi_mat(bidi, |left, _| left)
  }

  /// Joins the left-hand ports of a bidirectional flow and combines their materialized values.
  #[must_use]
  pub fn join_bidi_mat<A: 'static, B: 'static, N: Send + 'static, V: Send + 'static>(
    self,
    bidi: BidiFlow<O, A, B, I, N>,
    combine: impl Fn(M, N) -> V + Send + Sync + 'static,
  ) -> GraphFlow<B, A, V> {
    GraphFlow::new(move |builder| {
      let (flow, left) = self.add_to(builder)?;
      let (bidi, right) = bidi.add_to(builder)?;
      builder.connect(bidi.bottom().outlet(), flow.inlet())?;
      builder.connect(flow.outlet(), bidi.top().inlet())?;
      let mat = builder.combine(left, right, combine)?;
      Ok((FlowShape::new(bidi.bottom().inlet(), bidi.top().outlet()), mat))
    })
  }

  /// Connects two flows in a closed cycle, combining their materialized values.
  #[must_use]
  pub fn join_mat<N: Send + 'static, V: Send + 'static>(
    self,
    next: GraphFlow<O, I, N>,
    combine: impl Fn(M, N) -> V + Send + Sync + 'static,
  ) -> GraphFragment<(), V> {
    GraphFragment::new(move |builder| {
      let (left, l) = self.add_to(builder)?;
      let (right, r) = next.add_to(builder)?;
      builder.connect(left.outlet(), right.inlet())?;
      builder.connect(right.outlet(), left.inlet())?;
      let mat = builder.combine(l, r, combine)?;
      Ok(((), mat))
    })
  }

  /// Connects two flows in a closed cycle, keeping this flow's materialized value.
  #[must_use]
  pub fn join<N: Send + 'static>(self, next: GraphFlow<O, I, N>) -> GraphFragment<(), M> {
    self.join_mat(next, |left, _| left)
  }
}

impl<I: Send + 'static, O: Send + 'static, M: Send + 'static> GraphFlow<I, O, M> {
  /// Wraps a sink and a source as a flow whose sides terminate together.
  #[must_use]
  pub fn from_sink_and_source_coupled_mat<L: Send + 'static, R: Send + 'static>(
    sink: GraphFragment<Inlet<I>, L>,
    source: GraphFragment<Outlet<O>, R>,
    combine: impl Fn(L, R) -> M + Send + Sync + 'static,
  ) -> Self {
    Self::new(move |builder| {
      let (sink, left) = sink.add_to(builder)?;
      let (source, right) = source.add_to(builder)?;
      let (bidi, bidi_mat) = BidiFlow::<I, I, O, O, NotUsed>::coupled().add_to(builder)?;
      builder.discard(bidi_mat)?;
      builder.connect(bidi.top().outlet(), sink)?;
      builder.connect(source, bidi.bottom().inlet())?;
      let mat = builder.combine(left, right, combine)?;
      Ok((FlowShape::new(bidi.top().inlet(), bidi.bottom().outlet()), mat))
    })
  }
}
