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

//! Affine handle representing a deferred materialized value inside [`GraphDsl`](super::GraphDsl).

use core::marker::PhantomData;

/// Single-use handle to a materialized value of type `M` produced at materialization time.
///
/// `Mat<M>` intentionally does not implement [`Clone`] or [`Copy`]: each value produced by a stage
/// or combinator can be consumed at most once, preventing accidental double-takes during graph
/// materialization.
///
/// ```compile_fail
/// use fraktor_stream_kernel::kernel::graph_ops::GraphDsl;
///
/// let mut b = GraphDsl::new();
/// let mat = b.not_used();
/// let _dup = mat.clone();
/// ```
///
/// Passing the handle once without cloning compiles:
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
/// use fraktor_stream_kernel::kernel::graph_ops::GraphDsl;
///
/// let mut b = GraphDsl::new();
/// let mat = b.not_used();
/// let _closed = b.build(mat).unwrap();
/// ```
pub struct Mat<M> {
  owner: usize,
  slot: usize,
  _marker: PhantomData<fn(M) -> M>,
}

impl<M> Mat<M> {
  pub(crate) const fn new(owner: usize, slot: usize) -> Self {
    Self { owner, slot, _marker: PhantomData }
  }

  pub(crate) const fn owner(&self) -> usize {
    self.owner
  }

  pub(crate) const fn slot(&self) -> usize {
    self.slot
  }
}
