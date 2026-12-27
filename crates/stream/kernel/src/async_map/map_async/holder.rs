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

//! The reusable slot of one element of ordered `mapAsync` (`MapAsync.Holder`, `Ops.scala:1323-1347`).

use core::task::Waker;

use fraktor_stream_kernel_domain::async_slots::{DirectiveCache, HeadSlot};

use crate::{
  async_map::StageFuture,
  kernel::{error::StreamError, stage::WakeGate},
};

/// The future of one element, its outcome once ready, and the directive cached for its failure.
///
/// A completed `None` is Pekko's `null` element, which the stage skips. Pekko allocates a holder
/// for each element. Here the slot outlives its element, so that `waker` and `gate` serve the
/// next one as well. `generation` counts the elements: what an earlier element left behind is not
/// written to a later one.
pub(crate) struct MapAsyncHolder<Out> {
  pub(crate) occupied: bool,
  pub(crate) generation: u64,
  pub(crate) future: Option<StageFuture<Option<Out>>>,
  pub(crate) waker: Waker,
  pub(crate) gate: WakeGate,
  pub(crate) result: Option<Result<Option<Out>, StreamError>>,
  pub(crate) directive: DirectiveCache,
}

impl<Out> MapAsyncHolder<Out> {
  /// Creates a slot without an element.
  pub(crate) const fn empty(waker: Waker, gate: WakeGate) -> Self {
    Self { occupied: false, generation: 0, future: None, waker, gate, result: None, directive: DirectiveCache::new() }
  }

  pub(crate) const fn slot(&self) -> HeadSlot {
    match &self.result {
      | None => HeadSlot::Pending,
      | Some(Ok(_)) => HeadSlot::Succeeded,
      | Some(Err(_)) => HeadSlot::Failed,
    }
  }
}
