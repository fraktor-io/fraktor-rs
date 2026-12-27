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

//! `buffer` operator (`Ops.scala:951-1052`, `Flow.buffer`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use fraktor_stream_kernel_domain::buffering::{BufferOverflowAction, BufferOverflowPolicy, OverflowStrategyKind};

use super::{FlowStage, OverflowStrategy, SharedCore, TypedFlowStage};
use crate::kernel::{
  attributes::{Attributes, MaxFixedBufferSizeAttribute},
  buffer::{BufferFactory, StreamBuffer},
  error::{BufferOverflowError, StreamError},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Buffers up to `size` elements while downstream is slower, applying `strategy` when full.
pub struct BufferStage<T> {
  size: u32,
  strategy: OverflowStrategyKind,
  attributes: Attributes,
  _element: PhantomData<fn(T) -> T>,
}

impl<T> Clone for BufferStage<T> {
  fn clone(&self) -> Self {
    Self { size: self.size, strategy: self.strategy, attributes: self.attributes.clone(), _element: PhantomData }
  }
}

impl<T: Send + 'static> BufferStage<T> {
  /// Creates a `buffer(size, strategy)` operator.
  #[must_use]
  pub fn new(size: u32, strategy: OverflowStrategy) -> Self {
    Self { size, strategy: strategy.kind(), attributes: Attributes::none(), _element: PhantomData }
  }

  /// Adds `attributes` to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct BufferCore<T> {
  buffer: Box<dyn StreamBuffer<T>>,
  size: u32,
  strategy: OverflowStrategyKind,
}

impl<T: Send + 'static> BufferCore<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab_boxed::<T>(IN)?;
    // A pulled outlet means the buffer is empty, so the element bypasses it.
    if cx.is_available_out(OUT) {
      cx.push_any(OUT, elem).map_err(StreamError::from_protocol)?;
      return cx.pull(IN).map_err(StreamError::from_protocol);
    }
    let elem = *elem;
    let used = u32::try_from(self.buffer.used()).unwrap_or(u32::MAX);
    let capacity = u32::try_from(self.buffer.capacity()).unwrap_or(u32::MAX);
    match BufferOverflowPolicy::decide(self.strategy, used, capacity) {
      | BufferOverflowAction::EnqueueAndPull => self.enqueue_and_pull(cx, elem),
      | BufferOverflowAction::DropHeadEnqueuePull => {
        self.buffer.drop_head();
        self.enqueue_and_pull(cx, elem)
      },
      | BufferOverflowAction::DropTailEnqueuePull => {
        self.buffer.drop_tail();
        self.enqueue_and_pull(cx, elem)
      },
      | BufferOverflowAction::DropAllEnqueuePull => {
        self.buffer.clear();
        self.enqueue_and_pull(cx, elem)
      },
      | BufferOverflowAction::EnqueueAndBackpressure => self.buffer.enqueue(elem),
      | BufferOverflowAction::FailOverflow => {
        cx.fail_stage(StreamError::from_error(BufferOverflowError::new(self.size)));
        Ok(())
      },
    }
  }

  fn enqueue_and_pull(&mut self, cx: &mut StageContext<'_>, elem: T) -> Result<(), StreamError> {
    self.buffer.enqueue(elem)?;
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(elem) = self.buffer.dequeue() {
      cx.push(OUT, elem).map_err(StreamError::from_protocol)?;
    }
    if cx.is_closed_in(IN) {
      if self.buffer.is_empty() {
        cx.complete_stage();
      }
      Ok(())
    } else if cx.has_been_pulled(IN) {
      Ok(())
    } else {
      cx.pull(IN).map_err(StreamError::from_protocol)
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) {
    if self.buffer.is_empty() {
      cx.complete_stage();
    }
  }
}

struct BufferInHandler<T> {
  core: SharedCore<BufferCore<T>>,
}

impl<T: Send + 'static> InHandler for BufferInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.on_push(cx))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.on_upstream_finish(cx);
      Ok(())
    })
  }
}

struct BufferOutHandler<T> {
  core: SharedCore<BufferCore<T>>,
}

impl<T: Send + 'static> OutHandler for BufferOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.on_pull(cx))
  }
}

impl<T: Send + 'static> FlowStage for BufferStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let max_fixed = effective
      .get::<MaxFixedBufferSizeAttribute>()
      .map_or(MaxFixedBufferSizeAttribute::DEFAULT_SIZE, MaxFixedBufferSizeAttribute::size);
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("buffer");
    logic.set_attributes(&effective);
    match BufferFactory::create::<T>(self.size, max_fixed) {
      | Ok(buffer) => {
        let core = SharedCore::new(BufferCore { buffer, size: self.size, strategy: self.strategy }, "buffer");
        logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
        logic.set_in_handler(0, Box::new(BufferInHandler { core: core.clone() }));
        logic.set_out_handler(0, Box::new(BufferOutHandler { core }));
      },
      | Err(error) => logic.set_pre_start(move |cx| {
        cx.fail_stage(error.into());
        Ok(())
      }),
    }
    Ok((logic, NotUsed))
  }
}

impl<T: Send + 'static> TypedFlowStage for BufferStage<T> {
  type In = T;
  type Out = T;
}
