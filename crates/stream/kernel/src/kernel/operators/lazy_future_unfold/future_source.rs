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

//! Single-element source driven by a future (Pekko GraphStages.scala:406-433).

use alloc::{boxed::Box, vec, vec::Vec};
use core::{
  future::Future,
  task::{Context, Poll, Waker},
};

use crate::kernel::{
  async_map::StageFuture,
  buffer::release,
  error::StreamError,
  operators::SourceStage,
  shape::OutletId,
  stage::{CreateContext, OutHandler, StageContext, StageLogic, WakeGate},
  sync::{Arc, LockCell},
  traversal::NotUsed,
};

/// A source that emits one successful result on demand, then completes.
///
/// The interpreter polls the future at startup so a failure reaches the subscriber
/// even when it has not requested an element. Cancellation drops the pending future.
pub struct FutureSource<T> {
  create: Box<dyn Fn() -> StageFuture<Option<T>> + Send + Sync>,
}

impl<T: Send + 'static> FutureSource<T> {
  /// Creates a source from a future factory called once per materialization.
  #[must_use]
  pub fn new<F>(create: impl Fn() -> F + Send + Sync + 'static) -> Self
  where
    F: Future<Output = Result<T, StreamError>> + Send + 'static,
  {
    Self::new_optional(move || {
      let mut future = Box::pin(create());
      async move {
        let answer = future.as_mut().await;
        // The end of this block is a part of the poll that has the answer.
        release(future);
        answer.map(Some)
      }
    })
  }

  /// Creates a source whose future may return `None` (Pekko's null result).
  /// An empty result completes immediately without waiting for demand.
  #[must_use]
  pub fn new_optional<F>(create: impl Fn() -> F + Send + Sync + 'static) -> Self
  where
    F: Future<Output = Result<Option<T>, StreamError>> + Send + 'static,
  {
    Self { create: Box::new(move || Box::pin(create())) }
  }
}

struct Pending<T> {
  future: StageFuture<Option<T>>,
  waker: Waker,
  gate: WakeGate,
}

impl<T: Send + 'static> Pending<T> {
  fn poll(slot: &LockCell<Option<Self>>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(mut task) = slot.with(Option::take) else {
      return Ok(());
    };
    task.gate.reopen();
    let polled = task.future.as_mut().poll(&mut Context::from_waker(&task.waker));
    let Poll::Ready(answer) = polled else {
      drop(slot.with(|pending| pending.replace(task)));
      return Ok(());
    };
    release(task.future);
    match answer {
      | Err(error) => cx.fail_stage(error),
      | Ok(value) => {
        if let Some(element) = value {
          cx.emit(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
        }
        cx.complete_stage();
      },
    }
    Ok(())
  }
}

struct FutureOut;

impl OutHandler for FutureOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    // StageContext::emit services demand that arrives after the future resolves.
    Ok(())
  }
}

impl<T: Send + 'static> SourceStage for FutureSource<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_label("FutureSource");
    logic.set_attributes(cx.inherited());
    logic.set_out_handler(0, Box::new(FutureOut));

    let slot = Arc::new(LockCell::new(None));
    let woken = slot.clone();
    let (waker, gate) = logic.async_callback(move |cx, ()| Pending::poll(&woken, cx)).waker(());
    let task = Pending { future: (self.create)(), waker, gate };
    let starting = slot.clone();
    logic.set_pre_start(move |cx| {
      drop(starting.with(|pending| pending.replace(task)));
      Pending::poll(&starting, cx)
    });
    logic.set_post_stop(move || drop(slot.with(Option::take)));
    Ok((logic, NotUsed))
  }
}
