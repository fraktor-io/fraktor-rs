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

//! Source that only completes or fails, inside a `GraphDsl` (`TestPublisher.empty` / `error` /
//! `lazyEmpty` / `lazyError`, #1891).

use std::marker::PhantomData;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{GraphStage, Outlet},
  shape::OutletId,
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

/// Source stage that terminates at start, or at its first pull when lazy, without any element.
pub struct GraphTerminalSource<T> {
  failure: Option<StreamError>,
  lazy: bool,
  _marker: PhantomData<fn() -> T>,
}

impl<T> GraphTerminalSource<T> {
  /// Completes at start (`TestPublisher.empty`), or at the first pull when `lazy`
  /// (`TestPublisher.lazyEmpty`).
  #[must_use]
  pub const fn completed(lazy: bool) -> Self {
    Self { failure: None, lazy, _marker: PhantomData }
  }

  /// Fails with `error` at start (`TestPublisher.error`), or at the first pull when `lazy`
  /// (`TestPublisher.lazyError`).
  #[must_use]
  pub const fn failed(error: StreamError, lazy: bool) -> Self {
    Self { failure: Some(error), lazy, _marker: PhantomData }
  }
}

fn terminate(cx: &mut StageContext<'_>, failure: Option<StreamError>) {
  match failure {
    | Some(error) => cx.fail(OutletId::new(0), error),
    | None => cx.complete(OutletId::new(0)),
  }
}

struct TerminalOut {
  failure: Option<Option<StreamError>>,
}

impl OutHandler for TerminalOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(failure) = self.failure.take() {
      terminate(cx, failure);
    }
    Ok(())
  }
}

impl<T: Send + 'static> GraphStage for GraphTerminalSource<T> {
  type Shape = Outlet<T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), out_connections);
    logic.set_label("TerminalSource");
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    if self.lazy {
      logic.set_out_handler(0, Box::new(TerminalOut { failure: Some(self.failure.clone()) }));
    } else {
      let failure = self.failure.clone();
      logic.set_pre_start(move |cx| {
        terminate(cx, failure);
        Ok(())
      });
      logic.set_out_handler(0, Box::new(TerminalOut { failure: None }));
    }
    Ok((logic, NotUsed))
  }
}
