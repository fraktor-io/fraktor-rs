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

//! `Source.lazySource` (`LazySource.scala:31-101`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::task::{Context, Poll, Waker};

use crate::kernel::{
  error::{NeverMaterializedError, StreamError},
  operators::{basic_sources_sinks::SinkValue, SourceStage},
  shape::OutletId,
  stage::{CreateContext, OutHandler, StageContext, StageLogic, WakeGate},
  sync::{Arc, LockCell},
};

const OUT: OutletId = OutletId::new(0);

/// The source a [`LazySource`] factory creates: each poll pulls one element, and `Ok(None)`
/// completes it. Dropping it cancels it.
pub type LazyInnerSource<T> = Box<dyn FnMut(&mut Context<'_>) -> Poll<Result<Option<T>, StreamError>> + Send>;

type LazyFactory<T, M> = Arc<dyn Fn() -> Result<(LazyInnerSource<T>, M), StreamError> + Send + Sync>;

/// A source that calls its factory on the first downstream pull and then emits the elements of
/// the source the factory created. Its materialized value completes with the inner materialized
/// value, or fails with [`NeverMaterializedError`] when downstream cancels first.
pub struct LazySource<T, M> {
  factory: LazyFactory<T, M>,
}

impl<T, M> LazySource<T, M> {
  /// Creates a lazy source around `factory`.
  #[must_use]
  pub fn new(factory: impl Fn() -> Result<(LazyInnerSource<T>, M), StreamError> + Send + Sync + 'static) -> Self {
    Self { factory: Arc::new(factory) }
  }
}

struct Inner<T> {
  source: Option<LazyInnerSource<T>>,
  wake: Option<(Waker, WakeGate)>,
}

struct LazyCore<T> {
  inner: LockCell<Inner<T>>,
}

impl<T: Send + 'static> LazyCore<T> {
  /// Pulls the inner source while downstream waits (`subSink.pull()` and its handler).
  fn pull_inner(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_available_out(OUT) {
      return Ok(());
    }
    let Some((mut source, waker)) = self.inner.with(|inner| {
      let (waker, gate) = inner.wake.as_ref()?;
      gate.reopen();
      Some((inner.source.take()?, waker.clone()))
    }) else {
      return Ok(());
    };
    match source(&mut Context::from_waker(&waker)) {
      | Poll::Pending => {},
      | Poll::Ready(Ok(Some(element))) => cx.push(OUT, element).map_err(StreamError::from_protocol)?,
      | Poll::Ready(Ok(None)) => {
        cx.complete_stage();
        return Ok(());
      },
      | Poll::Ready(Err(error)) => {
        cx.fail_stage(error);
        return Ok(());
      },
    }
    drop(self.inner.with(|inner| inner.source.replace(source)));
    Ok(())
  }
}

struct LazyOut<T, M> {
  factory: LazyFactory<T, M>,
  promise: SinkValue<M>,
  core: Arc<LazyCore<T>>,
  triggered: bool,
}

impl<T: Send + 'static, M: Send + 'static> OutHandler for LazyOut<T, M> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.triggered {
      self.triggered = true;
      let (source, materialized) = match (self.factory)() {
        | Ok(created) => created,
        | Err(error) => {
          self.promise.complete(Err(error.clone()));
          return Err(error);
        },
      };
      drop(self.core.inner.with(|inner| inner.source.replace(source)));
      self.promise.complete(Ok(materialized));
    }
    self.core.pull_inner(cx)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    if !self.triggered {
      self.promise.complete(Err(StreamError::from_error(NeverMaterializedError::new(cause))));
    }
    drop(self.core.inner.with(|inner| inner.source.take()));
    cx.complete_stage();
    Ok(())
  }
}

impl<T: Send + 'static, M: Send + 'static> SourceStage for LazySource<T, M> {
  type Mat = SinkValue<M>;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_label("LazySource");
    let promise = SinkValue::new();
    let core = Arc::new(LazyCore { inner: LockCell::new(Inner { source: None, wake: None }) });
    let woken = core.clone();
    let callback = logic.async_callback(move |cx, ()| woken.pull_inner(cx));
    let wake = Some(callback.waker(()));
    core.inner.with(|inner| inner.wake = wake);
    let stopped = promise.clone();
    logic.set_post_stop(move || stopped.abort("LazySource"));
    logic.set_out_handler(
      0,
      Box::new(LazyOut { factory: self.factory.clone(), promise: promise.clone(), core, triggered: false }),
    );
    Ok((logic, promise))
  }
}
