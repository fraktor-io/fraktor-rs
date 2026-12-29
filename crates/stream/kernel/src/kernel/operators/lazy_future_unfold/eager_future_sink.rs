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

//! `Sink.eagerFutureSink` (`Sinks.scala:647-773`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::task::{Context, Poll, Waker};

use fraktor_stream_domain::port::PortProtocolError;

use crate::{
  async_map::StageFuture,
  kernel::{
    error::StreamError,
    operators::{basic_sources_sinks::SinkValue, SinkStage},
    shape::InletId,
    stage::{CreateContext, InHandler, StageContext, StageLogic, WakeGate},
    substream::source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
    sync::{Arc, LockCell},
  },
};

const IN: InletId = InletId::new(0);

/// The sink an [`EagerFutureSink`] future yields: it consumes the elements through the
/// [`SubSource`] and returns its materialized value.
pub type EagerInnerSink<T, M> = Box<dyn FnOnce(SubSource<T>) -> M + Send>;

type SinkFuture<T, M> = Arc<dyn Fn() -> StageFuture<EagerInnerSink<T, M>> + Send + Sync>;

/// A sink that materializes the sink its future yields as soon as the future completes, even if
/// no element ever arrives. Until then it holds the one element it pulled and any upstream end.
pub struct EagerFutureSink<T, M> {
  future: SinkFuture<T, M>,
}

impl<T, M> EagerFutureSink<T, M> {
  /// Creates the sink from `future`, called once per materialization.
  #[must_use]
  pub fn new(future: impl Fn() -> StageFuture<EagerInnerSink<T, M>> + Send + Sync + 'static) -> Self {
    Self { future: Arc::new(future) }
  }
}

struct EagerState<T, M> {
  future: Option<StageFuture<EagerInnerSink<T, M>>>,
  wake: Option<(Waker, WakeGate)>,
  outlet: Option<SubSourceOutlet<T>>,
  buffered: Option<T>,
  upstream_failed: Option<StreamError>,
  upstream_closed: bool,
}

struct EagerCore<T, M> {
  promise: SinkValue<M>,
  state: LockCell<EagerState<T, M>>,
}

impl<T: Send + 'static, M: Send + 'static> EagerCore<T, M> {
  fn poll_future(self: &Arc<Self>, cx: &mut StageContext<'_>) {
    let Some((mut future, waker)) = self.state.with(|state| {
      let (waker, gate) = state.wake.as_ref()?;
      gate.reopen();
      Some((state.future.take()?, waker.clone()))
    }) else {
      return;
    };
    match future.as_mut().poll(&mut Context::from_waker(&waker)) {
      | Poll::Pending => {
        drop(self.state.with(|state| state.future.replace(future)));
      },
      | Poll::Ready(Ok(sink)) => self.on_sink_ready(cx, sink),
      | Poll::Ready(Err(error)) => {
        self.promise.complete(Err(error.clone()));
        cx.fail_stage(error);
      },
    }
  }

  fn on_sink_ready(self: &Arc<Self>, cx: &mut StageContext<'_>, sink: EagerInnerSink<T, M>) {
    if self.promise.is_completed() {
      return;
    }
    let outlet = SubSourceOutlet::new(cx, "EagerFutureSink", EagerSubHandler(Arc::clone(self)));
    let source = outlet.source();
    self.put_outlet(outlet.clone());
    self.promise.complete(Ok(sink(source)));
    let (failed, ended) =
      self.state.with(|state| (state.upstream_failed.take(), state.upstream_closed && state.buffered.is_none()));
    if let Some(error) = failed {
      outlet.fail(error.clone());
      cx.fail_stage(error);
    } else if ended {
      outlet.complete();
      cx.set_keep_going(false);
    }
  }

  fn take_outlet(&self) -> Option<SubSourceOutlet<T>> {
    self.state.with(|state| state.outlet.take())
  }

  fn put_outlet(&self, outlet: SubSourceOutlet<T>) {
    drop(self.state.with(|state| state.outlet.replace(outlet)));
  }

  /// Passes the end of upstream to the materialized inner sink, or holds it until then.
  fn upstream_ended(&self, cx: &mut StageContext<'_>, failure: Option<StreamError>) {
    let Some(outlet) = self.take_outlet() else {
      self.state.with(|state| {
        state.upstream_failed = failure;
        state.upstream_closed = true;
      });
      return;
    };
    match failure {
      | Some(error) => {
        outlet.fail(error.clone());
        cx.fail_stage(error);
      },
      | None => {
        outlet.complete();
        cx.complete_stage();
      },
    }
    self.put_outlet(outlet);
  }

  /// Fails the stage and the inner sink with it (`failStage` and `cleanUpSubstreams`).
  fn fail(cx: &mut StageContext<'_>, outlet: &SubSourceOutlet<T>, error: StreamError) {
    outlet.fail(error.clone());
    cx.fail_stage(error);
  }

  /// Completes the inner sink the stage still holds when it stops (`afterPostStop`).
  fn stop(&self) {
    if let Some(outlet) = self.take_outlet() {
      outlet.complete();
      self.put_outlet(outlet);
    }
    self.promise.abort("EagerFutureSink");
  }

  fn on_sub_pull(&self, cx: &mut StageContext<'_>, outlet: &SubSourceOutlet<T>) -> Result<(), StreamError> {
    let (buffered, closed) = self.state.with(|state| (state.buffered.take(), state.upstream_closed));
    if let Some(element) = buffered {
      outlet.push(element)?;
    }
    if closed {
      outlet.complete();
      cx.complete_stage();
    } else if outlet.is_available() && !cx.is_closed_in(IN) {
      if let Err(error) = cx.pull(IN) {
        Self::fail(cx, outlet, StreamError::from_protocol(error));
      }
    }
    Ok(())
  }

  fn on_sub_cancel(cx: &mut StageContext<'_>, cause: Option<StreamError>) {
    if !cx.is_closed_in(IN) {
      cx.cancel(IN, cause);
    }
    cx.complete_stage();
  }
}

struct EagerSubHandler<T, M>(Arc<EagerCore<T, M>>);

impl<T: Send + 'static, M: Send + 'static> SubSourceOutletHandler<T> for EagerSubHandler<T, M> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>, outlet: &SubSourceOutlet<T>) -> Result<(), StreamError> {
    self.0.on_sub_pull(cx, outlet)
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _outlet: &SubSourceOutlet<T>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    EagerCore::<T, M>::on_sub_cancel(cx, cause);
    Ok(())
  }
}

struct EagerIn<T, M>(Arc<EagerCore<T, M>>);

impl<T: Send + 'static, M: Send + 'static> InHandler for EagerIn<T, M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: T = cx.grab(IN)?;
    match self.0.take_outlet() {
      | Some(outlet) => {
        if outlet.is_available() {
          if let Err(error) = outlet.push(element) {
            EagerCore::<T, M>::fail(cx, &outlet, error);
          }
        } else {
          drop(element);
          EagerCore::<T, M>::fail(cx, &outlet, StreamError::from_protocol(PortProtocolError::CannotPushWithoutPull));
        }
        self.0.put_outlet(outlet);
      },
      | None => {
        drop(self.0.state.with(|state| state.buffered.replace(element)));
      },
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.upstream_ended(cx, None);
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.upstream_ended(cx, Some(error));
    Ok(())
  }
}

impl<T: Send + 'static, M: Send + 'static> SinkStage for EagerFutureSink<T, M> {
  type Mat = SinkValue<M>;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], Vec::new());
    logic.set_label("EagerFutureSink");
    logic.set_attributes(cx.inherited());
    let promise = SinkValue::new();
    let core = Arc::new(EagerCore {
      promise: promise.clone(),
      state: LockCell::new(EagerState {
        future: Some((self.future)()),
        wake: None,
        outlet: None,
        buffered: None,
        upstream_failed: None,
        upstream_closed: false,
      }),
    });
    let woken = core.clone();
    let wake = Some(
      logic
        .async_callback(move |cx, ()| {
          woken.poll_future(cx);
          Ok(())
        })
        .waker(()),
    );
    core.state.with(|state| {
      state.wake = wake;
    });
    let starting = core.clone();
    logic.set_pre_start(move |cx| {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
      cx.set_keep_going(true);
      starting.poll_future(cx);
      Ok(())
    });
    let stopped = core.clone();
    logic.set_post_stop(move || stopped.stop());
    logic.set_in_handler(0, Box::new(EagerIn(core)));
    Ok((logic, promise))
  }
}
