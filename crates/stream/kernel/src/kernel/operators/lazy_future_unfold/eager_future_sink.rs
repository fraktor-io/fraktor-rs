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

use fraktor_stream_kernel_domain::port::PortProtocolError;

use crate::{
  async_map::StageFuture,
  kernel::{
    error::StreamError,
    operators::{basic_sources_sinks::SinkValue, SinkStage},
    shape::InletId,
    stage::{callback::AsyncCallback, CreateContext, InHandler, StageContext, StageLogic, WakeGate},
    substream::{SubstreamControl, SubstreamHandle, SubstreamOutlet},
    sync::{Arc, LockCell},
  },
};

const IN: InletId = InletId::new(0);

/// The sink an [`EagerFutureSink`] future yields: it consumes the elements through the handle and
/// returns its materialized value.
pub type EagerInnerSink<T, M> = Box<dyn FnOnce(SubstreamHandle<T>) -> M + Send>;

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
  control: Option<AsyncCallback<SubstreamControl>>,
  outlet: Option<SubstreamOutlet<T>>,
  buffered: Option<T>,
  upstream_failed: Option<StreamError>,
  upstream_closed: bool,
}

struct EagerCore<T, M> {
  promise: SinkValue<M>,
  state: LockCell<EagerState<T, M>>,
}

impl<T: Send + 'static, M: Send + 'static> EagerCore<T, M> {
  fn poll_future(&self, cx: &mut StageContext<'_>) {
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

  fn on_sink_ready(&self, cx: &mut StageContext<'_>, sink: EagerInnerSink<T, M>) {
    let Some(control) = self.state.with(|state| state.control.clone()) else {
      return;
    };
    if self.promise.is_completed() {
      return;
    }
    let (mut outlet, handle) = SubstreamOutlet::pair(0, control);
    self.promise.complete(Ok(sink(handle)));
    let (failed, ended) =
      self.state.with(|state| (state.upstream_failed.take(), state.upstream_closed && state.buffered.is_none()));
    if let Some(error) = failed {
      outlet.finish(Some(error.clone()));
      cx.fail_stage(error);
    } else if ended {
      outlet.finish(None);
      cx.set_keep_going(false);
    }
    self.put_outlet(outlet);
  }

  fn take_outlet(&self) -> Option<SubstreamOutlet<T>> {
    self.state.with(|state| state.outlet.take())
  }

  fn put_outlet(&self, outlet: SubstreamOutlet<T>) {
    drop(self.state.with(|state| state.outlet.replace(outlet)));
  }

  /// Passes the end of upstream to the materialized inner sink, or holds it until then.
  fn upstream_ended(&self, cx: &mut StageContext<'_>, failure: Option<StreamError>) {
    let Some(mut outlet) = self.take_outlet() else {
      self.state.with(|state| {
        state.upstream_failed = failure;
        state.upstream_closed = true;
      });
      return;
    };
    outlet.finish(failure.clone());
    self.put_outlet(outlet);
    match failure {
      | Some(error) => cx.fail_stage(error),
      | None => cx.complete_stage(),
    }
  }

  /// Fails the stage and the inner sink with it (`failStage` and `cleanUpSubstreams`).
  fn fail(cx: &mut StageContext<'_>, outlet: &mut SubstreamOutlet<T>, error: StreamError) {
    outlet.finish(Some(error.clone()));
    cx.fail_stage(error);
  }

  /// Completes the inner sink the stage still holds when it stops (`afterPostStop`).
  fn stop(&self) {
    if let Some(mut outlet) = self.take_outlet() {
      outlet.finish(None);
      self.put_outlet(outlet);
    }
    self.promise.abort("EagerFutureSink");
  }

  /// The inner sink's demand and cancellation (`subOutlet` handler). A timeout before the first
  /// pull cancels, as it does for the substreams of `GroupByStage` and `SplitStage`.
  fn on_control(&self, cx: &mut StageContext<'_>, control: SubstreamControl) {
    let Some(mut outlet) = self.take_outlet() else {
      return;
    };
    match control {
      | SubstreamControl::Pull(_) => {
        outlet.mark_available();
        let (buffered, closed) = self.state.with(|state| (state.buffered.take(), state.upstream_closed));
        if let Some(element) = buffered {
          outlet.push(element);
        }
        if closed {
          outlet.finish(None);
          cx.complete_stage();
        } else if outlet.is_available() && !cx.is_closed_in(IN) {
          if let Err(error) = cx.pull(IN) {
            Self::fail(cx, &mut outlet, StreamError::from_protocol(error));
          }
        }
      },
      | SubstreamControl::Cancel(_, cause) => Self::cancel_upstream(cx, cause),
      | SubstreamControl::Timeout(_) => Self::cancel_upstream(cx, None),
    }
    self.put_outlet(outlet);
  }

  fn cancel_upstream(cx: &mut StageContext<'_>, cause: Option<StreamError>) {
    if !cx.is_closed_in(IN) {
      cx.cancel(IN, cause);
    }
    cx.complete_stage();
  }
}

struct EagerIn<T, M>(Arc<EagerCore<T, M>>);

impl<T: Send + 'static, M: Send + 'static> InHandler for EagerIn<T, M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: T = cx.grab(IN)?;
    match self.0.take_outlet() {
      | Some(mut outlet) => {
        if outlet.is_available() {
          outlet.push(element);
        } else {
          drop(element);
          EagerCore::<T, M>::fail(
            cx,
            &mut outlet,
            StreamError::from_protocol(PortProtocolError::CannotPushWithoutPull),
          );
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
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    let promise = SinkValue::new();
    let core = Arc::new(EagerCore {
      promise: promise.clone(),
      state: LockCell::new(EagerState {
        future: Some((self.future)()),
        wake: None,
        control: None,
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
    let controlled = core.clone();
    let control = Some(logic.async_callback(move |cx, control| {
      controlled.on_control(cx, control);
      Ok(())
    }));
    core.state.with(|state| {
      state.wake = wake;
      state.control = control;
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
