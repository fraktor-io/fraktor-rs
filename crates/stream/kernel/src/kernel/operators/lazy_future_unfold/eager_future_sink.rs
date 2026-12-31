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

use crate::kernel::{
  async_map::StageFuture,
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  operators::{basic_sources_sinks::SinkValue, SinkStage},
  shape::InletId,
  stage::{CreateContext, InHandler, StageContext, StageLogic, WakeGate},
  substream::source::{SubSource, SubSourceOutlet, SubSourceOutletHandler},
  sync::{Arc, LockCell},
  traversal::Keep,
};

const IN: InletId = InletId::new(0);

type SinkFuture<T, M> = dyn Fn() -> StageFuture<Sink<T, M>> + Send + Sync;

/// A sink that runs the [`Sink`] its future yields as soon as the future completes, even if no
/// element ever arrives. Until then it holds the one element it pulled and any upstream end.
///
/// The yielded sink runs in the island of this stage, beneath the attributes of the stage. The
/// materialized value completes with the one of the yielded sink. It fails with the error of the
/// future or of the materialization, or with
/// [`AbruptStageTerminationError`](crate::kernel::error::AbruptStageTerminationError) when the stage
/// stops before the future completes.
pub struct EagerFutureSink<T, M> {
  future: Arc<SinkFuture<T, M>>,
}

impl<T, M> EagerFutureSink<T, M> {
  /// Creates the sink from `future`, called once per materialization.
  #[must_use]
  pub fn new(future: impl Fn() -> StageFuture<Sink<T, M>> + Send + Sync + 'static) -> Self {
    let future: Box<SinkFuture<T, M>> = Box::new(future);
    Self { future: Arc::from(future) }
  }
}

struct EagerState<T, M> {
  future: Option<StageFuture<Sink<T, M>>>,
  wake: Option<(Waker, WakeGate)>,
  outlet: Option<SubSourceOutlet<T>>,
  buffered: Option<T>,
  upstream_failed: Option<StreamError>,
  upstream_closed: bool,
}

struct EagerCore<T, M> {
  promise: SinkValue<M>,
  attributes: Attributes,
  state: LockCell<EagerState<T, M>>,
}

impl<T: Send + 'static, M: Send + 'static> EagerCore<T, M> {
  /// Queues the first poll as an async input, so that the result of a completed future also comes
  /// after the events of the start (`future.onComplete(cb.invoke)`, `Sinks.scala:679`).
  fn await_future(&self) {
    if let Some(waker) = self.state.with(|state| state.wake.as_ref().map(|(waker, _)| waker.clone())) {
      waker.wake();
    }
  }

  /// Runs only as an async input of the stage (`Sinks.scala:672-677`).
  fn poll_future(self: &Arc<Self>, cx: &mut StageContext<'_>) {
    let Some((mut future, waker)) = self.state.with(|state| {
      let (waker, gate) = state.wake.as_ref()?;
      gate.reopen();
      Some((state.future.take()?, waker.clone()))
    }) else {
      return;
    };
    let polled = StreamError::catching(|| future.as_mut().poll(&mut Context::from_waker(&waker)));
    let ready = match polled {
      | Ok(Poll::Pending) => {
        drop(self.state.with(|state| state.future.replace(future)));
        return;
      },
      | Ok(Poll::Ready(result)) => result,
      | Err(panic) => Err(panic),
    };
    if let Err(error) = ready.and_then(|sink| self.on_sink_ready(cx, sink)) {
      self.promise.complete(Err(error.clone()));
      cx.fail_stage(error);
    }
  }

  fn on_sink_ready(self: &Arc<Self>, cx: &mut StageContext<'_>, sink: Sink<T, M>) -> Result<(), StreamError> {
    let outlet = SubSourceOutlet::new(cx, "EagerFutureSink", EagerSubHandler(Arc::clone(self)));
    self.promise.complete(Ok(self.materialize(cx, outlet.source(), sink)?));
    self.put_outlet(outlet.clone());
    let (failed, ended) =
      self.state.with(|state| (state.upstream_failed.take(), state.upstream_closed && state.buffered.is_none()));
    if let Some(error) = failed {
      Self::fail(cx, &outlet, error);
    } else if ended {
      outlet.complete();
      cx.set_keep_going(false);
    }
    Ok(())
  }

  /// Runs `sink` in the island of this stage (`Sinks.scala:705-706`). A panic is an error, also one
  /// of the drop of `sink`.
  fn materialize(&self, cx: &StageContext<'_>, source: SubSource<T>, sink: Sink<T, M>) -> Result<M, StreamError> {
    StreamError::catching(move || {
      let host = cx
        .sub_fusing_materializer()
        .ok_or_else(|| StreamError::from_message("eagerFutureSink needs a materializer that runs its island"))?;
      let graph = Source::from_stage("subSource", source).to_mat(sink, Keep::right).under(&self.attributes).closed()?;
      host.materialize_graph(&graph)
    })
    .and_then(|value| value)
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

  /// `postStop` (`Sinks.scala:765-767`). The stage closes the outlet itself (`cleanUpSubstreams`).
  ///
  /// The drop of the future or of the held element is user code that can panic, so the promise fails
  /// first, and a panic of one drop does not skip the other.
  fn stop(&self) -> Result<(), StreamError> {
    self.promise.abort("EagerFutureSink");
    let (future, buffered) = self.state.with(|state| (state.future.take(), state.buffered.take()));
    let future = StreamError::catching(|| drop(future));
    let buffered = StreamError::catching(|| drop(buffered));
    future.and(buffered)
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
          EagerCore::<T, M>::fail(cx, &outlet, StreamError::from_protocol(PortProtocolError::CannotPushWithoutPull));
          StreamError::run_cleanup(move || element);
        }
        self.0.put_outlet(outlet);
      },
      | None => {
        let previous = self.0.state.with(|state| state.buffered.replace(element));
        StreamError::run_cleanup(move || previous);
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

  fn initial_attributes(&self) -> Attributes {
    Attributes::name("eagerFutureSink")
  }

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
      attributes: cx.inherited().clone(),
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
      starting.await_future();
      Ok(())
    });
    let stopped = core.clone();
    logic.set_post_stop_fallible(move || stopped.stop());
    logic.set_in_handler(0, Box::new(EagerIn(core)));
    Ok((logic, promise))
  }
}
