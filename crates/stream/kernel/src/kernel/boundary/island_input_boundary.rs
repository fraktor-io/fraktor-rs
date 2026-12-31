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

//! Downstream-side batching async boundary stage (`BatchingActorInputBoundary`,
//! `ActorGraphInterpreter.scala:153-325`, `PhasedFusingActorMaterializer.scala:812-825`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::{any::Any, mem};

use fraktor_stream_domain::boundary::InputBufferBudget;

use super::{
  downstream_boundary_event::DownstreamBoundaryEvent, upstream_boundary_event::UpstreamBoundaryEvent,
  upstream_link::UpstreamLink, Publisher, Subscriber, Subscription,
};
use crate::kernel::{
  error::{AbruptTerminationError, StreamError},
  interpreter::{ElementBatch, ElementPayload},
  shape::OutletId,
  stage::{callback::AsyncCallback, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell, Weak},
};

#[cfg(test)]
#[path = "island_input_boundary_test.rs"]
mod tests;

struct InputState {
  budget: InputBufferBudget,
  buffer: ElementBatch,
  upstream_completed: bool,
  downstream_cancelled: bool,
  to_upstream: Option<UpstreamLink>,
}

/// What becomes of an element that arrives.
enum Admission {
  /// The buffer has room for it.
  Room,
  /// The boundary has ended and ignores it.
  Ended,
  /// The upstream sent more than was requested.
  Overrun,
}

impl InputState {
  /// Counts an element that arrives, if there is room for it (`receiveNext`,
  /// `ActorGraphInterpreter.scala:241-248`).
  fn admit(&mut self) -> Admission {
    if self.downstream_cancelled || self.upstream_completed {
      return Admission::Ended;
    }
    let Some(next) = self.budget.on_next() else {
      return Admission::Overrun;
    };
    self.budget = next;
    Admission::Room
  }
}

/// Takes the signals of the publisher of a source module into the stage of the boundary, which alone
/// owns the state: a publisher that keeps its subscriber keeps no stopped stage.
struct BoundarySubscriber {
  state: Weak<LockCell<InputState>>,
  to_stage: AsyncCallback<DownstreamBoundaryEvent>,
}

impl Subscriber<Box<dyn Any + Send>> for BoundarySubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    let Some(state) = self.state.upgrade() else {
      return subscription.cancel();
    };
    let (refused, publisher) = state.with(|st| {
      // The first subscription stays (Reactive Streams 2.5), and an input that ended needs none.
      if st.downstream_cancelled
        || st.upstream_completed
        || !matches!(st.to_upstream, Some(UpstreamLink::Publisher(..)))
      {
        return (true, None);
      }
      (false, st.to_upstream.replace(UpstreamLink::Subscription(subscription.clone())))
    });
    StreamError::run_cleanup(move || publisher);
    if refused {
      subscription.cancel()?;
    } else {
      self.to_stage.invoke_boundary(DownstreamBoundaryEvent::Subscribed);
    }
    Ok(())
  }

  fn on_next(&self, element: Box<dyn Any + Send>) -> Result<(), StreamError> {
    self.to_stage.invoke_boundary(DownstreamBoundaryEvent::Next(ElementPayload::Boxed(element)));
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.to_stage.invoke_boundary(DownstreamBoundaryEvent::Error(error));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.to_stage.invoke_boundary(DownstreamBoundaryEvent::Complete);
    Ok(())
  }
}

struct InputOutHandler(Arc<LockCell<InputState>>);

impl OutHandler for InputOutHandler {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    try_deliver(&self.0, cx)
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cancel_upstream(&self.0, cause)?;
    cx.complete_stage();
    Ok(())
  }
}

/// Constructs a downstream-side batching async boundary stage logic and its wiring handle.
pub(crate) struct IslandInputBoundary {
  state: Arc<LockCell<InputState>>,
}

impl IslandInputBoundary {
  pub(crate) fn build(
    out_connection: usize,
    capacity: u32,
  ) -> (Self, StageLogic, AsyncCallback<DownstreamBoundaryEvent>) {
    let state = Arc::new(LockCell::new(InputState {
      budget: InputBufferBudget::new(capacity),
      buffer: ElementBatch::new(capacity as usize),
      upstream_completed: false,
      downstream_cancelled: false,
      to_upstream: None,
    }));
    let mut logic = StageLogic::new(Vec::new(), vec![out_connection]);
    logic.set_label("IslandInputBoundary");
    logic.set_out_handler(0, Box::new(InputOutHandler(state.clone())));
    let (start_st, cb_st, stop_st) = (state.clone(), state.clone(), state.clone());
    logic.set_pre_start(move |_| {
      let link = start_st.with(|st| st.to_upstream.clone());
      if let Some(UpstreamLink::Publisher(publisher, to_stage)) = link {
        let subscriber: Box<dyn Subscriber<Box<dyn Any + Send>>> =
          Box::new(BoundarySubscriber { state: Arc::downgrade(&start_st), to_stage });
        publisher.subscribe(Arc::from(subscriber))?;
      } else {
        prefetch(&start_st)?;
      }
      Ok(())
    });
    let to_down = logic.async_callback(move |cx, ev| handle_downstream_event(&cb_st, cx, ev));
    let abort_st = state.clone();
    logic.set_input_abort(move |cx, reason| {
      on_internal_error(&abort_st, cx, reason);
      Ok(())
    });
    logic.set_post_stop_fallible(move || {
      let err = StreamError::from_error(AbruptTerminationError::new("Downstream island terminated abruptly"));
      cancel_upstream(&stop_st, Some(err))
    });
    (Self { state }, logic, to_down)
  }

  pub(crate) fn connect_upstream(&self, callback: AsyncCallback<UpstreamBoundaryEvent>) {
    drop(self.state.with(|st| st.to_upstream.replace(UpstreamLink::Island(callback))));
  }

  /// Subscribes to `publisher` when the stage starts; `to_stage` is the callback of [`Self::build`].
  pub(crate) fn connect_publisher(
    &self,
    publisher: Arc<dyn Publisher<Box<dyn Any + Send>>>,
    to_stage: AsyncCallback<DownstreamBoundaryEvent>,
  ) {
    drop(self.state.with(|st| st.to_upstream.replace(UpstreamLink::Publisher(publisher, to_stage))));
  }
}

/// Requests the whole input buffer from the upstream (`receiveSubscribe`).
fn prefetch(state: &Arc<LockCell<InputState>>) -> Result<(), StreamError> {
  let (n, link) = state.with(|st| {
    if st.downstream_cancelled {
      return (0, None);
    }
    let (next, prefetch) = st.budget.on_subscribe();
    st.budget = next;
    (prefetch, st.to_upstream.clone())
  });
  if let Some(link) = link.filter(|_| n > 0) {
    link.request_more(n)?;
  }
  Ok(())
}

fn cancel_upstream(state: &Arc<LockCell<InputState>>, cause: Option<StreamError>) -> Result<(), StreamError> {
  let (dropped, cb) = state.with(|st| {
    let dropped = st.buffer.take();
    if mem::replace(&mut st.downstream_cancelled, true) {
      return (dropped, None);
    }
    st.budget = st.budget.on_cancel();
    (dropped, (!st.upstream_completed).then(|| st.to_upstream.clone()).flatten())
  });
  StreamError::run_cleanup(move || dropped);
  if let Some(cb) = cb {
    cb.cancel(cause)?;
  }
  Ok(())
}

/// Ends the input for a failure that does not come from upstream (`onInternalError`,
/// `ActorGraphInterpreter.scala:267-272`): also an input whose upstream completed fails while it
/// still holds elements.
fn on_internal_error(state: &Arc<LockCell<InputState>>, cx: &mut StageContext<'_>, reason: StreamError) {
  let (dropped, cb) = state.with(|st| {
    let live = !st.upstream_completed && !st.downstream_cancelled;
    (st.upstream_completed, st.budget) = (true, st.budget.on_cancel());
    (st.buffer.take(), live.then(|| st.to_upstream.clone()).flatten())
  });
  StreamError::run_cleanup(move || dropped);
  if let Some(cb) = cb {
    // A failed cancellation must not replace the original cause.
    StreamError::run_cleanup(|| cb.cancel(None));
  }
  if !cx.is_closed_out(OutletId::new(0)) {
    cx.fail(OutletId::new(0), reason);
    cx.complete_stage();
  }
}

/// Delivers the element that [`InputState::admit`] let in, or fails the boundary. Returns whether it
/// takes further elements.
fn after_next(
  state: &Arc<LockCell<InputState>>,
  cx: &mut StageContext<'_>,
  admission: Admission,
) -> Result<bool, StreamError> {
  match admission {
    | Admission::Room => {
      try_deliver(state, cx)?;
      Ok(true)
    },
    | Admission::Ended => Ok(false),
    | Admission::Overrun => {
      let err = StreamError::from_message("Input buffer overrun across async island boundary");
      StreamError::run_cleanup(|| cancel_upstream(state, Some(err.clone())));
      cx.fail(OutletId::new(0), err);
      cx.complete_stage();
      Ok(false)
    },
  }
}

fn receive_next(
  state: &Arc<LockCell<InputState>>,
  cx: &mut StageContext<'_>,
  element: ElementPayload,
) -> Result<(), StreamError> {
  let mut element = Some(element);
  let (admission, emptied) = state.with(|st| match st.admit() {
    | Admission::Room => (Admission::Room, element.take().and_then(|element| st.buffer.push(element))),
    | refused => (refused, None),
  });
  StreamError::run_cleanup(move || element);
  StreamError::run_cleanup(move || emptied);
  after_next(state, cx, admission).map(drop)
}

/// Receives one element after the other (`receiveNextBatch`, `ActorGraphInterpreter.scala:251-257`).
fn receive_next_batch(
  state: &Arc<LockCell<InputState>>,
  cx: &mut StageContext<'_>,
  mut elements: ElementBatch,
) -> Result<(), StreamError> {
  while !elements.is_empty() {
    let admission = state.with(|st| {
      let admission = st.admit();
      if matches!(admission, Admission::Room) {
        st.buffer.push_first_of(&mut elements);
      }
      admission
    });
    if !after_next(state, cx, admission)? {
      break;
    }
  }
  Ok(())
}

fn handle_downstream_event(
  state: &Arc<LockCell<InputState>>,
  cx: &mut StageContext<'_>,
  event: DownstreamBoundaryEvent,
) -> Result<(), StreamError> {
  match event {
    | DownstreamBoundaryEvent::Subscribed => prefetch(state)?,
    | DownstreamBoundaryEvent::Next(element) => receive_next(state, cx, element)?,
    | DownstreamBoundaryEvent::NextBatch(elements) => receive_next_batch(state, cx, elements)?,
    | DownstreamBoundaryEvent::Complete => {
      state.with(|st| {
        if !st.downstream_cancelled && !st.upstream_completed {
          (st.upstream_completed, st.budget) = (true, st.budget.on_complete());
        }
      });
      try_deliver(state, cx)?;
    },
    | DownstreamBoundaryEvent::Error(err) => {
      let mut slot = Some(err);
      let (dropped, fail_err) = state.with(|st| {
        if st.downstream_cancelled || st.upstream_completed {
          return (None, None);
        }
        (st.upstream_completed, st.budget) = (true, st.budget.on_complete());
        (Some(st.buffer.take()), slot.take())
      });
      StreamError::run_cleanup(move || dropped);
      StreamError::run_cleanup(move || slot);
      if let Some(err) = fail_err {
        cx.fail(OutletId::new(0), err);
        cx.complete_stage();
      }
    },
  }
  Ok(())
}

fn try_deliver(state: &Arc<LockCell<InputState>>, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  if cx.is_closed_out(OutletId::new(0)) {
    return Ok(());
  }
  let avail = cx.is_available_out(OutletId::new(0));
  let mut cell = if avail { cx.lend_cell(OutletId::new(0)) } else { None };
  let (push, complete) = state.with(|st| {
    if st.downstream_cancelled {
      return (None, false);
    }
    if avail {
      if let Some((next, rep)) = st.budget.on_dequeue() {
        st.budget = next;
        if let Some(elem) = st.buffer.pop(&mut cell) {
          let cb = (rep > 0 && !st.upstream_completed).then(|| st.to_upstream.clone()).flatten();
          let complete_after = st.buffer.is_empty() && st.upstream_completed;
          return (Some((elem, rep, cb, complete_after)), false);
        }
      }
    }
    (None, st.buffer.is_empty() && st.upstream_completed)
  });
  if let Some(cell) = cell {
    cx.give_back_cell(OutletId::new(0), cell);
  }
  if complete {
    cx.complete(OutletId::new(0));
    cx.complete_stage();
  } else if let Some((elem, rep, cb, complete_after)) = push {
    if cx.push_payload(OutletId::new(0), elem).is_ok() {
      if let Some(cb) = cb {
        cb.request_more(rep)?;
      }
      if complete_after {
        cx.complete(OutletId::new(0));
        cx.complete_stage();
      }
    }
  }
  Ok(())
}
