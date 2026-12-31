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

//! Upstream-side async boundary stage with sender-side `OnNextBatch` batching
//! (`ActorOutputBoundary`, `ActorGraphInterpreter.scala:426-607`).

use alloc::{boxed::Box, format, vec, vec::Vec};
use core::mem;

use fraktor_stream_domain::boundary::{OutputBatchFlushKind, OutputBatchPolicy};

use super::{downstream_boundary_event::DownstreamBoundaryEvent, upstream_boundary_event::UpstreamBoundaryEvent};
use crate::kernel::{
  error::StreamError,
  interpreter::{ElementBatch, ElementPayload},
  shape::InletId,
  stage::{callback::AsyncCallback, InHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

struct OutputState {
  demand: u64,
  unbatched: bool,
  downstream_cancelled: bool,
  upstream_finished: bool,
  batch: ElementBatch,
  to_downstream: Option<AsyncCallback<DownstreamBoundaryEvent>>,
}

struct OutputInHandler(Arc<LockCell<OutputState>>);

impl InHandler for OutputInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(payload) = cx.grab_payload(InletId::new(0)) else {
      return Ok(());
    };
    let mut payload = Some(payload);
    let (immediate, flushed, cb, pull) = self.0.with(|st| {
      if st.downstream_cancelled || st.upstream_finished {
        return (false, None, None, false);
      }
      st.demand = st.demand.saturating_sub(1);
      if OutputBatchPolicy::sends_immediately(st.unbatched) {
        return (true, None, st.to_downstream.clone(), st.demand > 0);
      }
      let flushed = OutputBatchPolicy::needs_flush_before_enqueue(st.batch.len() as u32)
        .then(|| take_event(&mut st.batch))
        .flatten();
      payload = payload.take().and_then(|payload| st.batch.push(payload)).map(ElementPayload::Cell);
      (false, flushed, st.to_downstream.clone(), st.demand > 0)
    });
    if immediate {
      if let (Some(element), Some(cb)) = (payload, cb) {
        cb.invoke_boundary(DownstreamBoundaryEvent::Next(element));
      }
    } else {
      if let Some(payload) = payload {
        cx.release_payload(InletId::new(0), payload);
      }
      if let (Some(event), Some(cb)) = (flushed, cb) {
        cb.invoke_boundary(event);
      }
    }
    pull_if_needed(cx, pull)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    finish_upstream(&self.0, DownstreamBoundaryEvent::Complete);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    finish_upstream(&self.0, DownstreamBoundaryEvent::Error(error));
    cx.complete_stage();
    Ok(())
  }
}

/// Constructs an upstream-side async boundary stage logic and its wiring handle.
pub(crate) struct IslandOutputBoundary {
  state: Arc<LockCell<OutputState>>,
}

impl IslandOutputBoundary {
  pub(crate) fn build(in_connection: usize) -> (Self, StageLogic, AsyncCallback<UpstreamBoundaryEvent>) {
    Self::build_with_batching(in_connection, false)
  }

  pub(crate) fn build_with_batching(
    in_connection: usize,
    unbatched: bool,
  ) -> (Self, StageLogic, AsyncCallback<UpstreamBoundaryEvent>) {
    let state = Arc::new(LockCell::new(OutputState {
      unbatched,
      demand: 0,
      downstream_cancelled: false,
      upstream_finished: false,
      batch: ElementBatch::new(OutputBatchPolicy::INITIAL_BATCH_SIZE as usize),
      to_downstream: None,
    }));
    let mut logic = StageLogic::new(vec![in_connection], Vec::new());
    logic.set_label("IslandOutputBoundary");
    logic.set_in_handler(0, Box::new(OutputInHandler(state.clone())));
    let (cb_st, abort_st, flush_st) = (state.clone(), state.clone(), state.clone());
    let to_up = logic.async_callback(move |cx, ev| {
      handle_upstream_event(&cb_st, cx, ev);
      Ok(())
    });
    logic.set_boundary_abort(move |reason| {
      finish_upstream(&abort_st, DownstreamBoundaryEvent::Error(reason));
      Ok(())
    });
    if OutputBatchPolicy::should_batch(unbatched) {
      logic.set_boundary_flush(move || flush_batch(&flush_st));
    }
    (Self { state }, logic, to_up)
  }

  pub(crate) fn connect_downstream(&self, callback: AsyncCallback<DownstreamBoundaryEvent>) {
    drop(self.state.with(|st| st.to_downstream.replace(callback)));
  }
}

/// Turns the elements of `batch` into their event (`flushBatch`, `ActorGraphInterpreter.scala:487-505`).
/// A single element leaves the memory of the batch to the next one.
fn take_event(batch: &mut ElementBatch) -> Option<DownstreamBoundaryEvent> {
  match OutputBatchPolicy::flush_kind(batch.len() as u32) {
    | OutputBatchFlushKind::None => None,
    | OutputBatchFlushKind::Single => batch.pop(&mut None).map(DownstreamBoundaryEvent::Next),
    | OutputBatchFlushKind::Batch => Some(DownstreamBoundaryEvent::NextBatch(batch.take())),
  }
}

fn flush_batch(state: &Arc<LockCell<OutputState>>) {
  let (event, cb) = state.with(|st| {
    let event = take_event(&mut st.batch);
    let cb = (event.is_some() && !st.downstream_cancelled).then(|| st.to_downstream.clone()).flatten();
    (event, cb)
  });
  if let (Some(event), Some(cb)) = (event, cb) {
    cb.invoke_boundary(event);
  }
}

fn pull_if_needed(cx: &mut StageContext<'_>, pull: bool) -> Result<(), StreamError> {
  let inlet = InletId::new(0);
  if pull && !cx.is_closed_in(inlet) && !cx.has_been_pulled(inlet) {
    cx.pull(inlet).map_err(|error| StreamError::from_message(format!("pull on {inlet:?} failed: {error:?}")))?;
  }
  Ok(())
}

fn finish_upstream(state: &Arc<LockCell<OutputState>>, event: DownstreamBoundaryEvent) {
  let (batch, cb) = state.with(|st| {
    let batch = take_event(&mut st.batch);
    if mem::replace(&mut st.upstream_finished, true) {
      return (batch, None);
    }
    let cb = (!st.downstream_cancelled).then(|| st.to_downstream.clone()).flatten();
    (batch, cb)
  });
  if let Some(cb) = cb {
    if let Some(batch) = batch {
      cb.invoke_boundary(batch);
    }
    cb.invoke_boundary(event);
  } else {
    StreamError::run_cleanup(move || batch);
    StreamError::run_cleanup(move || event);
  }
}

fn handle_upstream_event(state: &Arc<LockCell<OutputState>>, cx: &mut StageContext<'_>, event: UpstreamBoundaryEvent) {
  match event {
    | UpstreamBoundaryEvent::RequestMore(n) => {
      let pull = state.with(|st| {
        if st.downstream_cancelled || st.upstream_finished {
          return false;
        }
        st.demand = st.demand.saturating_add(u64::from(n));
        st.demand > 0
      });
      if let Err(err) = pull_if_needed(cx, pull) {
        cx.fail_stage(err);
      }
    },
    | UpstreamBoundaryEvent::Cancel(cause) => {
      let (dropped, was_cancelled) = state.with(|st| {
        let dropped = st.batch.take();
        let was_cancelled = mem::replace(&mut st.downstream_cancelled, true);
        (dropped, was_cancelled)
      });
      StreamError::run_cleanup(move || dropped);
      if !was_cancelled {
        cx.cancel_stage(cause);
      }
    },
  }
}
