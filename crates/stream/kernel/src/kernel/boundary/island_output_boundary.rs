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
use core::{any::Any, mem};

use fraktor_stream_kernel_domain::boundary::{OutputBatchFlushKind, OutputBatchPolicy};

use super::{downstream_boundary_event::DownstreamBoundaryEvent, upstream_boundary_event::UpstreamBoundaryEvent};
use crate::kernel::{
  error::StreamError,
  shape::InletId,
  stage::{callback::AsyncCallback, InHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

struct OutputState {
  demand: u64,
  unbatched: bool,
  downstream_cancelled: bool,
  upstream_finished: bool,
  batch: Vec<Box<dyn Any + Send>>,
  to_downstream: Option<AsyncCallback<DownstreamBoundaryEvent>>,
}

struct OutputInHandler(Arc<LockCell<OutputState>>);

impl InHandler for OutputInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(elem) = cx.grab_any(InletId::new(0)) else {
      return Ok(());
    };
    let mut elem_slot = Some(elem);
    let (immediate, flushed, cb, pull) = self.0.with(|st| {
      if st.downstream_cancelled || st.upstream_finished {
        return (None, None, None, false);
      }
      st.demand = st.demand.saturating_sub(1);
      if OutputBatchPolicy::sends_immediately(st.unbatched) {
        return (elem_slot.take(), None, st.to_downstream.clone(), st.demand > 0);
      }
      let flushed = if OutputBatchPolicy::needs_flush_before_enqueue(st.batch.len() as u32) {
        Some(mem::take(&mut st.batch))
      } else {
        None
      };
      if let Some(element) = elem_slot.take() {
        if st.batch.capacity() == 0 {
          st.batch.reserve(OutputBatchPolicy::INITIAL_BATCH_SIZE as usize);
        }
        st.batch.push(element);
      }
      (None, flushed, st.to_downstream.clone(), st.demand > 0)
    });
    drop(elem_slot);
    if let (Some(element), Some(cb)) = (immediate, cb.as_ref()) {
      cb.invoke_boundary(DownstreamBoundaryEvent::Next(element));
    } else if let (Some(batch), Some(cb)) = (flushed, cb) {
      dispatch_batch(&cb, batch);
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
      batch: Vec::new(),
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

fn dispatch_batch(cb: &AsyncCallback<DownstreamBoundaryEvent>, mut batch: Vec<Box<dyn Any + Send>>) {
  match OutputBatchPolicy::flush_kind(batch.len() as u32) {
    | OutputBatchFlushKind::None => {},
    | OutputBatchFlushKind::Single => {
      if let Some(elem) = batch.pop() {
        cb.invoke_boundary(DownstreamBoundaryEvent::Next(elem));
      }
    },
    | OutputBatchFlushKind::Batch => {
      cb.invoke_boundary(DownstreamBoundaryEvent::NextBatch(batch));
    },
  }
}

fn flush_batch(state: &Arc<LockCell<OutputState>>) {
  let (batch, cb) = state.with(|st| {
    if st.batch.is_empty() {
      return (Vec::new(), None);
    }
    let batch = mem::take(&mut st.batch);
    let cb = (!st.downstream_cancelled).then(|| st.to_downstream.clone()).flatten();
    (batch, cb)
  });
  if let Some(cb) = cb {
    dispatch_batch(&cb, batch);
  } else {
    drop(batch);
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
    let batch = mem::take(&mut st.batch);
    if mem::replace(&mut st.upstream_finished, true) {
      return (batch, None);
    }
    let cb = (!st.downstream_cancelled).then(|| st.to_downstream.clone()).flatten();
    (batch, cb)
  });
  if let Some(cb) = cb {
    dispatch_batch(&cb, batch);
    cb.invoke_boundary(event);
  } else {
    drop(batch);
    drop(event);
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
        let dropped = mem::take(&mut st.batch);
        let was_cancelled = mem::replace(&mut st.downstream_cancelled, true);
        (dropped, was_cancelled)
      });
      drop(dropped);
      if !was_cancelled {
        cx.cancel_stage(cause);
      }
    },
  }
}
