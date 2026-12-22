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

//! Upstream-side async boundary stage (`ActorOutputBoundary`, `ActorGraphInterpreter.scala:426-607`).

use alloc::{boxed::Box, format, vec, vec::Vec};
use core::mem;

use super::{downstream_boundary_event::DownstreamBoundaryEvent, upstream_boundary_event::UpstreamBoundaryEvent};
use crate::kernel::{
  error::{AbruptTerminationError, StreamError},
  shape::InletId,
  stage::{callback::AsyncCallback, InHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

struct OutputState {
  demand: u64,
  downstream_cancelled: bool,
  upstream_finished: bool,
  to_downstream: Option<AsyncCallback<DownstreamBoundaryEvent>>,
}

struct OutputInHandler(Arc<LockCell<OutputState>>);

impl InHandler for OutputInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let Some(elem) = cx.grab_any(InletId::new(0)) else {
      return Ok(());
    };
    let (cb, pull) = self.0.with(|st| {
      if st.downstream_cancelled || st.upstream_finished {
        return (None, false);
      }
      st.demand = st.demand.saturating_sub(1);
      (st.to_downstream.clone(), st.demand > 0)
    });
    if let Some(cb) = cb {
      cb.invoke(DownstreamBoundaryEvent::Next(elem));
    } else {
      drop(elem);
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
    let state = Arc::new(LockCell::new(OutputState {
      demand: 0,
      downstream_cancelled: false,
      upstream_finished: false,
      to_downstream: None,
    }));
    let mut logic = StageLogic::new(vec![in_connection], Vec::new());
    logic.set_label("IslandOutputBoundary");
    logic.set_in_handler(0, Box::new(OutputInHandler(state.clone())));
    let (cb_st, stop_st) = (state.clone(), state.clone());
    let to_up = logic.async_callback(move |cx, ev| {
      handle_upstream_event(&cb_st, cx, ev);
      Ok(())
    });
    logic.set_post_stop(move || {
      let err = StreamError::from_error(AbruptTerminationError::new("Upstream island terminated abruptly"));
      finish_upstream(&stop_st, DownstreamBoundaryEvent::Error(err));
    });
    (Self { state }, logic, to_up)
  }

  pub(crate) fn connect_downstream(&self, callback: AsyncCallback<DownstreamBoundaryEvent>) {
    drop(self.state.with(|st| st.to_downstream.replace(callback)));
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
  let cb = state.with(|st| {
    if mem::replace(&mut st.upstream_finished, true) {
      return None;
    }
    (!st.downstream_cancelled).then(|| st.to_downstream.clone()).flatten()
  });
  if let Some(cb) = cb {
    cb.invoke(event);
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
      if !state.with(|st| mem::replace(&mut st.downstream_cancelled, true)) {
        cx.cancel_stage(cause);
      }
    },
  }
}
