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

//! Decodes a port event and hands it to the stage behind it (`processEvent`, `processPush` and `processPull`,
//! `GraphInterpreter.scala:646-728`).

use fraktor_actor_port::execution_host;
use fraktor_stream_domain::port::PortEvent;

use super::GraphInterpreter;
use crate::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler},
};

impl GraphInterpreter {
  pub(super) fn process_event(&mut self, conn_id: usize) {
    self.active_stage = None;
    match self.connections[conn_id].port_state().decode_event() {
      | PortEvent::Push | PortEvent::PushThenClose => self.deliver_push(conn_id),
      | PortEvent::Pull => self.deliver_pull(conn_id),
      | PortEvent::Cancel => self.deliver_cancel(conn_id),
      | PortEvent::Complete => self.deliver_complete(conn_id),
      | PortEvent::Fail => self.deliver_fail(conn_id),
      | PortEvent::NoEvent => {},
    }
  }

  pub(super) fn deliver_push(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_push() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    self.connections[conn_id].deliver_slot();
    self.closing_push = transition.enqueue.then_some(conn_id);
    if let Some(mut hook) = self.push_hook.take() {
      if execution_host().catch(&mut || hook(conn_id)).is_err() {
        // Isolate instrumentation hook panic so delivery and chasing continue.
      }
      self.push_hook = Some(hook);
    }
    if let Some((stage_id, in_idx)) = self.connections[conn_id].in_owner() {
      self.push_to_stage(stage_id, in_idx);
    }
    // For a push that ran no code of a stage. Otherwise the end of the port event has done it.
    self.enqueue_closing_push();
  }

  fn push_to_stage(&mut self, stage_id: usize, in_idx: usize) {
    if self.stages[stage_id].is_finalized() {
      return;
    }
    if self.stages[stage_id].is_inlet_cancel_deferred(in_idx) {
      // `EagerTerminateInput` ignores the push, and the element stays available to `grab` until
      // the timer cancels the inlet (`GraphStage.scala:142-145,775-788`).
      self.active_stage = Some(stage_id);
      return;
    }
    if self.stages[stage_id].is_reading(in_idx) {
      self.active_silent_stop = false;
      let inlet = InletId::new(in_idx);
      self.run_without_handler(stage_id, |cx| {
        cx.reading_mut(inlet).take().map_or(Ok(()), |reading| reading.on_push(cx, inlet))
      });
      return;
    }
    self.active_silent_stop = self.stages[stage_id].silent_stop_on_push();
    self.run_in_handler(stage_id, in_idx, |mut handler, cx| handler.on_push(cx));
  }

  /// Puts the connection whose push has just been processed back in the queue if it still has to deliver its closing
  /// event, so that this event comes behind everything that the push caused (`GraphInterpreter.scala:688-692`).
  pub(super) fn enqueue_closing_push(&mut self) {
    if let Some(conn_id) = self.closing_push.take() {
      self.enqueue_raw(conn_id);
    }
  }

  pub(super) fn deliver_pull(&mut self, conn_id: usize) {
    let Some(next) = self.connections[conn_id].port_state().deliver_pull() else {
      return;
    };
    self.connections[conn_id].set_port_state(next);
    if let Some((stage_id, out_idx)) = self.connections[conn_id].out_owner() {
      if self.stages[stage_id].is_finalized() {
        return;
      }
      if self.stages[stage_id].has_pending_emit(out_idx) {
        self.active_silent_stop = false;
        self.run_without_handler(stage_id, |cx| cx.flush_one_pending_emit(OutletId::new(out_idx)));
        return;
      }
      self.active_silent_stop = self.stages[stage_id].silent_stop_on_pull();
      self.run_out_handler(stage_id, out_idx, |mut handler, cx| handler.on_pull(cx));
    }
  }

  fn deliver_cancel(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_cancel() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    let cause = self.connections[conn_id].take_cancel_cause();
    if let Some((stage_id, out_idx)) = self.connections[conn_id].out_owner() {
      if transition.closed_port {
        self.record_stage_closed_port(stage_id);
      }
      if self.stages[stage_id].is_finalized() {
        return;
      }
      self.active_silent_stop = false;
      self.run_out_handler(stage_id, out_idx, |mut handler, cx| handler.on_downstream_finish(cx, cause));
    }
  }

  fn deliver_complete(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_complete_or_fail() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    if let Some((stage_id, in_idx)) = self.connections[conn_id].in_owner() {
      if transition.closed_port {
        self.record_stage_closed_port(stage_id);
      }
      if self.stages[stage_id].is_finalized() {
        return;
      }
      self.active_silent_stop = false;
      if self.stages[stage_id].is_inlet_cancel_deferred(in_idx) {
        self.stages[stage_id].mark_deferred_inlet_terminated(in_idx);
        self.run_without_handler(stage_id, |cx| {
          cx.complete_stage();
          Ok(())
        });
      } else {
        self.run_in_handler(stage_id, in_idx, |mut handler, cx| {
          cx.reading_mut(InletId::new(in_idx)).take().map_or(Ok(()), |reading| reading.on_upstream_finish(cx))?;
          handler.on_upstream_finish(cx)
        });
      }
    }
  }

  fn deliver_fail(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_complete_or_fail() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    let error =
      self.connections[conn_id].take_failure().unwrap_or_else(|| StreamError::from_message("upstream failed"));
    if let Some((stage_id, in_idx)) = self.connections[conn_id].in_owner() {
      if transition.closed_port {
        self.record_stage_closed_port(stage_id);
      }
      if self.stages[stage_id].is_finalized() {
        return;
      }
      self.active_silent_stop = false;
      if self.stages[stage_id].is_inlet_cancel_deferred(in_idx) {
        self.stages[stage_id].mark_deferred_inlet_terminated(in_idx);
        self.run_without_handler(stage_id, |cx| {
          cx.fail_stage(error);
          Ok(())
        });
      } else {
        self.run_in_handler(stage_id, in_idx, |mut handler, cx| {
          let mut dropped = Ok(());
          if let Some(reading) = cx.reading_mut(InletId::new(in_idx)).take() {
            reading.release(&mut dropped);
          }
          // Caught here, because a panic that unwinds drops the first failure, whose destructor may panic too.
          let handled = StreamError::catching(|| handler.on_upstream_failure(cx, error)).unwrap_or_else(Err);
          StreamError::keep_first(&mut dropped, handled);
          dropped
        });
      }
    }
  }
}
