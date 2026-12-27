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

//! Sans-IO TCP connection flow stage (`TcpStreamLogic`, `impl/io/TcpStages.scala:252-520`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::mem::take;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel_domain::{
  lifecycle::CancelCauseKind,
  tcp::{TcpCoalescePolicy, TcpWriteAction},
};
use fraktor_stream_port::tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort};

use super::{
  tcp_connection_handle::{complete_outcome_once, ConnectOutcomeSlot},
  TcpConnectionHandle, TcpStageSignal,
};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  io::port_call,
  operators::{FlowStage, SharedCore, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const DEFAULT_COALESCE_WRITES: u32 = 10;
const DEFAULT_WRITE_BUFFER_SIZE: usize = 16 * 1024;

/// Sans-IO TCP connection flow stage driving a [`TcpConnectionPort`] with at most one write in
/// flight, write coalescing, half-close/full-close transitions, and abort on failure
/// (`TcpStages.scala:252-520`).
#[derive(Clone, Debug)]
pub struct TcpConnectionStage {
  half_close: bool,
  write_buffer_size: usize,
  coalesce_writes: u32,
  attributes: Attributes,
}

impl TcpConnectionStage {
  /// Creates an outbound TCP connection stage with Pekko's default half-close enabled
  /// (`Tcp.outgoingConnection`, `halfClose = true`).
  #[must_use]
  pub fn outbound() -> Self {
    Self {
      half_close: true,
      coalesce_writes: DEFAULT_COALESCE_WRITES,
      write_buffer_size: DEFAULT_WRITE_BUFFER_SIZE,
      attributes: Attributes::name("tcpConnection"),
    }
  }

  /// Configures whether upstream completion half-closes the write side (`true`) or closes both
  /// directions (`false`).
  #[must_use]
  pub const fn with_half_close(mut self, half_close: bool) -> Self {
    self.half_close = half_close;
    self
  }

  /// Configures the write buffer backpressure threshold in bytes.
  ///
  /// # Panics
  /// Panics when `size` is zero.
  #[must_use]
  pub fn with_write_buffer_size(mut self, size: usize) -> Self {
    assert!(size > 0, "writeBufferSize must be greater than 0");
    self.write_buffer_size = size;
    self
  }

  /// Limits how many mailbox turns may collect consecutive small writes before sending them.
  /// The default is ten rounds (`pekko.stream.materializer.io.tcp.coalesce-writes`).
  /// Zero sends immediately whenever the transport is free.
  #[must_use]
  pub const fn with_coalesce_writes(mut self, rounds: u32) -> Self {
    self.coalesce_writes = rounds;
    self
  }

  /// Returns the maximum number of write probes per batch, or zero when disabled.
  #[must_use]
  pub const fn coalesce_writes(&self) -> u32 {
    self.coalesce_writes
  }

  /// Merges stage `attributes`.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct TcpConnectionCore {
  half_close: bool,
  coalesce: TcpCoalescePolicy,
  connection: Option<Box<dyn TcpConnectionPort>>,
  write_buffer: Vec<u8>,
  delay_callback: Option<AsyncCallback<TcpStageSignal>>,
  close_pending: bool,
  terminal: bool,
  outcome: ConnectOutcomeSlot,
}

impl TcpConnectionCore {
  fn handle_signal(&mut self, cx: &mut StageContext<'_>, mut signal: TcpStageSignal) -> Result<(), StreamError> {
    if self.terminal {
      return Ok(());
    }
    match &mut signal {
      | TcpStageSignal::Connected(slot) => {
        if self.connection.is_none() {
          if let Some(port) = slot.take() {
            return self.on_connected(cx, port);
          }
        }
        Ok(())
      },
      | TcpStageSignal::ConnectFailed(error) => {
        if self.connection.is_none() {
          self.fail_stage(cx, StreamError::from_error(error.clone()));
        }
        Ok(())
      },
      | TcpStageSignal::WriteDelayAck => {
        let action = self.coalesce.on_write_delay_ack(self.write_buffer.len());
        self.apply_write_action(cx, action);
        Ok(())
      },
      | TcpStageSignal::PollEvents => self.poll_connection_events(cx),
      | TcpStageSignal::ConnectionLost(error) => {
        if self.connection.is_some() {
          self.on_connection_lost(cx, StreamError::from_error(error.clone()));
        }
        Ok(())
      },
    }
  }

  fn on_connected(
    &mut self,
    cx: &mut StageContext<'_>,
    mut port: Box<dyn TcpConnectionPort>,
  ) -> Result<(), StreamError> {
    if self.connection.is_some() {
      return Ok(());
    }
    complete_outcome_once(&self.outcome, Ok(()));
    if cx.is_available_out(OUT) {
      port.resume_reading();
    }
    self.connection = Some(port);
    if cx.is_closed_in(IN) {
      self.close_connection_upstream_finished(cx);
    } else if !cx.has_been_pulled(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn poll_connection_events(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    while !self.terminal {
      let next = self.connection.as_mut().and_then(|conn| conn.poll_event());
      let Some(event) = next else { break };
      self.on_event(cx, event)?;
    }
    Ok(())
  }

  fn on_event(&mut self, cx: &mut StageContext<'_>, event: TcpConnectionEvent) -> Result<(), StreamError> {
    match event {
      | TcpConnectionEvent::Received(data) => {
        if cx.is_closed_out(OUT) {
          if let Some(conn) = self.connection.as_mut() {
            conn.resume_reading();
          }
        } else if cx.is_available_out(OUT) {
          let bytes = ByteString::from(data);
          cx.push(OUT, bytes).map_err(StreamError::from_protocol)?;
        }
      },
      | TcpConnectionEvent::WriteAck => self.on_write_ack(cx)?,
      | TcpConnectionEvent::PeerClosed => {
        if !cx.is_closed_out(OUT) {
          cx.complete(OUT);
        }
      },
      | TcpConnectionEvent::Closed | TcpConnectionEvent::ConfirmedClosed => {
        self.clear_write_state();
        self.terminal = true;
        cx.complete_stage();
      },
      | TcpConnectionEvent::Aborted => {
        self.on_connection_lost(cx, StreamError::from_message("The connection has been aborted"));
      },
      | TcpConnectionEvent::ErrorClosed(error) => {
        self.on_connection_lost(cx, StreamError::from_error(error));
      },
    }
    Ok(())
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<ByteString>(IN)?;
    if self.terminal || self.connection.is_none() {
      return Ok(());
    }
    for fragment in elem.as_non_empty_byte_slices() {
      self.write_buffer.extend_from_slice(fragment);
    }
    let action = self.coalesce.on_push(self.write_buffer.len());
    self.apply_write_action(cx, action);
    if !self.terminal
      && self.write_buffer.len() < self.coalesce.write_buffer_size()
      && !cx.is_closed_in(IN)
      && !cx.has_been_pulled(IN)
    {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_write_ack(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let action = self.coalesce.on_write_ack(self.write_buffer.len());
    if action == TcpWriteAction::BufferOnly {
      return Ok(());
    }
    self.apply_write_action(cx, action);
    if !self.terminal && !self.coalesce.is_write_in_progress() && self.close_pending {
      self.close_pending = false;
      self.close_connection_upstream_finished(cx);
    }
    if !self.terminal && !cx.is_closed_in(IN) && !cx.has_been_pulled(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn apply_write_action(&mut self, cx: &mut StageContext<'_>, action: TcpWriteAction) {
    match action {
      | TcpWriteAction::BufferOnly | TcpWriteAction::MarkIdle => {},
      | TcpWriteAction::FlushNow => self.send_write_buffer(cx),
      | TcpWriteAction::ScheduleDelay => {
        if let Some(callback) = &self.delay_callback {
          callback.invoke(TcpStageSignal::WriteDelayAck);
        }
      },
    }
  }

  fn send_write_buffer(&mut self, cx: &mut StageContext<'_>) {
    let bytes = take(&mut self.write_buffer);
    let outcome = match self.connection.as_mut() {
      | Some(conn) => port_call(|| conn.write(bytes)),
      | None => return,
    };
    if let Err(error) = outcome {
      self.abort_and_fail(cx, error);
    }
  }

  fn close_connection_upstream_finished(&mut self, cx: &StageContext<'_>) {
    let Some(conn) = self.connection.as_mut() else {
      return;
    };
    if self.coalesce.is_write_in_progress() {
      self.close_pending = true;
    } else if cx.is_closed_out(OUT) || !self.half_close {
      conn.close(TcpCloseCommand::Close);
    } else {
      conn.close(TcpCloseCommand::ConfirmedClose);
    }
  }

  fn close_connection_downstream_finished(&mut self, cx: &StageContext<'_>) {
    let Some(conn) = self.connection.as_mut() else {
      return;
    };
    if self.half_close {
      if cx.is_closed_in(IN) && !self.coalesce.is_write_in_progress() {
        conn.close(TcpCloseCommand::Close);
      } else {
        conn.resume_reading();
      }
    } else if !self.coalesce.is_write_in_progress() {
      conn.close(TcpCloseCommand::Close);
    }
  }

  fn abort_and_fail(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    if self.terminal {
      return;
    }
    if let Some(conn) = self.connection.as_mut() {
      conn.close(TcpCloseCommand::Abort);
    }
    self.fail_stage(cx, error);
  }

  fn on_connection_lost(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    if self.terminal {
      return;
    }
    self.fail_stage(cx, error);
  }

  fn clear_write_state(&mut self) {
    self.coalesce.clear();
    self.delay_callback = None;
    self.write_buffer.clear();
    self.close_pending = false;
  }

  fn fail_stage(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    self.clear_write_state();
    self.terminal = true;
    complete_outcome_once(&self.outcome, Err(error.clone()));
    cx.fail_stage(error);
  }
}

struct TcpInHandler {
  core: SharedCore<TcpConnectionCore>,
}

impl InHandler for TcpInHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| core.on_push(cx))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| {
      if !core.terminal {
        core.close_connection_upstream_finished(cx);
      }
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.core.run(|core| {
      core.abort_and_fail(cx, error);
      Ok(())
    })
  }
}

struct TcpOutHandler {
  core: SharedCore<TcpConnectionCore>,
}

impl OutHandler for TcpOutHandler {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.core.run(|core| {
      if !core.terminal {
        if let Some(conn) = core.connection.as_mut() {
          conn.resume_reading();
        }
      }
      Ok(())
    })
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.core.run(|core| {
      if core.terminal {
        return Ok(());
      }
      if core.connection.is_none() {
        // `EagerTerminateOutput` until the connection exists (`TcpStages.scala:288-289`).
        core.terminal = true;
        cx.cancel_stage(cause);
        return Ok(());
      }
      match StageContext::cancel_cause_kind(cause.as_ref()) {
        | CancelCauseKind::NoMoreElementsNeeded | CancelCauseKind::StageWasCompleted => {
          core.close_connection_downstream_finished(cx);
        },
        | CancelCauseKind::Failure => {
          let error = cause.unwrap_or_else(|| StreamError::from_message("Downstream failed"));
          core.abort_and_fail(cx, error);
        },
      }
      Ok(())
    })
  }
}

impl TypedFlowStage for TcpConnectionStage {
  type In = ByteString;
  type Out = ByteString;
}

impl FlowStage for TcpConnectionStage {
  type Mat = TcpConnectionHandle;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("tcpConnection");
    logic.set_attributes(&effective);
    let outcome = Arc::new(LockCell::new(None));
    let core = SharedCore::new(
      TcpConnectionCore {
        half_close: self.half_close,
        coalesce: TcpCoalescePolicy::new(self.coalesce_writes, self.write_buffer_size),
        connection: None,
        write_buffer: Vec::new(),
        delay_callback: None,
        close_pending: false,
        terminal: false,
        outcome: outcome.clone(),
      },
      "TcpConnection",
    );
    let dispatch = core.clone();
    let callback =
      logic.async_callback(move |cx, signal: TcpStageSignal| dispatch.run(|state| state.handle_signal(cx, signal)));
    core.run(|state| {
      state.delay_callback = Some(callback.clone());
      Ok(())
    })?;
    let handle = TcpConnectionHandle::new(callback, outcome.clone());
    logic.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    let stop_core = core.clone();
    logic.set_post_stop_fallible(move || {
      complete_outcome_once(&outcome, Err(StreamError::from_message("Connection failed.")));
      stop_core.run(|state| {
        if !state.terminal {
          if let Some(mut conn) = state.connection.take() {
            conn.close(TcpCloseCommand::Abort);
          }
          state.terminal = true;
        }
        state.clear_write_state();
        state.connection = None;
        Ok(())
      })
    });
    logic.set_in_handler(0, Box::new(TcpInHandler { core: core.clone() }));
    logic.set_out_handler(0, Box::new(TcpOutHandler { core }));
    Ok((logic, handle))
  }
}
