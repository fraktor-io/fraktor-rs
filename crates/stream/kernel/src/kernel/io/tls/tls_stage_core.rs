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

//! State and transitions of [`TlsStage`](super::TlsStage) (`TlsGraphStage.scala:65-842`).
//!
//! Every handler and every turn takes at most one phase transition. While another transition is
//! possible the core asks for a new turn, so a long drain never runs inside one interpreter event.

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::mem::take;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_port::tls::{TlsEnginePort, TlsEngineResult, TlsEngineStatus, TlsHandshakeStatus, TlsSession};

use super::{TlsClosing, TlsInbound};
use crate::kernel::{
  error::StreamError,
  io::port_call,
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, StageContext},
  sync::Arc,
};

pub(super) const PLAIN_IN: InletId = InletId::new(0);
pub(super) const CIPHER_IN: InletId = InletId::new(1);
pub(super) const CIPHER_OUT: OutletId = OutletId::new(0);
pub(super) const PLAIN_OUT: OutletId = OutletId::new(1);
/// Bound of unwraps that ask for a wrap before plaintext reaches the user
/// (`MaxInlineEngineProgressAttempts`, `TlsGraphStage.scala:512-522`).
pub(super) const MAX_INLINE_REENTRIES: usize = 1 << 10;
const USER_INPUT_QUEUE_SIZE: usize = 64;

/// Decides whether a finished handshake becomes a session (`verifySession: SSLSession => Try[Unit]`).
pub(super) type VerifySession = dyn Fn(&TlsSession) -> Result<(), StreamError> + Send + Sync;

/// Phase of the TLS session (`TlsGraphStage.scala:178-237`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TlsPhase {
  Bidirectional,
  FlushingOutbound,
  OutboundClosed,
  InboundClosed,
  TransportOutputCancelled,
  Completed,
}

enum TlsTransition {
  WrapAccepted,
  DrainFinished,
  CloseOnUserFinish,
  FlushCloseNotify,
  DecideTruncation,
  DeliverTruncation,
  CompleteStage,
}

pub(super) struct TlsStageCore {
  pub(super) closing: TlsClosing,
  pub(super) phase: TlsPhase,
  pub(super) session_established: bool,
  pub(super) accepted: VecDeque<ByteString>,
  pub(super) user_in_finished: bool,
  pub(super) user_out_cancelled: bool,
  pub(super) transport_out_cancelled: bool,
  pub(super) truncation_pending: bool,
  pub(super) reentries: usize,
  codec: Option<Box<dyn TlsEnginePort>>,
  verify_session: Arc<VerifySession>,
  outbound_closed: bool,
  unread: Vec<u8>,
  /// Plaintext that waits for the verdict on the session.
  unverified: Vec<u8>,
  turn: Option<AsyncCallback<()>>,
  turn_scheduled: bool,
  stopped: bool,
}

impl TlsStageCore {
  pub(super) const fn new(closing: TlsClosing, verify_session: Arc<VerifySession>) -> Self {
    Self {
      closing,
      phase: TlsPhase::Bidirectional,
      session_established: false,
      accepted: VecDeque::new(),
      user_in_finished: false,
      user_out_cancelled: false,
      transport_out_cancelled: false,
      truncation_pending: false,
      reentries: 0,
      codec: None,
      verify_session,
      outbound_closed: false,
      unread: Vec::new(),
      unverified: Vec::new(),
      turn: None,
      turn_scheduled: false,
      stopped: false,
    }
  }

  pub(super) fn set_turn(&mut self, turn: AsyncCallback<()>) {
    self.turn = Some(turn);
  }

  /// Starts the handshake and pulls both inputs (`preStart`, `TlsGraphStage.scala:112-125`).
  pub(super) fn start(
    &mut self,
    cx: &mut StageContext<'_>,
    codec: Result<Box<dyn TlsEnginePort>, StreamError>,
  ) -> Result<(), StreamError> {
    cx.set_keep_going(true);
    let started = codec.and_then(|mut codec| port_call(|| codec.begin_handshake()).map(|()| codec));
    match started {
      | Ok(codec) => {
        self.codec = Some(codec);
        cx.pull(PLAIN_IN).map_err(StreamError::from_protocol)?;
        cx.pull(CIPHER_IN).map_err(StreamError::from_protocol)
      },
      | Err(error) => {
        self.fail(cx, error);
        Ok(())
      },
    }
  }

  /// Returns the turn callback when a transition is possible and no turn is queued yet.
  pub(super) fn request_turn(&mut self, cx: &StageContext<'_>) -> Option<AsyncCallback<()>> {
    if self.stopped || self.turn_scheduled || self.next_transition(cx).is_none() {
      return None;
    }
    self.turn_scheduled = true;
    self.turn.clone()
  }

  /// Takes the next transition of the pump (`runPhase`, `TlsGraphStage.scala:233-275`).
  pub(super) fn run_turn(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.turn_scheduled = false;
    match self.next_transition(cx) {
      | Some(transition) => self.apply(cx, transition),
      | None => Ok(()),
    }
  }

  pub(super) fn on_user_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let bytes = cx.grab::<ByteString>(PLAIN_IN)?;
    if self.stopped {
      return Ok(());
    }
    if !bytes.is_empty() {
      self.accepted.push_back(bytes);
    }
    self.pull_user_input(cx)
  }

  pub(super) const fn on_user_finish(&mut self) {
    self.user_in_finished = true;
  }

  pub(super) fn on_transport_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let bytes = cx.grab::<ByteString>(CIPHER_IN)?;
    self.unread.extend_from_slice(&bytes.to_vec());
    self.pump_inbound(cx)
  }

  /// Unwraps held transport bytes only while the plaintext output takes them (`inboundReady`,
  /// `doUnwrap`, `TlsGraphStage.scala:301-302`, `376-560`).
  pub(super) fn pump_inbound(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let ready = |cx: &StageContext<'_>| cx.is_available_out(PLAIN_OUT) || cx.is_closed_out(PLAIN_OUT);
    while !self.stopped && !self.unread.is_empty() && ready(cx) && self.unwrap_once(cx) {}
    if !self.stopped && ready(cx) && !cx.is_closed_in(CIPHER_IN) && !cx.has_been_pulled(CIPHER_IN) {
      cx.pull(CIPHER_IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  /// Ends the inbound side without the peer's `close_notify` (`TlsGraphStage.scala:376-384`).
  pub(super) fn on_transport_finish(&mut self, cx: &mut StageContext<'_>) {
    let Some(codec) = self.codec.as_mut() else {
      return;
    };
    let open = matches!(self.phase, TlsPhase::Bidirectional | TlsPhase::InboundClosed | TlsPhase::OutboundClosed);
    if self.stopped || !open || codec.is_inbound_done() {
      return;
    }
    if port_call(|| codec.close_inbound()).is_err() && !self.user_out_cancelled {
      self.emit_user(cx, TlsInbound::SessionTruncated);
    }
    if self.outbound_closed {
      self.enter_completed(cx);
    } else {
      self.close_outbound();
      self.phase = TlsPhase::FlushingOutbound;
    }
  }

  /// The plaintext output cancels (`TlsGraphStage.scala:385-396`, `763-769`).
  pub(super) fn on_user_cancel(&mut self) {
    self.user_out_cancelled = true;
    match self.phase {
      | TlsPhase::Bidirectional => {
        if self.closing.ignore_cancel() || (self.session_established && !self.accepted.is_empty()) {
          self.phase = TlsPhase::InboundClosed;
        } else {
          self.close_outbound();
          self.phase = TlsPhase::FlushingOutbound;
        }
      },
      | TlsPhase::Completed => self.truncation_pending = false,
      | TlsPhase::FlushingOutbound
      | TlsPhase::OutboundClosed
      | TlsPhase::InboundClosed
      | TlsPhase::TransportOutputCancelled => {},
    }
  }

  /// The transport output cancels (`TlsGraphStage.scala:409-410`).
  pub(super) fn on_transport_cancel(&mut self) {
    self.transport_out_cancelled = true;
    if self.phase != TlsPhase::Completed {
      self.phase = TlsPhase::TransportOutputCancelled;
    }
  }

  /// Sends the handshake data the codec still owes once the transport output has demand.
  pub(super) fn on_transport_pull(&mut self, cx: &mut StageContext<'_>) {
    let needs_wrap = self.codec.as_ref().is_some_and(|codec| codec.handshake_status() == TlsHandshakeStatus::NeedWrap);
    if needs_wrap && !self.stopped {
      self.wrap_into_transport(cx, &[]);
    }
  }

  /// Fails the stage and drops the accepted plaintext (`failTls`, `TlsGraphStage.scala:719-729`).
  pub(super) fn fail(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    if self.stopped {
      return;
    }
    self.stopped = true;
    self.accepted.clear();
    self.truncation_pending = false;
    cx.fail_stage(error);
  }

  /// Fails the plaintext output after an engine failure, and still sends the alert that tells the peer why
  /// (`failTls(ex, closeTransport = false)`, `TlsGraphStage.scala:387-393`, `719-745`).
  fn fail_with_alert(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    if self.stopped {
      return;
    }
    self.stopped = true;
    self.accepted.clear();
    self.truncation_pending = false;
    self.close_outbound();
    let mut alert = Vec::new();
    let sent = self.codec.as_mut().is_some_and(|codec| port_call(|| codec.wrap(&[], &mut alert)).is_ok());
    if sent && !alert.is_empty() && !cx.is_closed_out(CIPHER_OUT) {
      if let Err(refused) = cx.emit(CIPHER_OUT, ByteString::from_array(&alert, 0, alert.len())) {
        return cx.fail_stage(StreamError::from_protocol(refused));
      }
    }
    for inlet in [PLAIN_IN, CIPHER_IN] {
      if !cx.is_closed_in(inlet) {
        cx.cancel(inlet, None);
      }
    }
    if !cx.is_closed_out(CIPHER_OUT) {
      cx.complete(CIPHER_OUT);
    }
    if !cx.is_closed_out(PLAIN_OUT) {
      cx.fail(PLAIN_OUT, error);
    }
    cx.set_keep_going(false);
  }

  /// Asks about the session, and allows plaintext when it is accepted (`handshakeFinished`,
  /// `TlsGraphStage.scala:591-611`). Plaintext of the handshake follows the verdict (`flushToUser`,
  /// `TlsGraphStage.scala:604`). Returns `false` when the stage has failed instead.
  fn handshake_finished(&mut self, cx: &mut StageContext<'_>) -> bool {
    let session = self.codec.as_ref().and_then(|codec| codec.session());
    let verified = session
      .ok_or_else(|| StreamError::from_message("the TLS engine finished its handshake without a session"))
      .and_then(|session| StreamError::catching(|| (self.verify_session)(&session)).and_then(|verdict| verdict));
    match verified {
      | Ok(()) => {
        self.session_established = true;
        let plaintext = take(&mut self.unverified);
        self.flush_to_user(cx, plaintext);
        !self.stopped
      },
      | Err(error) => {
        self.fail(cx, error);
        false
      },
    }
  }

  /// Returns the codec and the transport buffers once (`postStop`, `TlsGraphStage.scala:791-793`).
  pub(super) fn release(&mut self) {
    self.stopped = true;
    self.accepted.clear();
    self.unread = Vec::new();
    self.unverified = Vec::new();
    drop(self.codec.take());
  }

  fn next_transition(&self, cx: &StageContext<'_>) -> Option<TlsTransition> {
    match self.phase {
      | TlsPhase::Bidirectional | TlsPhase::InboundClosed => self.next_outbound_transition(cx),
      | TlsPhase::FlushingOutbound => {
        (cx.is_available_out(CIPHER_OUT) || cx.is_closed_out(CIPHER_OUT)).then_some(TlsTransition::FlushCloseNotify)
      },
      | TlsPhase::OutboundClosed => None,
      | TlsPhase::TransportOutputCancelled => Some(TlsTransition::DecideTruncation),
      | TlsPhase::Completed if self.truncation_pending => {
        (!self.user_out_cancelled && cx.is_available_out(PLAIN_OUT)).then_some(TlsTransition::DeliverTruncation)
      },
      | TlsPhase::Completed => Some(TlsTransition::CompleteStage),
    }
  }

  fn next_outbound_transition(&self, cx: &StageContext<'_>) -> Option<TlsTransition> {
    if !self.accepted.is_empty() {
      let can_wrap = self.session_established
        && !self.outbound_closed
        && !self.transport_out_cancelled
        && cx.is_available_out(CIPHER_OUT);
      return can_wrap.then_some(TlsTransition::WrapAccepted);
    }

    if self.phase == TlsPhase::InboundClosed && !self.closing.ignore_cancel() {
      return self.user_out_cancelled.then_some(TlsTransition::DrainFinished);
    }
    self.user_in_finished.then_some(TlsTransition::CloseOnUserFinish)
  }

  fn apply(&mut self, cx: &mut StageContext<'_>, transition: TlsTransition) -> Result<(), StreamError> {
    match transition {
      | TlsTransition::WrapAccepted => return self.wrap_accepted(cx),
      | TlsTransition::DrainFinished => {
        self.close_outbound();
        self.phase = TlsPhase::FlushingOutbound;
      },
      | TlsTransition::CloseOnUserFinish => self.close_on_user_finish(cx),
      | TlsTransition::FlushCloseNotify => {
        self.flush_close_notify(cx);
        self.enter_completed(cx);
      },
      | TlsTransition::DecideTruncation => {
        let inbound_done = self.codec.as_ref().is_some_and(|codec| codec.is_inbound_done());
        self.truncation_pending = self.session_established && !inbound_done && !self.user_out_cancelled;
        self.enter_completed(cx);
      },
      | TlsTransition::DeliverTruncation => {
        self.truncation_pending = false;
        self.emit_user(cx, TlsInbound::SessionTruncated);
        cx.complete(PLAIN_OUT);
      },
      | TlsTransition::CompleteStage => {
        self.stopped = true;
        cx.complete_stage();
      },
    }
    Ok(())
  }

  /// Wraps the oldest accepted plaintext and keeps the part the codec did not consume.
  fn wrap_accepted(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(bytes) = self.accepted.pop_front() {
      let plaintext = bytes.to_vec();
      let consumed = self.wrap_into_transport(cx, &plaintext).map_or(plaintext.len(), |result| result.bytes_consumed);
      if consumed == 0 {
        self.fail(cx, StreamError::from_message("TLS wrap consumed no accepted plaintext"));
      } else if let Some(rest) = plaintext.get(consumed..).filter(|rest| !rest.is_empty()) {
        self.accepted.push_front(ByteString::from_array(rest, 0, rest.len()));
      }
    }
    self.pull_user_input(cx)
  }

  /// A drained, finished plaintext input closes the outbound side unless `IgnoreComplete` keeps it
  /// open while the inbound side is still open (`TlsGraphStage.scala:398-408`).
  fn close_on_user_finish(&mut self, cx: &mut StageContext<'_>) {
    let inbound_done = self.codec.as_ref().is_some_and(|codec| codec.is_inbound_done());
    let close = self.phase == TlsPhase::InboundClosed || inbound_done || !self.closing.ignore_complete();
    if close {
      self.close_outbound();
      self.flush_close_notify(cx);
    }
    if inbound_done {
      self.enter_completed(cx);
    } else {
      self.phase = TlsPhase::OutboundClosed;
    }
  }

  /// The peer's `close_notify` ends the inbound side (`TlsGraphStage.scala:256-262`, `341-347`). An engine that
  /// `owes_answer` gets to send its own, after the plaintext that a cancelled output still drains
  /// (`TlsGraphStage.scala:540-544`). Any other accepted plaintext is given up (`TlsGraphStage.scala:771-774`).
  fn on_peer_close_notify(&mut self, cx: &mut StageContext<'_>, owes_answer: bool) {
    let is_draining =
      self.phase == TlsPhase::InboundClosed && !self.closing.ignore_cancel() && !self.accepted.is_empty();
    match self.phase {
      | TlsPhase::OutboundClosed => {},
      | TlsPhase::Bidirectional | TlsPhase::InboundClosed if owes_answer && !is_draining => self.accepted.clear(),
      | _ => return,
    }
    if self.outbound_closed {
      self.enter_completed(cx);
    } else {
      self.close_outbound();
      self.phase = TlsPhase::FlushingOutbound;
    }
  }

  /// Runs one unwrap and returns whether another one may make progress.
  fn unwrap_once(&mut self, cx: &mut StageContext<'_>) -> bool {
    let Some(codec) = self.codec.as_mut() else {
      return false;
    };
    let source = take(&mut self.unread);
    let mut plaintext = Vec::new();
    let result = match port_call(|| codec.unwrap(&source, &mut plaintext)) {
      | Ok(result) => result,
      | Err(error) => {
        self.fail_with_alert(cx, error);
        return false;
      },
    };
    self.unread = source.get(result.bytes_consumed..).map_or_else(Vec::new, <[u8]>::to_vec);
    let progressed = result.bytes_consumed > 0 || result.bytes_produced > 0;
    match (result.status, result.handshake_status) {
      | (TlsEngineStatus::Closed, _) => {
        self.flush_to_user(cx, plaintext);
        self.on_peer_close_notify(cx, result.handshake_status == TlsHandshakeStatus::NeedWrap);
        false
      },
      | (TlsEngineStatus::Ok, TlsHandshakeStatus::NeedWrap) => {
        if self.session_established {
          self.deliver(cx, plaintext);
        } else {
          self.unverified.extend(plaintext);
        }
        self.reentries += 1;
        if self.reentries > MAX_INLINE_REENTRIES {
          self.fail(cx, StreamError::from_message("Stuck in unwrap loop, bailing out"));
          return false;
        }
        self.on_transport_pull(cx);
        progressed && !self.stopped
      },
      | (TlsEngineStatus::Ok, TlsHandshakeStatus::Finished) => {
        self.unverified.extend(plaintext);
        self.handshake_finished(cx) && progressed
      },
      | (TlsEngineStatus::Ok | TlsEngineStatus::BufferUnderflow, _) => {
        self.flush_to_user(cx, plaintext);
        progressed && result.status == TlsEngineStatus::Ok
      },
      | (TlsEngineStatus::BufferOverflow, _) => {
        self.fail(cx, StreamError::from_message("unexpected status BUFFER_OVERFLOW in unwrap"));
        false
      },
    }
  }

  /// Delivers decrypted plaintext and resets the re-entry count (`flushToUser`,
  /// `TlsGraphStage.scala:679-685`).
  fn flush_to_user(&mut self, cx: &mut StageContext<'_>, plaintext: Vec<u8>) {
    self.reentries = 0;
    self.deliver(cx, plaintext);
  }

  fn deliver(&mut self, cx: &mut StageContext<'_>, plaintext: Vec<u8>) {
    if !plaintext.is_empty() && !self.user_out_cancelled {
      self.emit_user(cx, TlsInbound::SessionBytes(ByteString::from_array(&plaintext, 0, plaintext.len())));
    }
  }

  fn wrap_into_transport(&mut self, cx: &mut StageContext<'_>, plaintext: &[u8]) -> Option<TlsEngineResult> {
    let codec = self.codec.as_mut()?;
    let mut cipher = Vec::new();
    let result = match port_call(|| codec.wrap(plaintext, &mut cipher)) {
      | Ok(result) => result,
      | Err(error) => {
        self.fail_with_alert(cx, error);
        return None;
      },
    };
    if result.handshake_status == TlsHandshakeStatus::Finished && !self.handshake_finished(cx) {
      return None;
    }
    if !cipher.is_empty() && !cx.is_closed_out(CIPHER_OUT) {
      let element = ByteString::from_array(&cipher, 0, cipher.len());
      if let Err(error) = cx.emit(CIPHER_OUT, element) {
        self.fail(cx, StreamError::from_protocol(error));
      }
    }
    Some(result)
  }

  fn flush_close_notify(&mut self, cx: &mut StageContext<'_>) {
    if !cx.is_closed_out(CIPHER_OUT) {
      self.wrap_into_transport(cx, &[]);
    }
  }

  fn close_outbound(&mut self) {
    if let Some(codec) = self.codec.as_mut() {
      codec.close_outbound();
    }
    self.outbound_closed = true;
  }

  /// Cancels the inputs and completes the outputs, keeping the plaintext output open while a
  /// truncation report waits (`pumpFinished`, `TlsGraphStage.scala:771-789`).
  fn enter_completed(&mut self, cx: &mut StageContext<'_>) {
    self.phase = TlsPhase::Completed;
    for inlet in [PLAIN_IN, CIPHER_IN] {
      if !cx.is_closed_in(inlet) {
        cx.cancel(inlet, None);
      }
    }
    if !cx.is_closed_out(CIPHER_OUT) {
      cx.complete(CIPHER_OUT);
    }
    if !self.truncation_pending && !cx.is_closed_out(PLAIN_OUT) {
      cx.complete(PLAIN_OUT);
    }
  }

  fn emit_user(&mut self, cx: &mut StageContext<'_>, element: TlsInbound) {
    if cx.is_closed_out(PLAIN_OUT) {
      return;
    }
    if let Err(error) = cx.emit(PLAIN_OUT, element) {
      self.fail(cx, StreamError::from_protocol(error));
    }
  }

  fn pull_user_input(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.stopped
      && self.accepted.len() < USER_INPUT_QUEUE_SIZE
      && !cx.is_closed_in(PLAIN_IN)
      && !cx.has_been_pulled(PLAIN_IN)
    {
      cx.pull(PLAIN_IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}
