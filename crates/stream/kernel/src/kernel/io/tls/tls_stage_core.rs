// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! State and transitions of [`TlsStage`](super::TlsStage)
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:65-842`).
//!
//! Every handler and every turn takes at most one phase transition. While another transition is
//! possible the core asks for a new turn, so a long drain never runs inside one interpreter event.

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::mem::take;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_domain::tls::{
  unwrap::{TlsUnwrapHandshake, TlsUnwrapStatus},
  TlsDrainState, TlsFlushStep, TlsFlushWrap, TlsPhase, TlsTransportInput,
};
use fraktor_stream_port::tls::{TlsEnginePort, TlsEngineResult, TlsEngineStatus, TlsHandshakeStatus, TlsSession};
use fraktor_stream_port::PortIoError;

use super::{TlsClosing, TlsInbound};
use crate::kernel::{
  error::StreamError,
  io::port_call,
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, StageContext},
  sync::Arc,
};

#[cfg(test)]
#[path = "tls_stage_core_test.rs"]
mod tests;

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

enum TlsTransition {
  WrapAccepted,
  DrainFinished,
  CloseOnUserFinish,
  FlushCloseNotify,
  EndFlush,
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
  /// The transport bytes of the last push behind what an earlier push left over.
  unread: Vec<u8>,
  /// Where the held bytes start in `unread`. The bytes before it are read, and leave with the next push.
  unread_start: usize,
  /// The held bytes are the start of a record whose rest is missing.
  unread_incomplete: bool,
  /// Plaintext that waits for the verdict on the session.
  unverified: Vec<u8>,
  /// Destination of the unwraps, empty between two of them.
  plaintext: Vec<u8>,
  /// Destination of the wraps, empty between two of them.
  cipher: Vec<u8>,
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
      unread_start: 0,
      unread_incomplete: false,
      unverified: Vec::new(),
      plaintext: Vec::new(),
      cipher: Vec::new(),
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
    self.unread.drain(..take(&mut self.unread_start));
    for slice in bytes.as_non_empty_byte_slices() {
      self.unread.extend_from_slice(slice);
    }
    self.unread_incomplete = false;
    self.pump_inbound(cx)
  }

  /// Unwraps held transport bytes while the phase reads them (`doUnwrap`,
  /// `TlsGraphStage.scala:498-558`), and asks for more once no complete record is held
  /// (`pullInputs`, `TlsGraphStage.scala:336-339`).
  pub(super) fn pump_inbound(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    while !self.stopped && !self.held().is_empty() && self.inbound_ready(cx) && self.unwrap_once(cx) {}
    let wants_bytes = !self.stopped && self.inbound_ready(cx) && self.transport_input(cx).needs_bytes();
    if wants_bytes && !cx.is_closed_in(CIPHER_IN) && !cx.has_been_pulled(CIPHER_IN) {
      cx.pull(CIPHER_IN).map_err(StreamError::from_protocol)?;
    }
    if !self.owes_flush() {
      self.end_depleted_inbound(cx);
    }
    Ok(())
  }

  /// The transport bytes that no unwrap has consumed.
  fn held(&self) -> &[u8] {
    self.unread.get(self.unread_start..).unwrap_or_default()
  }

  /// Whether the phase and the demand of both outputs let the stage read records.
  fn inbound_ready(&self, cx: &StageContext<'_>) -> bool {
    let plaintext_taken = cx.is_available_out(PLAIN_OUT) || cx.is_closed_out(PLAIN_OUT);
    self.phase.reads_records(self.owes_close(), cx.is_available_out(CIPHER_OUT), plaintext_taken)
  }

  /// Whether the engine still has to wrap the `close_notify` of a closed outbound side.
  fn owes_close(&self) -> bool {
    self.outbound_closed && self.needs_wrap()
  }

  fn owes_flush(&self) -> bool {
    self.phase.owes_flush(self.owes_close())
  }

  fn transport_input(&self, cx: &StageContext<'_>) -> TlsTransportInput {
    TlsTransportInput {
      ended: cx.is_closed_in(CIPHER_IN),
      holds_bytes: !self.held().is_empty(),
      incomplete: self.unread_incomplete,
    }
  }

  /// The transport input ends.
  ///
  /// It ends the wait for the `close_notify` of the peer (`awaitingCloseCompleted`, `TlsGraphStage.scala:333-334`), and
  /// it does not cut off a drain (`drainBeforeInboundClose`, `TlsGraphStage.scala:426-427`). While the engine
  /// owes its `close_notify`, the turn that flushes it reads the held records first.
  pub(super) fn on_transport_finish(&mut self, cx: &mut StageContext<'_>) {
    if self.phase == TlsPhase::AwaitingClose {
      self.enter_completed(cx);
    }
    if !self.owes_flush() {
      self.end_depleted_inbound(cx);
    }
  }

  /// Ends the inbound side once the transport input has ended and no complete record is left. A
  /// record that waits for demand or for a wrap may be the `close_notify` of the peer
  /// (`isDepleted`, `TlsGraphStage.scala:1063-1066`).
  fn end_depleted_inbound(&mut self, cx: &mut StageContext<'_>) {
    if self.phase.ends_inbound(self.transport_input(cx), self.drains_accepted()) {
      self.end_inbound(cx);
    }
  }

  /// Ends the inbound side without the peer's `close_notify` (`TlsGraphStage.scala:350-358`).
  fn end_inbound(&mut self, cx: &mut StageContext<'_>) {
    let Some(codec) = self.codec.as_mut() else {
      return;
    };
    if self.stopped || codec.is_inbound_done() {
      return;
    }
    if port_call(|| codec.close_inbound()).is_err() && !self.user_out_cancelled {
      self.emit_user(cx, TlsInbound::SessionTruncated);
    }
    if self.outbound_closed && !self.needs_wrap() {
      self.enter_completed(cx);
    } else {
      self.close_outbound();
      self.phase = TlsPhase::FlushingOutbound;
    }
  }

  /// The plaintext output cancels (`TlsGraphStage.scala:359-373`, `763-769`). It ends a wait for the peer
  /// whose transport output is cancelled as well (`TlsGraphStage.scala:1237-1240`).
  ///
  /// Once the plaintext input has completed, this is the second signal: it closes an outbound side that is
  /// still open in every closing mode.
  pub(super) fn on_user_cancel(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.user_out_cancelled = true;
    if self.phase == TlsPhase::Completed {
      self.truncation_pending = false;
      return Ok(());
    }
    let next = self.phase.after_plaintext_cancel(
      self.closing.ignore_cancel(),
      self.drains_accepted(),
      self.transport_out_cancelled,
    );
    if next != self.phase {
      match next {
        | TlsPhase::Completed => self.enter_completed(cx),
        | TlsPhase::FlushingOutbound => {
          self.close_outbound();
          self.phase = next;
        },
        | _ => self.phase = next,
      }
    }
    self.pump_inbound(cx)
  }

  /// The transport output cancels (`onCancel`, `TlsGraphStage.scala:1226-1241`). The wait for the peer goes on
  /// behind a flushed `close_notify` while the plaintext output is open.
  pub(super) fn on_transport_cancel(&mut self) {
    self.transport_out_cancelled = true;
    self.phase = self.phase.after_transport_cancel(self.user_out_cancelled);
  }

  /// Sends the handshake data the codec still owes once the transport output has demand.
  ///
  /// A flush takes that demand in its own turn, which judges the result of the wrap. So does a drain, whose
  /// accepted plaintext goes before the engine's answer to a `close_notify` (`doOutbound`,
  /// `TlsGraphStage.scala:398-417`).
  pub(super) fn on_transport_pull(&mut self, cx: &mut StageContext<'_>) {
    if self.needs_wrap() && !self.stopped && !self.wraps_in_own_turn() {
      self.wrap_into_transport(cx, &[]);
    }
  }

  /// Whether a flush or a drain takes the demand of the transport output in its own turn.
  fn wraps_in_own_turn(&self) -> bool {
    self.phase.wraps_in_own_turn(self.owes_close(), self.drains_accepted())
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
      if let Err(refused) = cx.emit(CIPHER_OUT, ByteString::from(alert)) {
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
        self.flush_to_user(cx, &plaintext);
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
    self.unread_start = 0;
    self.unread_incomplete = false;
    self.unverified = Vec::new();
    self.plaintext = Vec::new();
    self.cipher = Vec::new();
    drop(self.codec.take());
  }

  fn next_transition(&self, cx: &StageContext<'_>) -> Option<TlsTransition> {
    match self.phase {
      | TlsPhase::Bidirectional | TlsPhase::InboundClosed => self.next_outbound_transition(cx),
      | TlsPhase::FlushingOutbound => self.next_flush_transition(cx),
      | TlsPhase::OutboundClosed if self.owes_flush() => self.next_flush_transition(cx),
      | TlsPhase::AwaitingClose | TlsPhase::OutboundClosed => None,
      | TlsPhase::TransportOutputCancelled => Some(TlsTransition::DecideTruncation),
      | TlsPhase::Completed if self.truncation_pending => {
        (!self.user_out_cancelled && cx.is_available_out(PLAIN_OUT)).then_some(TlsTransition::DeliverTruncation)
      },
      | TlsPhase::Completed => Some(TlsTransition::CompleteStage),
    }
  }

  /// A flush wraps on demand until the engine has closed its outbound side (`outboundHalfClosedReady`,
  /// `outboundHalfClosedCompleted`, `TlsGraphStage.scala:312-316`).
  fn next_flush_transition(&self, cx: &StageContext<'_>) -> Option<TlsTransition> {
    let outbound_done = self.codec.as_ref().is_some_and(|codec| codec.is_outbound_done());
    let output_closed = cx.is_closed_out(CIPHER_OUT);
    match TlsFlushStep::next(outbound_done, output_closed, self.needs_wrap(), cx.is_available_out(CIPHER_OUT)) {
      | TlsFlushStep::Complete => Some(TlsTransition::EndFlush),
      | TlsFlushStep::Wrap => Some(TlsTransition::FlushCloseNotify),
      | TlsFlushStep::Wait => None,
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
      | TlsTransition::CloseOnUserFinish => self.close_on_user_finish(),
      | TlsTransition::FlushCloseNotify => return self.flush_outbound(cx),
      | TlsTransition::EndFlush => self.enter_completed(cx),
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
        // Each output was completed before. Completing one again while an element waits would keep it
        // open for good, and Pekko completes it once as well (`completeOutput`, `TlsGraphStage.scala:1243-1248`).
        self.stopped = true;
        cx.set_keep_going(false);
      },
    }
    Ok(())
  }

  /// Wraps the oldest accepted plaintext and keeps the part the codec did not consume.
  fn wrap_accepted(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(bytes) = self.accepted.pop_front() {
      let bytes = in_one_slice(bytes);
      let plaintext = bytes.as_non_empty_byte_slices().next().unwrap_or_default();
      let consumed = self.wrap_into_transport(cx, plaintext).map_or(plaintext.len(), |result| result.bytes_consumed);
      if consumed == 0 {
        self.fail(cx, StreamError::from_message("TLS wrap consumed no accepted plaintext"));
      } else if consumed < plaintext.len() {
        self.accepted.push_front(bytes.drop(consumed));
      }
    }
    self.pull_user_input(cx)
  }

  /// A drained, finished plaintext input closes the outbound side unless `IgnoreComplete` keeps it
  /// open while the plaintext output is still open (`TlsGraphStage.scala:398-408`, `359-373`).
  fn close_on_user_finish(&mut self) {
    if self.user_out_cancelled {
      self.close_outbound();
      self.phase = TlsPhase::FlushingOutbound;
      return;
    }
    if !self.closing.ignore_complete() {
      self.close_outbound();
    }
    self.phase = TlsPhase::OutboundClosed;
  }

  /// Runs one wrap of the flush; only `CLOSED` ends it (`doWrap`, `TlsGraphStage.scala:447-476`).
  ///
  /// Behind a completed plaintext input, the records and the end of the transport input that came before the
  /// wrap are read first, and another wrap leaves the phase as it is (`TlsGraphStage.scala:256-261`).
  fn flush_outbound(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let phase = self.phase;
    if phase == TlsPhase::OutboundClosed {
      self.pump_inbound(cx)?;
      self.end_depleted_inbound(cx);
      if self.stopped || self.phase != TlsPhase::OutboundClosed {
        return Ok(());
      }
      self.phase = TlsPhase::FlushingOutbound;
    }
    let Some(result) = self.wrap_into_transport(cx, &[]) else {
      return Ok(());
    };
    if self.stopped {
      return Ok(());
    }
    if result.status == TlsEngineStatus::BufferUnderflow {
      self.fail(cx, StreamError::from_message("unexpected status BUFFER_UNDERFLOW in wrap"));
      return Ok(());
    }
    let closed = result.status == TlsEngineStatus::Closed;
    let inbound_done = self.codec.as_ref().is_some_and(|codec| codec.is_inbound_done());
    let needs_wrap = result.handshake_status == TlsHandshakeStatus::NeedWrap;
    match TlsFlushWrap::judge(closed, inbound_done, result.bytes_produced > 0, needs_wrap) {
      | TlsFlushWrap::Complete => self.enter_completed(cx),
      | TlsFlushWrap::AwaitClose => return self.await_close(cx),
      | TlsFlushWrap::Continue => self.phase = phase,
      | TlsFlushWrap::Stuck => {
        self.fail(cx, StreamError::from_message("the TLS engine needs another wrap without producing output"));
      },
    }
    Ok(())
  }

  /// The outbound side is closed: waits for the peer's `close_notify` unless the transport has ended
  /// (`TlsGraphStage.scala:463-466`; `awaitingCloseCompleted`, `TlsGraphStage.scala:333-334`).
  fn await_close(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.phase = TlsPhase::AwaitingClose;
    self.pump_inbound(cx)?;
    if self.phase == TlsPhase::AwaitingClose && cx.is_closed_in(CIPHER_IN) {
      self.enter_completed(cx);
    }
    Ok(())
  }

  /// Whether accepted plaintext is wrapped before the cancelled plaintext output closes the outbound side
  /// (`drainingAcceptedUserInput`, `TlsGraphStage.scala:429-434`).
  fn drains_accepted(&self) -> bool {
    TlsDrainState {
      output_cancelled: self.user_out_cancelled,
      cancel_ignored: self.closing.ignore_cancel(),
      session_established: self.session_established,
      plaintext_waits: !self.accepted.is_empty(),
    }
    .drains_accepted()
  }

  /// Whether the engine has bytes for the peer (`engineNeedsWrapReady`, `TlsGraphStage.scala:277-278`).
  fn needs_wrap(&self) -> bool {
    self.codec.as_ref().is_some_and(|codec| codec.handshake_status() == TlsHandshakeStatus::NeedWrap)
  }

  /// The peer's `close_notify` ends the inbound side and completes the stage, after a flush when the engine
  /// still has to wrap (`TlsGraphStage.scala:540-544`; `completeOrFlush`, `TlsGraphStage.scala:341-348`).
  ///
  /// It does not cut off a drain, unless the engine has closed its outbound side as well.
  fn on_peer_close_notify(&mut self, cx: &mut StageContext<'_>) {
    let Some(codec) = self.codec.as_ref() else {
      return;
    };
    let outbound_done = codec.is_outbound_done();
    let needs_wrap = codec.handshake_status() == TlsHandshakeStatus::NeedWrap;
    match self.phase {
      | TlsPhase::InboundClosed if self.drains_accepted() && !outbound_done => {},
      | TlsPhase::Bidirectional | TlsPhase::AwaitingClose | TlsPhase::OutboundClosed | TlsPhase::InboundClosed => {
        if outbound_done || (codec.is_inbound_done() && !needs_wrap) {
          self.enter_completed(cx);
        } else {
          self.phase = TlsPhase::FlushingOutbound;
        }
      },
      | TlsPhase::FlushingOutbound | TlsPhase::TransportOutputCancelled | TlsPhase::Completed => {},
    }
  }

  /// An engine that fails while the session closes ends the session (`TlsGraphStage.scala:246-254`). Any
  /// other failure fails the stage behind the alert of the engine.
  fn on_engine_error(&mut self, cx: &mut StageContext<'_>, error: StreamError) {
    let closing = matches!(self.phase, TlsPhase::FlushingOutbound | TlsPhase::AwaitingClose);
    if closing && error.downcast_ref::<PortIoError>().is_some() {
      self.enter_completed(cx);
    } else {
      self.fail_with_alert(cx, error);
    }
  }

  /// Runs one unwrap and returns whether another one may make progress.
  fn unwrap_once(&mut self, cx: &mut StageContext<'_>) -> bool {
    let Some(codec) = self.codec.as_mut() else {
      return false;
    };
    let source = self.unread.get(self.unread_start..).unwrap_or_default();
    let mut plaintext = take(&mut self.plaintext);
    let more = match port_call(|| codec.unwrap(source, &mut plaintext)) {
      | Ok(result) => {
        self.unread_start = self.unread_start.saturating_add(result.bytes_consumed).min(self.unread.len());
        self.on_unwrapped(cx, result, &plaintext)
      },
      | Err(error) => {
        self.unread.clear();
        self.unread_start = 0;
        self.on_engine_error(cx, error);
        false
      },
    };
    plaintext.clear();
    self.plaintext = plaintext;
    more
  }

  /// Acts on the answer of the engine to one unwrap, whose held bytes start behind the consumed ones.
  fn on_unwrapped(&mut self, cx: &mut StageContext<'_>, result: TlsEngineResult, plaintext: &[u8]) -> bool {
    self.unread_incomplete =
      unwrap_status(result.status).leaves_incomplete_record(unwrap_handshake(result.handshake_status), self.held());
    let progressed = result.bytes_consumed > 0 || result.bytes_produced > 0;
    match (result.status, result.handshake_status) {
      | (TlsEngineStatus::Closed, _) => {
        self.flush_to_user(cx, plaintext);
        self.on_peer_close_notify(cx);
        false
      },
      | (TlsEngineStatus::Ok, TlsHandshakeStatus::NeedWrap) => {
        if self.session_established {
          self.deliver(cx, plaintext);
        } else {
          self.unverified.extend_from_slice(plaintext);
        }
        self.reentries += 1;
        if self.reentries > MAX_INLINE_REENTRIES {
          self.fail(cx, StreamError::from_message("Stuck in unwrap loop, bailing out"));
          return false;
        }
        let wraps = !self.wraps_in_own_turn();
        self.on_transport_pull(cx);
        (progressed || wraps) && !self.stopped
      },
      | (TlsEngineStatus::Ok, TlsHandshakeStatus::Finished) => {
        self.unverified.extend_from_slice(plaintext);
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
  fn flush_to_user(&mut self, cx: &mut StageContext<'_>, plaintext: &[u8]) {
    self.reentries = 0;
    self.deliver(cx, plaintext);
  }

  /// The wait for the peer discards plaintext (`ignoreOutput`, `TlsGraphStage.scala:250-254`).
  fn deliver(&mut self, cx: &mut StageContext<'_>, plaintext: &[u8]) {
    if !plaintext.is_empty() && self.phase.delivers_plaintext(self.user_out_cancelled) {
      self.emit_user(cx, TlsInbound::SessionBytes(ByteString::from_array(plaintext, 0, plaintext.len())));
    }
  }

  /// Runs one wrap and emits its bytes. Returns `None` when the wrap or the verdict on the session fails.
  fn wrap_into_transport(&mut self, cx: &mut StageContext<'_>, plaintext: &[u8]) -> Option<TlsEngineResult> {
    let codec = self.codec.as_mut()?;
    let mut cipher = take(&mut self.cipher);
    let wrapped = match port_call(|| codec.wrap(plaintext, &mut cipher)) {
      | Ok(result) => self.on_wrapped(cx, result, &cipher),
      | Err(error) => {
        self.on_engine_error(cx, error);
        None
      },
    };
    cipher.clear();
    self.cipher = cipher;
    wrapped
  }

  fn on_wrapped(
    &mut self,
    cx: &mut StageContext<'_>,
    result: TlsEngineResult,
    cipher: &[u8],
  ) -> Option<TlsEngineResult> {
    if result.handshake_status == TlsHandshakeStatus::Finished && !self.handshake_finished(cx) {
      return None;
    }
    if !cipher.is_empty() && !cx.is_closed_out(CIPHER_OUT) {
      let element = ByteString::from_array(cipher, 0, cipher.len());
      if let Err(error) = cx.emit(CIPHER_OUT, element) {
        self.fail(cx, StreamError::from_protocol(error));
      }
    }
    Some(result)
  }

  fn close_outbound(&mut self) {
    if self.outbound_closed {
      return;
    }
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

/// The same bytes in one slice, which is what a wrap reads. A rope is copied once, and what a wrap leaves of
/// the copy is in one slice again.
fn in_one_slice(bytes: ByteString) -> ByteString {
  if bytes.as_non_empty_byte_slices().nth(1).is_none() {
    bytes
  } else {
    bytes.compact()
  }
}

/// The status of an unwrap in the words of the domain.
const fn unwrap_status(status: TlsEngineStatus) -> TlsUnwrapStatus {
  match status {
    | TlsEngineStatus::Ok => TlsUnwrapStatus::Ok,
    | TlsEngineStatus::BufferOverflow => TlsUnwrapStatus::BufferOverflow,
    | TlsEngineStatus::BufferUnderflow => TlsUnwrapStatus::BufferUnderflow,
    | TlsEngineStatus::Closed => TlsUnwrapStatus::Closed,
  }
}

/// The handshake status of an unwrap in the words of the domain.
const fn unwrap_handshake(status: TlsHandshakeStatus) -> TlsUnwrapHandshake {
  match status {
    | TlsHandshakeStatus::NotHandshaking => TlsUnwrapHandshake::NotHandshaking,
    | TlsHandshakeStatus::Finished => TlsUnwrapHandshake::Finished,
    | TlsHandshakeStatus::NeedWrap => TlsUnwrapHandshake::NeedWrap,
    | TlsHandshakeStatus::NeedUnwrap => TlsUnwrapHandshake::NeedUnwrap,
    | TlsHandshakeStatus::NeedTask => TlsUnwrapHandshake::NeedTask,
  }
}
