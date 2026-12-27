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

//! Replays `specs/impl/io_tls_impl.qnt` on `TlsStage` in a `GraphInterpreter`, through public items alone.
//!
//! The state comes from the engine that the stage drives, from the probes around the stage and from the
//! interpreter, never from the name of the action. One `UnwrapNeedsWrap` of the spec is [`REENTRY_SCALE`]
//! unwraps of the engine. A transition without a signal from outside is one queued turn of the stage.

use std::{
  mem::replace,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  interpreter::{Connection, GraphInterpreter},
  io::tls::{TlsClosing, TlsInbound, TlsStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_port::{
  tls::{TlsEnginePort, TlsEngineResult, TlsEngineStatus, TlsHandshakeStatus, TlsSession},
  IoErrorKind, PortIoError,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Deserializer, Serialize};

use crate::mbt_support_test::{
  assert_rejects_cached_run_mutants, assert_rejects_run_mutants, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/impl/io_tls_impl.qnt";
const CACHE: &str = "io_tls_impl";

pub(crate) const IN: InletId = InletId::new(0);
pub(crate) const OUT: OutletId = OutletId::new(0);
const PLAIN_SOURCE: usize = 0;
pub(crate) const CIPHER_SOURCE: usize = 1;
pub(crate) const TLS: usize = 2;
pub(crate) const CIPHER_SINK: usize = 3;
pub(crate) const PLAIN_SINK: usize = 4;
const PLAIN_INPUT: usize = 0;
const CIPHER_INPUT: usize = 1;
const CIPHER_OUTPUT: usize = 2;
const PLAIN_OUTPUT: usize = 3;
/// `MaxInlineEngineProgressAttempts` (`TlsGraphStage.scala:1263`).
const MAX_INLINE_REENTRIES: usize = 1 << 10;
/// `MAX_REENTRIES` of the spec.
const SPEC_MAX_REENTRIES: usize = 2;
const REENTRY_SCALE: usize = MAX_INLINE_REENTRIES / SPEC_MAX_REENTRIES;
const EVENTS: usize = 10_000;

/// The runs of the spec, each with its number of states.
const RUNS: &[(&str, usize)] = &[
  ("peerCloseCompletesTheStageTest", 4),
  ("peerCloseNeedsWrapFlushesFirstTest", 5),
  ("peerCloseNeedsTwoWrapsTest", 6),
  ("cancelNeedsTwoWrapsTest", 7),
  ("userFinishNeedsTwoWrapsTest", 8),
  ("flushStuckTest", 4),
  ("peerCloseWithAcceptedPlaintextTest", 5),
  ("peerCloseEndsAnIgnoredCancelTest", 6),
  ("cancelAfterIgnoredCompleteClosesOutboundTest", 9),
  ("cancelAfterIgnoredCompleteWithIgnoreBothTest", 10),
  ("cancelAfterClosedOutboundWaitsTest", 9),
  ("cancelWaitsForThePeerTest", 5),
  ("cancelCompletesOnThePeerCloseTest", 6),
  ("cancelCompletesOnTheTransportEndTest", 6),
  ("cancelCompletesOnTheTransportCancelTest", 7),
  ("cancelCompletesOnABrokenEngineTest", 6),
  ("cancelCompletesOnABrokenFlushTest", 5),
  ("peerCloseDuringTheDrainTest", 9),
  ("transportEofDuringTheDrainTest", 9),
  ("eagerCloseDrainsAcceptedPlaintextTest", 11),
  ("ignoreCancelKeepsSendingTest", 6),
  ("transportEofFirstTest", 5),
  ("transportEofAfterLocalCloseTest", 7),
  ("transportEofBeforeFlushTest", 8),
  ("userFinishDiscardsBehindTheFlushTest", 7),
  ("ignoreCompleteKeepsDeliveringTest", 10),
  ("peerCloseBeforeFlushTest", 7),
  ("userCancelBeforeFlushTest", 7),
  ("brokenFlushAfterUserFinishTest", 6),
  ("transportCancelBehindTheFlushWaitsTest", 8),
  ("transportCancelBeforeFlushTest", 8),
  ("bothCancelsBehindTheFlushTest", 8),
  ("userFinishClosesOutboundTest", 9),
  ("ignoreCompleteKeepsOutboundTest", 5),
  ("ignoreCompletePeerCloseAfterUserFinishTest", 7),
  ("transportCancelReportsTruncationTest", 6),
  ("transportCancelBeforeHandshakeTest", 4),
  ("ignoreCancelThenUserFinishClosesOutboundTest", 9),
  ("cancelWhileTruncationPendingTest", 6),
  ("unwrapReentryBoundTest", 4),
  ("unwrapReentryResetTest", 5),
  ("unwrapResetAfterCancelTest", 6),
  ("partialOkTest", 2),
  ("partialUnderflowTest", 3),
  ("underflowWithPlaintextTest", 2),
  ("bufferOverflowTest", 4),
  ("needUnwrapTest", 3),
  ("needTaskTest", 3),
  ("engineSelectionTest", 2),
  ("transportEofWaitsForAHeldRecordTest", 7),
  ("transportEofWaitsForAHeldRecordInTheHalfCloseTest", 10),
  ("partialTailDoesNotHideTheTruncationTest", 9),
  ("flushDiscardsAHeldRecordTest", 8),
  ("flushGoesBeforeARecordTheEngineLeavesTest", 8),
];

/// The defects of the stage, each with the first place where the stage leaves its run.
const BUG_RUNS: &[(&str, &str)] = &[
  ("mutantPeerCloseGoesOnTest", "step 2 PeerCloseNotify.transportInCancelled: expected false, got true"),
  ("mutantCancelAfterCompleteIgnoredTest", "step 5 UserOutCancel.outboundDone: expected false, got true"),
  ("mutantCompleteBetweenWrapsTest", "step 3 FlushNeedsWrap.transportInCancelled: expected true, got false"),
  ("mutantLeaveAfterFlushTest", "step 3 FlushCloseNotify.transportInCancelled: expected true, got false"),
  ("mutantHalfCloseAfterFlushTest", "step 5 DeliverWhileOutboundClosed.plaintext: expected 1, got 0"),
  ("mutantTruncationAfterFlushTest", "step 5 TransportInFinish.truncationReported: expected true, got false"),
  (
    "mutantTransportCancelEndsWaitTest",
    "step 6 RunTransportOutputCancelled.transportInCancelled: expected true, got false",
  ),
  ("mutantCompleteBeforeFlushTest", "step 2 TransportInFinish.outboundDone: expected false, got true"),
  ("mutantCloseInboundAfterPeerTest", "step 3 CompleteStage.closeInboundCalls: expected 1, got 0"),
  ("mutantCancelDropsAcceptedTest", "step 3 UserOutCancel.outboundDone: expected true, got false"),
  ("mutantIgnoreCancelClosesTest", "step 3 UserOutCancel.outboundDone: expected true, got false"),
  ("mutantIgnoreCompleteClosesTest", "step 3 CloseOutboundOnUserFinish.outboundDone: expected true, got false"),
  ("mutantTruncationBeforeHandshakeTest", "step 3 DeliverTruncation.bufferReleases: expected 0, got 1"),
  ("mutantCompleteWithPendingTruncationTest", "step 4 CompleteStage.bufferReleases: expected 1, got 0"),
  ("mutantReleaseTwiceTest", "step 2 ReleaseBuffersAgain.bufferReleases: expected 2, got 1"),
  ("mutantTruncationBeforeAHeldRecordTest", "step 6 EndInboundBeforeFlush.closeInboundCalls: expected 1, got 0"),
  ("mutantPartialTailHidesTheEndTest", "step 6 FlushCloseNotify.closeInboundCalls: expected 0, got 1"),
  ("mutantUnboundedReentryTest", "step 3 UnwrapNeedsWrap.bufferReleases: expected 0, got 1"),
];

/// The wrong answers to a status of the engine, each with the first place where the stage leaves its run.
const ENGINE_MUTANTS: &[(&str, &str)] = &[
  ("mutantUnderflowGoesOnTest", "step 2 PartialUnderflow.plaintext: expected 1, got 0"),
  ("mutantUnderflowDropsPlaintextTest", "step 1 UnderflowWithPlaintext.plaintext: expected 0, got 1"),
  ("mutantOverflowGoesOnTest", "step 3 BufferOverflow.bufferReleases: expected 0, got 1"),
  ("mutantNeedUnwrapEstablishesTest", "step 4 WrapAccepted.wrapped: expected 1, got 0"),
  ("mutantNeedTaskEstablishesTest", "step 4 WrapAccepted.wrapped: expected 1, got 0"),
  ("mutantPeerCloseFlushesAgainTest", "step 5 PeerCloseNotify.transportInCancelled: expected false, got true"),
];

/// Without delivery of the queued finish, the stage still waits for the peer after its local close.
const MISSED_FINISH: &[(&str, &str)] = &[
  (
    "cancelCompletesOnTheTransportEndTest",
    r#"step 4 TransportInFinish.phase: expected {"tag":"Completed"}, got {"tag":"AwaitingClose"}"#,
  ),
  (
    "transportEofAfterLocalCloseTest",
    r#"step 5 TransportInFinish.phase: expected {"tag":"Completed"}, got {"tag":"AwaitingClose"}"#,
  ),
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Bidirectional,
  FlushingOutbound,
  AwaitingClose,
  OutboundClosed,
  InboundClosed,
  TransportOutputCancelled,
  Completed,
}

/// What the peer, the user and the engine see of the stage.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Seen {
  pub(crate) wrapped: usize,
  pub(crate) plaintext: usize,
  pub(crate) outbound_done: bool,
  pub(crate) inbound_done: bool,
  pub(crate) close_inbound_calls: u8,
  pub(crate) truncation_reported: bool,
  pub(crate) transport_in_cancelled: bool,
  pub(crate) stage_closed: bool,
  pub(crate) failed: bool,
  pub(crate) buffer_releases: usize,
  pub(crate) close_wraps: usize,
  transport_in_finished: bool,
  #[serde(deserialize_with = "model_phase")]
  phase: Option<Phase>,
}

fn model_phase<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Phase>, D::Error> {
  Phase::deserialize(deserializer).map(Some)
}

/// Compare the phase from transport finish through the last turn.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(from = "Seen")]
struct ReplayState(Seen);

impl From<Seen> for ReplayState {
  fn from(mut seen: Seen) -> Self {
    if !seen.transport_in_finished {
      seen.phase = None;
    }
    Self(seen)
  }
}

#[derive(Clone, Copy)]
pub(crate) enum Unwrap {
  Finished,
  NeedWrap,
  /// Each unwrap reads one record and answers with plaintext.
  Records,
  /// The engine leaves the record unread until its outbound side is done (`NEED_WRAP`), then reads
  /// this.
  Held(&'static Unwrap),
  Plaintext(TlsEngineStatus, TlsHandshakeStatus),
  Partial(TlsEngineStatus),
  Overflow,
  CloseNotify(TlsHandshakeStatus),
}

#[derive(Default)]
pub(crate) struct EngineRecord {
  pub(crate) next_unwrap: Option<Unwrap>,
  pub(crate) wrap_limit: Option<usize>,
  pub(crate) wrap_finishes: bool,
  pub(crate) handshake: Option<TlsHandshakeStatus>,
  /// Every later wrap and unwrap fails.
  pub(crate) broken: bool,
  /// Every later unwrap fails, as with a certificate that is not trusted.
  pub(crate) refuses_records: bool,
  /// The extra wraps of a close produce no bytes.
  pub(crate) silent: bool,
  pub(crate) plaintext_wraps: usize,
  /// Plaintext came to an engine that had closed its outbound side.
  pub(crate) plaintext_after_close: bool,
  /// Wraps that answer `Ok` and `NeedWrap` before the one that closes the outbound side.
  pub(crate) extra_close_wraps: usize,
  pub(crate) close_wraps: usize,
  pub(crate) close_outbound_calls: usize,
  /// The engine has wrapped its `close_notify`.
  pub(crate) outbound_done: bool,
  pub(crate) inbound_done: bool,
  pub(crate) close_inbound_calls: u8,
  pub(crate) drops: usize,
}

/// An application data record without content.
pub(crate) const RECORD: [u8; 5] = [23, 3, 3, 0, 0];

pub(crate) struct ScriptedEngine {
  pub(crate) record: Arc<Mutex<EngineRecord>>,
}

const fn engine_result(
  status: TlsEngineStatus,
  handshake_status: TlsHandshakeStatus,
  consumed: usize,
  produced: usize,
) -> TlsEngineResult {
  TlsEngineResult { status, handshake_status, bytes_consumed: consumed, bytes_produced: produced }
}

impl TlsEnginePort for ScriptedEngine {
  fn begin_handshake(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn wrap(&mut self, source: &[u8], destination: &mut Vec<u8>) -> Result<TlsEngineResult, PortIoError> {
    let mut record = self.record.lock().expect("probe");
    if record.broken {
      return Err(PortIoError::new(IoErrorKind::Other, "the engine is broken"));
    }
    record.plaintext_wraps += usize::from(!source.is_empty());
    record.plaintext_after_close |= !source.is_empty() && record.outbound_done;
    let answers_the_peer = record.inbound_done && record.handshake == Some(TlsHandshakeStatus::NeedWrap);
    let closing = record.close_outbound_calls > 0 || answers_the_peer;
    record.close_wraps += usize::from(closing);
    if closing && record.extra_close_wraps > 0 {
      record.extra_close_wraps -= 1;
      record.handshake = Some(TlsHandshakeStatus::NeedWrap);
      let produced = usize::from(!record.silent);
      destination.extend_from_slice(&b"c"[..produced]);
      return Ok(engine_result(TlsEngineStatus::Ok, TlsHandshakeStatus::NeedWrap, 0, produced));
    }
    record.handshake = None;
    record.outbound_done = closing;
    destination.push(b'c');
    let status = if closing { TlsEngineStatus::Closed } else { TlsEngineStatus::Ok };
    let consumed = source.len().min(record.wrap_limit.unwrap_or(usize::MAX));
    let handshake =
      if record.wrap_finishes { TlsHandshakeStatus::Finished } else { TlsHandshakeStatus::NotHandshaking };
    Ok(engine_result(status, handshake, consumed, 1))
  }

  fn unwrap(&mut self, source: &[u8], destination: &mut Vec<u8>) -> Result<TlsEngineResult, PortIoError> {
    let mut record = self.record.lock().expect("probe");
    if record.broken {
      return Err(PortIoError::new(IoErrorKind::Other, "the engine is broken"));
    }
    if record.refuses_records {
      return Err(PortIoError::new(IoErrorKind::Other, "certificate_unknown"));
    }
    let before = destination.len();
    let mut script = record.next_unwrap.expect("an unwrap the harness did not script");
    if let (Unwrap::Held(rest), true) = (script, record.outbound_done) {
      script = *rest;
    }
    let (status, handshake) = match script {
      | Unwrap::Finished => (TlsEngineStatus::Ok, TlsHandshakeStatus::Finished),
      | Unwrap::NeedWrap | Unwrap::Held(_) => (TlsEngineStatus::Ok, TlsHandshakeStatus::NeedWrap),
      | Unwrap::Records => {
        destination.push(b'p');
        (TlsEngineStatus::Ok, TlsHandshakeStatus::NotHandshaking)
      },
      | Unwrap::Plaintext(status, handshake) => {
        destination.push(b'p');
        (status, handshake)
      },
      | Unwrap::Partial(status) => {
        record.next_unwrap = Some(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NotHandshaking));
        (status, TlsHandshakeStatus::NotHandshaking)
      },
      | Unwrap::Overflow => (TlsEngineStatus::BufferOverflow, TlsHandshakeStatus::NotHandshaking),
      | Unwrap::CloseNotify(handshake) => {
        record.inbound_done = true;
        (TlsEngineStatus::Closed, handshake)
      },
    };
    record.handshake = Some(handshake);
    let consumed = match script {
      | Unwrap::Partial(_) | Unwrap::Records => RECORD.len(),
      | Unwrap::Overflow | Unwrap::Held(_) => 0,
      | _ => source.len(),
    };
    Ok(engine_result(status, handshake, consumed, destination.len() - before))
  }

  fn handshake_status(&self) -> TlsHandshakeStatus {
    let record = self.record.lock().expect("probe");
    if record.close_outbound_calls > 0 && !record.outbound_done {
      return TlsHandshakeStatus::NeedWrap;
    }
    record.handshake.unwrap_or(TlsHandshakeStatus::NotHandshaking)
  }

  fn session(&self) -> Option<TlsSession> {
    Some(TlsSession { protocol: String::from("TLSv1.3"), cipher_suite: String::new(), peer_certificates: vec![] })
  }

  fn close_inbound(&mut self) -> Result<(), PortIoError> {
    let mut record = self.record.lock().expect("probe");
    record.close_inbound_calls += 1;
    if record.inbound_done {
      Ok(())
    } else {
      Err(PortIoError::new(IoErrorKind::Other, "inbound closed before close_notify"))
    }
  }

  fn close_outbound(&mut self) {
    let mut record = self.record.lock().expect("probe");
    record.close_outbound_calls += 1;
  }

  fn is_inbound_done(&self) -> bool {
    self.record.lock().expect("probe").inbound_done
  }

  fn is_outbound_done(&self) -> bool {
    self.record.lock().expect("probe").outbound_done
  }
}

impl Drop for ScriptedEngine {
  fn drop(&mut self) {
    self.record.lock().expect("probe").drops += 1;
  }
}

#[derive(Default)]
pub(crate) struct ProbeRecord {
  pub(crate) plaintext: Vec<TlsInbound>,
  pub(crate) ciphertext: usize,
  pub(crate) completed: bool,
  pub(crate) failed: bool,
  pub(crate) failure: Option<StreamError>,
  pub(crate) hold: bool,
}

struct ProbeSource {
  cancelled: Arc<Mutex<bool>>,
}

impl OutHandler for ProbeSource {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    *self.cancelled.lock().expect("probe") = true;
    cx.complete_stage();
    Ok(())
  }
}

struct ProbeSink<T> {
  record: Arc<Mutex<ProbeRecord>>,
  keep: fn(&mut ProbeRecord, T),
}

impl<T: Send + 'static> InHandler for ProbeSink<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    let mut record = self.record.lock().expect("probe");
    (self.keep)(&mut record, element);
    if record.hold {
      Ok(())
    } else {
      cx.pull(IN).map_err(StreamError::from_protocol)
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.record.lock().expect("probe").completed = true;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let mut record = self.record.lock().expect("probe");
    (record.failed, record.failure) = (true, Some(error));
    Ok(())
  }
}

fn source(conn: usize, cancelled: &Arc<Mutex<bool>>) -> StageLogic {
  let mut logic = StageLogic::new(vec![], vec![conn]);
  logic.set_out_handler(0, Box::new(ProbeSource { cancelled: cancelled.clone() }));
  logic
}

fn sink<T: Send + 'static>(conn: usize, record: &Arc<Mutex<ProbeRecord>>, keep: fn(&mut ProbeRecord, T)) -> StageLogic {
  let mut logic = StageLogic::new(vec![conn], vec![]);
  logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  logic.set_in_handler(0, Box::new(ProbeSink { record: record.clone(), keep }));
  logic
}

pub(crate) struct Harness {
  pub(crate) graph: GraphInterpreter,
  pub(crate) closing: TlsClosing,
  pub(crate) engine: Arc<Mutex<EngineRecord>>,
  pub(crate) cipher: Arc<Mutex<ProbeRecord>>,
  pub(crate) plain: Arc<Mutex<ProbeRecord>>,
  pub(crate) transport_in_cancelled: Arc<Mutex<bool>>,
  ran_after_cipher_close: bool,
}

impl Harness {
  pub(crate) fn new(closing: TlsClosing) -> Self {
    Self::with_verifier(closing, |_| Ok(()))
  }

  pub(crate) fn with_verifier(
    closing: TlsClosing,
    verify: impl Fn(&TlsSession) -> Result<(), StreamError> + Send + Sync + 'static,
  ) -> Self {
    let engine = Arc::new(Mutex::new(EngineRecord::default()));
    let factory_record = engine.clone();
    let stage = TlsStage::new(closing, move || {
      Ok(Box::new(ScriptedEngine { record: factory_record.clone() }) as Box<dyn TlsEnginePort>)
    })
    .with_verify_session(verify);
    let attributes = Attributes::none();
    let env = MaterializationEnv::empty();
    let (tls, _) = stage
      .create_logic_and_materialized_value(
        vec![PLAIN_INPUT, CIPHER_INPUT],
        vec![CIPHER_OUTPUT, PLAIN_OUTPUT],
        &CreateContext::new(&attributes, &env),
      )
      .expect("the logic of the stage");
    let cipher = Arc::new(Mutex::new(ProbeRecord::default()));
    let plain = Arc::new(Mutex::new(ProbeRecord::default()));
    let transport_in_cancelled = Arc::default();
    let mut graph = GraphInterpreter::new(
      vec![
        source(PLAIN_INPUT, &Arc::default()),
        source(CIPHER_INPUT, &transport_in_cancelled),
        tls,
        sink::<ByteString>(CIPHER_OUTPUT, &cipher, |record, _| record.ciphertext += 1),
        sink::<TlsInbound>(PLAIN_OUTPUT, &plain, |record, element| record.plaintext.push(element)),
      ],
      vec![
        Connection::new(Some((PLAIN_SOURCE, 0)), Some((TLS, 0))),
        Connection::new(Some((CIPHER_SOURCE, 0)), Some((TLS, 1))),
        Connection::new(Some((TLS, 0)), Some((CIPHER_SINK, 0))),
        Connection::new(Some((TLS, 1)), Some((PLAIN_SINK, 0))),
      ],
    );
    graph.init();
    graph.execute(EVENTS);
    Self { graph, closing, engine, cipher, plain, transport_in_cancelled, ran_after_cipher_close: false }
  }

  /// A stage whose handshake has finished.
  pub(crate) fn established(closing: TlsClosing) -> Self {
    let mut harness = Self::new(closing);
    harness.receive(Unwrap::Finished);
    harness
  }

  /// The closing mode is fixed when the stage is created, so another one needs another stage.
  fn select(&mut self, cancel: bool, complete: bool) {
    let modes = [TlsClosing::EagerClose, TlsClosing::IgnoreCancel, TlsClosing::IgnoreComplete, TlsClosing::IgnoreBoth];
    let cancel = usize::from(cancel || self.closing.ignore_cancel());
    let complete = usize::from(complete || self.closing.ignore_complete());
    *self = Self::new(modes[cancel | complete << 1]);
  }

  pub(crate) fn on_probe(&mut self, stage: usize, signal: impl FnOnce(&mut StageContext<'_>)) {
    self.graph.with_stage_context(stage, signal).expect("a running probe");
    self.graph.execute(EVENTS);
  }

  /// Runs the queued turn of the stage, if there is one: a transition without a signal from outside.
  pub(crate) fn turn(&mut self) {
    let cipher_closed = self.graph.connection(CIPHER_OUTPUT).port_state().in_closed;
    if self.graph.run_async_inputs(1, EVENTS) > 0 {
      self.ran_after_cipher_close |= cipher_closed;
    }
  }

  /// Runs the stage until it waits for a signal.
  pub(crate) fn rest(&mut self) {
    while !self.graph.async_inputs().is_empty() {
      self.turn();
    }
  }

  /// Sends one record to the stage, which must have asked for it.
  pub(crate) fn receive(&mut self, unwrap: Unwrap) {
    let records = if matches!(unwrap, Unwrap::Partial(_) | Unwrap::Records) { 2 } else { 1 };
    self.receive_bytes(unwrap, &RECORD.repeat(records));
  }

  /// Sends a complete record and the first bytes of another one.
  fn receive_with_partial_tail(&mut self) {
    self.receive_bytes(Unwrap::Records, &[&RECORD[..], &RECORD[..3]].concat());
  }

  fn receive_bytes(&mut self, unwrap: Unwrap, bytes: &[u8]) {
    self.engine.lock().expect("probe").next_unwrap = Some(unwrap);
    self.on_probe(CIPHER_SOURCE, |cx| {
      cx.push(OUT, ByteString::from_array(bytes, 0, bytes.len())).expect("the stage asks for a record");
    });
  }

  fn receive_need_wrap(&mut self) {
    for _ in 0..REENTRY_SCALE {
      if self.asks_for_records() {
        self.receive(Unwrap::NeedWrap);
      }
    }
  }

  fn asks_for_records(&mut self) -> bool {
    self.graph.with_stage_context(CIPHER_SOURCE, |cx| cx.is_available_out(OUT)) == Some(true)
  }

  pub(crate) fn push_plaintext(&mut self, bytes: &[u8]) {
    let bytes = ByteString::from_array(bytes, 0, bytes.len());
    self.on_probe(PLAIN_SOURCE, |cx| cx.push(OUT, bytes).expect("the stage asks for plaintext"));
  }

  pub(crate) fn complete(&mut self, source: usize) {
    self.on_probe(source, |cx| cx.complete(OUT));
  }

  pub(crate) fn cancel(&mut self, sink: usize) {
    self.on_probe(sink, |cx| cx.cancel(IN, None));
  }

  fn apply(&mut self, action: &str) {
    let not_handshaking = TlsHandshakeStatus::NotHandshaking;
    match action {
      | "Init" => *self = Self::new(TlsClosing::EagerClose),
      | "SelectIgnoreCancel" => self.select(true, false),
      | "SelectIgnoreComplete" => self.select(false, true),
      | "HandshakeFinished" => self.receive(Unwrap::Finished),
      | "FlushToUser" | "DiscardPlaintext" | "DeliverWhileOutboundClosed" => {
        self.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, not_handshaking));
      },
      | "HoldRecord" => {
        self.plain.lock().expect("probe").hold = true;
        self.receive(Unwrap::Records);
      },
      | "DeliverBeforeAPartialTail" => {
        self.plain.lock().expect("probe").hold = true;
        self.receive_with_partial_tail();
      },
      | "RecordNeedsWrap" => self.receive(Unwrap::Held(&PLAINTEXT)),
      | "ReadHeldRecord" => {
        self.plain.lock().expect("probe").hold = false;
        self.on_probe(PLAIN_SINK, |cx| cx.pull(IN).expect("a pull"));
      },
      | "NeedUnwrap" => self.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NeedUnwrap)),
      | "NeedTask" => self.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NeedTask)),
      | "PartialOk" => self.receive(Unwrap::Partial(TlsEngineStatus::Ok)),
      | "PartialUnderflow" => self.receive(Unwrap::Partial(TlsEngineStatus::BufferUnderflow)),
      | "UnderflowWithPlaintext" => {
        self.receive(Unwrap::Plaintext(TlsEngineStatus::BufferUnderflow, not_handshaking));
      },
      | "BufferOverflow" => self.receive(Unwrap::Overflow),
      | "TransportInFinish" => self.complete(CIPHER_SOURCE),
      | "PeerCloseNotify" => self.receive(Unwrap::CloseNotify(not_handshaking)),
      | "PeerCloseNeedsWrap" => self.receive(Unwrap::CloseNotify(TlsHandshakeStatus::NeedWrap)),
      | "EngineBreaksWhileAwaiting" => {
        self.engine.lock().expect("probe").broken = true;
        self.receive(Unwrap::Finished);
      },
      | "EngineBreaksInFlush" => {
        self.engine.lock().expect("probe").broken = true;
        self.turn();
      },
      | "FlushNeedsWrap" => {
        self.engine.lock().expect("probe").extra_close_wraps = 1;
        self.turn();
      },
      | "FlushStuck" => {
        {
          let mut engine = self.engine.lock().expect("probe");
          engine.extra_close_wraps = 1;
          engine.silent = true;
        }
        self.turn();
      },
      | "UnwrapNeedsWrap" => self.receive_need_wrap(),
      | "UserPush" => self.push_plaintext(b"x"),
      | "UserInFinish" => self.complete(PLAIN_SOURCE),
      | "FailTls" => {
        self.on_probe(PLAIN_SOURCE, |cx| cx.fail(OUT, StreamError::from_message("user input failed")));
      },
      | "UserOutCancel" | "CancelWhileTruncationPending" => self.cancel(PLAIN_SINK),
      | "TransportOutCancel" => self.cancel(CIPHER_SINK),
      | "EndInboundBeforeFlush" => {
        self.turn();
        if replace(&mut self.plain.lock().expect("probe").hold, false) {
          self.on_probe(PLAIN_SINK, |cx| cx.pull(IN).expect("a pull"));
        }
      },
      | "WrapAccepted"
      | "DrainFinished"
      | "CloseOutboundOnUserFinish"
      | "FlushCloseNotify"
      | "RunTransportOutputCancelled"
      | "DeliverTruncation"
      | "CompleteStage" => self.turn(),
      | "ReleaseBuffersAgain" => self.graph.try_abort(StreamError::from_message("shutdown after the stage closed")),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  pub(crate) fn seen(&self) -> Seen {
    let engine = self.engine.lock().expect("probe");
    let plain = self.plain.lock().expect("probe");
    let cipher = self.cipher.lock().expect("probe");
    let transport_in_cancelled = *self.transport_in_cancelled.lock().expect("probe");
    let transport_in_finished = self.graph.connection(CIPHER_INPUT).port_state().out_closed && !transport_in_cancelled;
    Seen {
      wrapped: engine.plaintext_wraps,
      plaintext: plain.plaintext.iter().filter(|event| matches!(event, TlsInbound::SessionBytes(_))).count(),
      outbound_done: engine.close_outbound_calls > 0,
      inbound_done: engine.inbound_done,
      close_inbound_calls: engine.close_inbound_calls,
      truncation_reported: plain.plaintext.contains(&TlsInbound::SessionTruncated),
      transport_in_cancelled,
      stage_closed: self.graph.stage(TLS).is_finalized(),
      failed: plain.failed || cipher.failed,
      buffer_releases: engine.drops,
      close_wraps: engine.close_wraps,
      transport_in_finished,
      phase: transport_in_finished.then(|| self.finish_phase(&engine, &cipher)),
    }
  }

  /// A cancelled ciphertext output gets one turn to decide truncation. The plaintext output can
  /// still be waiting for demand after that turn (`TlsGraphStage.scala:235-240,771-789,1226-1241`).
  fn finish_phase(&self, engine: &EngineRecord, cipher: &ProbeRecord) -> Phase {
    let plain_input_closed = self.graph.connection(PLAIN_INPUT).port_state().in_closed;
    let plain_closed = self.graph.connection(PLAIN_OUTPUT).port_state().in_closed;
    let cipher_cancelled =
      self.graph.connection(CIPHER_OUTPUT).port_state().in_closed && !cipher.completed && !cipher.failed;
    if plain_closed && (cipher.completed || (cipher_cancelled && engine.outbound_done)) {
      Phase::Completed
    } else if engine.outbound_done {
      Phase::AwaitingClose
    } else if cipher_cancelled && self.ran_after_cipher_close && plain_input_closed {
      Phase::Completed
    } else if cipher_cancelled {
      Phase::TransportOutputCancelled
    } else if engine.close_inbound_calls > 0 || (plain_closed && engine.close_outbound_calls > 0) {
      Phase::FlushingOutbound
    } else if plain_closed {
      Phase::InboundClosed
    } else if engine.close_outbound_calls > 0 || self.ignored_plaintext_finish() {
      Phase::OutboundClosed
    } else {
      Phase::Bidirectional
    }
  }

  /// IgnoreComplete leaves the engine open. Only the stage queues turns in this graph, so a
  /// depleted input with no turn left has already passed doOutbound (`TlsGraphStage.scala:398-408`).
  fn ignored_plaintext_finish(&self) -> bool {
    self.closing.ignore_complete()
      && self.graph.connection(PLAIN_INPUT).port_state().out_closed
      && self.graph.async_inputs().is_empty()
  }

  /// Whether the stage still waits for the peer.
  fn waits_for_the_peer(&self) -> bool {
    let seen = self.seen();
    !seen.transport_in_cancelled && !seen.stage_closed
  }
}

struct TlsDriver {
  harness: Harness,
  defer_finish: bool,
}

impl Default for TlsDriver {
  fn default() -> Self {
    Self { harness: Harness::new(TlsClosing::EagerClose), defer_finish: false }
  }
}

impl TlsDriver {
  fn deferring_finish() -> Self {
    Self { defer_finish: true, ..Self::default() }
  }
}

impl ReplayDriver for TlsDriver {
  type State = ReplayState;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if self.defer_finish && step.action_taken() == "TransportInFinish" {
      // Complete the source and leave the finish queued at the input of the stage.
      self.harness.graph.with_stage_context(CIPHER_SOURCE, |cx| cx.complete(OUT)).expect("a running probe");
    } else {
      self.harness.apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(ReplayState(self.harness.seen()))
  }
}

impl Driver for TlsDriver {
  type State = ReplayState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<TlsDriver> for ReplayState {
  fn from_driver(driver: &TlsDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn io_tls_runs_replay() {
  replay_mbt(SPEC, RUNS, TlsDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn io_tls_rejects_bug_runs() {
  assert_rejects_run_mutants(SPEC, BUG_RUNS, TlsDriver::default);
  assert_rejects_run_mutants(SPEC, MISSED_FINISH, TlsDriver::deferring_finish);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn io_tls_rejects_engine_mutants() {
  assert_rejects_run_mutants(SPEC, ENGINE_MUTANTS, TlsDriver::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn io_tls_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, TlsDriver::default);
}

#[test]
fn io_tls_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, BUG_RUNS, TlsDriver::default);
  assert_rejects_cached_run_mutants(CACHE, MISSED_FINISH, TlsDriver::deferring_finish);
  assert_rejects_cached_run_mutants(CACHE, ENGINE_MUTANTS, TlsDriver::default);
}

pub(crate) const CLOSINGS: [TlsClosing; 4] =
  [TlsClosing::EagerClose, TlsClosing::IgnoreCancel, TlsClosing::IgnoreComplete, TlsClosing::IgnoreBoth];
const PEER_CLOSES: Unwrap = Unwrap::CloseNotify(TlsHandshakeStatus::NotHandshaking);

/// `TlsGraphStage.scala:341-348`, `540-544`.
#[test]
fn close_notify_of_the_peer_completes_the_stage() {
  for closing in CLOSINGS {
    let mut harness = Harness::established(closing);
    harness.receive(PEER_CLOSES);
    harness.rest();
    let seen = harness.seen();
    assert_eq!((seen.stage_closed, seen.failed, seen.truncation_reported), (true, false, false), "{closing:?}");
    assert!(seen.transport_in_cancelled, "{closing:?}");
  }
}

/// Each wrap waits for demand, and only `CLOSED` ends the flush (`outboundHalfClosedReady`, `doWrap`,
/// `TlsGraphStage.scala:315-319`, `447-466`).
#[test]
fn close_notify_of_the_peer_waits_for_every_wrap_the_engine_needs() {
  for closing in CLOSINGS {
    let mut harness = Harness::established(closing);
    harness.engine.lock().expect("probe").extra_close_wraps = 1;
    harness.cipher.lock().expect("probe").hold = true;
    harness.receive(Unwrap::CloseNotify(TlsHandshakeStatus::NeedWrap));
    harness.rest();
    assert_eq!(harness.engine.lock().expect("probe").close_wraps, 1, "{closing:?}");
    assert!(harness.waits_for_the_peer(), "{closing:?}: {:?}", harness.seen());
    harness.on_probe(CIPHER_SINK, |cx| cx.pull(IN).expect("a pull"));
    harness.rest();
    let seen = harness.seen();
    assert_eq!((seen.stage_closed, seen.failed), (true, false), "{closing:?}");
    assert_eq!(harness.engine.lock().expect("probe").close_wraps, 2, "{closing:?}");
    assert_eq!(harness.cipher.lock().expect("probe").ciphertext, 2, "{closing:?}");
  }
}

/// The other ways into the flush: a cancel, the end of the transport input, and either of them behind the end
/// of the plaintext input (`TlsGraphStage.scala:341-373`).
#[test]
fn every_flush_waits_for_every_wrap_the_engine_needs() {
  for (finish_first, signal) in [(false, PLAIN_SINK), (true, PLAIN_SINK), (false, CIPHER_SOURCE), (true, CIPHER_SOURCE)]
  {
    let mut harness = Harness::established(TlsClosing::EagerClose);
    harness.engine.lock().expect("probe").extra_close_wraps = 1;
    harness.cipher.lock().expect("probe").hold = true;
    if finish_first {
      harness.complete(PLAIN_SOURCE);
      harness.rest();
    }
    let ends = signal == CIPHER_SOURCE;
    if ends {
      harness.complete(CIPHER_SOURCE);
    } else {
      harness.cancel(PLAIN_SINK);
    }
    harness.rest();
    assert!(!harness.seen().stage_closed, "{finish_first} {signal}");
    harness.on_probe(CIPHER_SINK, |cx| cx.pull(IN).expect("a pull"));
    harness.rest();
    assert_eq!(harness.cipher.lock().expect("probe").ciphertext, 2, "{finish_first} {signal}");
    assert_eq!((harness.seen().stage_closed, harness.seen().failed), (ends, false), "{finish_first} {signal}");
  }
}

/// `SSLEngine trying to loop NEED_WRAP without producing output` (`TlsGraphStage.scala:457-459`).
#[test]
fn flush_without_output_that_needs_another_wrap_fails_the_stage() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  {
    let mut engine = harness.engine.lock().expect("probe");
    engine.extra_close_wraps = 1;
    engine.silent = true;
  }
  harness.receive(Unwrap::CloseNotify(TlsHandshakeStatus::NeedWrap));
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.stage_closed, seen.failed, seen.buffer_releases), (true, true, 1));
}

/// The second signal closes the outbound side in every mode that kept it open (`TlsGraphStage.scala:359-373`,
/// `SslTlsOptions.scala:94-159`).
#[test]
fn cancel_after_an_ignored_completion_closes_the_outbound_side() {
  for closing in [TlsClosing::IgnoreComplete, TlsClosing::IgnoreBoth] {
    let mut harness = Harness::established(closing);
    harness.complete(PLAIN_SOURCE);
    harness.rest();
    assert!(!harness.seen().outbound_done, "{closing:?}");
    harness.cancel(PLAIN_SINK);
    harness.rest();
    assert!(harness.seen().outbound_done && harness.waits_for_the_peer(), "{closing:?}: {:?}", harness.seen());
    harness.receive(PEER_CLOSES);
    harness.rest();
    assert!(harness.seen().stage_closed, "{closing:?}");
  }
}

const PLAINTEXT: Unwrap = Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NotHandshaking);

/// A stage whose plaintext input has completed and whose `close_notify` waits for demand of the transport.
fn close_notify_without_demand() -> Harness {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.cipher.lock().expect("probe").hold = true;
  harness.push_plaintext(b"x");
  harness.rest();
  harness.complete(PLAIN_SOURCE);
  harness.rest();
  assert!(harness.seen().outbound_done && !harness.engine.lock().expect("probe").outbound_done);
  harness
}

/// The completion of the plaintext input is ignored or leads to the wait for the peer, which discards
/// plaintext (`TlsGraphStage.scala:256-261`, `398-408`, `463-466`).
#[test]
fn completed_plaintext_input_discards_plaintext_unless_the_completion_is_ignored() {
  for closing in CLOSINGS {
    let mut harness = Harness::established(closing);
    harness.complete(PLAIN_SOURCE);
    harness.rest();
    harness.receive(PLAINTEXT);
    harness.rest();
    let seen = harness.seen();
    let delivered = usize::from(closing.ignore_complete());
    assert_eq!((seen.outbound_done, seen.plaintext), (!closing.ignore_complete(), delivered), "{closing:?}");
    assert!(harness.waits_for_the_peer(), "{closing:?}");
    harness.receive(PEER_CLOSES);
    harness.rest();
    let seen = harness.seen();
    assert_eq!((seen.stage_closed, seen.failed, seen.truncation_reported), (true, false, false), "{closing:?}");
  }
}

/// `TlsGraphStage.scala:333-334`, `350-358`.
#[test]
fn end_of_the_transport_input_behind_the_flush_reports_no_truncation() {
  for closing in CLOSINGS {
    let mut harness = Harness::established(closing);
    harness.complete(PLAIN_SOURCE);
    harness.rest();
    harness.complete(CIPHER_SOURCE);
    harness.rest();
    let seen = harness.seen();
    assert_eq!((seen.stage_closed, seen.truncation_reported), (true, closing.ignore_complete()), "{closing:?}");
  }
}

/// `finish an already initiated close handshake after transport output cancellation`
/// (`TlsTransportOutputCancelSpec.scala:396-407`).
#[test]
fn cancel_of_the_transport_output_behind_the_flush_waits_for_the_peer() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.complete(PLAIN_SOURCE);
  harness.rest();
  harness.cancel(CIPHER_SINK);
  harness.rest();
  assert!(harness.waits_for_the_peer(), "{:?}", harness.seen());
  harness.receive(PEER_CLOSES);
  harness.rest();
  assert!(harness.seen().stage_closed && !harness.seen().truncation_reported, "{:?}", harness.seen());
}

/// `report truncation when transport output is cancelled without demand for close_notify`
/// (`TlsTransportOutputCancelSpec.scala:411-424`).
#[test]
fn cancel_of_the_transport_output_without_demand_for_close_notify_reports_truncation() {
  let mut harness = close_notify_without_demand();
  harness.cancel(CIPHER_SINK);
  harness.rest();
  assert!(harness.seen().stage_closed && harness.seen().truncation_reported, "{:?}", harness.seen());
}

/// `stop waiting for the peer close when both outputs are cancelled`
/// (`TlsTransportOutputCancelSpec.scala:427-436`).
#[test]
fn cancel_of_both_outputs_behind_the_flush_ends_the_wait() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.complete(PLAIN_SOURCE);
  harness.rest();
  harness.cancel(CIPHER_SINK);
  harness.rest();
  assert!(harness.waits_for_the_peer(), "{:?}", harness.seen());
  harness.cancel(PLAIN_SINK);
  harness.rest();
  assert!(harness.seen().stage_closed && harness.seen().transport_in_cancelled, "{:?}", harness.seen());
}

/// Records and the end of the transport input wait while `close_notify` has no demand (`inboundBlockedOnWrap`,
/// `TlsGraphStage.scala:301-307`), and the held record is read before the flush (`TlsGraphStage.scala:256-261`).
#[test]
fn records_wait_while_close_notify_has_no_demand() {
  let mut harness = close_notify_without_demand();
  harness.receive(PLAINTEXT);
  harness.complete(CIPHER_SOURCE);
  harness.rest();
  assert_eq!((harness.seen().plaintext, harness.seen().truncation_reported), (0, false));
  harness.on_probe(CIPHER_SINK, |cx| cx.pull(IN).expect("a pull"));
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.plaintext, seen.truncation_reported, seen.stage_closed), (1, true, true));
  assert!(harness.engine.lock().expect("probe").outbound_done);
}

/// A record that no demand of the plaintext output reads is not depleted, so the flush goes first,
/// and the wait discards the record and ends without a report (`isDepleted`,
/// `TlsGraphStage.scala:1063-1066`; `doInbound`, `:350-358`; `:250-261`, `:333-334`).
#[test]
fn record_held_without_plaintext_demand_is_discarded_behind_the_flush() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.plain.lock().expect("probe").hold = true;
  harness.cipher.lock().expect("probe").hold = true;
  harness.push_plaintext(b"x");
  harness.rest();
  harness.receive(Unwrap::Records);
  harness.complete(PLAIN_SOURCE);
  harness.rest();
  harness.complete(CIPHER_SOURCE);
  harness.rest();
  assert_eq!((harness.seen().plaintext, harness.seen().stage_closed), (1, false));
  harness.on_probe(CIPHER_SINK, |cx| cx.pull(IN).expect("a pull"));
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.plaintext, seen.truncation_reported, seen.stage_closed, seen.failed), (1, false, true, false));
}

/// A record that `NEED_WRAP` leaves unread is put back, so the transport input is not depleted and
/// the flush goes first (`putBackUnreadBuffer`, `TlsGraphStage.scala:512-522`; `isDepleted`,
/// `:1063-1066`).
#[test]
fn record_the_engine_leaves_unread_is_read_behind_the_flush() {
  let mut harness = close_notify_without_demand();
  harness.receive(Unwrap::Held(&PEER_CLOSES));
  harness.complete(CIPHER_SOURCE);
  harness.on_probe(CIPHER_SINK, |cx| cx.pull(IN).expect("a pull"));
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.inbound_done, seen.truncation_reported, seen.stage_closed), (true, false, true), "{seen:?}");
}

/// The start of a record that never ends counts as read, with or without demand of the plaintext
/// output (`hasCompleteTlsRecord`, `TlsGraphStage.scala:380-393`; `isDepleted`, `:1063-1066`).
#[test]
fn incomplete_record_does_not_hide_the_truncation() {
  let mut harness = close_notify_without_demand();
  harness.receive(Unwrap::Partial(TlsEngineStatus::BufferUnderflow));
  harness.complete(CIPHER_SOURCE);
  harness.on_probe(CIPHER_SINK, |cx| cx.pull(IN).expect("a pull"));
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.truncation_reported, seen.stage_closed, seen.failed), (true, true, false), "{seen:?}");
}

/// The start of a record behind a complete one does not hold back the end of the transport input when the
/// plaintext output asks for nothing more (`doUnwrap`, `TlsGraphStage.scala:535-548`; `hasCompleteTlsRecord`,
/// `TlsEngineHelpers.scala:69-84`; `isDepleted`, `TlsGraphStage.scala:1063-1066`).
#[test]
fn incomplete_tail_behind_a_read_record_does_not_hide_the_truncation() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.plain.lock().expect("probe").hold = true;
  harness.cipher.lock().expect("probe").hold = true;
  harness.push_plaintext(b"x");
  harness.rest();
  harness.receive_with_partial_tail();
  harness.complete(PLAIN_SOURCE);
  harness.rest();
  harness.complete(CIPHER_SOURCE);
  harness.rest();
  harness.on_probe(CIPHER_SINK, |cx| cx.pull(IN).expect("a pull"));
  harness.rest();
  assert_eq!(harness.engine.lock().expect("probe").close_inbound_calls, 1, "the truncation is seen before the flush");
  harness.on_probe(PLAIN_SINK, |cx| cx.pull(IN).expect("a pull"));
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.plaintext, seen.truncation_reported, seen.stage_closed, seen.failed), (1, true, true, false));
}

/// The end of the transport input waits for the records that the plaintext output has not asked for
/// (`TlsGraphStage.scala:301-303`, `:350-358`).
#[test]
fn end_of_the_transport_input_waits_for_held_records() {
  for finish_first in [false, true] {
    let mut harness = Harness::established(TlsClosing::IgnoreComplete);
    if finish_first {
      harness.complete(PLAIN_SOURCE);
      harness.rest();
    }
    harness.plain.lock().expect("probe").hold = true;
    harness.receive(Unwrap::Records);
    harness.complete(CIPHER_SOURCE);
    harness.rest();
    assert_eq!((harness.seen().plaintext, harness.seen().truncation_reported), (1, false), "{finish_first}");
    harness.engine.lock().expect("probe").next_unwrap = Some(PEER_CLOSES);
    harness.on_probe(PLAIN_SINK, |cx| cx.pull(IN).expect("a pull"));
    harness.rest();
    let seen = harness.seen();
    assert_eq!((seen.inbound_done, seen.truncation_reported, seen.stage_closed), (true, false, true), "{finish_first}");
  }
}

/// A held record keeps the input open while the plaintext completion waits for its turn
/// (`TlsGraphStage.scala:398-408`, `io_tls_impl.qnt` actions userInFinish and closeOutboundOnUserFinish).
#[test]
fn held_record_keeps_the_stage_bidirectional_until_the_plaintext_finish_turn() {
  for closing in CLOSINGS {
    for (first, second) in [("UserInFinish", "TransportInFinish"), ("TransportInFinish", "UserInFinish")] {
      let mut harness = Harness::established(closing);
      harness.apply("HoldRecord");
      harness.apply(first);
      harness.apply(second);
      assert_eq!(harness.seen().phase, Some(Phase::Bidirectional), "{closing:?}, {first} first");
      harness.apply("CloseOutboundOnUserFinish");
      let seen = harness.seen();
      assert_eq!(seen.phase, Some(Phase::OutboundClosed), "{closing:?}, {first} first");
      assert_eq!(seen.outbound_done, !closing.ignore_complete(), "{closing:?}");
    }
  }
}

/// The cancelled transport has its own turn before a pending truncation is delivered
/// (`TlsGraphStage.scala:235-240,1226-1241`).
#[test]
fn cancelled_transport_after_input_finish_completes_on_the_next_turn() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.apply("HoldRecord");
  harness.apply("TransportInFinish");
  assert_eq!(harness.seen().phase, Some(Phase::Bidirectional));
  harness.apply("TransportOutCancel");
  assert_eq!(harness.seen().phase, Some(Phase::TransportOutputCancelled));
  harness.apply("RunTransportOutputCancelled");
  let seen = harness.seen();
  assert_eq!((seen.phase, seen.truncation_reported, seen.stage_closed), (Some(Phase::Completed), false, false));
  harness.plain.lock().expect("probe").hold = false;
  harness.on_probe(PLAIN_SINK, |cx| cx.pull(IN).expect("resume plaintext demand"));
  harness.apply("DeliverTruncation");
  assert!(harness.seen().truncation_reported);
  harness.apply("CompleteStage");
  assert!(harness.seen().stage_closed);
}

/// A cancelled plaintext output cannot stand in for completion of the cancellation turn.
#[test]
fn transport_cancel_during_the_drain_precedes_completion_even_with_both_outputs_closed() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.apply("UserPush");
  harness.apply("UserOutCancel");
  harness.apply("TransportInFinish");
  assert_eq!(harness.seen().phase, Some(Phase::InboundClosed));
  harness.apply("TransportOutCancel");
  assert_eq!(harness.seen().phase, Some(Phase::TransportOutputCancelled));
  harness.apply("RunTransportOutputCancelled");
  assert_eq!(harness.seen().phase, Some(Phase::Completed));
  harness.apply("CompleteStage");
  assert!(harness.seen().stage_closed);
}

/// When cancellation follows the local close, transport finish ends the wait for the peer
/// (`TlsGraphStage.scala:333-334,1234-1236`).
#[test]
fn transport_finish_ends_the_peer_wait_even_with_cancelled_transport_output() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.apply("UserInFinish");
  harness.apply("CloseOutboundOnUserFinish");
  harness.apply("FlushCloseNotify");
  harness.apply("TransportOutCancel");
  assert!(harness.waits_for_the_peer());
  harness.apply("TransportInFinish");
  assert_eq!(harness.seen().phase, Some(Phase::Completed));
  harness.apply("CompleteStage");
  assert!(harness.seen().stage_closed);
}

/// The wait reads records without demand of the plaintext output (`awaitingCloseReady`,
/// `TlsGraphStage.scala:330-331`).
#[test]
fn wait_for_the_peer_needs_no_demand_of_the_plaintext_output() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.plain.lock().expect("probe").hold = true;
  harness.receive(PLAINTEXT);
  assert!(!harness.asks_for_records());
  harness.complete(PLAIN_SOURCE);
  harness.rest();
  assert!(harness.asks_for_records());
  harness.receive(PEER_CLOSES);
  harness.rest();
  assert_eq!((harness.seen().plaintext, harness.seen().stage_closed), (1, true));
}

/// `TlsGraphStage.scala:447-476`, `330-334`.
#[test]
fn stage_waits_for_the_close_notify_of_the_peer_after_a_cancel() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.cancel(PLAIN_SINK);
  harness.rest();
  assert!(harness.seen().outbound_done && harness.waits_for_the_peer(), "{:?}", harness.seen());
  harness.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NotHandshaking));
  harness.rest();
  assert!(harness.waits_for_the_peer() && harness.seen().plaintext == 0, "{:?}", harness.seen());
  harness.receive(PEER_CLOSES);
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.stage_closed, seen.failed, seen.buffer_releases), (true, false, 1));
}

/// A stage that held back its demand for records asks for them once the plaintext output cancels
/// (`pullInputs`, `TlsGraphStage.scala:336-339`).
#[test]
fn cancel_of_a_slow_plaintext_output_asks_for_the_close_notify() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.plain.lock().expect("probe").hold = true;
  harness.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NotHandshaking));
  assert!(!harness.asks_for_records());
  harness.cancel(PLAIN_SINK);
  harness.rest();
  assert!(harness.waits_for_the_peer());
  harness.receive(PEER_CLOSES);
  harness.rest();
  assert!(harness.seen().stage_closed);
}

/// A `close_notify` that arrives before our own is flushed is read behind the flush (`awaitingCloseReady`,
/// `TlsGraphStage.scala:330-331`).
#[test]
fn close_notify_held_during_the_flush_ends_the_wait() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.cancel(PLAIN_SINK);
  harness.receive(PEER_CLOSES);
  harness.complete(CIPHER_SOURCE);
  assert!(!harness.seen().inbound_done);
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.inbound_done, seen.stage_closed, seen.failed), (true, true, false));
}

/// `drain accepted plaintext when transport input completes during cancellation`
/// (`TlsGraphStageIsolatedSpec.scala:835-847`).
#[test]
fn end_of_the_transport_input_does_not_cut_off_the_drain() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.push_plaintext(b"x");
  harness.cancel(PLAIN_SINK);
  harness.complete(CIPHER_SOURCE);
  assert_eq!(harness.seen().wrapped, 0);
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.wrapped, seen.stage_closed, seen.failed), (1, true, false));
}

/// `terminate when both outputs are cancelled` (`TlsGraphStageIsolatedSpec.scala:852-860`,
/// `TlsTransportOutputCancelSpec.scala:427-436`).
#[test]
fn cancel_of_both_outputs_ends_the_wait() {
  for closing in CLOSINGS {
    let mut harness = Harness::established(closing);
    harness.cancel(PLAIN_SINK);
    harness.rest();
    harness.cancel(CIPHER_SINK);
    harness.rest();
    assert!(harness.seen().stage_closed && !harness.seen().truncation_reported, "{closing:?}");
  }
}

#[test]
fn io_tls_reports_truncation_when_transport_input_ends_without_close_notify() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.complete(CIPHER_SOURCE);
  assert_eq!(harness.plain.lock().expect("probe").plaintext, vec![TlsInbound::SessionTruncated]);
  harness.rest();
  let seen = harness.seen();
  assert_eq!((seen.outbound_done, seen.stage_closed, seen.buffer_releases), (true, true, 1));
}

#[test]
fn io_tls_keeps_the_plaintext_a_partial_wrap_did_not_consume() {
  let mut harness = Harness::established(TlsClosing::EagerClose);
  harness.engine.lock().expect("probe").wrap_limit = Some(1);
  harness.push_plaintext(b"xy");
  harness.turn();
  assert_eq!(harness.seen().wrapped, 1);
  harness.turn();
  assert_eq!(harness.seen().wrapped, 2);
  harness.rest();
  assert_eq!(harness.seen().wrapped, 2);
}

#[test]
fn io_tls_keeps_need_wrap_plaintext_handshake_finished_by_wrap_and_plaintext_backpressure() {
  let mut harness = Harness::new(TlsClosing::EagerClose);
  harness.engine.lock().expect("probe").wrap_finishes = true;
  harness.plain.lock().expect("probe").hold = true;
  harness.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NeedWrap));
  assert_eq!(
    harness.plain.lock().expect("probe").plaintext,
    vec![TlsInbound::SessionBytes(ByteString::from_array(b"p", 0, 1))]
  );
  assert!(!harness.asks_for_records());
  harness.on_probe(PLAIN_SINK, |cx| cx.pull(IN).expect("a pull"));
  assert!(harness.asks_for_records());
  // The handshake has finished: the stage wraps plaintext.
  harness.push_plaintext(b"x");
  harness.rest();
  assert_eq!(harness.seen().wrapped, 1);
}
