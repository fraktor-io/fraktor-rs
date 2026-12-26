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

//! Replays `io_tls.qnt` traces against `TlsStage` in `GraphInterpreter`, comparing every spec
//! field after every step, and rejects the spec's defect runs at their defect step (#709).
//!
//! Fields come from the running stage, the engine it drives, the output probes and the
//! interpreter, never from the action name. One spec `unwrapNeedsWrap` is `REENTRY_SCALE` engine
//! unwraps (spec bound 2, stage bound `MAX_INLINE_REENTRIES`); a `select*` step creates the stage
//! again; a transition without an outside signal is one queued turn of the stage.

use std::{
  boxed::Box,
  collections::BTreeMap,
  string::{String, ToString},
  sync::{Arc, Mutex},
  vec,
  vec::Vec,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_port::tls::{TlsEnginePort, TlsEngineResult, TlsEngineStatus, TlsHandshakeStatus, TlsSession};
use fraktor_stream_port::{IoErrorKind, PortIoError};
use serde::Deserialize;

use super::{
  super::tls_stage_core::{TlsPhase, MAX_INLINE_REENTRIES},
  TlsClosing, TlsInbound, TlsStage, TlsStageCore,
};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::SharedCore,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const PLAIN_SOURCE: usize = 0;
const CIPHER_SOURCE: usize = 1;
const TLS: usize = 2;
const CIPHER_SINK: usize = 3;
const PLAIN_SINK: usize = 4;
const SPEC_MAX_REENTRIES: usize = 2;
const REENTRY_SCALE: usize = MAX_INLINE_REENTRIES / SPEC_MAX_REENTRIES;
const EVENTS: usize = 10_000;

#[derive(Deserialize)]
struct Row {
  action: String,
  st: TlsState,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TlsState {
  phase: u8,
  ignore_cancel: bool,
  ignore_complete: bool,
  session_established: bool,
  accepted: usize,
  wrapped: usize,
  plaintext: usize,
  outbound_done: bool,
  inbound_done: bool,
  close_inbound_calls: u8,
  user_in_depleted: bool,
  user_out_cancelled: bool,
  transport_out_cancelled: bool,
  truncation_pending: bool,
  truncation_reported: bool,
  stage_closed: bool,
  failed: bool,
  reentries: usize,
  buffer_releases: usize,
}

#[derive(Clone, Copy)]
enum Unwrap {
  Finished,
  NeedWrap,
  Plaintext(TlsEngineStatus, TlsHandshakeStatus),
  Partial(TlsEngineStatus),
  Overflow,
  CloseNotify,
  /// A `close_notify` that the engine wants to answer.
  CloseNotifyToAnswer,
}

#[derive(Default)]
struct EngineRecord {
  next_unwrap: Option<Unwrap>,
  wrap_limit: Option<usize>,
  wrap_finishes: bool,
  handshake: Option<TlsHandshakeStatus>,
  plaintext_wraps: usize,
  close_outbound_calls: usize,
  /// Every later unwrap fails, as with a certificate that is not trusted.
  refuses_records: bool,
  inbound_done: bool,
  close_inbound_calls: u8,
  drops: usize,
}

struct ScriptedEngine {
  record: Arc<Mutex<EngineRecord>>,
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
    let mut record = self.record.lock().unwrap();
    record.plaintext_wraps += usize::from(!source.is_empty());
    record.handshake = None;
    destination.push(b'c');
    let status = if record.close_outbound_calls > 0 { TlsEngineStatus::Closed } else { TlsEngineStatus::Ok };
    let consumed = source.len().min(record.wrap_limit.unwrap_or(usize::MAX));
    let handshake =
      if record.wrap_finishes { TlsHandshakeStatus::Finished } else { TlsHandshakeStatus::NotHandshaking };
    Ok(engine_result(status, handshake, consumed, 1))
  }

  fn unwrap(&mut self, source: &[u8], destination: &mut Vec<u8>) -> Result<TlsEngineResult, PortIoError> {
    let mut record = self.record.lock().unwrap();
    if record.refuses_records {
      return Err(PortIoError::new(IoErrorKind::Other, "certificate_unknown"));
    }
    let before = destination.len();
    let script = record.next_unwrap.expect("an unwrap the harness did not script");
    let (status, handshake) = match script {
      | Unwrap::Finished => (TlsEngineStatus::Ok, TlsHandshakeStatus::Finished),
      | Unwrap::NeedWrap => (TlsEngineStatus::Ok, TlsHandshakeStatus::NeedWrap),
      | Unwrap::Plaintext(status, handshake) => {
        destination.push(b'p');
        (status, handshake)
      },
      | Unwrap::Partial(status) => {
        record.next_unwrap = Some(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NotHandshaking));
        (status, TlsHandshakeStatus::NotHandshaking)
      },
      | Unwrap::Overflow => (TlsEngineStatus::BufferOverflow, TlsHandshakeStatus::NotHandshaking),
      | Unwrap::CloseNotify => {
        record.inbound_done = true;
        (TlsEngineStatus::Closed, TlsHandshakeStatus::NotHandshaking)
      },
      | Unwrap::CloseNotifyToAnswer => {
        record.inbound_done = true;
        (TlsEngineStatus::Closed, TlsHandshakeStatus::NeedWrap)
      },
    };
    record.handshake = Some(handshake);
    let consumed = match script {
      | Unwrap::Partial(_) => 1,
      | Unwrap::Overflow => 0,
      | _ => source.len(),
    };
    Ok(engine_result(status, handshake, consumed, destination.len() - before))
  }

  fn handshake_status(&self) -> TlsHandshakeStatus {
    self.record.lock().unwrap().handshake.unwrap_or(TlsHandshakeStatus::NotHandshaking)
  }

  fn session(&self) -> Option<TlsSession> {
    Some(TlsSession { protocol: String::from("TLSv1.3"), cipher_suite: String::new(), peer_certificates: vec![] })
  }

  fn close_inbound(&mut self) -> Result<(), PortIoError> {
    let mut record = self.record.lock().unwrap();
    record.close_inbound_calls += 1;
    if record.inbound_done {
      Ok(())
    } else {
      Err(PortIoError::new(IoErrorKind::Other, "inbound closed before close_notify"))
    }
  }

  fn close_outbound(&mut self) {
    self.record.lock().unwrap().close_outbound_calls += 1;
  }

  fn is_inbound_done(&self) -> bool {
    self.record.lock().unwrap().inbound_done
  }

  fn is_outbound_done(&self) -> bool {
    self.record.lock().unwrap().close_outbound_calls > 0
  }
}

impl Drop for ScriptedEngine {
  fn drop(&mut self) {
    self.record.lock().unwrap().drops += 1;
  }
}

#[derive(Default)]
struct ProbeRecord {
  plaintext: Vec<TlsInbound>,
  ciphertexts: usize,
  completed: bool,
  failure: Option<StreamError>,
  failed: bool,
  hold: bool,
}

struct ProbeSource;

impl OutHandler for ProbeSource {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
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
    let mut record = self.record.lock().unwrap();
    (self.keep)(&mut record, element);
    if record.hold {
      Ok(())
    } else {
      cx.pull(IN).map_err(StreamError::from_protocol)
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.record.lock().unwrap().completed = true;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let mut record = self.record.lock().unwrap();
    (record.failed, record.failure) = (true, Some(error));
    Ok(())
  }
}

fn source(conn: usize) -> StageLogic {
  let mut logic = StageLogic::new(vec![], vec![conn]);
  logic.set_out_handler(0, Box::new(ProbeSource));
  logic
}

fn sink<T: Send + 'static>(conn: usize, record: &Arc<Mutex<ProbeRecord>>, keep: fn(&mut ProbeRecord, T)) -> StageLogic {
  let mut logic = StageLogic::new(vec![conn], vec![]);
  logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  logic.set_in_handler(0, Box::new(ProbeSink { record: record.clone(), keep }));
  logic
}

struct Harness {
  graph: GraphInterpreter,
  core: SharedCore<TlsStageCore>,
  engine: Arc<Mutex<EngineRecord>>,
  cipher: Arc<Mutex<ProbeRecord>>,
  plain: Arc<Mutex<ProbeRecord>>,
}

impl Harness {
  fn new(closing: TlsClosing) -> Self {
    Self::with_verifier(closing, |_| Ok(()))
  }

  fn with_verifier(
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
    let (tls, core) = stage.create_logic(vec![0, 1], vec![2, 3], &CreateContext::new(&attributes, &env));
    let cipher = Arc::new(Mutex::new(ProbeRecord::default()));
    let plain = Arc::new(Mutex::new(ProbeRecord::default()));
    let mut graph = GraphInterpreter::new(
      vec![
        source(0),
        source(1),
        tls,
        sink::<ByteString>(2, &cipher, |record, _| record.ciphertexts += 1),
        sink::<TlsInbound>(3, &plain, |record, element| record.plaintext.push(element)),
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
    Self { graph, core, engine, cipher, plain }
  }

  fn select(&self, cancel: bool, complete: bool) -> Self {
    let now = self.core.run(|core| Ok(core.closing)).unwrap();
    let modes = [TlsClosing::EagerClose, TlsClosing::IgnoreCancel, TlsClosing::IgnoreComplete, TlsClosing::IgnoreBoth];
    Self::new(modes[usize::from(cancel || now.ignore_cancel()) | usize::from(complete || now.ignore_complete()) << 1])
  }

  fn on_probe(&mut self, stage: usize, signal: impl FnOnce(&mut StageContext<'_>)) {
    self.graph.with_stage_context(stage, signal).unwrap();
    self.graph.execute(EVENTS);
  }

  /// Runs one queued turn of the stage: a transition the stage takes without an outside signal.
  fn turn(&mut self) {
    assert_eq!(self.graph.run_async_inputs(1, EVENTS), 1, "the stage queued no turn");
  }

  fn receive(&mut self, unwrap: Unwrap) {
    self.engine.lock().unwrap().next_unwrap = Some(unwrap);
    let len = if matches!(unwrap, Unwrap::Partial(_)) { 2 } else { 1 };
    self.on_probe(CIPHER_SOURCE, |cx| cx.push(OUT, ByteString::from_array(b"rr", 0, len)).unwrap());
  }

  fn receive_need_wrap(&mut self) {
    for _ in 0..REENTRY_SCALE {
      if self.graph.with_stage_context(CIPHER_SOURCE, |cx| cx.is_available_out(OUT)) == Some(true) {
        self.receive(Unwrap::NeedWrap);
      }
    }
  }

  fn apply(mut self, action: &str) -> Self {
    match action {
      | "init" => return Self::new(TlsClosing::EagerClose),
      | "selectIgnoreCancel" => return self.select(true, false),
      | "selectIgnoreComplete" => return self.select(false, true),
      | "handshakeFinished" => self.receive(Unwrap::Finished),
      | "flushToUser" => self.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NotHandshaking)),
      | "needUnwrap" => self.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NeedUnwrap)),
      | "needTask" => self.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NeedTask)),
      | "partialOk" => self.receive(Unwrap::Partial(TlsEngineStatus::Ok)),
      | "partialUnderflow" => self.receive(Unwrap::Partial(TlsEngineStatus::BufferUnderflow)),
      | "underflowWithPlaintext" => {
        self.receive(Unwrap::Plaintext(TlsEngineStatus::BufferUnderflow, TlsHandshakeStatus::NotHandshaking));
      },
      | "bufferOverflow" => self.receive(Unwrap::Overflow),
      | "transportInFinish" | "bugCompleteBeforeFlush" | "bugCloseAfterPeerNotify" => {
        self.on_probe(CIPHER_SOURCE, |cx| cx.complete(OUT));
      },
      | "peerCloseNotify" => self.receive(Unwrap::CloseNotify),
      | "unwrapNeedsWrap" | "bugUnboundedUnwrapReentry" => self.receive_need_wrap(),
      | "userPush" => self.on_probe(PLAIN_SOURCE, |cx| cx.push(OUT, ByteString::from_array(b"x", 0, 1)).unwrap()),
      | "userInFinish" => self.on_probe(PLAIN_SOURCE, |cx| cx.complete(OUT)),
      | "failTls" => self.on_probe(PLAIN_SOURCE, |cx| cx.fail(OUT, StreamError::from_message("user input failed"))),
      | "userOutCancel"
      | "cancelWhileTruncationPending"
      | "bugCloseOutboundDroppingAccepted"
      | "bugIgnoreCancelClosesOutbound" => self.on_probe(PLAIN_SINK, |cx| cx.cancel(IN, None)),
      | "transportOutCancel" => self.on_probe(CIPHER_SINK, |cx| cx.cancel(IN, None)),
      | "wrapAccepted"
      | "drainFinished"
      | "closeOutboundOnUserFinish"
      | "flushCloseNotify"
      | "runTransportOutputCancelled"
      | "deliverTruncation"
      | "completeStage"
      | "bugIgnoreCompleteClosesOutbound"
      | "bugTruncationBeforeHandshake"
      | "bugCompleteWithPendingTruncation" => self.turn(),
      | "bugReleaseBuffersTwice" => self.graph.try_abort(StreamError::from_message("shutdown after the stage closed")),
      | other => panic!("unexpected io_tls action: {other}"),
    }
    self
  }

  fn observe(&self) -> TlsState {
    let engine = self.engine.lock().unwrap();
    let plain = self.plain.lock().unwrap();
    let failed = plain.failed || self.cipher.lock().unwrap().failed;
    self
      .core
      .run(|core| {
        Ok(TlsState {
          phase: phase_code(core.phase),
          ignore_cancel: core.closing.ignore_cancel(),
          ignore_complete: core.closing.ignore_complete(),
          session_established: core.session_established,
          accepted: core.accepted.len(),
          wrapped: engine.plaintext_wraps,
          plaintext: plain.plaintext.iter().filter(|event| matches!(event, TlsInbound::SessionBytes(_))).count(),
          outbound_done: engine.close_outbound_calls > 0,
          inbound_done: engine.inbound_done,
          close_inbound_calls: engine.close_inbound_calls,
          user_in_depleted: core.user_in_finished,
          user_out_cancelled: core.user_out_cancelled,
          transport_out_cancelled: core.transport_out_cancelled,
          truncation_pending: core.truncation_pending,
          truncation_reported: plain.plaintext.contains(&TlsInbound::SessionTruncated),
          stage_closed: self.graph.stage(TLS).is_finalized(),
          failed,
          reentries: core.reentries / REENTRY_SCALE,
          buffer_releases: engine.drops,
        })
      })
      .unwrap()
  }
}

const fn phase_code(phase: TlsPhase) -> u8 {
  match phase {
    | TlsPhase::Bidirectional => 0,
    | TlsPhase::FlushingOutbound => 1,
    | TlsPhase::OutboundClosed => 3,
    | TlsPhase::InboundClosed => 4,
    | TlsPhase::TransportOutputCancelled => 5,
    | TlsPhase::Completed => 6,
  }
}

/// The first step where the stage departs from the trace, with the stage's and the spec's state.
type Divergence = (usize, TlsState, TlsState);

fn replay(fixture: &str, run: &str) -> Result<(), Divergence> {
  let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(fixture).unwrap();
  let mut harness = Harness::new(TlsClosing::EagerClose);
  for (step, row) in traces[run].iter().enumerate() {
    harness = harness.apply(&row.action);
    let actual = harness.observe();
    if actual != row.st {
      return Err((step, actual, row.st));
    }
  }
  Ok(())
}

fn diverge(bug_runs: &str, run: &str) -> Divergence {
  replay(bug_runs, run).expect_err("the stage must reject the defect run")
}

#[test]
fn io_tls_runs_replay() {
  let traces = include_str!("../../../../tests/io_tls_traces.json");
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 25);
  for run in runs.keys() {
    replay(traces, run).unwrap_or_else(|(step, actual, expected)| {
      panic!("io_tls run {run} diverged at step {step}: actual={actual:?}, expected={expected:?}");
    });
  }
}

#[test]
fn io_tls_rejects_bug_runs() {
  let bug_runs = include_str!("../../../../tests/io_tls_bug_runs_traces.json");
  let (step, stage, spec) = diverge(bug_runs, "bugCompleteBeforeFlushTest");
  assert_eq!((step, spec.phase, spec.close_inbound_calls), (2, 6, 1));
  assert_eq!(stage, TlsState { phase: 1, ..spec });

  let (step, stage, spec) = diverge(bug_runs, "bugCloseAfterPeerNotifyTest");
  assert_eq!((step, spec.inbound_done, spec.close_inbound_calls), (3, true, 1));
  assert_eq!(stage, TlsState { close_inbound_calls: 0, ..spec });

  let (step, stage, spec) = diverge(bug_runs, "bugCloseOutboundDroppingAcceptedTest");
  assert_eq!((step, spec.phase, spec.outbound_done, spec.accepted), (3, 1, true, 1));
  assert_eq!(stage, TlsState { phase: 4, outbound_done: false, ..spec });

  let (step, stage, spec) = diverge(bug_runs, "bugIgnoreCancelClosesOutboundTest");
  assert_eq!((step, spec.phase, spec.outbound_done), (3, 1, true));
  assert_eq!(stage, TlsState { phase: 4, outbound_done: false, ..spec });

  let (step, stage, spec) = diverge(bug_runs, "bugIgnoreCompleteClosesOutboundTest");
  assert_eq!((step, spec.phase, spec.outbound_done), (3, 3, true));
  assert_eq!(stage, TlsState { outbound_done: false, ..spec });

  let (step, stage, spec) = diverge(bug_runs, "bugTruncationBeforeHandshakeTest");
  assert_eq!((step, spec.session_established, spec.truncation_pending), (2, false, true));
  assert_eq!(stage, TlsState { truncation_pending: false, ..spec });

  let (step, stage, spec) = diverge(bug_runs, "bugCompleteWithPendingTruncationTest");
  assert_eq!((step, spec.truncation_pending, spec.stage_closed, spec.buffer_releases), (4, true, true, 1));
  let delivered =
    TlsState { truncation_pending: false, truncation_reported: true, stage_closed: false, buffer_releases: 0, ..spec };
  assert_eq!(stage, delivered);

  let (step, stage, spec) = diverge(bug_runs, "bugReleaseBuffersTwiceTest");
  assert_eq!((step, spec.buffer_releases), (2, 2));
  assert_eq!(stage, TlsState { buffer_releases: 1, ..spec });

  let (step, stage, spec) = diverge(bug_runs, "bugUnboundedUnwrapReentryTest");
  assert_eq!((step, spec.reentries, spec.failed, spec.stage_closed), (3, 3, false, false));
  assert_eq!(stage, TlsState { reentries: 2, failed: true, stage_closed: true, buffer_releases: 1, ..spec });
}

#[test]
fn io_tls_rejects_engine_mutants() {
  let mutants = include_str!("../../../../tests/io_tls_engine_traces.json");
  let (step, stage, spec) = diverge(mutants, "partialUnderflowTest");
  assert_eq!((step, spec.plaintext), (2, 1));
  assert_eq!(stage, TlsState { plaintext: 0, ..spec });

  let (step, stage, spec) = diverge(mutants, "underflowWithPlaintextTest");
  assert_eq!((step, spec.plaintext), (1, 0));
  assert_eq!(stage, TlsState { plaintext: 1, ..spec });

  let (step, stage, spec) = diverge(mutants, "bufferOverflowTest");
  assert_eq!((step, spec.failed, spec.stage_closed, spec.accepted, spec.buffer_releases), (3, false, false, 1, 0));
  assert_eq!(stage, TlsState { failed: true, stage_closed: true, accepted: 0, buffer_releases: 1, ..spec });

  for run in ["needUnwrapTest", "needTaskTest"] {
    let (step, stage, spec) = diverge(mutants, run);
    assert_eq!((step, spec.session_established), (2, true), "{run}");
    assert_eq!(stage, TlsState { session_established: false, ..spec }, "{run}");
  }

  let (step, stage, spec) = diverge(mutants, "peerClosePhaseTest");
  assert_eq!((step, spec.phase), (3, 1));
  assert_eq!(stage, TlsState { phase: 6, ..spec });
}

#[test]
fn io_tls_reports_truncation_when_transport_input_ends_without_close_notify() {
  let mut harness = Harness::new(TlsClosing::EagerClose).apply("handshakeFinished");
  harness.on_probe(CIPHER_SOURCE, |cx| cx.complete(OUT));
  assert_eq!(harness.plain.lock().unwrap().plaintext, vec![TlsInbound::SessionTruncated]);
  let state = harness.apply("flushCloseNotify").apply("completeStage").observe();
  assert_eq!((state.outbound_done, state.stage_closed, state.buffer_releases), (true, true, 1));
}

#[test]
fn io_tls_keeps_the_plaintext_a_partial_wrap_did_not_consume() {
  let mut harness = Harness::new(TlsClosing::EagerClose).apply("handshakeFinished");
  harness.engine.lock().unwrap().wrap_limit = Some(1);
  harness.on_probe(PLAIN_SOURCE, |cx| cx.push(OUT, ByteString::from_array(b"xy", 0, 2)).unwrap());
  let harness = harness.apply("wrapAccepted");
  assert_eq!((harness.observe().wrapped, harness.observe().accepted), (1, 1));
  let drained = harness.apply("wrapAccepted").observe();
  assert_eq!((drained.wrapped, drained.accepted), (2, 0));
}

#[test]
fn io_tls_keeps_need_wrap_plaintext_handshake_finished_by_wrap_and_plaintext_backpressure() {
  let mut harness = Harness::new(TlsClosing::EagerClose);
  harness.engine.lock().unwrap().wrap_finishes = true;
  harness.plain.lock().unwrap().hold = true;
  harness.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, TlsHandshakeStatus::NeedWrap));
  let cipher_pulled =
    |harness: &mut Harness| harness.graph.with_stage_context(CIPHER_SOURCE, |cx| cx.is_available_out(OUT));
  assert_eq!(
    harness.plain.lock().unwrap().plaintext,
    vec![TlsInbound::SessionBytes(ByteString::from_array(b"p", 0, 1))]
  );
  assert!(harness.observe().session_established);
  assert_eq!(cipher_pulled(&mut harness), Some(false));
  harness.on_probe(PLAIN_SINK, |cx| cx.pull(IN).unwrap());
  assert_eq!(cipher_pulled(&mut harness), Some(true));
}

fn assert_refused(harness: &Harness, refusal: &StreamError) {
  let (cipher, plain) = (harness.cipher.lock().unwrap(), harness.plain.lock().unwrap());
  for record in [&cipher, &plain] {
    assert!(record.failure.as_ref().is_some_and(|failure| failure.same_instance(refusal)), "{:?}", record.failure);
  }
  assert_eq!((cipher.ciphertexts, plain.plaintext.len()), (0, 0), "nothing passes a refused session");
}

/// `TlsSpec.scala:510-532`: the transport fails with the very error of the verifier.
#[test]
fn tls_stage_aborts_the_transport_when_session_verification_fails() {
  let refusal = StreamError::from_message("session verification failed");
  let verdict = refusal.clone();
  let harness = Harness::with_verifier(TlsClosing::IgnoreBoth, move |_| Err(verdict.clone()));
  let harness = harness.apply("handshakeFinished");
  assert_refused(&harness, &refusal);
  assert!(!harness.observe().session_established);
}

/// `TlsGraphStage.scala:451-452`: a wrap that finishes the handshake keeps the last flight back.
#[test]
fn tls_stage_keeps_the_last_flight_of_a_refused_session() {
  let refusal = StreamError::from_message("session verification failed");
  let verdict = refusal.clone();
  let mut harness = Harness::with_verifier(TlsClosing::IgnoreBoth, move |_| Err(verdict.clone()));
  harness.engine.lock().unwrap().wrap_finishes = true;
  harness.receive(Unwrap::NeedWrap);
  assert_refused(&harness, &refusal);
}

#[test]
fn tls_stage_shows_the_verifier_the_session_of_the_engine_once() {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let record = seen.clone();
  let harness = Harness::with_verifier(TlsClosing::EagerClose, move |session| {
    record.lock().unwrap().push(session.protocol.clone());
    Ok(())
  });
  let harness = harness.apply("handshakeFinished").apply("flushToUser");
  assert!(harness.observe().session_established);
  assert_eq!(*seen.lock().unwrap(), ["TLSv1.3"]);
}

/// `TlsGraphStage.scala:387-393`, `719-745`: the peer gets the alert, and the plaintext side the failure.
#[test]
fn tls_stage_sends_the_alert_of_an_engine_failure() {
  let mut harness = Harness::new(TlsClosing::IgnoreBoth);
  harness.engine.lock().unwrap().refuses_records = true;
  harness.on_probe(CIPHER_SOURCE, |cx| cx.push(OUT, ByteString::from_array(b"r", 0, 1)).unwrap());
  let (cipher, plain) = (harness.cipher.lock().unwrap(), harness.plain.lock().unwrap());
  assert_eq!((cipher.ciphertexts, cipher.completed, cipher.failed), (1, true, false));
  assert!(plain.failure.as_ref().is_some_and(|failure| failure.to_string().contains("certificate_unknown")));
  assert!(harness.graph.stage(TLS).is_finalized());
  assert_eq!(harness.engine.lock().unwrap().drops, 1);
}

/// `TlsGraphStage.scala:341-347`, `540-544`: a `close_notify` that wants an answer gets it, and the stage ends
/// although the transport stays open. A batch that is still waiting is given up
/// (`TlsGraphStageIsolatedSpec.scala:935-946`, `969-980`).
#[test]
fn tls_stage_answers_the_close_notify_of_a_peer_that_keeps_the_transport_open() {
  for closing in [TlsClosing::EagerClose, TlsClosing::IgnoreCancel, TlsClosing::IgnoreComplete, TlsClosing::IgnoreBoth]
  {
    for waiting in [false, true] {
      let mut harness = Harness::new(closing).apply("handshakeFinished");
      if waiting {
        harness = harness.apply("userPush");
      }
      harness.receive(Unwrap::CloseNotifyToAnswer);
      let state = harness.observe();
      assert_eq!((state.phase, state.outbound_done, state.accepted), (1, true, 0), "{closing:?}");
      let state = harness.apply("flushCloseNotify").apply("completeStage").observe();
      assert_eq!((state.stage_closed, state.failed, state.truncation_reported), (true, false, false), "{closing:?}");
      assert_eq!((state.wrapped, state.close_inbound_calls), (0, 0), "{closing:?}");
    }
  }
}

/// `TlsGraphStage.scala:542-544`: a cancelled output still sends what was accepted before the answer.
#[test]
fn tls_stage_drains_accepted_plaintext_before_it_answers_close_notify() {
  let mut harness = Harness::new(TlsClosing::EagerClose).apply("handshakeFinished").apply("userPush");
  harness = harness.apply("userOutCancel");
  harness.receive(Unwrap::CloseNotifyToAnswer);
  let state = harness.observe();
  assert_eq!((state.phase, state.outbound_done, state.accepted), (4, false, 1));
  let state = harness.apply("wrapAccepted").apply("drainFinished").apply("flushCloseNotify").observe();
  assert_eq!((state.wrapped, state.outbound_done, state.phase), (1, true, 6));
}

/// Plaintext that comes with the end of the handshake waits for the verdict on the session, and a refused session
/// shows none of it (`TlsGraphStage.scala:512-527`, `591-611`).
#[test]
fn tls_stage_shows_no_plaintext_of_a_refused_session() {
  for handshake in [TlsHandshakeStatus::Finished, TlsHandshakeStatus::NeedWrap] {
    let refusal = StreamError::from_message("session verification failed");
    let verdict = refusal.clone();
    let mut harness = Harness::with_verifier(TlsClosing::IgnoreBoth, move |_| Err(verdict.clone()));
    harness.engine.lock().unwrap().wrap_finishes = true;
    harness.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, handshake));
    assert_refused(&harness, &refusal);

    let mut harness = Harness::new(TlsClosing::IgnoreBoth);
    harness.engine.lock().unwrap().wrap_finishes = true;
    harness.receive(Unwrap::Plaintext(TlsEngineStatus::Ok, handshake));
    assert_eq!(harness.observe().plaintext, 1, "{handshake:?}: an accepted session shows it");
  }
}
