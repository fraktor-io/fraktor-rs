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

//! The transport and plaintext buffers of the core, seen by an engine that reads real record lengths.

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use std::sync::Mutex;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_port::tls::{TlsEnginePort, TlsEngineResult, TlsEngineStatus, TlsHandshakeStatus, TlsSession};
use fraktor_stream_port::{IoErrorKind, PortIoError};

use super::{TlsStageCore, CIPHER_IN, CIPHER_OUT, PLAIN_IN, PLAIN_OUT};
use crate::kernel::{
  attributes::{AsyncBoundaryAttribute, InputBufferAttribute},
  error::StreamError,
  graph_ops::GraphStage,
  interpreter::{Connection, GraphInterpreter},
  io::tls::{TlsClosing, TlsInbound, TlsStage},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  sync::Arc,
};

const FINISHED: u8 = 22;
const DATA: u8 = 23;
const REFUSED: u8 = 21;
const PLAIN_SOURCE: usize = 0;
const CIPHER_SOURCE: usize = 1;
const TLS: usize = 2;
const CIPHER_SINK: usize = 3;
const PLAIN_SINK: usize = 4;
const EVENTS: usize = 1_000;

/// One call of the engine: where its source starts, and the bytes in it.
#[derive(Debug, PartialEq)]
struct Call {
  address: usize,
  source: Vec<u8>,
}

#[derive(Default)]
struct Calls {
  unwraps: Vec<Call>,
  wraps: Vec<Call>,
  destinations_with_bytes: usize,
  wrap_limit: Option<usize>,
}

impl Calls {
  fn note(destination: &[u8], source: &[u8], calls: &mut Vec<Call>, with_bytes: &mut usize) {
    *with_bytes += usize::from(!destination.is_empty());
    calls.push(Call { address: source.as_ptr() as usize, source: source.to_vec() });
  }
}

struct RecordEngine(Arc<Mutex<Calls>>);

const fn answer(
  status: TlsEngineStatus,
  handshake_status: TlsHandshakeStatus,
  bytes_consumed: usize,
  bytes_produced: usize,
) -> TlsEngineResult {
  TlsEngineResult { status, handshake_status, bytes_consumed, bytes_produced }
}

impl TlsEnginePort for RecordEngine {
  fn begin_handshake(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn wrap(&mut self, source: &[u8], destination: &mut Vec<u8>) -> Result<TlsEngineResult, PortIoError> {
    let mut calls = self.0.lock().expect("calls");
    let Calls { wraps, destinations_with_bytes, wrap_limit, .. } = &mut *calls;
    Calls::note(destination, source, wraps, destinations_with_bytes);
    let consumed = source.len().min(wrap_limit.unwrap_or(usize::MAX));
    destination.extend_from_slice(&source[..consumed]);
    Ok(answer(TlsEngineStatus::Ok, TlsHandshakeStatus::NotHandshaking, consumed, consumed))
  }

  fn unwrap(&mut self, source: &[u8], destination: &mut Vec<u8>) -> Result<TlsEngineResult, PortIoError> {
    let mut calls = self.0.lock().expect("calls");
    let Calls { unwraps, destinations_with_bytes, .. } = &mut *calls;
    Calls::note(destination, source, unwraps, destinations_with_bytes);
    let record = source.get(3..5).map(|length| 5 + usize::from(u16::from_be_bytes([length[0], length[1]])));
    let Some(record) = record.and_then(|end| source.get(..end)) else {
      return Ok(answer(TlsEngineStatus::BufferUnderflow, TlsHandshakeStatus::NotHandshaking, 0, 0));
    };
    if record[0] == REFUSED {
      destination.extend_from_slice(b"left by the failed unwrap");
      return Err(PortIoError::new(IoErrorKind::Other, "bad record"));
    }
    destination.extend_from_slice(&record[5..]);
    let handshake =
      if record[0] == FINISHED { TlsHandshakeStatus::Finished } else { TlsHandshakeStatus::NotHandshaking };
    Ok(answer(TlsEngineStatus::Ok, handshake, record.len(), record.len() - 5))
  }

  fn handshake_status(&self) -> TlsHandshakeStatus {
    TlsHandshakeStatus::NotHandshaking
  }

  fn session(&self) -> Option<TlsSession> {
    Some(TlsSession { protocol: String::from("TLSv1.3"), cipher_suite: String::new(), peer_certificates: vec![] })
  }

  fn close_inbound(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close_outbound(&mut self) {}

  fn is_inbound_done(&self) -> bool {
    false
  }

  fn is_outbound_done(&self) -> bool {
    false
  }
}

/// A neighbour that does nothing of its own. The test holds the core and gives it each event.
struct Idle;

impl InHandler for Idle {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Idle {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

fn idle(ins: Vec<usize>, outs: Vec<usize>) -> StageLogic {
  let (inlets, outlets) = (ins.len(), outs.len());
  let mut logic = StageLogic::new(ins, outs);
  for inlet in 0..inlets {
    logic.set_in_handler(inlet, Box::new(Idle));
  }
  for outlet in 0..outlets {
    logic.set_out_handler(outlet, Box::new(Idle));
  }
  logic
}

fn record(kind: u8, content: &[u8]) -> Vec<u8> {
  let length = u16::try_from(content.len()).expect("a short record").to_be_bytes();
  [&[kind, 3, 3], &length[..], content].concat()
}

fn bytes(slice: &[u8]) -> ByteString {
  ByteString::from_array(slice, 0, slice.len())
}

struct Bench {
  graph: GraphInterpreter,
  core: TlsStageCore,
  calls: Arc<Mutex<Calls>>,
}

impl Bench {
  /// A core whose handshake has finished and whose plaintext is asked for, with the calls of the handshake forgotten.
  fn established() -> Self {
    let connections = [
      ((PLAIN_SOURCE, 0), (TLS, PLAIN_IN.index())),
      ((CIPHER_SOURCE, 0), (TLS, CIPHER_IN.index())),
      ((TLS, CIPHER_OUT.index()), (CIPHER_SINK, 0)),
      ((TLS, PLAIN_OUT.index()), (PLAIN_SINK, 0)),
    ];
    let mut graph = GraphInterpreter::new(
      vec![
        idle(vec![], vec![0]),
        idle(vec![], vec![1]),
        idle(vec![0, 1], vec![2, 3]),
        idle(vec![2], vec![]),
        idle(vec![3], vec![]),
      ],
      connections.map(|(from, to)| Connection::new(Some(from), Some(to))).into(),
    );
    graph.init();
    let calls = Arc::new(Mutex::new(Calls::default()));
    let core = TlsStageCore::new(TlsClosing::EagerClose, Arc::from(Box::new(|_: &TlsSession| Ok(())) as Box<_>));
    let mut bench = Self { graph, core, calls };
    let engine = Box::new(RecordEngine(bench.calls.clone()));
    bench.on_core(|core, cx| core.start(cx, Ok(engine)));
    bench.receive(&bytes(&record(FINISHED, b"")));
    bench.demand_plaintext();
    *bench.calls.lock().expect("calls") = Calls::default();
    bench
  }

  fn at<R>(&mut self, stage: usize, act: impl FnOnce(&mut StageContext<'_>) -> R) -> R {
    let result = self.graph.with_stage_context(stage, act).expect("a running stage");
    self.graph.execute(EVENTS);
    result
  }

  fn on_core(&mut self, act: impl FnOnce(&mut TlsStageCore, &mut StageContext<'_>) -> Result<(), StreamError>) {
    let core = &mut self.core;
    self.graph.with_stage_context(TLS, |cx| act(core, cx)).expect("a running stage").expect("the event");
    self.graph.execute(EVENTS);
  }

  fn receive(&mut self, chunk: &ByteString) {
    self.at(CIPHER_SOURCE, |cx| cx.push(OutletId::new(0), chunk.clone())).expect("the core asks for bytes");
    self.on_core(TlsStageCore::on_transport_push);
  }

  fn demand(&mut self, sink: usize) {
    self.at(sink, |cx| cx.pull(InletId::new(0))).expect("a pull");
  }

  fn demand_plaintext(&mut self) {
    self.demand(PLAIN_SINK);
    self.on_core(TlsStageCore::pump_inbound);
  }

  /// Takes the delivered plaintext and asks for the next.
  fn next_plaintext(&mut self) -> Vec<u8> {
    let plaintext = self.delivered();
    self.demand_plaintext();
    plaintext
  }

  fn delivered(&mut self) -> Vec<u8> {
    match self.at(PLAIN_SINK, |cx| cx.grab::<TlsInbound>(InletId::new(0))).expect("plaintext") {
      | TlsInbound::SessionBytes(bytes) => bytes.to_vec(),
      | TlsInbound::SessionTruncated => panic!("a truncated session"),
    }
  }

  fn wrap(&mut self) -> Vec<u8> {
    self.demand(CIPHER_SINK);
    self.on_core(TlsStageCore::wrap_accepted);
    self.at(CIPHER_SINK, |cx| cx.grab::<ByteString>(InletId::new(0))).expect("ciphertext").to_vec()
  }

  fn calls<R>(&self, read: impl FnOnce(&Calls) -> R) -> R {
    read(&self.calls.lock().expect("calls"))
  }
}

/// Each call reads on in the buffer of the call before it.
fn assert_reads_in_place(calls: &[Call], consumed: usize) {
  for pair in calls.windows(2) {
    assert_eq!(pair[1].address, pair[0].address + consumed, "the rest is not copied");
    assert_eq!(pair[1].source, pair[0].source[consumed..]);
  }
}

#[test]
fn records_of_one_chunk_are_read_in_place() {
  let mut bench = Bench::established();
  let chunk: Vec<u8> = (0..8).flat_map(|content| record(DATA, &[content; 4])).collect();
  let (head, tail) = chunk.split_at(11);
  bench.receive(&bytes(head).concat(&bytes(tail)));
  for content in 0..8 {
    assert_eq!(bench.next_plaintext(), [content; 4]);
  }
  bench.calls(|calls| {
    assert_eq!((calls.unwraps.len(), calls.destinations_with_bytes), (8, 0));
    assert_eq!(calls.unwraps[0].source, chunk);
    assert_reads_in_place(&calls.unwraps, 9);
  });
  assert!(bench.core.held().is_empty());
}

#[test]
fn a_partial_record_is_carried_over_to_the_next_chunk() {
  let mut bench = Bench::established();
  let (first, second, third) = (record(DATA, b"first"), record(DATA, b"second"), record(DATA, b"third"));
  let (head, tail) = second.split_at(7);
  bench.receive(&bytes(&[&first[..], head].concat()));
  assert_eq!(bench.next_plaintext(), b"first");
  assert_eq!(bench.core.held(), head);
  assert!(bench.core.unread_incomplete, "the core asks for the rest of the record");

  bench.receive(&bytes(&[tail, &third[..]].concat()));
  assert_eq!(bench.core.unread, [&second[..], &third[..]].concat(), "the read bytes have left the buffer");
  assert_eq!(bench.next_plaintext(), b"second");
  assert_eq!(bench.next_plaintext(), b"third");
  assert!(bench.core.held().is_empty());
  assert_eq!(bench.calls(|calls| calls.destinations_with_bytes), 0);
}

#[test]
fn a_failed_unwrap_drops_the_held_bytes() {
  let mut bench = Bench::established();
  bench.receive(&bytes(&[record(DATA, b"good"), record(REFUSED, b"bad"), record(DATA, b"never")].concat()));
  assert_eq!(bench.delivered(), b"good");
  assert_ne!(bench.core.unread_start, 0);

  bench.demand_plaintext();
  assert!(bench.core.stopped);
  assert!(bench.core.unread.is_empty() && bench.core.plaintext.is_empty());
  assert_eq!(bench.core.unread_start, 0);
  assert_eq!(bench.calls(|calls| calls.unwraps.len()), 2, "no record is read behind the failure");
}

#[test]
fn a_partial_wrap_leaves_the_rest_of_the_plaintext_in_place() {
  for rope in [false, true] {
    let mut bench = Bench::established();
    bench.calls.lock().expect("calls").wrap_limit = Some(3);
    let plaintext = if rope { bytes(b"abcd").concat(&bytes(b"efgh")) } else { bytes(b"abcdefgh") };
    bench.at(PLAIN_SOURCE, |cx| cx.push(OutletId::new(0), plaintext)).expect("the core asks for plaintext");
    bench.on_core(TlsStageCore::on_user_push);

    assert_eq!([bench.wrap(), bench.wrap(), bench.wrap()], [&b"abc"[..], b"def", b"gh"], "rope: {rope}");
    assert!(bench.core.accepted.is_empty());
    bench.calls(|calls| {
      assert_eq!((calls.wraps.len(), calls.destinations_with_bytes), (3, 0));
      assert_reads_in_place(&calls.wraps, 3);
    });
  }
}

#[test]
fn tls_initial_attributes_isolate_both_inputs_and_disable_sender_batching() {
  let stage = TlsStage::new(TlsClosing::EagerClose, || Err(PortIoError::new(IoErrorKind::Other, "unused factory")));
  let attrs = stage.initial_attributes();
  assert_eq!(attrs.name_lifted().as_deref(), Some("tlsGraphStage"));
  assert!(attrs.get::<AsyncBoundaryAttribute>().is_some());
  let buffer = attrs.get::<InputBufferAttribute>().unwrap();
  assert_eq!((buffer.initial(), buffer.max()), (16, 64));
  assert!(attrs.is_unbatched_input());
}
