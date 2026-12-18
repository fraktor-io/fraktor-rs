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

//! Replay `crates/fraktor-stream-kernel/specs/io_tcp.qnt` traces step-by-step against
//! `TcpConnectionStage` running in `GraphInterpreter`, with negative-control mutants (#708).

extern crate fraktor_actor;

use std::{
  collections::{BTreeMap, VecDeque},
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  io::tcp::{TcpConnectionHandle, TcpConnectionStage},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_port::tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort};
use fraktor_stream_port::{IoErrorKind, PortIoError};
use serde::Deserialize;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const POSITIVE_RUNS: [&str; 10] = [
  "halfCloseAfterWriteAckTest",
  "peerClosedDuringPendingCloseTest",
  "fullCloseCancelDuringWriteDefersCloseTest",
  "upstreamFinishThenCancelSendsCloseTest",
  "fullCloseTest",
  "upstreamFinishBeforeConnectTest",
  "downstreamCancelThenUpstreamFinishTest",
  "failureAbortsConnectionTest",
  "connectFailureFailsPromiseTest",
  "remoteAbortFailsStageTest",
];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  st: SpecState,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecState {
  connection: u8,
  write_in_flight: usize,
  sent_close: u8,
  downstream_closed: bool,
  completed: bool,
  failed: bool,
  promise: u8,
}

#[derive(Debug, Default)]
struct PortRecord {
  writes: Vec<Vec<u8>>,
  closes: Vec<TcpCloseCommand>,
  resume_readings: usize,
  events: VecDeque<TcpConnectionEvent>,
  in_flight_writes: usize,
}

struct RecordingTcpPort {
  record: Arc<Mutex<PortRecord>>,
}

impl TcpConnectionPort for RecordingTcpPort {
  fn write(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    let mut rec = self.record.lock().unwrap();
    rec.writes.push(bytes.to_vec());
    rec.in_flight_writes += 1;
    Ok(())
  }

  fn close(&mut self, command: TcpCloseCommand) {
    let mut rec = self.record.lock().unwrap();
    rec.closes.push(command);
    if command == TcpCloseCommand::Abort {
      rec.in_flight_writes = 0;
    }
  }

  fn resume_reading(&mut self) {
    self.record.lock().unwrap().resume_readings += 1;
  }

  fn poll_event(&mut self) -> Option<TcpConnectionEvent> {
    let mut rec = self.record.lock().unwrap();
    let event = rec.events.pop_front()?;
    match &event {
      | TcpConnectionEvent::WriteAck => {
        rec.in_flight_writes = rec.in_flight_writes.saturating_sub(1);
      },
      | TcpConnectionEvent::Aborted | TcpConnectionEvent::ErrorClosed(_) => {
        rec.in_flight_writes = 0;
      },
      | TcpConnectionEvent::Received(_)
      | TcpConnectionEvent::PeerClosed
      | TcpConnectionEvent::ConfirmedClosed
      | TcpConnectionEvent::Closed => {},
    }
    Some(event)
  }
}

#[derive(Debug, Default)]
struct EndpointRecord {
  outlet_completed: bool,
  downstream_cancelled: bool,
  failed: bool,
}

struct ProbeSource {
  endpoints: Arc<Mutex<EndpointRecord>>,
}

impl OutHandler for ProbeSource {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    if cause.is_some() {
      self.endpoints.lock().unwrap().failed = true;
    }
    Ok(())
  }
}

struct ProbeSink {
  endpoints: Arc<Mutex<EndpointRecord>>,
}

impl InHandler for ProbeSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _bytes = cx.grab::<ByteString>(IN)?;
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.endpoints.lock().unwrap().outlet_completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    self.endpoints.lock().unwrap().failed = true;
    Ok(())
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
  connection: u8,
  write_in_flight: usize,
  sent_close: u8,
  downstream_closed: bool,
  completed: bool,
  failed: bool,
  promise: u8,
}

impl Observation {
  fn from_spec(st: &SpecState) -> Self {
    Self {
      connection: st.connection,
      write_in_flight: st.write_in_flight,
      sent_close: st.sent_close,
      downstream_closed: st.downstream_closed,
      completed: st.completed,
      failed: st.failed,
      promise: st.promise,
    }
  }
}

struct Harness {
  graph: GraphInterpreter,
  handle: TcpConnectionHandle,
  port_record: Arc<Mutex<PortRecord>>,
  endpoints: Arc<Mutex<EndpointRecord>>,
  connected: bool,
  read_closed_before_complete: bool,
}

impl Harness {
  fn new(half_close: bool) -> Self {
    let stage = TcpConnectionStage::outbound().with_half_close(half_close).with_write_buffer_size(2);
    let attrs = Attributes::none();
    let env = MaterializationEnv::empty();
    let create_cx = CreateContext::new(&attrs, &env);
    let (tcp_logic, handle) = stage.create_logic_and_materialized_value(0, 1, &create_cx).unwrap();
    let endpoints = Arc::new(Mutex::new(EndpointRecord::default()));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(ProbeSource { endpoints: endpoints.clone() }));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(ProbeSink { endpoints: endpoints.clone() }));
    let mut graph = GraphInterpreter::new(
      vec![source, tcp_logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    graph.init();
    graph.execute(100);
    Self {
      graph,
      handle,
      port_record: Arc::new(Mutex::new(PortRecord::default())),
      endpoints,
      connected: false,
      read_closed_before_complete: false,
    }
  }

  fn drain(&mut self) {
    self.graph.run_async_inputs(32, 100);
    self.graph.execute(100);
    assert!(!self.graph.is_suspended());
  }

  fn apply_action(&mut self, action: &str) {
    match action {
      | "init" | "selectFullClose" => {},
      | "connected" => {
        let port = Box::new(RecordingTcpPort { record: self.port_record.clone() });
        self.connected = true;
        self.handle.connect(port);
        self.drain();
      },
      | "connectFails" => {
        self.handle.fail_connect(PortIoError::new(IoErrorKind::Other, "connection refused"));
        self.drain();
      },
      | "pushBytes" => {
        self.graph.with_stage_context(0, |cx| cx.push(OUT, ByteString::from_array(b"x", 0, 1)).unwrap()).unwrap();
        self.drain();
      },
      | "writeAck" => {
        self.port_record.lock().unwrap().events.push_back(TcpConnectionEvent::WriteAck);
        self.handle.poll_events();
        self.drain();
      },
      | "upstreamFinish" => {
        self.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
        self.drain();
      },
      | "peerClosed" => {
        self.port_record.lock().unwrap().events.push_back(TcpConnectionEvent::PeerClosed);
        self.handle.poll_events();
        self.drain();
        if self.endpoints.lock().unwrap().outlet_completed {
          self.read_closed_before_complete = true;
        }
      },
      | "downstreamCancel" => {
        self.endpoints.lock().unwrap().downstream_cancelled = true;
        self.read_closed_before_complete = true;
        self.graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap();
        self.drain();
      },
      | "abortOnFailure" => {
        self.graph.with_stage_context(0, |cx| cx.fail(OUT, StreamError::from_message("upstream failure"))).unwrap();
        self.drain();
      },
      | "closedEvent" => {
        let event = match self.port_record.lock().unwrap().closes.last().copied() {
          | Some(TcpCloseCommand::ConfirmedClose) => TcpConnectionEvent::ConfirmedClosed,
          | _ => TcpConnectionEvent::Closed,
        };
        self.port_record.lock().unwrap().events.push_back(event);
        self.handle.poll_events();
        self.drain();
      },
      | "connectionLost" => {
        self.port_record.lock().unwrap().in_flight_writes = 0;
        self.handle.connection_lost(PortIoError::new(IoErrorKind::Closed, "connection reset"));
        self.drain();
      },
      | other => panic!("unexpected io_tcp action: {other}"),
    }
  }

  fn observe(&self) -> Observation {
    let rec = self.port_record.lock().unwrap();
    let ep = self.endpoints.lock().unwrap();
    let sent_close = match rec.closes.last().copied() {
      | None => 0,
      | Some(TcpCloseCommand::ConfirmedClose) => 1,
      | Some(TcpCloseCommand::Close) => 2,
      | Some(TcpCloseCommand::Abort) => 3,
    };
    let promise = if self.handle.is_bound() {
      1
    } else if self.handle.is_failed() {
      2
    } else {
      0
    };
    let failed = ep.failed;
    let completed = self.graph.is_completed() && !failed;
    let write_in_flight = if failed || completed { 0 } else { rec.in_flight_writes };
    let downstream_closed =
      if completed { self.read_closed_before_complete } else { ep.outlet_completed || ep.downstream_cancelled };
    Observation {
      connection: u8::from(self.connected),
      write_in_flight,
      sent_close,
      downstream_closed,
      completed,
      failed,
      promise,
    }
  }
}

fn replay(fixture: &str, run: &str) -> Result<(), (usize, Observation, Observation)> {
  let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(fixture).unwrap();
  let rows = &traces[run];
  let half_close = !rows.iter().any(|row| row.action == "selectFullClose");
  let mut harness = Harness::new(half_close);
  for (step, row) in rows.iter().enumerate() {
    harness.apply_action(&row.action);
    let actual = harness.observe();
    let expected = Observation::from_spec(&row.st);
    if actual != expected {
      return Err((step, actual, expected));
    }
  }
  Ok(())
}

#[test]
fn io_tcp_runs_replay() {
  let traces = include_str!("io_tcp_traces.json");
  for run in POSITIVE_RUNS {
    replay(traces, run).unwrap_or_else(|(step, actual, expected)| {
      panic!("io_tcp run {run} diverged at step {step}: actual={actual:?}, expected={expected:?}");
    });
  }
}

#[test]
fn io_tcp_rejects_premature_close_in_flight() {
  let traces = include_str!("io_tcp_traces.json");
  let mutant = include_str!("io_tcp_premature_close_in_flight_traces.json");
  assert_eq!(replay(traces, "halfCloseAfterWriteAckTest"), Ok(()));
  let (step, actual, expected) = replay(mutant, "halfCloseAfterWriteAckTest").unwrap_err();
  assert_eq!(step, 4);
  assert_eq!(actual.sent_close, 0);
  assert_eq!(expected.sent_close, 1);
  assert_eq!(actual.write_in_flight, 1);
}

#[test]
fn io_tcp_rejects_confirmed_close_in_full_close() {
  let traces = include_str!("io_tcp_traces.json");
  let mutant = include_str!("io_tcp_confirmed_close_in_full_close_traces.json");
  assert_eq!(replay(traces, "fullCloseTest"), Ok(()));
  let (step, actual, expected) = replay(mutant, "fullCloseTest").unwrap_err();
  assert_eq!(step, 5);
  assert_eq!(actual.sent_close, 2);
  assert_eq!(expected.sent_close, 1);
}

#[test]
fn io_tcp_rejects_connect_fail_keeps_promise_pending() {
  let traces = include_str!("io_tcp_traces.json");
  let mutant = include_str!("io_tcp_connect_fail_keeps_promise_pending_traces.json");
  assert_eq!(replay(traces, "connectFailureFailsPromiseTest"), Ok(()));
  let (step, actual, expected) = replay(mutant, "connectFailureFailsPromiseTest").unwrap_err();
  assert_eq!(step, 1);
  assert_eq!(actual.promise, 2);
  assert_eq!(expected.promise, 0);
}

#[test]
fn io_tcp_post_stop_aborts_active_connection_on_abrupt_shutdown() {
  let mut harness = Harness::new(true);
  harness.apply_action("connected");
  harness.graph.try_abort(StreamError::from_message("abrupt shutdown"));
  assert_eq!(harness.port_record.lock().unwrap().closes, vec![TcpCloseCommand::Abort]);
}

#[test]
fn io_tcp_duplicate_and_late_connect_abort_rejected_ports() {
  let mut harness = Harness::new(true);
  harness.apply_action("connected");
  let dup_record = Arc::new(Mutex::new(PortRecord::default()));
  harness.handle.connect(Box::new(RecordingTcpPort { record: dup_record.clone() }));
  harness.drain();
  assert_eq!(dup_record.lock().unwrap().closes, vec![TcpCloseCommand::Abort]);

  harness.graph.try_abort(StreamError::from_message("shutdown"));
  let late_record = Arc::new(Mutex::new(PortRecord::default()));
  harness.handle.connect(Box::new(RecordingTcpPort { record: late_record.clone() }));
  assert_eq!(late_record.lock().unwrap().closes, vec![TcpCloseCommand::Abort]);
}
