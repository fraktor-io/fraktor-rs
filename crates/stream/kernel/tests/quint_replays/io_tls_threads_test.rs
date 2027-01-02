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

//! `TlsStage` in a stream on thread pools. The test signals the neighbours of the stage alone, so
//! each turn that the stage queues for itself has to wake the running materializer
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:178-186`).

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  interpreter::{Connection, GraphInterpreter},
  io::tls::{TlsClosing, TlsInbound, TlsStage},
  stage::{
    callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
};
use fraktor_stream_port::tls::{TlsEnginePort, TlsHandshakeStatus};

use crate::{
  io_tls_mbt_test::{EngineRecord, ScriptedEngine, Unwrap, IN, OUT, RECORD},
  resting_system::RestingSystem,
};

type Signal = Box<dyn FnOnce(&mut StageContext<'_>) + Send>;

/// What the neighbours of the stage have seen.
#[derive(Clone, Debug, Default, PartialEq)]
struct Outside {
  ciphertext: usize,
  plaintext: Vec<TlsInbound>,
  transport_in_cancelled: bool,
  ciphertext_ended: bool,
  plaintext_ended: bool,
  failed: bool,
}

/// A neighbour that acts only on a signal of the test.
struct Neighbour {
  outside: Arc<Mutex<Outside>>,
  see: fn(&mut Outside, &mut StageContext<'_>) -> Result<(), StreamError>,
  end: fn(&mut Outside),
}

impl InHandler for Neighbour {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.see)(&mut self.outside.lock().expect("outside"), cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.end)(&mut self.outside.lock().expect("outside"));
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    self.outside.lock().expect("outside").failed = true;
    Ok(())
  }
}

impl OutHandler for Neighbour {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    (self.end)(&mut self.outside.lock().expect("outside"));
    cx.complete_stage();
    Ok(())
  }
}

fn signalled(mut logic: StageLogic) -> (StageLogic, AsyncCallback<Signal>) {
  let signal = logic.async_callback(|cx, signal: Signal| {
    signal(cx);
    Ok(())
  });
  (logic, signal)
}

fn source(conn: usize, neighbour: Neighbour) -> (StageLogic, AsyncCallback<Signal>) {
  let mut logic = StageLogic::new(vec![], vec![conn]);
  logic.set_out_handler(0, Box::new(neighbour));
  signalled(logic)
}

fn sink(conn: usize, neighbour: Neighbour) -> (StageLogic, AsyncCallback<Signal>) {
  let mut logic = StageLogic::new(vec![conn], vec![]);
  logic.set_in_handler(0, Box::new(neighbour));
  signalled(logic)
}

/// A TLS stream whose handshake has finished, on the thread pools of an actor system.
struct PooledTls {
  resting: RestingSystem,
  engine: Arc<Mutex<EngineRecord>>,
  outside: Arc<Mutex<Outside>>,
  plain_source: AsyncCallback<Signal>,
  cipher_source: AsyncCallback<Signal>,
  cipher_sink: AsyncCallback<Signal>,
  plain_sink: AsyncCallback<Signal>,
}

impl PooledTls {
  fn established() -> Self {
    let (engine, outside) = (Arc::new(Mutex::new(EngineRecord::default())), Arc::new(Mutex::new(Outside::default())));
    let record = engine.clone();
    let stage = TlsStage::new(TlsClosing::EagerClose, move || {
      Ok(Box::new(ScriptedEngine { record: record.clone() }) as Box<dyn TlsEnginePort>)
    });
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (tls, _) = stage
      .create_logic_and_materialized_value(vec![0, 1], vec![2, 3], &CreateContext::new(&attributes, &env))
      .expect("the logic of the stage");
    let neighbour = |see, end| Neighbour { outside: outside.clone(), see, end };
    let (plain_in, plain_source) = source(0, neighbour(|_, _| Ok(()), |_| {}));
    let (cipher_in, cipher_source) = source(1, neighbour(|_, _| Ok(()), |seen| seen.transport_in_cancelled = true));
    let (cipher_out, cipher_sink) = sink(
      2,
      neighbour(
        |seen, cx| cx.grab::<ByteString>(IN).map(|_| seen.ciphertext += 1),
        |seen| seen.ciphertext_ended = true,
      ),
    );
    let (plain_out, plain_sink) = sink(
      3,
      neighbour(
        |seen, cx| cx.grab::<TlsInbound>(IN).map(|element| seen.plaintext.push(element)),
        |seen| seen.plaintext_ended = true,
      ),
    );
    let connections = [((0, 0), (2, 0)), ((1, 0), (2, 1)), ((2, 0), (3, 0)), ((2, 1), (4, 0))];
    let graph = GraphInterpreter::new(
      vec![plain_in, cipher_in, tls, cipher_out, plain_out],
      connections.map(|(from, to)| Connection::new(Some(from), Some(to))).into(),
    );
    let resting = RestingSystem::on_threads();
    resting.materializer.materialize_interpreter(graph, None).expect("a hosted stream");
    let mut tls = Self { resting, engine, outside, plain_source, cipher_source, cipher_sink, plain_sink };
    tls.demand_plaintext();
    tls.receive(Unwrap::Finished, &RECORD);
    tls
  }

  fn signal(
    &mut self,
    to: fn(&Self) -> &AsyncCallback<Signal>,
    signal: impl FnOnce(&mut StageContext<'_>) + Send + 'static,
  ) {
    to(self).invoke(Box::new(signal));
    self.resting.rest();
  }

  fn demand_ciphertext(&mut self) {
    self.signal(|tls| &tls.cipher_sink, |cx| cx.pull(IN).expect("a pull"));
  }

  fn demand_plaintext(&mut self) {
    self.signal(|tls| &tls.plain_sink, |cx| cx.pull(IN).expect("a pull"));
  }

  fn receive(&mut self, unwrap: Unwrap, bytes: &[u8]) {
    self.engine.lock().expect("engine").next_unwrap = Some(unwrap);
    let bytes = ByteString::from_array(bytes, 0, bytes.len());
    self.signal(|tls| &tls.cipher_source, |cx| cx.push(OUT, bytes).expect("the stage asks for a record"));
  }

  fn finish_plaintext(&mut self) {
    self.signal(|tls| &tls.plain_source, |cx| cx.complete(OUT));
  }

  fn outside(&self) -> Outside {
    self.outside.lock().expect("outside").clone()
  }

  /// The `close_notify` of the stage is wrapped, and how often the engine was released.
  fn engine(&self) -> (bool, usize) {
    let engine = self.engine.lock().expect("engine");
    (engine.outbound_done, engine.drops)
  }
}

/// `TlsGraphStage.scala:246-261`, `330-334`, `463-466`: demand wakes the flush, and the stage waits for the
/// `close_notify` of the peer behind it.
#[test]
fn queued_turns_flush_and_await_the_peer_on_threads() {
  let mut tls = PooledTls::established();
  tls.finish_plaintext();
  assert_eq!((tls.outside(), tls.engine()), (Outside::default(), (false, 0)), "the flush waits for demand");

  tls.demand_ciphertext();
  let flushed = Outside { ciphertext: 1, ..Outside::default() };
  assert_eq!((tls.outside(), tls.engine()), (flushed.clone(), (true, 0)), "the stage waits for the peer");

  tls.receive(Unwrap::CloseNotify(TlsHandshakeStatus::NotHandshaking), &RECORD);
  let ended = Outside { transport_in_cancelled: true, ciphertext_ended: true, plaintext_ended: true, ..flushed };
  assert_eq!((tls.outside(), tls.engine()), (ended, (true, 1)));
  assert!(tls.resting.pooled_runs() > 0, "the stream runs on the pools");
}

/// `partialTailDoesNotHideTheTruncationTest` of `io_tls_impl.qnt`: the truncation comes before the flush.
#[test]
fn queued_turns_report_the_truncation_behind_a_partial_tail_on_threads() {
  let mut tls = PooledTls::established();
  tls.receive(Unwrap::Records, &[&RECORD[..], &RECORD[..3]].concat());
  tls.finish_plaintext();
  tls.signal(|tls| &tls.cipher_source, |cx| cx.complete(OUT));
  assert_eq!((tls.outside().plaintext.len(), tls.engine()), (1, (false, 0)), "the flush waits for demand");

  tls.demand_ciphertext();
  tls.demand_plaintext();
  let seen = tls.outside();
  assert_eq!(seen.plaintext.last(), Some(&TlsInbound::SessionTruncated));
  assert_eq!((seen.ciphertext, seen.ciphertext_ended, seen.plaintext_ended, seen.failed), (1, true, true, false));
  assert_eq!(tls.engine(), (true, 1));
}
