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

//! A connection that `TcpConnectionStage` drives.

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_adaptor_tokio::tcp::{TokioEstablishedTcpConnection, TokioTcpListener};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  io::tcp::TcpConnectionStage,
  operators::FlowStage,
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use tokio::runtime::Builder;

use crate::scene::loopback;

/// Neither writes nor asks for bytes.
struct IdleSource;

impl OutHandler for IdleSource {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct FailureProbe(Arc<Mutex<Option<StreamError>>>);

impl InHandler for FailureProbe {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    drop(self.0.lock().expect("failure").replace(error));
    Ok(())
  }
}

// The stage knows its connection before that can report its end (`TcpStages.scala:318-323`, `TcpStages.scala:390`).
#[test]
fn a_stage_hears_of_a_runtime_that_stopped_before_the_registration() {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let stage = TcpConnectionStage::outbound();
  let (tcp, handle) =
    stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attributes, &env)).expect("stage");
  let failure = Arc::new(Mutex::new(None));
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(IdleSource));
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(0, Box::new(FailureProbe(Arc::clone(&failure))));
  let wires = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
  let mut graph = GraphInterpreter::new(vec![source, tcp, sink], wires);
  graph.init();
  graph.execute(100);

  let runtime = Builder::new_current_thread().enable_all().build().expect("runtime");
  let established = runtime.block_on(async {
    let listener = TokioTcpListener::bind(loopback(), 1).await.expect("bind");
    TokioEstablishedTcpConnection::connect(listener.local_address(), None, None).await.expect("connect")
  });
  drop(runtime);
  let waker = handle.clone();
  established.register(|connection| handle.connect(Box::new(connection)), move || waker.poll_events());
  graph.run_async_inputs(32, 100);
  graph.execute(100);

  assert!(handle.is_bound(), "the stage took the connection");
  let failure = failure.lock().expect("failure").take().expect("the stage waits for a dead connection");
  assert!(failure.to_string().contains("the task of the connection has terminated"), "{failure}");
  assert!(graph.is_completed());
}
