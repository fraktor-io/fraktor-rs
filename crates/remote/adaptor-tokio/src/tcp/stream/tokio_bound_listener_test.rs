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

use std::net::{SocketAddr, TcpListener};

use fraktor_remote_port::tcp::RemoteTcpIncomingPort;
use tokio::{
  runtime::{Builder, Runtime},
  task::yield_now,
};

use super::*;
use crate::TokioBindConfig;

struct Nobody;

impl ConnectionAcceptor for Nobody {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {}
}

struct Silent;

impl RemoteFlightRecorderPort for Silent {
  fn transport_lifecycle(&self, _: &str, _: &str) {}

  fn handshake(&self, _: &str, _: Option<u64>) {}

  fn quarantine(&self, _: &str, _: u64) {}

  fn compression_table_updated(&self, _: u64, _: u8) {}

  fn transport_error(&self, _: &str, _: &str) {}
}

/// A listener on a runtime that polls its task only inside `block_on`.
fn bind() -> (Runtime, TokioBoundListener, SocketAddr) {
  let runtime = Builder::new_current_thread().enable_all().build().expect("runtime");
  let config = TokioBindConfig::new("127.0.0.1", 0);
  let listener = runtime.block_on(TokioTcpListener::bind(&config, &Silent)).expect("bind");
  let address = listener.local_addr();
  let listener = TokioBoundListener::new(listener, Arc::new(Silent), runtime.handle().clone());
  (runtime, listener, address)
}

/// Lets the runtime poll every task that can run.
fn poll(runtime: &Runtime) {
  runtime.block_on(async {
    for _ in 0..10 {
      yield_now().await;
    }
  });
}

#[test]
fn unbind_ends_the_task_although_nobody_polls_the_future() {
  let (runtime, listener, address) = bind();
  listener.listen(Box::new(Nobody)).expect("it listens");
  poll(&runtime);
  assert!(TcpListener::bind(address).is_err(), "it does not listen");
  drop(listener.unbind());
  poll(&runtime);
  drop(TcpListener::bind(address).expect("the address is free"));
}

#[test]
fn unbind_frees_an_address_that_never_listened_although_nobody_polls_the_future() {
  let (_runtime, listener, address) = bind();
  let unpolled = listener.unbind();
  drop(TcpListener::bind(address).expect("the address is free"));
  drop(unpolled);
}

#[test]
fn a_listener_that_is_dropped_ends_its_task() {
  let (runtime, listener, address) = bind();
  listener.listen(Box::new(Nobody)).expect("it listens");
  poll(&runtime);
  drop(listener);
  poll(&runtime);
  drop(TcpListener::bind(address).expect("the address is free"));
}

#[test]
fn a_runtime_that_has_shut_down_is_an_error() {
  let (runtime, listener, address) = bind();
  drop(runtime);
  assert_eq!(listener.listen(Box::new(Nobody)), Err("the runtime of the listener has shut down".to_owned()));
  drop(TcpListener::bind(address).expect("the address is free"));
}
