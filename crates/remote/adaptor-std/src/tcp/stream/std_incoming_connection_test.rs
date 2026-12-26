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

use std::{
  env,
  io::{ErrorKind, Read},
  net::{Ipv4Addr, TcpListener},
  sync::mpsc::{channel, Sender},
  time::{Duration, Instant},
};

use fraktor_remote_port::tcp::{ConnectionCloseCommand, ConnectionEvent, RemoteTcpConnectionPort};

use super::*;

/// Passes on the connection.
struct Connections(Sender<Box<dyn RemoteTcpConnectionPort>>);

impl RemoteTcpObserver for Connections {
  fn connected(&self, connection: Box<dyn RemoteTcpConnectionPort>) {
    self.0.send(connection).expect("the test listens");
  }

  fn connect_failed(&self, reason: String) {
    panic!("{reason}");
  }

  fn events_ready(&self) {}
}

/// `duration` times `FRAKTOR_TEST_TIME_FACTOR`, so that a slow host gets more time.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 0.0).unwrap_or(1.0))
}

fn accept() -> (Box<StdIncomingConnection>, TcpStream) {
  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("listener");
  let peer = TcpStream::connect(listener.local_addr().expect("address")).expect("peer");
  // macOS refuses the option on a socket that is reset already.
  peer.set_read_timeout(Some(dilated(Duration::from_secs(10)))).expect("timeout");
  (Box::new(StdIncomingConnection::new(listener.accept().expect("connection").0)), peer)
}

fn assert_reset(mut peer: TcpStream) {
  let error = peer.read(&mut [0]).expect_err("the peer sees an ordinary end");
  assert_eq!(error.kind(), ErrorKind::ConnectionReset, "{error}");
}

/// `TcpConnection.scala:102-106,404-418`: no stream ever registers.
#[test]
fn reset_a_connection_that_nobody_registers() {
  let (incoming, peer) = accept();
  drop(incoming);
  assert_reset(peer);
}

/// `TcpConnection.scala:404-418`: a thread that does not start drops the bare socket that it was to serve.
#[test]
fn reset_a_connection_whose_thread_never_ran() {
  let (incoming, peer) = accept();
  let StdIncomingConnection { stream } = *incoming;
  let never_run = move || drop(stream);
  drop(never_run);
  assert_reset(peer);
}

/// `TcpConnection.scala:341-343`: a registered connection closes in the ordinary way again.
#[test]
fn end_a_registered_connection_in_the_ordinary_way() {
  let (incoming, mut peer) = accept();
  let (connections, connected) = channel();
  incoming.register(Box::new(Connections(connections)));
  let mut connection = connected.recv_timeout(dilated(Duration::from_secs(10))).expect("connection");
  connection.write(b"last".to_vec());
  connection.close(ConnectionCloseCommand::Close);
  let started = Instant::now();
  while connection.poll_event() != Some(ConnectionEvent::Closed) {
    assert!(started.elapsed() < dilated(Duration::from_secs(10)), "the connection does not close");
    thread::yield_now();
  }
  drop(connection);
  let mut bytes = Vec::new();
  peer.read_to_end(&mut bytes).expect("an ordinary end");
  assert_eq!(bytes, b"last");
}
