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
  net::{TcpListener, TcpStream as StdTcpStream},
  sync::mpsc::{channel, Sender},
  time::Duration,
};

use fraktor_remote_port::tcp::{RemoteTcpConnectionPort, RemoteTcpIncomingPort, RemoteTcpObserver};
use tokio::{
  net::TcpStream,
  runtime::{Builder, Runtime},
};

use super::TokioIncomingConnection;

/// Passes on why there is no connection.
struct Refusals(Sender<String>);

impl RemoteTcpObserver for Refusals {
  fn connected(&self, _: Box<dyn RemoteTcpConnectionPort>) {
    panic!("the runtime polled the task");
  }

  fn connect_failed(&self, reason: String) {
    self.0.send(reason).expect("the test listens");
  }

  fn events_ready(&self) {}
}

/// A runtime that polls a spawned task only inside `block_on`, a connection that it accepted, and the peer.
fn accept() -> (Runtime, Box<TokioIncomingConnection>, StdTcpStream) {
  let runtime = Builder::new_current_thread().enable_all().build().expect("runtime");
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
  let peer = StdTcpStream::connect(listener.local_addr().expect("address")).expect("connect");
  // macOS refuses the option on a socket that is reset already.
  peer.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let (accepted, _) = listener.accept().expect("accept");
  accepted.set_nonblocking(true).expect("nonblocking");
  let stream = {
    let _entered = runtime.enter();
    TcpStream::from_std(accepted).expect("stream")
  };
  let incoming = Box::new(TokioIncomingConnection::new(stream, runtime.handle().clone()));
  (runtime, incoming, peer)
}

/// `duration` times `FRAKTOR_TEST_TIME_FACTOR`, so that a slow host gets more time.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 0.0).unwrap_or(1.0))
}

fn assert_reset(mut peer: StdTcpStream) {
  let error = peer.read(&mut [0]).expect_err("the peer sees an ordinary end");
  assert_eq!(error.kind(), ErrorKind::ConnectionReset);
}

/// `TcpConnection.scala:404-418`: the runtime has stopped before the stream registers.
#[test]
fn reset_a_connection_registered_on_a_stopped_runtime() {
  let (runtime, incoming, peer) = accept();
  let (refusals, refused) = channel();
  drop(runtime);
  incoming.register(Box::new(Refusals(refusals)));
  assert_eq!(refused.try_recv().as_deref(), Ok("the Tokio runtime has stopped"));
  assert_reset(peer);
}

/// `TcpConnection.scala:404-418`: the runtime stops between the spawn of the task and its first poll.
#[test]
fn reset_a_connection_whose_task_never_ran() {
  let (runtime, incoming, peer) = accept();
  let (refusals, refused) = channel();
  incoming.register(Box::new(Refusals(refusals)));
  assert!(refused.try_recv().is_err());
  drop(runtime);
  assert_eq!(refused.try_recv().as_deref(), Ok("the Tokio runtime has stopped"));
  assert_reset(peer);
}

/// `TcpConnection.scala:102-106, 404-418`: no stream ever registers.
#[test]
fn reset_a_connection_that_nobody_registers() {
  let (_runtime, incoming, peer) = accept();
  drop(incoming);
  assert_reset(peer);
}
