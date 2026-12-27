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
  net::TcpListener,
  sync::mpsc::{channel, Sender},
  time::Instant,
};

use fraktor_remote_port::tcp::RemoteTcpIncomingPort;

use super::*;
use crate::{tcp::TcpBindConfig, RecordingFlightRecorder};

struct Nobody;

impl ConnectionAcceptor for Nobody {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {}
}

struct Panics(Sender<()>);

impl ConnectionAcceptor for Panics {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {
    self.0.send(()).expect("the test listens");
    panic!("the acceptor fails");
  }
}

/// `duration` times `FRAKTOR_TEST_TIME_FACTOR`, so that a slow host gets more time.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 0.0).unwrap_or(1.0))
}

fn bind() -> (StdBoundListener, Arc<RecordingFlightRecorder>) {
  let recorder = Arc::new(RecordingFlightRecorder::new());
  let listener = StdTcpListener::bind(&TcpBindConfig::new("127.0.0.1", 0), &*recorder).expect("bind");
  (StdBoundListener::new(listener, Arc::clone(&recorder) as Recorder), recorder)
}

fn errors(recorder: &RecordingFlightRecorder) -> usize {
  recorder.events().iter().filter(|event| event.contains("error")).count()
}

#[test]
fn a_thread_that_does_not_start_is_an_error() {
  let (listener, recorder) = bind();
  // No host has the address space for this stack.
  let builder = Builder::new().stack_size(1 << 60);
  let error = listener.listen_on(builder, Box::new(Nobody)).expect_err("the thread starts");
  assert!(error.starts_with("the thread of the listener does not start: "), "{error}");
  assert_eq!(errors(&recorder), 1, "{:?}", recorder.events());
  drop(TcpListener::bind(listener.address).expect("the address is free"));
  assert_eq!(listener.listen(Box::new(Nobody)), Err("the listener is unbound".to_owned()));
}

#[test]
fn a_listener_that_is_dropped_stops_its_thread() {
  let (listener, _) = bind();
  let address = listener.address;
  listener.listen(Box::new(Nobody)).expect("it listens");
  assert_eq!(listener.listen(Box::new(Nobody)), Ok(()), "it listens already");
  drop(listener);
  let started = Instant::now();
  while let Err(error) = TcpListener::bind(address) {
    assert!(started.elapsed() < dilated(Duration::from_secs(10)), "{error}");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

#[test]
fn the_end_of_a_listener_tells_of_its_panic() {
  let (listener, recorder) = bind();
  let (accepted, accepts) = channel();
  listener.listen(Box::new(Panics(accepted))).expect("it listens");
  drop(TcpStream::connect(listener.address).expect("a connection"));
  accepts.recv_timeout(dilated(Duration::from_secs(10))).expect("an accepted connection");
  drop(listener.unbind());
  assert_eq!(errors(&recorder), 1, "{:?}", recorder.events());
}
