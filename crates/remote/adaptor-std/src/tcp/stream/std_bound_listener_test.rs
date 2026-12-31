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
  net::{TcpListener, TcpStream},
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

/// Waits until nobody listens at `address` any more.
fn wait_until_free(address: SocketAddr) {
  let started = Instant::now();
  while let Err(error) = TcpListener::bind(address) {
    assert!(started.elapsed() < dilated(Duration::from_secs(10)), "{address} is not free: {error}");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

/// A listener that knows only an address where nobody answers, and the address where it listens. No connection that it
/// opens itself can reach it, as in a process without a free file descriptor (#3832).
fn listen_out_of_reach() -> (StdBoundListener, SocketAddr, Arc<RecordingFlightRecorder>) {
  let (mut listener, recorder) = bind();
  let nobody = TcpListener::bind("127.0.0.1:0").and_then(|unused| unused.local_addr()).expect("a free address");
  let address = replace(&mut listener.address, nobody);
  listener.listen(Box::new(Nobody)).expect("it listens");
  (listener, address, recorder)
}

#[test]
fn a_listener_that_is_dropped_stops_its_thread() {
  let (listener, _) = bind();
  let address = listener.address;
  listener.listen(Box::new(Nobody)).expect("it listens");
  assert_eq!(listener.listen(Box::new(Nobody)), Ok(()), "it listens already");
  drop(listener);
  drop(TcpListener::bind(address).expect("the address is free as soon as the drop returns"));
}

#[test]
fn unbind_ends_the_thread_without_a_connection() {
  let (listener, address, recorder) = listen_out_of_reach();
  let (ended, ends) = channel();
  let unbinding = thread::spawn(move || {
    drop(listener.unbind());
    ended.send(()).expect("the test waits");
  });
  ends.recv_timeout(dilated(Duration::from_secs(10))).expect("`unbind` returns");
  unbinding.join().expect("`unbind` does not panic");
  drop(TcpListener::bind(address).expect("the address is free as soon as `unbind` returns"));
  assert_eq!(recorder.events().last().map(String::as_str), Some("transport_stopped:closed"));
}

#[test]
fn a_drop_ends_the_thread_without_a_connection() {
  let (listener, address, recorder) = listen_out_of_reach();
  let (ended, ends) = channel();
  let dropping = thread::spawn(move || {
    drop(listener);
    ended.send(()).expect("the test waits");
  });
  ends.recv_timeout(dilated(Duration::from_secs(10))).expect("the drop returns");
  dropping.join().expect("the drop does not panic");
  drop(TcpListener::bind(address).expect("the address is free as soon as the drop returns"));
  assert_eq!(recorder.events().last().map(String::as_str), Some("transport_stopped:closed"));
}

/// Takes the listener that accepts, and does something with it on the thread of the listener.
struct Ends<F> {
  listener: Arc<Mutex<Option<StdBoundListener>>>,
  end: F,
  ended: Sender<()>,
}

impl<F: Fn(StdBoundListener) + Send + Sync> ConnectionAcceptor for Ends<F> {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {
    let listener = self.listener.lock().expect("no test panics with the listener").take();
    (self.end)(listener.expect("one connection"));
    self.ended.send(()).expect("the test listens");
  }
}

/// Lets the acceptor of a listener do `end` with it. That must come back, and free the address without an error.
fn assert_an_acceptor_may(end: impl Fn(StdBoundListener) + Send + Sync + 'static) {
  let (listener, recorder) = bind();
  let (address, kept, (ended, ends)) = (listener.address, Arc::new(Mutex::new(None)), channel());
  let mut held = kept.lock().expect("no test panics with the listener");
  listener.listen(Box::new(Ends { listener: Arc::clone(&kept), end, ended })).expect("it listens");
  *held = Some(listener);
  drop(held);
  // The acceptor may reset the connection before the call comes back.
  drop(TcpStream::connect(address));
  ends.recv_timeout(dilated(Duration::from_secs(10))).expect("the acceptor waits for its own thread");
  wait_until_free(address);
  assert_eq!(errors(&recorder), 0, "{:?}", recorder.events());
}

/// The acceptor of a transport may hold the last reference to it, and then drops the listener on its own thread.
#[test]
fn an_acceptor_may_drop_its_listener() {
  assert_an_acceptor_may(drop);
}

/// The drop of a transport unbinds its listener, also when the acceptor has the last reference (#3868).
#[test]
fn an_acceptor_may_unbind_its_listener() {
  assert_an_acceptor_may(|listener| drop(listener.unbind()));
}

#[test]
fn the_end_of_a_listener_tells_of_its_panic() {
  let (listener, recorder) = bind();
  let (accepted, accepts) = channel();
  listener.listen(Box::new(Panics(accepted))).expect("it listens");
  // The acceptor may reset the connection before the call comes back.
  drop(TcpStream::connect(listener.address));
  accepts.recv_timeout(dilated(Duration::from_secs(10))).expect("an accepted connection");
  drop(listener.unbind());
  assert_eq!(errors(&recorder), 1, "{:?}", recorder.events());
}
