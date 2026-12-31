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
  panic::panic_any,
  sync::mpsc::{channel, Receiver, Sender},
  task::{Context, Poll, Wake, Waker},
  thread::Thread,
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

/// Keeps the thread of the listener inside `accepted` until the test sends, or goes away.
struct Holds {
  entered: Sender<()>,
  resume: Mutex<Receiver<()>>,
}

impl ConnectionAcceptor for Holds {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {
    self.entered.send(()).expect("the test listens");
    hold(&self.resume);
  }
}

/// Waits until the test sends, or goes away.
fn hold(resume: &Mutex<Receiver<()>>) {
  match resume.lock().expect("no test panics with the receiver").recv() {
    | Ok(()) | Err(_) => {},
  }
}

struct Unparks(Thread);

impl Wake for Unparks {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }
}

type Unbinding = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Polls `unbinding` when it wakes this thread, until it is ready.
fn wait(mut unbinding: Unbinding) {
  let (waker, started) = (Waker::from(Arc::new(Unparks(thread::current()))), Instant::now());
  while unbinding.as_mut().poll(&mut Context::from_waker(&waker)).is_pending() {
    let left = dilated(Duration::from_secs(10)).checked_sub(started.elapsed()).expect("`unbind` wakes who waits");
    thread::park_timeout(left);
  }
}

fn is_pending(unbinding: &mut Unbinding) -> bool {
  unbinding.as_mut().poll(&mut Context::from_waker(Waker::noop())) == Poll::Pending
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
  // The thread waits for a connection by now, without a limit (#3904).
  thread::sleep(dilated(Duration::from_millis(50)));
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
    wait(listener.unbind());
    ended.send(TcpListener::bind(address).map(drop)).expect("the test waits");
  });
  let rebinds = ends.recv_timeout(dilated(Duration::from_secs(10))).expect("`unbind` answers");
  rebinds.expect("the address is free as soon as `unbind` answers");
  unbinding.join().expect("`unbind` does not panic");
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
  wait(listener.unbind());
  assert_eq!(errors(&recorder), 1, "{:?}", recorder.events());
}

/// The payload of a panic whose own drop panics.
struct FrailPayload;

impl Drop for FrailPayload {
  fn drop(&mut self) {
    panic!("the payload fails (expected)");
  }
}

struct PanicsTwice;

impl ConnectionAcceptor for PanicsTwice {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {
    panic_any(FrailPayload);
  }
}

/// The payload belongs to the acceptor, and its drop must not take the report and the end of the listener along (#4090).
#[test]
fn the_end_of_a_listener_survives_the_payload_of_its_panic() {
  let (listener, recorder) = bind();
  let address = listener.address;
  listener.listen(Box::new(PanicsTwice)).expect("it listens");
  // The acceptor may reset the connection before the call comes back.
  drop(TcpStream::connect(address));
  wait_until_free(address);
  wait(listener.unbind());
  assert_eq!(errors(&recorder), 1, "{:?}", recorder.events());
  drop(listener);
  assert_eq!(errors(&recorder), 1, "the thread has ended without another panic: {:?}", recorder.events());
}

/// A listener whose thread is inside its acceptor. A send, or the drop of the sender, lets the thread go on.
fn listen_with_a_held_thread() -> (Arc<StdBoundListener>, Arc<RecordingFlightRecorder>, Sender<()>) {
  let (listener, recorder) = bind();
  let ((entered, enters), (go_on, resume)) = (channel(), channel());
  listener.listen(Box::new(Holds { entered, resume: Mutex::new(resume) })).expect("it listens");
  drop(TcpStream::connect(listener.address));
  enters.recv_timeout(dilated(Duration::from_secs(10))).expect("an accepted connection");
  (Arc::new(listener), recorder, go_on)
}

/// `ServerBinding.unbind` gives every caller the future of one promise (`TcpStages.scala:93-103`), and the address can
/// be bound again once it completes (`TcpSpec.scala:716-723`) (#3896).
#[test]
fn every_caller_of_unbind_waits_until_the_address_is_free() {
  let (listener, recorder, go_on) = listen_with_a_held_thread();
  let first = Arc::clone(&listener);
  let first = thread::spawn(move || wait(first.unbind()));
  while !listener.is_closed.load(Ordering::Acquire) {
    thread::yield_now();
  }
  let mut second = listener.unbind();
  assert!(is_pending(&mut second), "the second `unbind` answers while the thread holds the listener");
  assert!(TcpListener::bind(listener.address).is_err(), "the thread has let go of the address");
  assert_eq!(listener.listen(Box::new(Nobody)), Err("the listener is unbound".to_owned()));
  go_on.send(()).expect("the acceptor waits");
  wait(second);
  drop(TcpListener::bind(listener.address).expect("the address is free as soon as the second `unbind` is ready"));
  first.join().expect("the first `unbind` is ready, too");
  assert!(!is_pending(&mut listener.unbind()), "a late `unbind` has nothing to wait for");
  assert_eq!(errors(&recorder), 0, "{:?}", recorder.events());
}

/// The call of the acceptor cannot wait for its own thread, and its future does not say otherwise (#3896).
#[test]
fn an_unbind_of_the_acceptor_waits_for_the_end_of_its_thread() {
  let (listener, recorder) = bind();
  let (address, kept) = (listener.address, Arc::new(Mutex::new(None)));
  let ((unbound, unbinds), (go_on, resume), (ended, ends)) = (channel(), channel(), channel());
  let resume = Mutex::new(resume);
  let end = move |listener: StdBoundListener| {
    let mut unbinding = listener.unbind();
    let has_waited = is_pending(&mut unbinding);
    unbound.send((listener, unbinding, has_waited)).expect("the test listens");
    hold(&resume);
  };
  let mut held = kept.lock().expect("no test panics with the listener");
  listener.listen(Box::new(Ends { listener: Arc::clone(&kept), end, ended })).expect("it listens");
  *held = Some(listener);
  drop(held);
  drop(TcpStream::connect(address));
  let (listener, mut unbinding, has_waited) =
    unbinds.recv_timeout(dilated(Duration::from_secs(10))).expect("the acceptor waits for its own thread");
  assert!(has_waited && is_pending(&mut unbinding), "`unbind` answers while its caller holds the listener");
  assert!(is_pending(&mut listener.unbind()), "another `unbind` answers while the acceptor holds the listener");
  assert!(TcpListener::bind(address).is_err(), "the thread has let go of the address");
  go_on.send(()).expect("the acceptor waits");
  wait(unbinding);
  drop(TcpListener::bind(address).expect("the address is free as soon as the `unbind` of the acceptor is ready"));
  ends.recv_timeout(dilated(Duration::from_secs(10))).expect("the acceptor comes back");
  assert_eq!(errors(&recorder), 0, "{:?}", recorder.events());
}

#[test]
fn a_drop_answers_an_unbind_that_waits() {
  let (listener, recorder, go_on) = listen_with_a_held_thread();
  let (address, mut unbinding) = (listener.address, listener.unbind());
  let (dropped, drops) = channel();
  let dropping = thread::spawn(move || {
    drop(listener);
    dropped.send(TcpListener::bind(address).map(drop)).expect("the test waits");
  });
  assert!(is_pending(&mut unbinding), "`unbind` answers while the thread holds the listener");
  go_on.send(()).expect("the acceptor waits");
  wait(unbinding);
  let rebinds = drops.recv_timeout(dilated(Duration::from_secs(10))).expect("the drop returns");
  rebinds.expect("the address is free as soon as the drop returns");
  dropping.join().expect("the drop does not panic");
  assert_eq!(recorder.events().iter().filter(|event| *event == "transport_stopped:closed").count(), 1);
}

#[test]
fn an_unbind_before_listen_is_ready_at_once() {
  let (listener, _) = bind();
  assert!(!is_pending(&mut listener.unbind()), "nobody holds the listener");
  drop(TcpListener::bind(listener.address).expect("the address is free"));
  assert!(!is_pending(&mut listener.unbind()), "nobody holds the listener");
}
