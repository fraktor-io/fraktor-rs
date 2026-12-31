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
  net::{SocketAddr, TcpListener, TcpStream},
  sync::mpsc::{channel, Sender},
  task::{Context, Poll, Waker},
};

use fraktor_remote_port::tcp::RemoteTcpIncomingPort;
use tokio::runtime::{Builder, Runtime};

use super::*;
use crate::TokioBindConfig;

struct Nobody;

impl ConnectionAcceptor for Nobody {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {}
}

type Unbinding = Pin<Box<dyn Future<Output = ()> + Send>>;

fn is_pending(unbinding: &mut Unbinding) -> bool {
  unbinding.as_mut().poll(&mut Context::from_waker(Waker::noop())) == Poll::Pending
}

/// Unbinds its listener twice from the task that accepts, and hands out each future with whether it waits. It gets no
/// connection afterwards.
struct Unbinds {
  listener: Arc<Mutex<Option<TokioBoundListener>>>,
  unbound: Sender<(TokioBoundListener, [(Unbinding, bool); 2])>,
}

impl ConnectionAcceptor for Unbinds {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {
    let listener = self.listener.lock().expect("no test panics with the listener").take().expect("one connection");
    let unbindings = [(); 2].map(|()| {
      let mut unbinding = listener.unbind();
      let waits = is_pending(&mut unbinding);
      (unbinding, waits)
    });
    self.unbound.send((listener, unbindings)).expect("the test listens");
  }
}

struct Panics;

impl ConnectionAcceptor for Panics {
  fn accepted(&self, _: Box<dyn RemoteTcpIncomingPort>) {
    panic!("the acceptor fails");
  }
}

/// Keeps the errors.
#[derive(Default)]
struct Errors(Mutex<Vec<String>>);

impl RemoteFlightRecorderPort for Errors {
  fn transport_lifecycle(&self, _: &str, _: &str) {}

  fn handshake(&self, _: &str, _: Option<u64>) {}

  fn quarantine(&self, _: &str, _: u64) {}

  fn compression_table_updated(&self, _: u64, _: u8) {}

  fn transport_error(&self, _: &str, error: &str) {
    self.0.lock().expect("no test panics with the errors").push(error.to_owned());
  }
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

/// A listener whose task is parked in `accept`.
fn listen() -> (Runtime, TokioBoundListener, SocketAddr) {
  let (runtime, listener, address) = bind();
  listener.listen(Box::new(Nobody)).expect("it listens");
  poll(&runtime);
  (runtime, listener, address)
}

/// `ServerBinding.unbind` gives every caller the future of one promise (`TcpStages.scala:93-103`), and the address can
/// be bound again once it completes (`TcpSpec.scala:716-723`) (#3896).
#[test]
fn every_caller_of_unbind_waits_until_the_address_is_free() {
  let (runtime, listener, address) = listen();
  let (mut first, mut second) = (listener.unbind(), listener.unbind());
  assert!(TcpListener::bind(address).is_err(), "the task has let go of the address");
  assert!(is_pending(&mut first), "the first `unbind` answers while the task holds the listener");
  assert!(is_pending(&mut second), "the second `unbind` answers while the task holds the listener");
  assert_eq!(listener.listen(Box::new(Nobody)), Err("the listener is unbound".to_owned()));
  runtime.block_on(second);
  drop(TcpListener::bind(address).expect("the address is free as soon as the second `unbind` is ready"));
  runtime.block_on(first);
  assert!(!is_pending(&mut listener.unbind()), "a late `unbind` has nothing to wait for");
}

/// The task that accepts cannot wait for its own end, and none of its futures says otherwise (#3896).
#[test]
fn an_unbind_of_the_acceptor_waits_for_the_end_of_its_task() {
  let (runtime, mut listener, address) = bind();
  let errors = Arc::new(Errors::default());
  listener.recorder = Arc::clone(&errors) as Recorder;
  let (kept, (unbound, unbinds)) = (Arc::new(Mutex::new(None)), channel());
  listener.listen(Box::new(Unbinds { listener: Arc::clone(&kept), unbound })).expect("it listens");
  *kept.lock().expect("no test panics with the listener") = Some(listener);
  let peers = [(); 2].map(|()| TcpStream::connect(address).expect("a connection"));
  let (_listener, [(first, first_waits), (second, second_waits)]) = runtime.block_on(async {
    loop {
      if let Ok(unbound) = unbinds.try_recv() {
        break unbound;
      }
      yield_now().await;
    }
  });
  assert!(first_waits, "the first `unbind` answers inside of `accepted`");
  assert!(second_waits, "the second `unbind` answers inside of `accepted`");
  runtime.block_on(second);
  drop(TcpListener::bind(address).expect("the address is free as soon as the second `unbind` is ready"));
  runtime.block_on(first);
  let errors = errors.0.lock().expect("no test panics with the errors");
  assert!(errors.is_empty(), "the acceptor gets a connection after its `unbind`: {errors:?}");
  drop(peers);
}

#[test]
fn a_drop_answers_an_unbind_that_waits() {
  let (runtime, listener, address) = listen();
  let mut unbindings = [listener.unbind(), listener.unbind()];
  drop(listener);
  assert!(unbindings.iter_mut().all(is_pending), "an `unbind` answers while the task holds the listener");
  let [first, second] = unbindings;
  runtime.block_on(second);
  drop(TcpListener::bind(address).expect("the address is free"));
  runtime.block_on(first);
}

#[test]
fn the_end_of_the_runtime_answers_an_unbind_that_waits() {
  let (runtime, listener, address) = listen();
  let mut unbindings = [listener.unbind(), listener.unbind()];
  assert!(unbindings.iter_mut().all(is_pending), "an `unbind` answers while the task holds the listener");
  drop(runtime);
  assert!(!unbindings.iter_mut().any(is_pending), "nobody will ever answer");
  drop(TcpListener::bind(address).expect("the address is free"));
}

#[test]
fn the_end_of_a_listener_tells_of_its_panic() {
  let (runtime, mut listener, address) = bind();
  let errors = Arc::new(Errors::default());
  listener.recorder = Arc::clone(&errors) as Recorder;
  listener.listen(Box::new(Panics)).expect("it listens");
  let peer = TcpStream::connect(address).expect("a connection");
  runtime.block_on(async {
    while listener.release.has_changed().is_ok() {
      yield_now().await;
    }
  });
  runtime.block_on(listener.unbind());
  runtime.block_on(listener.unbind());
  let errors = errors.0.lock().expect("no test panics with the errors");
  assert!(matches!(&errors[..], [error] if error.contains("the acceptor fails")), "{errors:?}");
  drop(TcpListener::bind(address).expect("the address is free"));
  drop(peer);
}
