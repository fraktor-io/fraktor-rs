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

//! The TCP extension on `StdTcpTransport`, in an actor system with threads and on the loopback of the host.

use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_adaptor_std::io::tcp::StdTcpTransport;
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  bytes::byte_string::ByteString,
  io::{
    manager_ref,
    tcp::protocol::{
      Bind, CloseCommand, Connect, ConnectionClosed, Register, TcpCommand, TcpEvent, Write, WriteAck, WriteCommand,
    },
    tcp::{TcpExtensionId, TcpSettings},
  },
  message::Message,
};
use fraktor_actor_port::io::errors::{IoError, IoErrorKind};
use fraktor_actor_port::io::ids::{AcceptedId, ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::requests::{CloseMode, ConnectRequest, Interest, ListenRequest};
use fraktor_actor_port::io::{
  AcceptedTcpStream, IoEvent, IoEventSink, IoSelector, TcpListenerChannel, TcpStreamChannel, TcpTransport,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// More than the buffers of the host take at once, so the writer has to wait for room.
const LARGE: usize = 4 * 1024 * 1024;

/// What a writer hears of its write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Written;

/// The longest wait of a method that scales it by the time factor itself.
const LIMIT: Duration = Duration::from_secs(20);

/// The longest wait of a method that takes it as it is.
fn wait() -> Duration {
  TestTimeFactor::from_env().dilated(LIMIT)
}

/// Tells the test that a selector has released its sink, which it does after its last socket has closed.
struct Ended(Sender<()>);

impl Drop for Ended {
  fn drop(&mut self) {
    // A test that has failed waits no more.
    self.0.send(()).unwrap_or(());
  }
}

/// A sink that goes with its selector.
struct WatchedSink {
  sink: Box<dyn IoEventSink>,
  _ended: Ended,
}

impl IoEventSink for WatchedSink {
  fn post(&self, event: IoEvent) {
    self.sink.post(event);
  }
}

/// `StdTcpTransport` whose selector tells when it has ended.
struct WatchedTransport(Sender<()>);

impl TcpTransport for WatchedTransport {
  fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError> {
    let sink = WatchedSink { sink, _ended: Ended(self.0.clone()) };
    StdTcpTransport::new().open_selector(id, Box::new(sink))
  }
}

type SharedSelector = Arc<dyn IoSelector>;

/// A selector that ignores its shutdown, and so keeps its sockets.
struct DeafSelector(SharedSelector);

impl IoSelector for DeafSelector {
  fn bind(
    &self,
    key: ChannelKey,
    op: OperationId,
    request: ListenRequest,
  ) -> Result<Box<dyn TcpListenerChannel>, IoError> {
    self.0.bind(key, op, request)
  }

  fn connect(
    &self,
    key: ChannelKey,
    op: OperationId,
    request: ConnectRequest,
  ) -> Result<Box<dyn TcpStreamChannel>, IoError> {
    self.0.connect(key, op, request)
  }

  fn finish_connect(&self, key: ChannelKey, op: OperationId) -> Result<(), IoError> {
    self.0.finish_connect(key, op)
  }

  fn take_accepted(&self, id: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>> {
    self.0.take_accepted(id)
  }

  fn adopt(
    &self,
    key: ChannelKey,
    op: OperationId,
    stream: Box<dyn AcceptedTcpStream>,
    options: SocketOptions,
  ) -> Result<Box<dyn TcpStreamChannel>, IoError> {
    self.0.adopt(key, op, stream, options)
  }

  fn set_interest(&self, key: ChannelKey, interest: Interest, op: Option<OperationId>) -> Result<(), IoError> {
    self.0.set_interest(key, interest, op)
  }

  fn cancel_and_close(&self, key: ChannelKey, mode: CloseMode) {
    self.0.cancel_and_close(key, mode);
  }

  fn shutdown(&self) {}
}

/// A watched transport whose selectors ignore their shutdown. The test gets each of them, to end it itself.
struct DeafTransport {
  transport: WatchedTransport,
  opened: Sender<SharedSelector>,
}

impl TcpTransport for DeafTransport {
  fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError> {
    let selector = SharedSelector::from(self.transport.open_selector(id, sink)?);
    self.opened.send(Arc::clone(&selector)).expect("the test waits for the selector");
    Ok(Box::new(DeafSelector(selector)))
  }
}

/// Waits until the only selector of a system has closed its sockets, after which `endpoint` is free.
fn expect_free(endpoint: SocketAddr, ended: &Receiver<()>, limit: Duration) -> Result<(), RecvTimeoutError> {
  ended.recv_timeout(limit)?;
  drop(TcpListener::bind(endpoint).expect("the address is free"));
  Ok(())
}

/// An actor of a connection, and the handler that is registered at it.
type Side = (ActorRef, TestProbe);

struct Setup {
  spec: FraktorSpec,
  io: ActorRef,
  listener: ActorRef,
  endpoint: SocketAddr,
  bind_handler: TestProbe,
}

impl Setup {
  /// Listens on a free port of the loopback.
  fn new(name: &str, transport: impl TcpTransport + 'static) -> Self {
    let mut spec = FraktorSpec::new(name);
    let id = TcpExtensionId::new(TcpSettings::new(), Box::new(transport));
    let io = manager_ref(&id, spec.system_mut()).expect("the extension starts");
    let mut commander = TestProbe::new(spec.system_mut());
    let bind_handler = TestProbe::new(spec.system_mut());
    let bind = Bind::new(bind_handler.ref_handle(), (Ipv4Addr::LOCALHOST, 0).into());
    commander.send(&io, TcpCommand::Bind(bind));
    let answer = commander.receive_one(wait()).expect("a bind is answered");
    let endpoint = match answer.message().downcast_ref::<TcpEvent>() {
      | Some(TcpEvent::Bound(endpoint)) => *endpoint,
      | other => panic!("{other:?} is no bound listener"),
    };
    assert_ne!(endpoint.port(), 0, "the host chose a port");
    Self { spec, io, listener: answer.sender().clone(), endpoint, bind_handler }
  }

  fn probe(&mut self) -> TestProbe {
    TestProbe::new(self.spec.system_mut())
  }

  /// Registers a handler at the connection that `probe` hears of.
  fn register(&mut self, connected: (SocketAddr, SocketAddr, ActorRef)) -> Side {
    let handler = self.probe();
    connected.2.tell(TcpCommand::Register(Register::new(handler.ref_handle())), connected.2.no_sender());
    (connected.2, handler)
  }

  /// The client side and the server side of a new connection.
  fn establish(&mut self) -> (Side, Side) {
    let mut commander = self.probe();
    commander.send(&self.io, TcpCommand::Connect(Connect::new(self.endpoint)));
    let client = expect_connected(&mut commander);
    let server = expect_connected(&mut self.bind_handler);
    assert_eq!((client.0, client.1), (self.endpoint, server.0), "both sides see the same addresses");
    assert_eq!(server.1, self.endpoint);
    (self.register(client), self.register(server))
  }

  /// Waits until `actors` have ended.
  fn expect_end_of(&mut self, actors: &[&ActorRef]) {
    let mut watcher = self.probe();
    for actor in actors {
      watcher.watch(actor);
      watcher.expect_terminated(actor, LIMIT);
    }
  }
}

/// The remote and the local address of a new connection, and its actor.
fn expect_connected(probe: &mut TestProbe) -> (SocketAddr, SocketAddr, ActorRef) {
  let answer = probe.receive_one(wait()).expect("a connect is answered");
  match answer.message().downcast_ref::<TcpEvent>() {
    | Some(TcpEvent::Connected { remote, local }) => (*remote, *local, answer.sender().clone()),
    | other => panic!("{other:?} is no connection"),
  }
}

/// Writes `bytes` from one side, and waits until the other one has them.
fn carry(bytes: &[u8], (from, writer): &mut Side, reader: &mut TestProbe) {
  let write = Write::new(ByteString::from_array(bytes, 0, bytes.len())).with_ack(WriteAck::Ack(Message::new(Written)));
  writer.send(from, TcpCommand::Write(WriteCommand::from(write)));
  let mut received = Vec::new();
  while received.len() < bytes.len() {
    match reader.expect_msg_type_within::<TcpEvent>(LIMIT) {
      | TcpEvent::Received(part) => received.extend(part.to_vec()),
      | other => panic!("{other:?} has no bytes"),
    }
  }
  assert!(received == bytes, "the bytes come in their order");
  assert_eq!(writer.expect_msg_type_within::<Written>(LIMIT), Written);
}

fn expect_end(probe: &mut TestProbe) -> ConnectionClosed {
  probe.expect_msg_type_within::<ConnectionClosed>(LIMIT)
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should allow connecting to and disconnecting from the test server"
// - "... properly complete one client/server request/response cycle"
#[test]
fn carries_bytes_between_actors_over_real_sockets() {
  let mut setup = Setup::new("TcpStdChat", StdTcpTransport::new());
  let (mut client, mut server) = setup.establish();
  carry(b"Captain on the bridge!", &mut client, &mut server.1);
  carry(b"For the king!", &mut server, &mut client.1);
  let large: Vec<u8> = (0..LARGE).map(|at| (at % 251) as u8).collect();
  carry(&large, &mut client, &mut server.1);

  server.1.send(&server.0, CloseCommand::Close);

  assert_eq!(expect_end(&mut server.1), ConnectionClosed::Closed);
  assert_eq!(expect_end(&mut client.1), ConnectionClosed::PeerClosed);
  setup.expect_end_of(&[&client.0, &server.0]);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "... properly handle connection abort from client side after chit-chat"
#[test]
fn resets_the_other_side_of_an_aborted_connection() {
  let mut setup = Setup::new("TcpStdAbort", StdTcpTransport::new());
  let (mut client, mut server) = setup.establish();
  carry(b"ping", &mut client, &mut server.1);

  client.1.send(&client.0, CloseCommand::Abort);

  assert_eq!(expect_end(&mut client.1), ConnectionClosed::Aborted);
  let end = expect_end(&mut server.1);
  assert_eq!(end.error_cause().map(|cause| cause.kind()), Some(IoErrorKind::ConnectionReset), "{end:?}");
  setup.expect_end_of(&[&client.0, &server.0]);
  setup.spec.terminate();
}

#[test]
fn frees_the_address_when_the_system_ends() {
  let (sender, ended) = channel();
  let mut setup = Setup::new("TcpStdEnd", WatchedTransport(sender));
  let (_client, _server) = setup.establish();
  let (listener, endpoint) = (setup.listener.clone(), setup.endpoint);
  setup.spec.terminate();
  assert!(listener.is_terminated(), "the listener has ended");
  assert_eq!(expect_free(endpoint, &ended, wait()), Ok(()), "the selector closes its sockets");
}

/// The test above turns red for a selector that stays: its end never comes.
#[test]
fn notices_a_selector_that_ignores_the_end_of_the_system() {
  let (sender, ended) = channel();
  let (opened, selectors) = channel();
  let mut setup = Setup::new("TcpStdDeaf", DeafTransport { transport: WatchedTransport(sender), opened });
  let endpoint = setup.endpoint;
  setup.spec.terminate();
  let brief = TestTimeFactor::from_env().dilated(Duration::from_millis(500));
  assert_eq!(expect_free(endpoint, &ended, brief), Err(RecvTimeoutError::Timeout), "the selector is still there");

  selectors.recv_timeout(wait()).expect("the system opened a selector").shutdown();
  assert_eq!(expect_free(endpoint, &ended, wait()), Ok(()), "the selector closes its sockets");
}
