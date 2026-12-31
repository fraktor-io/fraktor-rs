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

//! A node whose connections run as streams, on the `std` or on the Tokio adaptor.

use std::{
  future::Future,
  net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
  pin::pin,
  sync::Arc,
  task::{Context, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  bytes::byte_string::ByteString,
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_remote::{StdRemoteBundle, TokioRemoteBundle};
use fraktor_remote_adaptor_std::{
  tcp::{stream::StdBoundListener, StdTcpListener},
  RecordingFlightRecorder,
};
use fraktor_remote_adaptor_tokio::tcp::{
  stream::{TokioBoundListener, TokioTcpConnector},
  TokioTcpListener,
};
use fraktor_remote_kernel::kernel::artery::{
  artery_settings::{AdvancedSettings, AdvancedValues, ArterySettings, ArteryTransport, ArteryValues},
  tcp::ConnectionFlows,
};
use fraktor_remote_port::tcp::{RemoteTcpIncomingPort, RemoteTcpListenerPort};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  io::tcp::TcpConnectionHandle,
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
  traversal::Keep,
};
use rustls::Connection;
use tokio::{
  runtime::{Handle, Runtime},
  time::timeout,
};

use super::{
  super::remote_tls::{dilated, patience, Engines},
  Input, Output, Peer,
};

/// The host that every node binds to, and that the certificates name.
/// The address of the listeners. A stranger may listen at the same port of `localhost`, which can be `::1`.
pub(crate) const HOST: &str = "127.0.0.1";

pub(crate) type ConnectionFlow = Flow<ByteString, ByteString, TcpConnectionHandle>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Adaptor {
  Std,
  Tokio,
}

enum Listener {
  Std(StdTcpListener),
  Tokio(TokioTcpListener),
}

/// The actor system of the streams, with the sockets of one adaptor.
///
/// Rust drops the fields in this order. The runtime comes last, because it carries the sockets of the others.
pub(crate) struct Node {
  adaptor: Adaptor,
  materializer: StreamMaterializer,
  system: ActorSystem,
  listener: Listener,
  handle: Handle,
  /// `None` once it has stopped.
  runtime: Option<Runtime>,
}

/// The stream of a connection.
pub(crate) struct StreamedConnection {
  pub(crate) handle: TcpConnectionHandle,
  pub(crate) input: Input,
  pub(crate) output: Output,
}

/// Waits until `holds`, as long as a test waits for an answer.
pub(crate) fn eventually(what: &str, holds: impl Fn() -> bool) {
  let started = Instant::now();
  while !holds() {
    assert!(started.elapsed() < patience(), "{what}");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

/// Polls `work` until it is over, as long as a test waits. Returns whether it is over, for a drop, which must not panic
/// a second time.
pub(crate) fn is_over_in_time(work: impl Future<Output = ()>) -> bool {
  let (mut work, started) = (pin!(work), Instant::now());
  while work.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending() {
    if started.elapsed() > patience() {
      return false;
    }
    thread::sleep(dilated(Duration::from_millis(1)));
  }
  true
}

pub(crate) fn settings(is_tls: bool, change: impl FnOnce(&mut AdvancedValues)) -> ArterySettings {
  let transport = if is_tls { ArteryTransport::TlsTcp } else { ArteryTransport::Tcp };
  let mut advanced = AdvancedValues::default();
  advanced.tcp.connection_timeout = patience();
  change(&mut advanced);
  let advanced = AdvancedSettings::new(advanced).expect("valid settings");
  ArterySettings::from_values(ArteryValues { transport, ..ArteryValues::default() }, advanced).expect("valid settings")
}

fn start_system() -> (ActorSystem, StreamMaterializer) {
  let boundary = Arc::new(ChannelBoundary::new());
  let default = boundary.default_dispatcher_executor_factory().expect("default executor");
  let internal = boundary.internal_dispatcher_executor_factory().expect("internal executor");
  let remote = boundary.default_dispatcher_executor_factory().expect("remote executor");
  let dispatchers = Dispatchers::with_defaults()
    .with_executor("pekko.remote.default-remote-dispatcher", remote, Throughput::new(5))
    .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let system = ActorSystem::with_setup("RemoteStreamSpec", boundary, setup);
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  (system, materializer)
}

impl Node {
  pub(crate) fn start(adaptor: Adaptor) -> Self {
    let runtime = Runtime::new().expect("runtime");
    let (settings, recorder) = (settings(false, |_| {}), RecordingFlightRecorder::new());
    let listener = match adaptor {
      | Adaptor::Std => Listener::Std(
        StdTcpListener::bind(&StdRemoteBundle::bind_config("127.0.0.1", 0, &settings).expect("bind config"), &recorder)
          .expect("bind"),
      ),
      | Adaptor::Tokio => {
        let config = TokioRemoteBundle::bind_config("127.0.0.1", 0, &settings).expect("bind config");
        Listener::Tokio(runtime.block_on(TokioTcpListener::bind(&config, &recorder)).expect("bind"))
      },
    };
    let (system, materializer) = start_system();
    Self { adaptor, materializer, system, listener, handle: runtime.handle().clone(), runtime: Some(runtime) }
  }

  /// The flows that the bundle makes for `settings`.
  pub(crate) fn flows(&self, settings: &ArterySettings, engines: Option<Engines>) -> ConnectionFlows {
    let flows = match self.adaptor {
      | Adaptor::Std => StdRemoteBundle::connection_flows(settings, engines),
      | Adaptor::Tokio => {
        let connector = TokioTcpConnector::new(self.handle.clone());
        TokioRemoteBundle::connection_flows(settings, engines, connector)
      },
    };
    flows.expect("engines for TLS")
  }

  pub(crate) fn run(&self, flow: ConnectionFlow) -> StreamedConnection {
    let (input, output) = (Input::default(), Output::default());
    let graph = Source::from_publisher(Arc::new(input.clone()))
      .via_mat(flow, Keep::right)
      .to(Sink::from_subscriber(Arc::new(output.clone())));
    StreamedConnection { handle: graph.run(&self.materializer).expect("a running stream"), input, output }
  }

  /// Connects to a listener that hands the socket to `peer`.
  pub(crate) fn connect(&self, flows: &ConnectionFlows, peer: Option<Connection>) -> (StreamedConnection, Peer) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a listener of the peer");
    let port = listener.local_addr().expect("address").port();
    let connection = self.run(flows.outbound(HOST, port));
    let (stream, _) = listener.accept().expect("a connection");
    (connection, Peer::new(stream, peer))
  }

  /// Connects to a port that nobody listens on.
  pub(crate) fn refused(&self, flows: &ConnectionFlows) -> StreamedConnection {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free port");
    let port = listener.local_addr().expect("address").port();
    drop(listener);
    self.run(flows.outbound(HOST, port))
  }

  /// A new listener for a transport, and its port.
  pub(crate) fn bind(&self, recorder: &Arc<RecordingFlightRecorder>) -> (Box<dyn RemoteTcpListenerPort>, u16) {
    let (settings, recorder) = (settings(false, |_| {}), Arc::clone(recorder));
    match self.adaptor {
      | Adaptor::Std => {
        let config = StdRemoteBundle::bind_config(HOST, 0, &settings).expect("bind config");
        let listener = StdTcpListener::bind(&config, &*recorder).expect("bind");
        let port = listener.bind_port();
        (Box::new(StdBoundListener::new(listener, recorder)), port)
      },
      | Adaptor::Tokio => {
        let config = TokioRemoteBundle::bind_config(HOST, 0, &settings).expect("bind config");
        let listener = self.handle.block_on(TokioTcpListener::bind(&config, &*recorder)).expect("bind");
        let port = listener.bind_port();
        (Box::new(TokioBoundListener::new(listener, recorder, self.handle.clone())), port)
      },
    }
  }

  /// The address of the listener.
  pub(crate) fn address(&self) -> SocketAddr {
    let port = match &self.listener {
      | Listener::Std(listener) => listener.bind_port(),
      | Listener::Tokio(listener) => listener.bind_port(),
    };
    (Ipv4Addr::LOCALHOST, port).into()
  }

  pub(crate) fn accept_incoming(&self) -> (Box<dyn RemoteTcpIncomingPort>, TcpStream) {
    let stream = TcpStream::connect(self.address()).expect("a connection of the peer");
    let incoming: Box<dyn RemoteTcpIncomingPort> = match &self.listener {
      | Listener::Std(listener) => Box::new(listener.accept_incoming().expect("accept")),
      | Listener::Tokio(listener) => Box::new(self.handle.block_on(listener.accept_incoming()).expect("accept")),
    };
    (incoming, stream)
  }

  /// Accepts a connection of `peer`.
  pub(crate) fn accept(&self, flows: &ConnectionFlows, peer: Option<Connection>) -> (StreamedConnection, Peer) {
    let (incoming, stream) = self.accept_incoming();
    let connection = self.run(flows.inbound(incoming, HOST, self.address().port()));
    (connection, Peer::new(stream, peer))
  }

  pub(crate) fn block_on(&self, work: impl Future<Output = ()>) {
    self.handle.block_on(async { timeout(patience(), work).await.expect("the work ends") });
  }

  pub(crate) const fn system(&self) -> &ActorSystem {
    &self.system
  }

  pub(crate) const fn materializer(&self) -> &StreamMaterializer {
    &self.materializer
  }

  /// Ends every stream of the node (`Materializer.shutdown`).
  pub(crate) fn shut_down_streams(&self) {
    self.materializer.shutdown();
  }

  /// Stops the Tokio runtime under the connections.
  pub(crate) fn stop_runtime(&mut self) {
    self.runtime.take().expect("a running runtime").shutdown_background();
  }
}

impl Drop for Node {
  /// Ends the streams and waits for the end of the system, so that no stream is left when the runtime stops under its
  /// connection (#3868). The drop of a system may leave its end to other threads.
  fn drop(&mut self) {
    self.materializer.shutdown();
    let ended = self.system.terminate().try_await_result(patience());
    assert!(ended.is_ok() || thread::panicking(), "the system does not end: {ended:?}");
  }
}

impl StreamedConnection {
  /// Waits for one message in each direction, so that the handshake is over on both sides.
  pub(crate) fn greet(&self, peer: &Peer) {
    peer.send(b"!");
    assert!(self.input.offer(b"!"), "the connection cancels its input");
    eventually("no greeting", || self.output.len() == 1 && peer.len() == 1);
  }

  pub(crate) fn failure(&self) -> String {
    eventually("the output does not end", || self.output.end().is_some());
    self.output.end().and_then(Result::err).expect("a failed output")
  }
}
