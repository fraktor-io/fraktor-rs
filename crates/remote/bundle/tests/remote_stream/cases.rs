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

//! What the contract leaves out: large payloads, the questions to the engine provider, alerts, and connections
//! that never open.

use std::{
  io::{copy, sink, ErrorKind, Read},
  sync::{mpsc, Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_remote_adaptor_std::tls::RustlsEngineProvider;
use fraktor_remote_kernel::kernel::artery::tcp::ConnectionFlows;
use fraktor_remote_port::{
  tcp::{
    ConnectTarget, ConnectionCloseCommand, ConnectionEvent, RemoteTcpConnectionPort, RemoteTcpConnectorPort,
    RemoteTcpObserver,
  },
  tls::TlsSession,
};
use rustls::{
  pki_types::ServerName, version::TLS12, version::TLS13, AlertDescription, ClientConnection, Connection, Error,
  ServerConnection, SupportedProtocolVersion,
};

use super::{
  super::remote_tls::{dilated, patience, Certificates, Engines, Identity},
  eventually,
  node::{settings, HOST},
  Adaptor, Node, Peer, Seen,
};

type Version = &'static SupportedProtocolVersion;

const ADAPTORS: [Adaptor; 2] = [Adaptor::Std, Adaptor::Tokio];

fn engines(certificates: &Certificates, client: &Identity, version: Version) -> Engines {
  Arc::new(RustlsEngineProvider::new(
    certificates.server_config(&certificates.server, version),
    certificates.client_config(Some(client), version),
  ))
}

fn server(certificates: &Certificates, version: Version) -> Connection {
  let config = certificates.server_config(&certificates.server, version);
  ServerConnection::new(config).expect("server").into()
}

fn client(certificates: &Certificates, own: Option<&Identity>, version: Version) -> Connection {
  let name = ServerName::try_from(HOST).expect("name");
  ClientConnection::new(certificates.client_config(own, version), name).expect("client").into()
}

fn payload(length: usize) -> Vec<u8> {
  (0..length).map(|index| u8::try_from(index % 251).expect("a byte")).collect()
}

struct Observer<F> {
  connected: mpsc::Sender<Box<dyn RemoteTcpConnectionPort>>,
  ready: F,
}

impl<F: Fn() + Send + Sync> RemoteTcpObserver for Observer<F> {
  fn connected(&self, connection: Box<dyn RemoteTcpConnectionPort>) {
    self.connected.send(connection).expect("connection listener");
  }

  fn connect_failed(&self, reason: String) {
    panic!("{reason}");
  }

  fn events_ready(&self) {
    (self.ready)();
  }
}

/// `TcpConnection.scala:441-451`: an empty write gets its own acknowledgement from the connection.
#[test]
fn both_transports_acknowledge_empty_writes_off_the_callers_thread() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let (incoming, mut peer) = node.accept_incoming();
    let (connected, connection) = mpsc::channel();
    let (ready, notifications) = mpsc::channel();
    let ready = move || ready.send(thread::current().id()).expect("event listener");
    incoming.register(Box::new(Observer { connected, ready }));
    let mut port = connection.recv_timeout(dilated(Duration::from_secs(5))).expect("connection");
    for bytes in [Vec::new(), Vec::new(), b"payload".to_vec()] {
      port.write(bytes);
      let sender = notifications.recv_timeout(dilated(Duration::from_secs(5))).expect("transport notification");
      assert_ne!(sender, thread::current().id());
      assert_eq!(port.poll_event(), Some(ConnectionEvent::WriteAck), "{adaptor:?}");
      assert_eq!(port.poll_event(), None);
    }
    port.close(ConnectionCloseCommand::Close);
    notifications.recv_timeout(dilated(Duration::from_secs(5))).expect("close notification");
    assert_eq!(port.poll_event(), Some(ConnectionEvent::Closed));
    peer.set_read_timeout(Some(dilated(Duration::from_secs(5)))).unwrap();
    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert_eq!(received, b"payload");
  }
}

/// `TcpConnection.scala:388-400,421-433`: the peer can see the reset while the observer
/// is still handling the abort notification.
#[test]
fn the_peer_sees_the_reset_before_the_abort_notification_returns() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let (incoming, peer) = node.accept_incoming();
    peer.set_read_timeout(Some(dilated(Duration::from_secs(2)))).expect("timeout");
    let (connected, connection) = mpsc::channel();
    let (observed, reads) = mpsc::channel();
    let ready = move || {
      let read = (&peer).read(&mut [0]).map_err(|error| error.kind());
      observed.send(read).expect("event listener");
    };
    incoming.register(Box::new(Observer { connected, ready }));
    let mut port = connection.recv_timeout(patience()).expect("connection");
    port.close(ConnectionCloseCommand::Abort);
    let read = reads.recv_timeout(patience()).expect("abort notification");
    assert_eq!(port.poll_event(), Some(ConnectionEvent::Aborted), "{adaptor:?}");
    assert_eq!(read, Err(ErrorKind::ConnectionReset), "{adaptor:?}");
  }
}

/// `TcpStages.scala:362-388,474-485`: a full first element must eventually release
/// demand for the next element and drain both writes before closing.
#[test]
fn full_first_element_drains_over_both_connection_flows() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let flows = node.flows(&settings(false, |_| {}), None);
    let bytes = payload(16 * 1024 + 1);
    for (connection, peer) in [node.connect(&flows, None), node.accept(&flows, None)] {
      for part in bytes.chunks(16 * 1024) {
        assert!(connection.input.offer(part), "{adaptor:?} cancelled the input");
      }
      connection.input.complete();
      eventually("the peer waits for the final write", || peer.seen() != Seen::Nothing);
      assert_eq!(peer.seen(), Seen::End);
      assert_eq!(peer.bytes(), bytes);
    }
  }
}

/// `TcpSpec.scala:128-160`, `TlsSpec.scala:292-309`: more than the buffers of both sides, in both directions at once.
#[test]
fn carry_large_payloads_in_both_directions() {
  let (certificates, bytes) = (Certificates::new(), payload(3 << 20));
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let plain = node.flows(&settings(false, |_| {}), None);
    let mut connections = vec![node.connect(&plain, None), node.accept(&plain, None)];
    for version in [&TLS13, &TLS12] {
      let flows = node.flows(&settings(true, |_| {}), Some(engines(&certificates, &certificates.client, version)));
      connections.push(node.connect(&flows, Some(server(&certificates, version))));
      connections.push(node.accept(&flows, Some(client(&certificates, Some(&certificates.client), version))));
    }
    for (connection, peer) in connections {
      connection.greet(&peer);
      thread::scope(|scope| {
        scope.spawn(|| peer.send(&bytes));
        for part in bytes.chunks(200_000) {
          assert!(connection.input.offer(part), "the connection cancels its input");
        }
      });
      eventually("bytes are missing", || peer.len() > bytes.len() && connection.output.len() > bytes.len());
      assert!(peer.bytes()[1..] == bytes, "{adaptor:?}: the peer gets other bytes");
      assert!(connection.output.bytes()[1..] == bytes, "{adaptor:?}: the stream gets other bytes");
    }
  }
}

/// `TlsSpec.scala:292-296`: a record arrives byte by byte.
#[test]
fn put_records_together_from_single_bytes() {
  let (certificates, bytes) = (Certificates::new(), payload(300));
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let flows = node.flows(&settings(true, |_| {}), Some(engines(&certificates, &certificates.client, &TLS13)));
    let (connection, peer) = node.connect(&flows, Some(server(&certificates, &TLS13)));
    connection.greet(&peer);
    peer.send_in_pieces(&bytes, 1);
    eventually("bytes are missing", || connection.output.len() == 1 + bytes.len());
    assert_eq!(connection.output.bytes()[1..], bytes);
  }
}

/// `ArteryTcpTransport.scala:143,263`: the provider is asked once for a session, with the host of the peer for an
/// outbound connection and with the bind host for an accepted one.
#[test]
fn ask_the_engine_provider_with_the_right_host() {
  let certificates = Certificates::new();
  for adaptor in ADAPTORS {
    let asked: Arc<Mutex<Vec<(String, String, TlsSession)>>> = Arc::default();
    let ask = |side: &str| {
      let (asked, side) = (Arc::clone(&asked), side.to_owned());
      move |host: &str, session: &TlsSession| {
        asked.lock().expect("asked").push((side.clone(), host.to_owned(), session.clone()));
        Ok(())
      }
    };
    let provider = RustlsEngineProvider::new(
      certificates.server_config(&certificates.server, &TLS13),
      certificates.client_config(Some(&certificates.client), &TLS13),
    );
    let provider = provider.with_client_verifier(ask("client")).with_server_verifier(ask("server"));
    let node = Node::start(adaptor);
    let flows = node.flows(&settings(true, |_| {}), Some(Arc::new(provider)));
    let (outbound, peer) = node.connect(&flows, Some(server(&certificates, &TLS13)));
    outbound.greet(&peer);
    let (inbound, peer) = node.accept(&flows, Some(client(&certificates, Some(&certificates.client), &TLS13)));
    inbound.greet(&peer);

    let asked = asked.lock().expect("asked");
    let [(first, peer_host, server_session), (second, bind_host, client_session)] = asked.as_slice() else {
      panic!("{adaptor:?}: asked {} times", asked.len());
    };
    assert_eq!(
      (first.as_str(), peer_host.as_str(), second.as_str(), bind_host.as_str()),
      ("client", HOST, "server", HOST)
    );
    assert_eq!(server_session.protocol(), "TLSv1.3");
    assert_eq!(server_session.peer_certificates(), [certificates.server.certificate.to_vec()]);
    assert_eq!(client_session.peer_certificates(), [certificates.client.certificate.to_vec()]);
  }
}

/// `TlsSpec.scala:481-508`, `TlsGraphStage.scala:387-393`: the peer gets the alert before the end.
#[test]
fn tell_a_peer_with_a_bad_certificate_why() {
  let certificates = Certificates::new();
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let flows = node.flows(&settings(true, |_| {}), Some(engines(&certificates, &certificates.client, &TLS13)));
    let (inbound, peer) = node.accept(&flows, Some(client(&certificates, None, &TLS13)));
    assert!(inbound.failure().contains("certificate"), "{}", inbound.failure());
    eventually("no alert", || peer.refusal().is_some());
    assert_eq!(peer.refusal(), Some(Error::AlertReceived(AlertDescription::CertificateRequired)), "{adaptor:?}");
    assert!(inbound.output.bytes().is_empty() && peer.bytes().is_empty());
  }
}

/// `TlsGraphStage.scala:341-347,540-544`: the peer sends `close_notify`, and closes the transport only after the
/// answer.
#[test]
fn answer_a_peer_that_waits_with_an_open_transport() {
  let certificates = Certificates::new();
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    for version in [&TLS13, &TLS12] {
      let flows = node.flows(&settings(true, |_| {}), Some(engines(&certificates, &certificates.client, version)));
      for input_ends_first in [true, false] {
        for (connection, peer) in [
          node.connect(&flows, Some(server(&certificates, version))),
          node.accept(&flows, Some(client(&certificates, Some(&certificates.client), version))),
        ] {
          connection.greet(&peer);
          if input_ends_first {
            connection.input.complete();
          }
          peer.close_notify();
          eventually("the peer waits for the answer", || peer.is_answered());
          eventually("the output does not end", || connection.output.end().is_some());
          assert_eq!(connection.output.end(), Some(Ok(())), "{adaptor:?}");
        }
      }
    }
  }
}

/// `TcpSpec.scala:162-174,618-646`: the failure names the peer, and the outcome of the connection fails.
#[test]
fn fail_the_stream_of_a_connection_that_does_not_open() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let refused = node.refused(&node.flows(&settings(false, |_| {}), None));
    assert!(refused.failure().contains(&format!("[{HOST}:")), "{}", refused.failure());
    eventually("the outcome stays open", || refused.handle.is_failed());

    // `outbound-client-hostname` is the local address.
    let local = |host: &str| settings(false, |values| values.tcp.outbound_client_hostname = Some(host.to_owned()));
    let unknown = node.refused(&node.flows(&local("no-such-host.invalid"), None));
    assert!(!unknown.failure().is_empty());
    let (connection, peer) = node.connect(&node.flows(&local("127.0.0.1"), None), None);
    connection.greet(&peer);
  }
}

/// `scaladsl/Tcp.scala:214-238`: an accepted connection belongs to one stream.
#[test]
fn accept_a_connection_for_one_stream_only() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let flows = node.flows(&settings(false, |_| {}), None);
    let (incoming, stream) = node.accept_incoming();
    let flow = flows.inbound(incoming, HOST, node.address().port());
    let (first, second) = (node.run(flow.clone()), node.run(flow));
    assert!(second.failure().contains("Cannot materialize an incoming connection Flow twice."), "{}", second.failure());
    first.greet(&Peer::new(stream, None));
  }
}

/// `TcpConnection.scala:313-327`: a peer that does not read cannot hold up the reset.
#[test]
fn reset_a_connection_in_the_middle_of_a_write() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let flows = node.flows(&settings(false, |_| {}), None);
    let (incoming, mut stream) = node.accept_incoming();
    stream.set_read_timeout(Some(patience())).expect("timeout");
    let connection = node.run(flows.inbound(incoming, HOST, node.address().port()));
    assert!(connection.input.offer(&payload(64 << 20)));
    connection.input.fail("no more");
    assert!(connection.failure().contains("no more"), "{}", connection.failure());
    let error = copy(&mut stream, &mut sink()).expect_err("the peer sees an ordinary end");
    let is_timeout = matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut);
    // The macOS loopback can lose the reset of a plain socket too, when the buffer of the peer is full.
    assert!(!is_timeout || cfg!(target_os = "macos"), "{adaptor:?}: the peer sees no reset: {error}");
  }
}

/// The runtime under a Tokio connection stops: its stream fails and does not wait for ever, and so does the stream
/// of a connection that the runtime no longer opens. The peer sees a reset, and not an ordinary end
/// (`TcpConnection.scala:404-418`).
#[test]
fn fail_the_streams_of_a_stopped_runtime() {
  let mut node = Node::start(Adaptor::Tokio);
  let flows = node.flows(&settings(false, |_| {}), None);
  let (connection, peer) = node.connect(&flows, None);
  connection.greet(&peer);
  node.stop_runtime();
  assert!(connection.failure().contains("the Tokio runtime has stopped"), "{}", connection.failure());
  eventually("the peer waits", || peer.seen() != Seen::Nothing);
  assert_eq!(peer.seen(), Seen::Reset);
  let late = node.refused(&flows);
  assert!(late.failure().contains("the Tokio runtime has stopped"), "{}", late.failure());
}

/// Counts the connections it holds, and connects when the test says so.
#[derive(Clone, Default)]
struct ManualConnector {
  observer: Arc<Mutex<Option<Box<dyn RemoteTcpObserver>>>>,
}

struct Counted(#[expect(dead_code, reason = "the count of its owners is what the test reads")] Arc<()>);

impl RemoteTcpConnectorPort for ManualConnector {
  fn connect(&self, _: &ConnectTarget, observer: Box<dyn RemoteTcpObserver>) {
    self.observer.lock().expect("observer").replace(observer);
  }
}

impl RemoteTcpConnectionPort for Counted {
  fn write(&mut self, _: Vec<u8>) {}

  fn resume_reading(&mut self) {}

  fn close(&mut self, _: ConnectionCloseCommand) {}

  fn poll_event(&mut self) -> Option<ConnectionEvent> {
    None
  }
}

/// `TcpStages.scala:288-289`: a stream that cancels before the connection exists has ended, and a connection that
/// comes later is dropped, which resets it.
#[test]
fn drop_a_connection_that_comes_too_late() {
  let connector = ManualConnector::default();
  let flows = ConnectionFlows::new(Arc::new(connector.clone()), None, settings(false, |_| {})).expect("no TLS");
  let node = Node::start(Adaptor::Std);
  let connection = node.run(flows.outbound(HOST, 1));
  eventually("no attempt to connect", || connector.observer.lock().expect("observer").is_some());
  connection.output.cancel();
  eventually("the stream goes on", || connection.input.is_cancelled() && connection.handle.is_failed());
  let owners = Arc::new(());
  let observer = connector.observer.lock().expect("observer").take().expect("an observer");
  observer.connected(Box::new(Counted(Arc::clone(&owners))));
  drop(observer);
  eventually("the late connection is kept", || Arc::strong_count(&owners) == 1);
}

/// `tls-tcp` never falls back to plaintext.
#[test]
fn refuse_tls_without_engines() {
  let flows = ConnectionFlows::new(Arc::new(ManualConnector::default()), None, settings(true, |_| {}));
  assert!(flows.is_err_and(|error| error.to_string().contains("no engine provider")));
}

/// A stream that the system drops resets its connection (`TcpConnection.scala:345-360`).
#[test]
fn reset_the_connections_of_a_dropped_system() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let flows = node.flows(&settings(false, |_| {}), None);
    let (connection, peer) = node.accept(&flows, None);
    connection.greet(&peer);
    node.shut_down_streams();
    eventually("the peer waits", || peer.seen() == Seen::Reset);
  }
}
