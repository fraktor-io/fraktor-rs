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

//! The outbound streams of an association over loopback sockets (`Association.scala:772-1165`,
//! `ArteryTcpTransport.scala:122-242`).

use std::{
  net::{Ipv4Addr, TcpListener, TcpStream},
  ops::Range,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, address::AddressFromUriString, supervision::ActorError},
  bytes::byte_string::ByteString,
};
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_adaptor_std::tls::RustlsEngineProvider;
use fraktor_remote_domain::{association_state::OutboundSendDecision, framing::StreamId};
use fraktor_remote_kernel::kernel::{
  artery::{
    artery_settings::{AdvancedValues, ArterySettings},
    outbound::{OutboundListener, OutboundOfferError, OutboundStreams, OutboundTransport, TransportKillSwitch},
    tcp::ConnectionFlows,
  },
  control::UniqueAddress,
  flush::{FlushCompletion, FlushOnShutdown, FlushedAssociation},
  serialization::artery::ActorSystemTerminatingAck,
};
use fraktor_remote_port::tcp::{ConnectTarget, RemoteTcpConnectorPort, RemoteTcpObserver};
use fraktor_stream_kernel::kernel::{dsl::Flow, error::StreamError};
use rustls::{version::TLS13, ServerConnection};

use super::{
  super::remote_tls::{dilated, patience, Certificates},
  drain, eventually, is_over_in_time,
  node::{settings, HOST},
  outbound_starts::{CONTROL_QUEUE, ORDINARY_QUEUE},
  reset, Adaptor, Node, Peer, Seen,
};

type Streams = Arc<OutboundStreams<Vec<u8>>>;

const ADAPTORS: [Adaptor; 2] = [Adaptor::Std, Adaptor::Tokio];
const STREAMS: [StreamId; 3] = [StreamId::Control, StreamId::Ordinary, StreamId::Large];

/// The first queue of a stream.
fn queue_of(stream: StreamId) -> usize {
  match stream {
    | StreamId::Control => CONTROL_QUEUE,
    | StreamId::Ordinary => ORDINARY_QUEUE,
    | StreamId::Large => OutboundSendDecision::LARGE_QUEUE_INDEX,
  }
}

/// What the streams have told the association.
#[derive(Default)]
struct Told {
  dropped: Mutex<Vec<Vec<u8>>>,
  restarts: Mutex<Vec<(StreamId, Option<String>)>>,
  quarantines: Mutex<Vec<String>>,
  terminations: Mutex<Vec<(StreamId, String)>>,
}

impl OutboundListener<Vec<u8>> for Told {
  fn dropped(&self, _: StreamId, pending: Vec<Vec<u8>>) {
    self.dropped.lock().expect("told").extend(pending);
  }

  fn restarts(&self, stream: StreamId, cause: Option<&StreamError>) {
    self.restarts.lock().expect("told").push((stream, cause.map(ToString::to_string)));
  }

  fn quarantine(&self, reason: String) {
    self.quarantines.lock().expect("told").push(reason);
  }

  fn terminate(&self, stream: StreamId, cause: &StreamError) {
    self.terminations.lock().expect("told").push((stream, cause.to_string()));
  }
}

impl Told {
  fn restarts(&self) -> Vec<(StreamId, Option<String>)> {
    self.restarts.lock().expect("told").clone()
  }

  fn quarantines(&self) -> Vec<String> {
    self.quarantines.lock().expect("told").clone()
  }

  fn terminations(&self) -> Vec<(StreamId, String)> {
    self.terminations.lock().expect("told").clone()
  }
}

struct Outbound {
  streams: Streams,
  told: Arc<Told>,
  switch: TransportKillSwitch,
  /// The peer accepts here.
  listener: TcpListener,
}

impl Drop for Outbound {
  /// Ends the streams, and only then the listener, so that none of them leaves a connection in its queue (#3868).
  fn drop(&mut self) {
    let is_first = self.switch.begin_shutdown();
    self.switch.abort_streams();
    let have_ended = is_over_in_time(self.streams.streams_completed());
    drain(&self.listener);
    assert!(have_ended || thread::panicking(), "the streams do not end (first shutdown: {is_first})");
  }
}

fn backoff() -> Duration {
  dilated(Duration::from_millis(100))
}

fn outbound_settings(is_tls: bool, change: impl FnOnce(&mut AdvancedValues)) -> ArterySettings {
  settings(is_tls, |values| {
    values.outbound_restart_backoff = backoff();
    change(values);
  })
}

/// The bytes of `messages` on a new connection of `stream`.
pub(crate) fn wire(stream: StreamId, messages: &[&[u8]]) -> Vec<u8> {
  let id = match stream {
    | StreamId::Control => 1,
    | StreamId::Ordinary => 2,
    | StreamId::Large => 3,
  };
  let mut wire = vec![b'P', b'E', b'K', b'K', id];
  for message in messages {
    wire.extend(u32::try_from(message.len()).expect("a frame").to_le_bytes());
    wire.extend(*message);
  }
  wire
}

impl Outbound {
  fn start(node: &Node, flows: ConnectionFlows, settings: ArterySettings) -> Self {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a listener of the peer");
    listener.set_nonblocking(true).expect("nonblocking");
    let port = listener.local_addr().expect("address").port();
    let (told, switch) = (Arc::new(Told::default()), TransportKillSwitch::new());
    let streams = OutboundStreams::new(
      OutboundTransport::new(flows, settings, HOST, port),
      switch.clone(),
      |_| Flow::from_function(|message: Vec<u8>| ByteString::from_array(&message, 0, message.len())),
      Arc::clone(&told) as Arc<dyn OutboundListener<Vec<u8>>>,
      (node.materializer().clone(), node.system().execution_context()),
      StdRemoteBundle::clock(),
      true,
    );
    Self { streams, told, switch, listener }
  }

  fn plain(node: &Node) -> Self {
    Self::with_lanes(node, 1)
  }

  fn with_lanes(node: &Node, lanes: usize) -> Self {
    let settings = outbound_settings(false, |values| values.outbound_lanes = lanes);
    Self::start(node, node.flows(&settings, None), settings)
  }

  fn send(&self, stream: StreamId, message: &[u8]) {
    assert_eq!(self.streams.offer(queue_of(stream), message.to_vec()), Ok(()), "{stream:?}");
  }

  fn try_accept(&self) -> Option<TcpStream> {
    let (stream, _) = self.listener.accept().ok()?;
    stream.set_nonblocking(false).expect("blocking");
    Some(stream)
  }

  fn accept(&self) -> TcpStream {
    let started = Instant::now();
    loop {
      if let Some(stream) = self.try_accept() {
        return stream;
      }
      assert!(started.elapsed() < patience(), "no connection; restarts: {:?}", self.told.restarts());
      thread::sleep(dilated(Duration::from_millis(1)));
    }
  }

  /// Sends numbered messages until the peer has a connection, because a new one loses the ones that the old
  /// one had taken.
  fn send_until_connected(&self, stream: StreamId) -> TcpStream {
    let started = Instant::now();
    let mut number = 0_u32;
    loop {
      if let Some(connection) = self.try_accept() {
        return connection;
      }
      assert!(started.elapsed() < patience(), "no connection; restarts: {:?}", self.told.restarts());
      if let Err((error, _)) = self.streams.offer(queue_of(stream), number.to_le_bytes().to_vec()) {
        assert_ne!(error, OutboundOfferError::Removed);
      }
      number += 1;
      thread::sleep(dilated(Duration::from_millis(1)));
    }
  }
}

fn expect_bytes(peer: &Peer, expected: &[u8]) {
  eventually("bytes are missing", || peer.len() >= expected.len());
  assert_eq!(peer.bytes(), expected);
}

#[test]
fn deliver_the_frames_of_each_stream_on_its_own_connection() {
  let certificates = Certificates::new();
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    for is_tls in [false, true] {
      let settings = outbound_settings(is_tls, |_| {});
      let engines = RustlsEngineProvider::new(
        certificates.server_config(&certificates.server, &TLS13),
        certificates.client_config(Some(&certificates.client), &TLS13),
      );
      let outbound = Outbound::start(&node, node.flows(&settings, Some(Arc::new(engines))), settings);
      // A message may come before the streams start.
      outbound.send(StreamId::Control, b"early");
      outbound.streams.associate().expect("running streams");
      for stream in STREAMS {
        outbound.send(stream, b"first");
        outbound.send(stream, &[7; 70_000]);
        let server = is_tls.then(|| {
          let config = certificates.server_config(&certificates.server, &TLS13);
          ServerConnection::new(config).expect("server").into()
        });
        let peer = Peer::new(outbound.accept(), server);
        let messages: &[&[u8]] = &[b"early", b"first", &[7; 70_000]];
        let sent = if stream == StreamId::Control { messages } else { &messages[1..] };
        expect_bytes(&peer, &wire(stream, sent));
        // The next message uses the same connection.
        outbound.send(stream, b"");
        expect_bytes(&peer, &wire(stream, &[sent, &[b""]].concat()));
      }
      assert!(outbound.try_accept().is_none(), "{adaptor:?}: a stream has two connections");
      assert_eq!(outbound.told.restarts(), []);
    }
  }
}

#[test]
fn open_no_connection_without_a_message() {
  let node = Node::start(Adaptor::Std);
  let outbound = Outbound::plain(&node);
  outbound.streams.associate().expect("running streams");
  outbound.send(StreamId::Ordinary, b"one");
  let peer = Peer::new(outbound.accept(), None);
  expect_bytes(&peer, &wire(StreamId::Ordinary, &[b"one"]));
  assert!(outbound.try_accept().is_none(), "an idle stream has a connection");
}

#[test]
fn connect_again_after_a_lost_connection() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let outbound = Outbound::plain(&node);
    outbound.streams.associate().expect("running streams");
    for stream in STREAMS {
      outbound.send(stream, b"before");
      let peer = Peer::new(outbound.accept(), None);
      expect_bytes(&peer, &wire(stream, &[b"before"]));
      let lost = Instant::now();
      peer.reset();
      let again = Peer::new(outbound.send_until_connected(stream), None);
      assert!(lost.elapsed() >= backoff(), "{adaptor:?}, {stream:?}: no backoff");
      let started = wire(stream, &[&[0; 4]]).len();
      eventually("no frame on the new connection", || again.len() >= started);
      assert_eq!(again.bytes()[..9], [&wire(stream, &[]), &[4, 0, 0, 0][..]].concat(), "{adaptor:?}");
    }
    // The connection has restarted inside each stream, and the streams go on.
    assert_eq!((outbound.told.restarts(), outbound.told.quarantines()), (vec![], vec![]));
  }
}

/// Refuses every connection.
#[derive(Clone, Default)]
struct Refusing {
  attempts: Arc<AtomicUsize>,
}

impl RemoteTcpConnectorPort for Refusing {
  fn connect(&self, _: &ConnectTarget, observer: Box<dyn RemoteTcpObserver>) {
    self.attempts.fetch_add(1, Ordering::SeqCst);
    observer.connect_failed("refused".to_owned());
  }
}

/// Offers messages to `stream` until `is_over`.
fn keep_sending(outbound: &Outbound, stream: StreamId, is_over: impl Fn() -> bool) {
  let started = Instant::now();
  while !is_over() {
    assert!(started.elapsed() < patience(), "restarts: {:?}", outbound.told.restarts());
    if let Err((error, _)) = outbound.streams.offer(queue_of(stream), vec![1]) {
      assert!(matches!(error, OutboundOfferError::Stopped | OutboundOfferError::Full), "{error}");
    }
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

#[test]
fn give_up_after_too_many_restarts() {
  let node = Node::start(Adaptor::Std);
  let connector = Refusing::default();
  let settings = outbound_settings(false, |values| {
    values.outbound_max_restarts = 1;
    values.outbound_restart_timeout = patience();
  });
  let flows = ConnectionFlows::new(Arc::new(connector.clone()), None, settings.clone()).expect("no TLS");
  let outbound = Outbound::start(&node, flows, settings);
  outbound.streams.associate().expect("running streams");
  keep_sending(&outbound, StreamId::Ordinary, || !outbound.told.terminations().is_empty());
  let [(StreamId::Ordinary, cause)] = &outbound.told.terminations()[..] else {
    panic!("{:?}", outbound.told.terminations());
  };
  assert!(cause.contains("refused"), "{cause}");
  // One connection and three restarts for each of the two runs of the stream.
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 8);
  assert_eq!(outbound.told.restarts().len(), 1);
  assert_eq!(outbound.told.quarantines(), Vec::<String>::new());
}

#[test]
fn restart_the_control_connection_without_a_limit() {
  let node = Node::start(Adaptor::Std);
  let connector = Refusing::default();
  let settings =
    outbound_settings(false, |values| values.outbound_restart_backoff = dilated(Duration::from_millis(10)));
  let flows = ConnectionFlows::new(Arc::new(connector.clone()), None, settings.clone()).expect("no TLS");
  let outbound = Outbound::start(&node, flows, settings);
  outbound.streams.associate().expect("running streams");
  keep_sending(&outbound, StreamId::Control, || connector.attempts.load(Ordering::SeqCst) > 6);
  assert_eq!((outbound.told.restarts(), outbound.told.quarantines()), (vec![], vec![]));
}

#[test]
fn stop_an_idle_stream_until_the_next_message() {
  let node = Node::start(Adaptor::Tokio);
  let outbound = Outbound::plain(&node);
  outbound.streams.associate().expect("running streams");
  assert!(!outbound.streams.stop_idle(StreamId::Control), "there is no connection yet");
  for stream in STREAMS {
    outbound.send(stream, b"one");
    let peer = Peer::new(outbound.accept(), None);
    expect_bytes(&peer, &wire(stream, &[b"one"]));
    assert!(outbound.streams.stop_idle(stream));
    assert!(!outbound.streams.stop_idle(stream), "{stream:?} stops twice");
    eventually("the connection stays open", || peer.seen() != Seen::Nothing);
    if stream != StreamId::Control {
      eventually("the stream does not end", || outbound.told.restarts().iter().any(|(ended, _)| *ended == stream));
    }
    reset(outbound.send_until_connected(stream));
  }
  // The control stream only closes its connection, and an idle stop is no reason for a quarantine.
  let ended: Vec<_> = outbound.told.restarts().into_iter().map(|(stream, _)| stream).collect();
  assert_eq!(ended, [StreamId::Ordinary, StreamId::Large]);
  assert_eq!(outbound.told.quarantines(), Vec::<String>::new());
}

#[test]
fn stop_the_streams_to_a_quarantined_peer() {
  let node = Node::start(Adaptor::Std);
  let outbound = Outbound::plain(&node);
  outbound.streams.associate().expect("running streams");
  let peers = STREAMS.map(|stream| {
    outbound.send(stream, b"one");
    Peer::new(outbound.accept(), None)
  });
  outbound.streams.stop_quarantined();
  for peer in &peers {
    eventually("a connection stays open", || peer.seen() != Seen::Nothing);
  }
  eventually("a stream does not end", || outbound.told.restarts().len() == 3);
  assert_eq!(outbound.told.quarantines(), Vec::<String>::new(), "the peer is quarantined already");
  outbound.streams.remove();
  assert_eq!(outbound.streams.offer(CONTROL_QUEUE, vec![1]), Err((OutboundOfferError::Removed, vec![1])));
}

struct Association<F> {
  /// Sends the hint, and returns the number of the streams that have it.
  send_hint: F,
  peer: UniqueAddress,
}

const HINT: &[u8] = b"ActorSystemTerminating";

impl<F: Fn() -> u32 + Send + Sync> FlushedAssociation for Association<F> {
  fn send_termination_hint(&self, _: &ActorRef) -> Result<u32, ActorError> {
    Ok((self.send_hint)())
  }

  fn unique_remote_address(&self) -> Option<UniqueAddress> {
    Some(self.peer.clone())
  }
}

/// Starts the flush of one association.
///
/// A flush that times out has the same outcome as one that the peer acknowledges. So its timeout is far behind the
/// wait of a test.
fn flush(
  node: &Node,
  peer: &UniqueAddress,
  send_hint: impl Fn() -> u32 + Send + Sync + 'static,
) -> (FlushCompletion, ActorRef) {
  let (done, association) = (FlushCompletion::new(), Arc::new(Association { send_hint, peer: peer.clone() }));
  let props = FlushOnShutdown::props(done.clone(), patience() * 10, vec![association]).expect("an association");
  let flush = node.system().downgrade().system_actor_of(props, "remoteFlushOnShutdown").expect("a free name");
  (done, flush)
}

fn remote_peer() -> UniqueAddress {
  UniqueAddress::new(AddressFromUriString::apply("pekko://remote@localhost:25521"), 2)
}

#[test]
fn flush_the_streams_before_a_shutdown() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let outbound = Outbound::plain(&node);
    outbound.streams.associate().expect("running streams");
    let messages: Vec<Vec<u8>> = (0_u32..500).map(|number| number.to_le_bytes().to_vec()).collect();
    for stream in STREAMS {
      messages.iter().take(200).for_each(|message| outbound.send(stream, message));
    }
    assert!(outbound.switch.begin_shutdown());
    assert!(!outbound.switch.begin_shutdown(), "the shutdown begins twice");

    let (peer, streams) = (remote_peer(), Arc::clone(&outbound.streams));
    let send_hint = move || streams.send_to_running(false, || HINT.to_vec());
    let (done, flush) = flush(&node, &peer, send_hint);

    let peers = STREAMS.map(|_| Peer::new(outbound.accept(), None));
    let mut sent: Vec<&[u8]> = messages.iter().take(200).map(Vec::as_slice).collect();
    sent.push(HINT);
    for connection in &peers {
      eventually("no connection header", || connection.len() >= 5);
      let stream = StreamId::from_byte(connection.bytes()[4]).expect("a stream");
      expect_bytes(connection, &wire(stream, &sent));
      assert_eq!(done.outcome(), None, "{adaptor:?}: {stream:?} is not acknowledged");
      flush.tell(ActorSystemTerminatingAck::new(peer.clone()), node.system().dead_letters());
    }
    eventually("the flush does not end", || done.outcome() == Some(Ok(())));

    outbound.switch.abort_streams();
    node.block_on(outbound.streams.streams_completed());
    for connection in &peers {
      eventually("a connection stays open", || connection.seen() != Seen::Nothing);
    }
    for stream in STREAMS {
      assert!(
        outbound.streams.offer(queue_of(stream), vec![1]).is_err(),
        "{stream:?} takes a message after the shutdown"
      );
    }
    assert!(outbound.try_accept().is_none(), "{adaptor:?}: a stream connects again");
    assert_eq!((outbound.told.restarts(), outbound.told.quarantines()), (vec![], vec![]));
  }
}

/// The stream ends after the broadcast has seen it run and before the message goes into its queue.
#[test]
fn start_no_stream_that_ends_during_a_broadcast() {
  let node = Node::start(Adaptor::Std);
  let outbound = Outbound::plain(&node);
  outbound.streams.associate().expect("running streams");
  let mut made = 0;
  let sent = outbound.streams.send_to_running(true, || {
    made += 1;
    // The large stream comes first.
    if made == 2 {
      assert!(outbound.streams.stop_idle(StreamId::Ordinary), "the stream does not run");
      eventually("the stream does not end", || outbound.told.restarts().len() == 1);
    }
    HINT.to_vec()
  });
  assert!(!outbound.streams.stop_idle(StreamId::Ordinary), "the broadcast starts the ended stream");
  assert_eq!((made, sent), (2, 1), "only the large stream has the message");
  let peer = Peer::new(outbound.accept(), None);
  expect_bytes(&peer, &wire(StreamId::Large, &[HINT]));

  // The next message of the association still starts the stream, and the broadcast is not in its queue.
  outbound.send(StreamId::Ordinary, b"next");
  let peer = Peer::new(outbound.accept(), None);
  expect_bytes(&peer, &wire(StreamId::Ordinary, &[b"next"]));
}

/// The peer never acknowledges a hint that no stream has taken.
#[test]
fn flush_waits_for_no_stream_that_ends_during_the_shutdown() {
  let node = Node::start(Adaptor::Std);
  let outbound = Outbound::plain(&node);
  outbound.streams.associate().expect("running streams");
  let sent = outbound.streams.send_to_running(false, || {
    outbound.streams.stop_quarantined();
    eventually("a stream does not end", || outbound.told.restarts().len() == 3);
    assert!(outbound.switch.begin_shutdown());
    HINT.to_vec()
  });
  let (done, _) = flush(&node, &remote_peer(), move || sent);
  eventually("the flush waits for a hint that is in no queue", || done.outcome() == Some(Ok(())));
  assert_eq!(sent, 0);
}

/// The frames of `messages`, one for each, in any order.
fn expect_frames(peer: &Peer, mut messages: Vec<Vec<u8>>) {
  let length = 5 + messages.iter().map(|message| 4 + message.len()).sum::<usize>();
  eventually("bytes are missing", || peer.len() >= length);
  let bytes = peer.bytes();
  assert_eq!((bytes.len(), &bytes[..5]), (length, &wire(StreamId::Ordinary, &[])[..]));
  let mut rest = &bytes[5..];
  let mut frames = Vec::new();
  while let Some((size, frame)) = rest.split_first_chunk::<4>() {
    let (frame, next) = frame.split_at(u32::from_le_bytes(*size) as usize);
    frames.push(frame.to_vec());
    rest = next;
  }
  frames.sort();
  messages.sort();
  assert_eq!(frames, messages);
}

const LANES: [usize; 3] = [ORDINARY_QUEUE, ORDINARY_QUEUE + 1, ORDINARY_QUEUE + 2];

/// Offers a message for each number to each lane. A message names its lane.
fn send_to_lanes(outbound: &Outbound, numbers: Range<u8>) -> Vec<Vec<u8>> {
  let messages: Vec<_> = numbers.flat_map(|number| LANES.map(|lane| (lane, vec![lane as u8, number]))).collect();
  for (lane, message) in &messages {
    assert_eq!(outbound.streams.offer(*lane, message.clone()), Ok(()), "{lane}");
  }
  messages.into_iter().map(|(_, message)| message).collect()
}

#[test]
fn send_all_lanes_over_one_connection() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let outbound = Outbound::with_lanes(&node, LANES.len());
    let mut messages = send_to_lanes(&outbound, 0..20);
    outbound.streams.associate().expect("running streams");
    let peer = Peer::new(outbound.accept(), None);
    messages.extend(send_to_lanes(&outbound, 20..40));
    expect_frames(&peer, messages.clone());
    // The messages of a lane keep their order.
    let wire = peer.bytes();
    let numbers =
      |lane: usize| wire[5..].chunks(6).filter(|frame| usize::from(frame[4]) == lane).map(|frame| frame[5]).collect();
    for lane in LANES {
      let numbers: Vec<u8> = numbers(lane);
      assert_eq!(numbers, (0..40).collect::<Vec<_>>(), "{adaptor:?}, {lane}");
    }

    assert_eq!(outbound.streams.send_to_running(true, || HINT.to_vec()), 4, "the large stream and three lanes");
    messages.extend(vec![HINT.to_vec(); LANES.len()]);
    expect_frames(&peer, messages);
    let large = Peer::new(outbound.accept(), None);
    expect_bytes(&large, &self::wire(StreamId::Large, &[HINT]));
    assert!(outbound.try_accept().is_none(), "{adaptor:?}: a lane has a connection of its own");
  }
}

#[test]
fn stop_all_lanes_until_a_message_for_the_first() {
  let node = Node::start(Adaptor::Tokio);
  let outbound = Outbound::with_lanes(&node, LANES.len());
  outbound.streams.associate().expect("running streams");
  let messages = send_to_lanes(&outbound, 0..1);
  let peer = Peer::new(outbound.accept(), None);
  expect_frames(&peer, messages);
  assert!(outbound.streams.stop_idle(StreamId::Ordinary));
  assert!(!outbound.streams.stop_idle(StreamId::Ordinary), "the lanes stop one by one");
  eventually("the connection stays open", || peer.seen() != Seen::Nothing);
  eventually("the stream does not end", || !outbound.told.restarts().is_empty());

  // Only the first lane waits for a restart (`Association.scala:926-931`). The hint counts the others, as in Pekko.
  for lane in &LANES[1..] {
    eventually("the lane runs", || {
      outbound.streams.offer(*lane, vec![1]) == Err((OutboundOfferError::Stopped, vec![1]))
    });
  }
  assert_eq!(outbound.streams.send_to_running(true, || HINT.to_vec()), 3, "the large stream and two ended lanes");
  reset(outbound.accept());
  assert!(outbound.try_accept().is_none(), "the ended stream connects");

  let messages = send_to_lanes(&outbound, 1..2);
  let peer = Peer::new(outbound.accept(), None);
  expect_frames(&peer, messages);
  let ended: Vec<_> = outbound.told.restarts().into_iter().map(|(stream, _)| stream).collect();
  assert_eq!(ended, [StreamId::Ordinary], "the lanes are one stream");
}

#[test]
fn flush_all_lanes_before_a_shutdown() {
  for adaptor in ADAPTORS {
    let node = Node::start(adaptor);
    let outbound = Outbound::with_lanes(&node, LANES.len());
    outbound.streams.associate().expect("running streams");
    let mut messages = send_to_lanes(&outbound, 0..100);
    let ordinary = Peer::new(outbound.accept(), None);
    assert!(outbound.switch.begin_shutdown());
    let (peer, streams) = (remote_peer(), Arc::clone(&outbound.streams));
    let (done, flush) = flush(&node, &peer, move || streams.send_to_running(false, || HINT.to_vec()));
    messages.extend(vec![HINT.to_vec(); LANES.len()]);
    expect_frames(&ordinary, messages);
    let others = [(); 2].map(|()| Peer::new(outbound.accept(), None));
    for connection in &others {
      eventually("no connection header", || connection.len() >= 5);
      let stream = StreamId::from_byte(connection.bytes()[4]).expect("a stream");
      expect_bytes(connection, &wire(stream, &[HINT]));
    }
    // The control stream, the large one, and three lanes.
    for _ in 0..5 {
      assert_eq!(done.outcome(), None, "{adaptor:?}: a lane is not counted");
      flush.tell(ActorSystemTerminatingAck::new(peer.clone()), node.system().dead_letters());
    }
    eventually("the flush does not end", || done.outcome() == Some(Ok(())));

    outbound.switch.abort_streams();
    node.block_on(outbound.streams.streams_completed());
    for lane in LANES {
      let refused = outbound.streams.offer(lane, vec![1]);
      assert_eq!(refused, Err((OutboundOfferError::Stopped, vec![1])), "{adaptor:?}: {lane} runs after the end");
    }
    for connection in others.iter().chain([&ordinary]) {
      eventually("a connection stays open", || connection.seen() != Seen::Nothing);
    }
    assert!(outbound.try_accept().is_none(), "{adaptor:?}: a stream connects again");
    assert_eq!((outbound.told.restarts(), outbound.told.quarantines()), (vec![], vec![]));
  }
}
