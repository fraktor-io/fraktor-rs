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

//! A transport with its inbound streams, and an association with a peer.

use std::{
  future::Future,
  io::Write,
  net::{Ipv4Addr, TcpStream},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, OnceLock, Weak,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, address::AddressFromUriString, supervision::ActorError},
  bytes::byte_string::ByteString,
};
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_adaptor_std::{RecordingFlightRecorder, StdRemoteClock};
use fraktor_remote_kernel::kernel::{
  artery::{
    artery_settings::ArterySettings,
    inbound::{InboundListener, InboundStreams, StreamFrame},
    outbound::{OutboundListener, OutboundStreams, OutboundTransport, TimedAssociation, TransportKillSwitch},
    transport::{TcpTransport, TransportAssociation},
  },
  control::UniqueAddress,
  flush::FlushedAssociation,
  serialization::artery::ActorSystemTerminatingAck,
};
use fraktor_remote_kernel_domain::{association_state::RemoteUidState, framing::StreamId};
use fraktor_remote_port::RemoteClockPort;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink},
  error::StreamError,
  graph_ops::GraphFlow,
  operators::MapStage,
  traversal::{Keep, NotUsed},
};

use super::{super::remote_tls::Engines, node::HOST, outbound::wire, Node};

/// A frame that the decoder of a site refuses, so that its stream fails.
pub(crate) const POISON: &[u8] = b"poison";
/// What a site sends to every queue before it shuts down, and what its peer answers.
const TERMINATING: &[u8] = b"ActorSystemTerminating";
const ACK: &[u8] = b"ActorSystemTerminatingAck";

/// A message of a site: the stream it came on, and its bytes.
pub(crate) type Received = (StreamId, Vec<u8>);
type Outbound = Arc<OutboundStreams<Vec<u8>>>;

/// What the inbound streams of a site have told it.
#[derive(Default)]
pub(crate) struct InboundTold {
  received: Mutex<Vec<Received>>,
  restarts: Mutex<Vec<String>>,
  terminations: Mutex<Vec<String>>,
  dropped_large: AtomicU64,
}

impl InboundTold {
  pub(crate) fn on(&self, stream: StreamId) -> Vec<Vec<u8>> {
    let received = self.received.lock().expect("told");
    received.iter().filter(|(on, _)| *on == stream).map(|(_, bytes)| bytes.clone()).collect()
  }

  pub(crate) fn restarts(&self) -> Vec<String> {
    self.restarts.lock().expect("told").clone()
  }

  pub(crate) fn terminations(&self) -> Vec<String> {
    self.terminations.lock().expect("told").clone()
  }

  pub(crate) fn dropped_large(&self) -> u64 {
    self.dropped_large.load(Ordering::SeqCst)
  }
}

impl InboundListener for InboundTold {
  fn restarts(&self, cause: &StreamError) {
    self.restarts.lock().expect("told").push(cause.to_string());
  }

  fn terminate(&self, cause: &StreamError) {
    self.terminations.lock().expect("told").push(cause.to_string());
  }

  fn large_message_dropped(&self) {
    self.dropped_large.fetch_add(1, Ordering::SeqCst);
  }
}

/// The association of a site with one peer.
pub(crate) struct Link {
  streams: OnceLock<Outbound>,
  clock: StdRemoteClock,
  peer: UniqueAddress,
  last_used: AtomicU64,
  uid_state: Mutex<RemoteUidState>,
  flush: Mutex<Option<ActorRef>>,
  quarantines: Mutex<Vec<String>>,
  restarts: Mutex<Vec<StreamId>>,
  is_removed: AtomicBool,
}

impl Link {
  pub(crate) fn send(&self, queue: usize, message: &[u8]) {
    self.last_used.store(self.clock.now_nanos(), Ordering::SeqCst);
    assert_eq!(self.streams().offer(queue, message.to_vec()), Ok(()), "queue {queue}");
  }

  pub(crate) fn streams(&self) -> &Outbound {
    self.streams.get().expect("the streams of the association")
  }

  pub(crate) fn know_uid(&self, state: RemoteUidState) {
    *self.uid_state.lock().expect("link") = state;
  }

  pub(crate) fn quarantines(&self) -> Vec<String> {
    self.quarantines.lock().expect("link").clone()
  }

  /// The streams that have ended and wait for a message.
  pub(crate) fn restarts(&self) -> Vec<StreamId> {
    self.restarts.lock().expect("link").clone()
  }

  pub(crate) fn is_removed(&self) -> bool {
    self.is_removed.load(Ordering::SeqCst)
  }

  fn answer(&self, node: &ActorRef) {
    if let Some(flush) = &*self.flush.lock().expect("link") {
      flush.tell(ActorSystemTerminatingAck::new(self.peer.clone()), node.clone());
    }
  }
}

/// What the streams tell their association. It is weak, because the association owns the streams.
struct Heard(Weak<Link>);

impl OutboundListener<Vec<u8>> for Heard {
  fn dropped(&self, _: StreamId, _: Vec<Vec<u8>>) {}

  fn restarts(&self, stream: StreamId, _: Option<&StreamError>) {
    if let Some(link) = self.0.upgrade() {
      link.restarts.lock().expect("link").push(stream);
    }
  }

  fn quarantine(&self, reason: String) {
    if let Some(link) = self.0.upgrade() {
      link.quarantine(reason);
    }
  }

  fn terminate(&self, stream: StreamId, cause: &StreamError) {
    panic!("{stream:?} terminates the system: {cause}");
  }
}

impl TimedAssociation for Link {
  fn last_used_nanos(&self) -> u64 {
    self.last_used.load(Ordering::SeqCst)
  }

  fn uid_state(&self) -> RemoteUidState {
    *self.uid_state.lock().expect("link")
  }

  fn quarantine(&self, reason: String) {
    self.quarantines.lock().expect("link").push(reason);
    let mut state = self.uid_state.lock().expect("link");
    if *state == RemoteUidState::UidKnown {
      *state = RemoteUidState::UidQuarantined;
      drop(state);
      self.streams().stop_quarantined_later();
    }
  }
}

impl FlushedAssociation for Link {
  fn send_termination_hint(&self, reply_to: &ActorRef) -> Result<u32, ActorError> {
    *self.flush.lock().expect("link") = Some(reply_to.clone());
    Ok(self.streams().send_to_running(false, || TERMINATING.to_vec()))
  }

  fn unique_remote_address(&self) -> Option<UniqueAddress> {
    Some(self.peer.clone())
  }
}

impl TransportAssociation for Link {
  fn streams_completed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
    Box::pin(self.streams().streams_completed())
  }

  fn removed_after_quarantined(&self) {
    self.is_removed.store(true, Ordering::SeqCst);
    self.streams().remove();
  }
}

/// A transport that runs on a loopback address.
pub(crate) struct Site {
  pub(crate) transport: Arc<TcpTransport<Received>>,
  pub(crate) told: Arc<InboundTold>,
  pub(crate) recorder: Arc<RecordingFlightRecorder>,
  pub(crate) port: u16,
  settings: ArterySettings,
  engines: Option<Engines>,
  switch: TransportKillSwitch,
  clock: StdRemoteClock,
  link: Arc<OnceLock<Arc<Link>>>,
}

fn decode() -> Flow<StreamFrame, Received, NotUsed> {
  Flow::from_graph(GraphFlow::from_flow_stage(MapStage::try_new(|frame: StreamFrame| {
    let bytes = frame.bytes.to_vec();
    if bytes == POISON {
      Err(StreamError::from_message("poisoned"))
    } else {
      Ok((frame.stream, bytes))
    }
  })))
}

impl Site {
  /// Sends `message` to the control stream on a new connection. While the streams restart, the connection goes with
  /// the old ones, and `None` comes back or the message is lost.
  pub(crate) fn probe(&self, message: &[u8]) -> Option<TcpStream> {
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, self.port)).ok()?;
    stream.write_all(&wire(StreamId::Control, &[message])).ok()?;
    Some(stream)
  }

  pub(crate) fn start(node: &Node, settings: ArterySettings, engines: Option<Engines>, has_large: bool) -> Self {
    let site = Self::new(node, settings, engines, has_large);
    site.transport.start().expect("a running transport");
    site
  }

  /// A transport that does not start with `settings`, and the port of its listener.
  pub(crate) fn fail_to_start(node: &Node, settings: &ArterySettings) -> (Arc<TcpTransport<Received>>, u16) {
    let site = Self::new(node, settings.clone(), None, true);
    assert!(site.transport.start().is_err(), "the transport starts");
    (site.transport, site.port)
  }

  fn new(node: &Node, settings: ArterySettings, engines: Option<Engines>, has_large: bool) -> Self {
    let recorder = Arc::new(RecordingFlightRecorder::new());
    let (listener, port) = node.bind(&recorder);
    let (told, switch, clock) =
      (Arc::new(InboundTold::default()), TransportKillSwitch::new(), StdRemoteBundle::clock());
    let link: Arc<OnceLock<Arc<Link>>> = Arc::default();
    let receive = {
      let (told, link, nobody) = (Arc::clone(&told), Arc::clone(&link), node.system().dead_letters());
      move |_| {
        let (told, link, nobody) = (Arc::clone(&told), Arc::clone(&link), nobody.clone());
        let hear = Flow::from_function(move |(stream, bytes): Received| {
          match (&bytes[..], link.get()) {
            // `FlushOnShutdown` waits for one answer from each queue.
            | (TERMINATING, Some(link)) => drop(link.streams().offer(0, ACK.to_vec())),
            | (ACK, Some(link)) => link.answer(&nobody),
            | _ => {},
          }
          told.received.lock().expect("told").push((stream, bytes));
        });
        hear.to_mat(Sink::ignore(), Keep::right)
      }
    };
    let executor = node.system().execution_context();
    let inbound = InboundStreams::new(
      (settings.clone(), switch.clone()),
      |_| decode(),
      // The first byte chooses the lane.
      (|(_, bytes): &Received| usize::from(bytes.first().copied().unwrap_or(0)), receive),
      Arc::clone(&told) as Arc<dyn InboundListener>,
      (node.materializer().clone(), Arc::clone(&executor)),
      clock,
      has_large,
    );
    let transport = TcpTransport::new(
      node.system(),
      (settings.clone(), switch.clone()),
      inbound,
      node.flows(&settings, engines.clone()),
      (listener, (HOST.to_owned(), port)),
      executor,
      clock,
    );
    Self { transport, told, recorder, port, settings, engines, switch, clock, link }
  }

  /// The association with the peer at `port`, with its streams and its timers.
  pub(crate) fn associate(&self, node: &Node, port: u16) -> Arc<Link> {
    let link = Arc::new(Link {
      streams: OnceLock::new(),
      clock: self.clock,
      peer: UniqueAddress::new(AddressFromUriString::apply(&format!("pekko://remote@{HOST}:{port}")), u64::from(port)),
      last_used: AtomicU64::new(self.clock.now_nanos()),
      uid_state: Mutex::new(RemoteUidState::UidKnown),
      flush: Mutex::new(None),
      quarantines: Mutex::default(),
      restarts: Mutex::default(),
      is_removed: AtomicBool::new(false),
    });
    let streams = OutboundStreams::new(
      OutboundTransport::new(node.flows(&self.settings, self.engines.clone()), self.settings.clone(), HOST, port),
      self.switch.clone(),
      |_| Flow::from_function(|message: Vec<u8>| ByteString::from_array(&message, 0, message.len())),
      Arc::new(Heard(Arc::downgrade(&link))) as Arc<dyn OutboundListener<Vec<u8>>>,
      (node.materializer().clone(), node.system().execution_context()),
      self.clock,
      true,
    );
    let timed: Weak<Link> = Arc::downgrade(&link);
    streams.use_timers(node.system().scheduler(), timed);
    assert!(link.streams.set(streams).is_ok());
    self.transport.add_association(Arc::clone(&link) as Arc<dyn TransportAssociation>).expect("a running transport");
    assert!(self.link.set(Arc::clone(&link)).is_ok(), "a site has one association");
    link.streams().associate().expect("running streams");
    link
  }
}
