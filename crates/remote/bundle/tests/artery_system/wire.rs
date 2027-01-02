// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The streams of one system: the codec stages between the remote provider and the TCP transport.
//!
//! Ported from Pekko `remote/src/main/scala/org/apache/pekko/remote/artery/ArteryTransport.scala`.

use std::{
  borrow::Cow,
  collections::HashMap,
  future::{ready, Future},
  pin::Pin,
  slice,
  sync::{Arc, Mutex, OnceLock, Weak},
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_ref_provider::ActorRefProvider, actor_system::ActorSystem, address::AddressDisplay,
  },
  bytes::byte_string::ByteString,
  dispatch::SystemMessage,
  message::Message,
  serialization::SerializationError,
  Done,
};
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_domain::{
  association_state::OutboundSendDecision,
  framing::{FrameLength, StreamId},
};
use fraktor_remote_kernel::kernel::{
  artery::{
    artery_settings::ArterySettings,
    codec_stages::{DecoderStage, DeserializerStage, EncoderStage},
    inbound::{InboundListener, InboundStreams, StreamFrame},
    message_dispatcher::{InboundEnvelope, MessageDispatcher},
    outbound::{OutboundListener, OutboundStreams, OutboundTransport, TransportKillSwitch},
    transport::TcpTransport,
  },
  envelope::{
    EnvelopeBufferPool, LaneEnvelope, OutboundEnvelope, OutboundEnvelopePool, PooledFrame, ReusableOutboundEnvelope,
  },
  remote_provider::{
    transport::{RemoteTransport, RemoteTransportError},
    RemoteActorRef,
  },
  serialization::MessageSerializer,
};
use fraktor_remote_port::{tcp::RemoteTcpListenerPort, RemoteClockPort, RemoteSerializerPort};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink},
  error::StreamError,
  materializer::StreamMaterializer,
  traversal::{Keep, NotUsed},
};

type Outgoing = ReusableOutboundEnvelope<Message>;
type Incoming = LaneEnvelope<PooledFrame>;
/// Makes the streams to the system at an address.
type Connect = Box<dyn Fn(&Address) -> Arc<OutboundStreams<Outgoing>> + Send + Sync>;

/// The serializers of the actor system, shared by the stages of its streams.
#[derive(Clone)]
struct Serializer(Arc<MessageSerializer>);

impl RemoteSerializerPort<Message> for Serializer {
  type Error = SerializationError;

  fn identifier(&self, message: &Message) -> Result<u32, SerializationError> {
    self.0.identifier(message)
  }

  fn manifest<'a>(&'a self, message: &'a Message) -> Result<Cow<'a, str>, SerializationError> {
    self.0.manifest(message)
  }

  fn serialize(&self, message: &Message, write: &mut dyn FnMut(&[u8])) -> Result<(), SerializationError> {
    RemoteSerializerPort::serialize(&*self.0, message, write)
  }

  fn is_overflow(&self, error: &SerializationError) -> bool {
    self.0.is_overflow(error)
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<Message, SerializationError> {
    RemoteSerializerPort::deserialize(&*self.0, serializer, manifest, bytes)
  }
}

/// What the streams tell their system. A healthy pair of systems tells nothing.
#[derive(Default)]
pub(crate) struct Troubles(Mutex<Vec<String>>);

impl Troubles {
  fn note(&self, trouble: String) {
    self.0.lock().expect("troubles").push(trouble);
  }

  pub(crate) fn all(&self) -> Vec<String> {
    self.0.lock().expect("troubles").clone()
  }
}

impl InboundListener for Troubles {
  fn restarts(&self, cause: &StreamError) {
    self.note(format!("the inbound streams restart: {cause}"));
  }

  fn terminate(&self, cause: &StreamError) {
    self.note(format!("the inbound streams end: {cause}"));
  }

  fn large_message_dropped(&self) {
    self.note("a large message is dropped".to_owned());
  }
}

impl OutboundListener<Outgoing> for Troubles {
  fn dropped(&self, stream: StreamId, pending: Vec<Outgoing>) {
    self.note(format!("{stream:?} drops {} messages", pending.len()));
  }

  fn restarts(&self, stream: StreamId, cause: Option<&StreamError>) {
    self.note(format!("{stream:?} restarts: {cause:?}"));
  }

  fn quarantine(&self, reason: String) {
    self.note(format!("a quarantine: {reason}"));
  }

  fn terminate(&self, stream: StreamId, cause: &StreamError) {
    self.note(format!("{stream:?} ends: {cause}"));
  }
}

/// The running streams of a system.
struct Lines {
  transport: Arc<TcpTransport<Incoming>>,
  outbound: Connect,
  associations: Mutex<HashMap<String, Arc<OutboundStreams<Outgoing>>>>,
  slots: Arc<OutboundEnvelopePool<Message>>,
}

impl Lines {
  fn to(&self, address: &Address) -> Arc<OutboundStreams<Outgoing>> {
    let mut associations = self.associations.lock().expect("associations");
    let streams =
      associations.entry(AddressDisplay::new(address).to_string()).or_insert_with(|| (self.outbound)(address));
    Arc::clone(streams)
  }
}

/// The transport of the remote provider of a system.
///
/// The provider, and so the system, owns it. [`Wire::close`] takes the streams out, which refer to the system.
pub(crate) struct Wire {
  address: Address,
  listening: OnceLock<Address>,
  lines: Mutex<Option<Arc<Lines>>>,
  pub(crate) troubles: Arc<Troubles>,
}

/// The same identifier for every message of a system, as a transport without a handshake needs none of its peer.
const ORIGIN_UID: u64 = 4711;

impl Wire {
  pub(crate) fn new(address: Address) -> Self {
    Self { address, listening: OnceLock::new(), lines: Mutex::default(), troubles: Arc::default() }
  }

  /// Runs the streams of `system`, whose provider has started.
  pub(crate) fn open(
    &self,
    (system, provider): (&ActorSystem, Weak<dyn ActorRefProvider>),
    materializer: &StreamMaterializer,
    settings: &ArterySettings,
    listener: Box<dyn RemoteTcpListenerPort>,
  ) {
    let maximum = settings.advanced().values().maximum_frame_size;
    let weak = system.downgrade();
    let serializer = Serializer(Arc::new(MessageSerializer::new(weak.clone(), maximum)));
    let pool = Arc::new(EnvelopeBufferPool::new(maximum, EnvelopeBufferPool::DEFAULT_BUFFERS));
    let (switch, clock) = (TransportKillSwitch::new(), StdRemoteBundle::clock());
    let flows = || StdRemoteBundle::connection_flows(settings, None).expect("flows without TLS");
    let run = || (materializer.clone(), system.execution_context());
    let host = (self.address.host().expect("a host").to_owned(), self.address.port().expect("a port"));

    let decoder = {
      let (weak, pool) = (weak.clone(), Arc::clone(&pool));
      move |_| {
        let pool = Arc::clone(&pool);
        let frames = Flow::<StreamFrame, _, NotUsed>::from_function(move |frame: StreamFrame| framed(&pool, &frame));
        let now = move || clock.now_nanos();
        frames.via_stage(DecoderStage::new(weak.clone(), |_| None, now))
      }
    };
    let receiver = {
      let (weak, serializer) = (weak.clone(), serializer.clone());
      let provider = provider.upgrade().expect("a running provider");
      let dispatcher = Arc::new(MessageDispatcher::new(weak.clone(), &*provider, settings));
      move |_| {
        let dispatcher = Arc::clone(&dispatcher);
        let deliver = Sink::foreach(move |envelope: LaneEnvelope<Message>| {
          let recipient = envelope.recipient.expect("only messages to actors are sent");
          let (message, sender) = (envelope.message, envelope.sender);
          let envelope = InboundEnvelope { recipient, message, sender, origin: None };
          dispatcher.dispatch(envelope).expect("a valid selection");
        });
        Flow::from_function(|envelope: Incoming| envelope)
          .via_stage(DeserializerStage::new(weak.clone(), serializer.clone()))
          .to_mat(deliver, Keep::right)
      }
    };
    let lanes = settings.advanced().values().inbound_lanes;
    let inbound = InboundStreams::new(
      (settings.clone(), switch.clone()),
      decoder,
      (move |envelope: &Incoming| envelope.partition(lanes), receiver),
      Arc::clone(&self.troubles) as Arc<dyn InboundListener>,
      run(),
      clock,
      false,
    );
    let transport = TcpTransport::new(
      system,
      (settings.clone(), switch.clone()),
      inbound,
      flows(),
      (listener, host),
      system.execution_context(),
      clock,
    );
    transport.start().expect("a running transport");

    let outbound = {
      let (flows, settings, run) = (flows(), settings.clone(), run());
      let troubles = Arc::clone(&self.troubles);
      move |address: &Address| {
        let (host, port) = (address.host().expect("a host"), address.port().expect("a port"));
        let (weak, pool, serializer) = (weak.clone(), Arc::clone(&pool), serializer.clone());
        let streams = OutboundStreams::new(
          OutboundTransport::new(flows.clone(), settings.clone(), host, port),
          switch.clone(),
          move |_| {
            let encoder = EncoderStage::new(weak.clone(), ORIGIN_UID, Arc::clone(&pool), serializer.clone());
            Flow::from_function(|envelope: Outgoing| envelope)
              .via_stage(encoder)
              .via(Flow::from_function(|frame: PooledFrame| payload(&frame)))
          },
          Arc::clone(&troubles) as Arc<dyn OutboundListener<Outgoing>>,
          run.clone(),
          clock,
          false,
        );
        streams.associate().expect("running streams");
        streams
      }
    };
    let slots = Arc::new(OutboundEnvelopePool::new(128));
    let lines = Lines { transport, outbound: Box::new(outbound), associations: Mutex::default(), slots };
    *self.lines.lock().expect("lines") = Some(Arc::new(lines));
  }

  /// Ends the streams.
  pub(crate) fn close(&self) {
    let lines = self.lines.lock().expect("lines").take();
    if let Some(lines) = lines {
      drop(lines.transport.shutdown());
    }
  }
}

/// The frame without the length in front of it, which the framing of the connection writes.
fn payload(frame: &PooledFrame) -> ByteString {
  let bytes = &frame.bytes()[FrameLength::WIDTH..];
  ByteString::from_array(bytes, 0, bytes.len())
}

/// The frame from the wire as the encoder of the peer wrote it.
fn framed(pool: &Arc<EnvelopeBufferPool>, frame: &StreamFrame) -> PooledFrame {
  let mut buffer = pool.acquire();
  let size = u32::try_from(frame.bytes.len()).expect("a length");
  buffer.bytes_mut().extend_from_slice(&FrameLength::encode_header(size));
  buffer.bytes_mut().extend_from_slice(&frame.bytes.to_vec());
  PooledFrame::new(Arc::clone(pool), buffer)
}

impl RemoteTransport for Wire {
  fn start(&self) -> Result<(), RemoteTransportError> {
    self.listening.get_or_init(|| self.address.clone());
    Ok(())
  }

  fn addresses(&self) -> &[Address] {
    self.listening.get().map_or(&[], slice::from_ref)
  }

  fn default_address(&self) -> Option<&Address> {
    self.listening.get()
  }

  fn local_address_for_remote(&self, _: &Address) -> Result<Address, RemoteTransportError> {
    Ok(self.address.clone())
  }

  fn send(
    &self,
    message: &Message,
    sender: Option<&ActorRef>,
    recipient: RemoteActorRef<'_>,
  ) -> Result<(), RemoteTransportError> {
    let lines = self.lines.lock().expect("lines").clone();
    let lines = lines.ok_or_else(|| RemoteTransportError::new("the transport is down".to_owned()))?;
    let path = recipient.reference().path();
    let mut envelope = OutboundEnvelope::new(message.clone()).with_recipient(Arc::from(path.to_serialization_format()));
    if let Some(sender) = sender {
      let sender = sender.path().to_serialization_format_with_address(recipient.local_address_to_use());
      envelope = envelope.with_sender(Arc::from(sender));
    }
    let offered =
      lines.to(path.root().address()).offer(OutboundSendDecision::ORDINARY_QUEUE_INDEX, lines.slots.acquire(envelope));
    offered.map_err(|(error, _)| RemoteTransportError::new(format!("{error:?}")))
  }

  fn send_system_message(&self, message: &SystemMessage, _: RemoteActorRef<'_>) -> Result<(), RemoteTransportError> {
    panic!("no spec of this harness watches a remote actor: {message:?}")
  }

  fn quarantine(&self, address: &Address, _: Option<i64>, reason: &str) {
    self.troubles.note(format!("{} is quarantined: {reason}", AddressDisplay::new(address)));
  }

  fn system_uid(&self) -> i64 {
    ORIGIN_UID as i64
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = Result<Done, RemoteTransportError>> + Send>> {
    self.close();
    Box::pin(ready(Ok(Done)))
  }
}
