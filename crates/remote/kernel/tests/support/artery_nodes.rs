// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `ArteryMultiNodeSpec.scala` (Pekko v2.0.0): two actor systems that talk over Artery.
//!
//! Each system has the real `RemoteActorRefProvider`. What it sends passes the real encoder, and the bytes of each
//! frame pass the real decoder, deserializer and message dispatcher of the other system. The association stands from
//! the start, and no socket carries the frames, so a test has no wait.

use std::{
  borrow::Cow,
  collections::VecDeque,
  future::{ready, Future},
  mem,
  pin::Pin,
  slice,
  sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak},
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_ref_provider::{ActorRefProvider, ActorRefProviderFactory, LocalActorRefProvider},
    actor_system::ActorSystem,
    logging::{Error, LogEvent},
    setup::{ActorSystemSetup, BootstrapSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props, ProviderSelection,
  },
  dispatch::{SystemMessage, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
  serialization::{SerializationError, SerializationErrorKind},
  Done,
};
use fraktor_actor_port::Clock;
use fraktor_remote_kernel::kernel::{
  artery::{
    artery_settings::{AdvancedSettings, AdvancedValues, ArterySettings, CompressionValues},
    codec_stages::{DecoderStage, DeserializerStage, EncoderStage},
    message_dispatcher::{InboundEnvelope, MessageDispatcher},
  },
  control::UniqueAddress,
  envelope::{
    CodecAssociation, EnvelopeBufferPool, LaneEnvelope, OutboundEnvelope, OutboundEnvelopePool, PooledFrame,
    ReusableOutboundEnvelope,
  },
  instrument::RemoteInstruments,
  remote_provider::{
    transport::{RemoteTransport, RemoteTransportError},
    RemoteActorRef, RemoteActorRefProviderFactory, RemoteSettings,
  },
  serialization::{ArterySerializationSetup, MessageSerializer},
};
use fraktor_remote_port::RemoteSerializerPort;
use fraktor_stream_kernel::kernel::{async_time::ManualClock, operators::TypedFlowStage};

use super::{stage_pipe::Pipe, test_host::TestBoundary};

const MAXIMUM_FRAME_SIZE: usize = 256 * 1024;

type Outbox = Arc<Mutex<VecDeque<OutboundEnvelope<Message>>>>;
/// An error event: its text, the kind of its cause and the text of its cause.
pub(crate) type LoggedError = (String, Option<SerializationErrorKind>, String);
type Instruments = Arc<dyn Fn() -> RemoteInstruments<Message> + Send + Sync>;

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
  value.lock().unwrap_or_else(PoisonError::into_inner)
}

struct StoppedClock;

impl Clock for StoppedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

/// Keeps what the provider sends until the other system takes it.
struct Outgoing {
  address: Address,
  uid: i64,
  listening: OnceLock<Address>,
  outbox: Outbox,
}

impl RemoteTransport for Outgoing {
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

  fn local_address_for_remote(&self, _remote: &Address) -> Result<Address, RemoteTransportError> {
    Ok(self.address.clone())
  }

  fn send(
    &self,
    message: &Message,
    sender: Option<&ActorRef>,
    recipient: RemoteActorRef<'_>,
  ) -> Result<(), RemoteTransportError> {
    let path = |reference: &ActorRef| -> Arc<str> {
      reference.path().with_uid(reference.uid()).to_serialization_format_with_address(&self.address).into()
    };
    let envelope = OutboundEnvelope::new(message.clone()).with_recipient(path(recipient.reference()));
    lock(&self.outbox).push_back(match sender {
      | Some(sender) => envelope.with_sender(path(sender)),
      | None => envelope,
    });
    Ok(())
  }

  fn send_system_message(
    &self,
    message: &SystemMessage,
    _recipient: RemoteActorRef<'_>,
  ) -> Result<(), RemoteTransportError> {
    panic!("nobody sends {message:?} here")
  }

  fn quarantine(&self, address: &Address, _uid: Option<i64>, reason: &str) {
    panic!("{address:?} is quarantined: {reason}")
  }

  fn system_uid(&self) -> i64 {
    self.uid
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = Result<Done, RemoteTransportError>> + Send>> {
    Box::pin(ready(Ok(Done)))
  }
}

/// The serializer of a system, which its encoder and its deserializer share.
#[derive(Clone)]
struct SharedSerializer(Arc<MessageSerializer>);

impl RemoteSerializerPort<Message> for SharedSerializer {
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

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<Message, SerializationError> {
    RemoteSerializerPort::deserialize(&*self.0, serializer, manifest, bytes)
  }
}

/// Sends every message back (`TestActors.echoActorProps`).
struct Echo;

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    context.sender().tell(message, context.self_ref());
    Ok(())
  }
}

/// A system before it is connected.
pub(crate) struct ArteryNode {
  pub(crate) system: ActorSystem,
  address: UniqueAddress,
  provider: Arc<dyn ActorRefProvider>,
  outbox: Outbox,
  errors: Arc<Mutex<Vec<LoggedError>>>,
  instruments: Instruments,
}

impl ArteryNode {
  /// A system named `name` at `port` of this host, with the serializers of remoting and those of `setup`. Its encoder
  /// and its deserializer each get instruments of their own from `instruments`.
  pub(crate) fn start(
    name: &str,
    port: u16,
    setup: ActorSystemSetup,
    instruments: impl Fn() -> RemoteInstruments<Message> + Send + Sync + 'static,
  ) -> Self {
    let address = Address::with_host_port("fraktor", name, "localhost", port);
    let outbox = Outbox::default();
    let made: Arc<Mutex<Option<Weak<dyn ActorRefProvider>>>> = Arc::default();
    let (own, sent) = (address.clone(), Arc::clone(&outbox));
    let factory = RemoteActorRefProviderFactory::new(Self::settings(), move |_| {
      let (address, outbox) = (own.clone(), Arc::clone(&sent));
      let transport = Outgoing { address, uid: i64::from(port), listening: OnceLock::new(), outbox };
      Ok(Arc::new(transport) as Arc<dyn RemoteTransport>)
    });
    let kept = Arc::clone(&made);
    let factory = move |local: LocalActorRefProvider| {
      let provider = factory.create(local)?;
      *lock(&kept) = Some(Arc::downgrade(&provider));
      Ok(provider)
    };
    let bootstrap = BootstrapSetup::new().with_actor_ref_provider_factory(ProviderSelection::Remote, Arc::new(factory));
    let setup = setup.with_setup(bootstrap).with_setup(ClockSetup::new(Arc::new(StoppedClock)));
    let setup = ArterySerializationSetup::with_default_address(address.clone()).prepend_to(setup);
    let mut system = ActorSystem::with_setup(name, Arc::new(TestBoundary::threadless()), setup);
    let provider = lock(&made).take().and_then(|provider| provider.upgrade()).expect("the system has its provider");
    let errors = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&errors);
    let listener = system.function_ref("errors", move |_, message| {
      let error = message.downcast_ref::<Error>().expect("an error");
      let text = error.message().map(ToString::to_string).unwrap_or_default();
      let kind = error.with_cause_ref(SerializationError::kind).expect("nobody else reads the cause");
      lock(&noted).push((text, kind, error.cause_message().unwrap_or_default().to_string()));
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
    let address = UniqueAddress::new(address, u64::from(port));
    Self { system, address, provider, outbox, errors, instruments: Arc::new(instruments) }
  }

  fn settings() -> RemoteSettings {
    let advanced = AdvancedValues { dispatcher: INTERNAL_DISPATCHER_ID.to_owned(), ..AdvancedValues::default() };
    let artery = ArterySettings::new(AdvancedSettings::new(advanced).expect("valid settings"));
    RemoteSettings { artery, ..RemoteSettings::default() }
  }

  /// Starts an actor named `name` that sends every message back.
  pub(crate) fn start_echo(&mut self, name: &str) {
    self.system.actor_of_named(Props::new(|| Echo), name).expect("a free name");
  }

  /// An actor that hands every message to the test (`testActor`), and what it has got.
  pub(crate) fn test_actor(&mut self) -> (ActorRef, Arc<Mutex<Vec<Message>>>) {
    let got = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&got);
    let actor = self.system.function_ref("testActor", move |_, message| lock(&kept).push(message));
    (actor, got)
  }

  /// The address of this system with the path of `/user/<name>` (`rootActorPath(system) / "user" / name`).
  pub(crate) fn user_path(&self, name: &str) -> String {
    let address = self.address.address();
    format!("fraktor://{}@localhost:{}/user/{name}", address.system(), self.address.uid())
  }
}

/// The stages and the dispatcher of one side of the association.
struct Side {
  node: ArteryNode,
  slots: Arc<OutboundEnvelopePool<Message>>,
  frames: Arc<EnvelopeBufferPool>,
  encoder: Pipe<ReusableOutboundEnvelope<Message>, PooledFrame>,
  decoder: Pipe<PooledFrame, LaneEnvelope<PooledFrame>>,
  deserializer: Pipe<LaneEnvelope<PooledFrame>, LaneEnvelope<Message>>,
  dispatcher: MessageDispatcher,
}

fn pipe<I: Send + 'static, O: Send + 'static>(stage: impl TypedFlowStage<In = I, Out = O>) -> Pipe<I, O> {
  Pipe::with_clock(stage, Arc::new(ManualClock::new(Duration::ZERO)))
}

impl Side {
  fn new(node: ArteryNode, peer: UniqueAddress) -> Self {
    let weak = node.system.downgrade();
    let association = CodecAssociation::new(peer, CompressionValues::default()).expect("supported table sizes");
    let serializer = SharedSerializer(Arc::new(MessageSerializer::new(weak.clone(), MAXIMUM_FRAME_SIZE)));
    // Each pool starts with its one buffer, so that `assert_returned` also holds for a side that was not used.
    let frames = Arc::new(EnvelopeBufferPool::new(MAXIMUM_FRAME_SIZE, 1));
    frames.release(frames.acquire());
    let slots = Arc::new(OutboundEnvelopePool::new(1));
    drop(slots.acquire(OutboundEnvelope::new(Message::new(()))));
    let (outbound, inbound) = (association.clone(), association);
    let (sends, receives) = (Arc::clone(&node.instruments), Arc::clone(&node.instruments));
    let encoder = EncoderStage::new(weak.clone(), node.address.uid(), Arc::clone(&frames), serializer.clone())
      .with_association(move || Some(outbound.clone()))
      .with_instruments(move || sends());
    let decoder = DecoderStage::new(weak.clone(), move |_| Some(inbound.clone()), || 0);
    let deserializer = DeserializerStage::new(weak.clone(), serializer).with_instruments(move || receives());
    let dispatcher = MessageDispatcher::new(weak, &*node.provider, &ArteryNode::settings().artery);
    Self {
      node,
      slots,
      frames,
      encoder: pipe(encoder),
      decoder: pipe(decoder),
      deserializer: pipe(deserializer),
      dispatcher,
    }
  }

  /// Runs the system, and returns the bytes of the frames that it then sends.
  fn send(&mut self) -> Option<Vec<Vec<u8>>> {
    self.node.system.run_until_idle();
    let envelopes = mem::take(&mut *lock(&self.node.outbox));
    let frames = |side: &mut Self, envelope| side.encoder.run(side.slots.acquire(envelope));
    (!envelopes.is_empty())
      .then(|| envelopes.into_iter().flat_map(|envelope| frames(self, envelope)).map(|f| f.bytes().to_vec()).collect())
  }

  /// Takes the bytes of one frame off the wire.
  fn receive(&mut self, bytes: &[u8]) {
    let mut buffer = self.frames.acquire();
    buffer.bytes_mut().extend_from_slice(bytes);
    for decoded in self.decoder.run(PooledFrame::new(Arc::clone(&self.frames), buffer)) {
      for envelope in self.deserializer.run(decoded) {
        let LaneEnvelope { recipient, message, sender, association, .. } = envelope;
        let origin = association.map(|association| association.remote().address().clone());
        let recipient = recipient.expect("a user message has a recipient");
        self.dispatcher.dispatch(InboundEnvelope { recipient, message, sender, origin }).expect("a valid selection");
      }
    }
  }

  fn assert_returned(&self) {
    assert_eq!((self.slots.available(), self.frames.available()), (1, 1), "a slot or a frame is still held");
  }
}

/// Two systems with an association between them.
pub(crate) struct ArteryNodes([Side; 2]);

impl ArteryNodes {
  pub(crate) fn connect(a: ArteryNode, b: ArteryNode) -> Self {
    let (address_a, address_b) = (a.address.clone(), b.address.clone());
    Self([Side::new(a, address_b), Side::new(b, address_a)])
  }

  /// Carries messages between the systems until both are idle. A stage that fails on the way panics.
  pub(crate) fn settle(&mut self) {
    let [a, b] = &mut self.0;
    loop {
      let (from_a, from_b) = (a.send(), b.send());
      if from_a.is_none() && from_b.is_none() {
        break;
      }
      from_a.into_iter().flatten().for_each(|frame| b.receive(&frame));
      from_b.into_iter().flatten().for_each(|frame| a.receive(&frame));
    }
    a.assert_returned();
    b.assert_returned();
  }

  /// Takes the errors that the systems have logged since the last call.
  pub(crate) fn take_errors(&self) -> [Vec<LoggedError>; 2] {
    self.0.each_ref().map(|side| mem::take(&mut *lock(&side.node.errors)))
  }
}
