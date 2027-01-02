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

//! An actor system with the remote provider and the Artery streams over TCP.
//!
//! Ported from Pekko `remote/src/test/scala/org/apache/pekko/remote/artery/ArteryMultiNodeSpec.scala`.

use std::{
  env,
  fmt::Debug,
  sync::{
    mpsc::{channel, Receiver, RecvTimeoutError, Sender},
    Arc, Mutex, Weak,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_ref_provider::{ActorRefProvider, ActorRefProviderFactory, LocalActorRefProvider},
    actor_system::ActorSystem,
    address::AddressDisplay,
    logging::{Error, LogEvent},
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext, Dropped, Props, ProviderSelection,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  executor::ShardBoundary,
  message::Message,
};
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_adaptor_std::{
  tcp::{stream::StdBoundListener, StdTcpListener},
  RecordingFlightRecorder,
};
use fraktor_remote_kernel::kernel::{
  remote_provider::{transport::RemoteTransport, RemoteActorRefProviderFactory, RemoteSettings},
  serialization::ArterySerializationSetup,
};
use fraktor_stream_kernel::kernel::{materializer::StreamMaterializer, stage_actor::StreamSupervisor};

use super::wire::Wire;

const HOST: &str = "127.0.0.1";

/// Stretches a wait by `FRAKTOR_TEST_TIME_FACTOR`.
pub(crate) fn dilated(base: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|text| text.parse::<f64>().ok());
  base.mul_f64(factor.filter(|factor| factor.is_finite() && *factor >= 1.0).unwrap_or(1.0))
}

/// What a test has been told, in order (`TestProbe`).
pub(crate) struct Probe<T>(Receiver<T>);

impl<T: Debug> Probe<T> {
  /// Waits for the next value (`expectMsg`).
  pub(crate) fn next(&self, what: &str) -> T {
    self.0.recv_timeout(dilated(Duration::from_secs(10))).unwrap_or_else(|error| panic!("{what}: {error}"))
  }

  /// Checks that nothing comes for `time` (`expectNoMessage`).
  pub(crate) fn stays_silent(&self, time: Duration) {
    match self.0.recv_timeout(dilated(time)) {
      | Err(RecvTimeoutError::Timeout) => {},
      | other => panic!("no value is expected: {other:?}"),
    }
  }
}

/// Answers each message with the value that `answer` makes of it.
struct Answering(fn(Message) -> Message);

impl Actor for Answering {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let (sender, own) = (context.sender(), context.self_ref());
    sender.tell(self.0(message), own);
    Ok(())
  }
}

/// Hands its messages to a test (`testActor`).
struct Telling(Sender<Message>);

impl Actor for Telling {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    // A test that is over hears nothing more.
    drop(self.0.send(message));
    Ok(())
  }
}

/// One of the two systems of a spec.
pub(crate) struct ArterySystem {
  pub(crate) system: ActorSystem,
  pub(crate) address: Address,
  pub(crate) maximum_frame_size: usize,
  wire: Weak<Wire>,
  materializer: StreamMaterializer,
}

impl ArterySystem {
  /// Starts a system with the serializers of remoting and the components of `setup`, on a free port.
  pub(crate) fn start(name: &str, setup: ActorSystemSetup) -> Self {
    let settings = RemoteSettings { warn_about_direct_use: false, ..RemoteSettings::default() };
    let artery = settings.artery.clone();
    let recorder = Arc::new(RecordingFlightRecorder::new());
    let config = StdRemoteBundle::bind_config(HOST, 0, &artery).expect("bind config");
    let listener = StdTcpListener::bind(&config, &*recorder).expect("a free port");
    let address = Address::with_host_port("fraktor", name, HOST, listener.bind_port());

    let wire = Arc::new(Wire::new(address.clone()));
    let made = Arc::clone(&wire);
    let remote =
      RemoteActorRefProviderFactory::new(settings, move |_| Ok(Arc::clone(&made) as Arc<dyn RemoteTransport>));
    let provider: Arc<Mutex<Option<Weak<dyn ActorRefProvider>>>> = Arc::default();
    let kept = Arc::clone(&provider);
    let factory = move |local: LocalActorRefProvider| {
      let provider = remote.create(local)?;
      *kept.lock().expect("provider") = Some(Arc::downgrade(&provider));
      Ok(provider)
    };
    let boundary = Arc::new(ChannelBoundary::new());
    let default = || boundary.default_dispatcher_executor_factory().expect("default executor");
    let internal = boundary.internal_dispatcher_executor_factory().expect("internal executor");
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(&artery.advanced().values().dispatcher, default(), Throughput::new(5))
      .with_executor(DEFAULT_DISPATCHER_ID, default(), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
    let bootstrap = BootstrapSetup::new().with_actor_ref_provider_factory(ProviderSelection::Remote, Arc::new(factory));
    let setup = ArterySerializationSetup::with_default_address(address.clone())
      .prepend_to(setup)
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(dispatchers)
      .with_setup(bootstrap);
    let system = ActorSystem::with_setup(name, boundary, setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let provider = provider.lock().expect("provider").clone().expect("the provider was made");
    wire.open((&system, provider), &materializer, &artery, Box::new(StdBoundListener::new(listener, recorder)));
    let maximum_frame_size = artery.advanced().values().maximum_frame_size;
    Self { system, address, maximum_frame_size, wire: Arc::downgrade(&wire), materializer }
  }

  /// An actor `/user/<name>` that answers each message with what `answer` makes of it.
  pub(crate) fn answering(&mut self, name: &str, answer: fn(Message) -> Message) -> ActorRef {
    self.system.actor_of_named(Props::new(move || Answering(answer)), name).expect("a free name")
  }

  /// An actor `/user/<name>` and the messages that it gets.
  pub(crate) fn probe(&mut self, name: &str) -> (ActorRef, Probe<Message>) {
    let (sender, receiver) = channel();
    let actor = self.system.actor_of_named(Props::new(move || Telling(sender.clone())), name).expect("a free name");
    (actor, Probe(receiver))
  }

  /// The errors that are logged from now on, each with its cause (`EventFilter`).
  pub(crate) fn errors(&mut self) -> Probe<String> {
    self.events::<Error, _>("errors", |error| {
      let text = error.message().map(ToString::to_string).unwrap_or_default();
      format!("{text} {}", error.cause_message().unwrap_or_default())
    })
  }

  /// The messages that are dropped from now on, each with its sender and its recipient (`classOf[Dropped]`).
  pub(crate) fn dropped(&mut self) -> Probe<(Message, Option<ActorRef>, ActorRef)> {
    self.events::<Dropped, _>("dropped", |event| {
      (event.message().clone(), event.sender().cloned(), event.recipient().clone())
    })
  }

  fn events<E: Send + Sync + 'static, T: Send + 'static>(&mut self, name: &str, read: fn(&E) -> T) -> Probe<T> {
    let (sender, receiver) = channel();
    let subscriber = self.system.function_ref(name, move |_, event| {
      if let Some(event) = event.downcast_ref::<E>() {
        drop(sender.send(read(event)));
      }
    });
    assert!(self.system.event_stream().subscribe(Some(subscriber), EventClass::of::<E>()));
    Probe(receiver)
  }

  /// The path of `/user/<name>` of this system, as another system writes it.
  pub(crate) fn path_of(&self, name: &str) -> String {
    format!("{}/user/{name}", AddressDisplay::new(&self.address))
  }

  /// What went wrong on the connections of this system.
  pub(crate) fn troubles(&self) -> Vec<String> {
    self.wire.upgrade().expect("the provider has its transport").troubles.all()
  }
}

impl Drop for ArterySystem {
  fn drop(&mut self) {
    if let Some(wire) = self.wire.upgrade() {
      wire.close();
    }
    self.materializer.shutdown();
    let ended = self.system.terminate().try_await_result(dilated(Duration::from_secs(10)));
    assert!(ended.is_ok() || thread::panicking(), "the system does not end: {ended:?}");
  }
}
