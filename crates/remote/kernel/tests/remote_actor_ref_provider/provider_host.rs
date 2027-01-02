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

//! A system with the remote provider, a transport of the test and an actor `/user/echo`.

use std::{
  mem,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, MutexGuard, PoisonError, Weak,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_ref_provider::{ActorRefProvider, ActorRefProviderFactory, LocalActorRefProvider},
    actor_system::{ActorSystem, WeakActorSystem},
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    error::ConfigurationError,
    logging::{Error, Info, LogEvent, Warning},
    setup::{ActorSystemSetup, BootstrapSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Identify, Props, ProviderSelection, Terminated,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_actor_port::Clock;
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::{AdvancedSettings, AdvancedValues, ArterySettings},
  envelope::OutboundEnvelope,
  remote_provider::{transport::RemoteTransport, RemoteActorRefProviderFactory, RemoteSettings},
  remote_watcher::{UnwatchRemote, WatchRemote},
  serialization::ArterySerializationSetup,
  system_message::SystemMessageEnvelope,
};

use fraktor_remote_domain::system_message::SeqNo;

use super::TestTransport;
use crate::support::{TestBoundary, TestSignals, TestTime};

const LIMIT: Duration = Duration::from_secs(10);
pub(crate) const HOST: &str = "127.0.0.1";
pub(crate) const PORT: u16 = 25520;
const PEER: &str = "fraktor://peer@127.0.0.1:25521/user/echo";

type Lines = Arc<Mutex<Vec<String>>>;

#[derive(Clone, Default)]
struct ManualClock(Arc<AtomicU64>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// Notes who is gone and what the remote watcher is asked for, and does nothing with any other message.
struct Noting(Lines);

impl Actor for Noting {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<WatchRemote>() {
      lock(&self.0).push("watcher: WatchRemote".to_owned());
    } else if message.is::<UnwatchRemote>() {
      lock(&self.0).push("watcher: UnwatchRemote".to_owned());
    } else if let Some(gone) = message.downcast_ref::<Terminated>() {
      let (existed, address) = (gone.existence_confirmed(), gone.address_terminated());
      let target = gone.target().path().to_string_without_address();
      lock(&self.0).push(format!("{target} is gone, confirmed: {existed}, address: {address}"));
    }
    Ok(())
  }
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
  value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Notes every log event and dead letter that is published from now on.
fn record(system: &WeakActorSystem, lines: &Lines) {
  let noted = Arc::clone(lines);
  let subscriber = system.function_ref("lines", move |_, message| {
    let text = |event: &dyn LogEvent| event.message().map(ToString::to_string).unwrap_or_default();
    let line = if let Some(event) = message.downcast_ref::<Error>() {
      format!("error: {} ({})", text(event), event.cause_message().unwrap_or_default())
    } else if let Some(event) = message.downcast_ref::<Warning>() {
      format!("warning: {}", text(event))
    } else if let Some(event) = message.downcast_ref::<Info>() {
      format!("info: {}", text(event))
    } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      let message = letter.message().downcast_ref::<String>().cloned();
      let message = message.unwrap_or_else(|| letter.message().display_text());
      format!("dead letter: {message} to {}", letter.recipient().path().to_string_without_address())
    } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
      let recipient = letter.recipient().path().to_string_without_address();
      format!("dead letter: suppressed {} to {recipient}", letter.message().display_text())
    } else {
      return;
    };
    lock(&noted).push(line);
  });
  let events = system.event_stream().expect("the system runs");
  for class in [
    EventClass::of::<Error>(),
    EventClass::of::<Warning>(),
    EventClass::of::<Info>(),
    EventClass::of::<DeadLetter>(),
    EventClass::of::<SuppressedDeadLetter>(),
  ] {
    assert!(events.subscribe(Some(subscriber.clone()), class));
  }
}

pub(crate) struct ProviderHost {
  pub(crate) system: ActorSystem,
  pub(crate) echo: ActorRef,
  provider: Weak<dyn ActorRefProvider>,
  transport: Weak<TestTransport>,
  lines: Lines,
  /// Whether the test drives the system, or threads run it.
  driven: bool,
}

impl ProviderHost {
  pub(crate) fn settings(watches: bool) -> RemoteSettings {
    let advanced = AdvancedValues { dispatcher: INTERNAL_DISPATCHER_ID.to_owned(), ..AdvancedValues::default() };
    RemoteSettings {
      artery: ArterySettings::new(AdvancedSettings::new(advanced).expect("valid settings")),
      use_unsafe_remote_features_outside_cluster: watches,
      ..RemoteSettings::default()
    }
  }

  /// Starts a system whose transport binds, or does not.
  pub(crate) fn start(driven: bool, settings: RemoteSettings, binds: bool) -> Result<Self, ConfigurationError> {
    let lines = Lines::default();
    let made = Arc::new(Mutex::new((None, None)));
    let (noted, kept) = (Arc::clone(&lines), Arc::downgrade(&made));
    let factory = RemoteActorRefProviderFactory::new(settings, move |system| {
      record(&system, &noted);
      let transport = Arc::new(TestTransport::new(system, Self::own_address(), binds));
      lock(&kept.upgrade().expect("the system starts")).0 = Some(Arc::downgrade(&transport));
      Ok(transport as Arc<dyn RemoteTransport>)
    });
    let noted = Arc::clone(&lines);
    let factory = factory.with_remote_watcher(Props::new(move || Noting(Arc::clone(&noted))));
    let kept = Arc::downgrade(&made);
    let factory = move |local: LocalActorRefProvider| {
      let provider = factory.create(local)?;
      lock(&kept.upgrade().expect("the system starts")).1 = Some(Arc::downgrade(&provider));
      Ok(provider)
    };
    let bootstrap = BootstrapSetup::new().with_actor_ref_provider_factory(ProviderSelection::Remote, Arc::new(factory));
    let setup = ActorSystemSetup::empty().with_setup(bootstrap);
    let setup = ArterySerializationSetup::with_default_address(Self::own_address()).prepend_to(setup);
    let mut system = if driven {
      let setup = setup.with_setup(ClockSetup::new(Arc::new(ManualClock::default())));
      ActorSystem::try_with_setup("own", Arc::new(TestBoundary::threadless()), setup)?
    } else {
      let dispatchers =
        [DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID].into_iter().fold(Dispatchers::with_defaults(), |all, id| {
          all.with_executor(id, TestBoundary::dispatcher_threads(), Throughput::new(5))
        });
      let setup = setup.with_setup(DispatcherPrerequisites::new(Arc::new(TestSignals))).with_setup(dispatchers);
      ActorSystem::try_with_setup("own", Arc::new(TestBoundary::threaded()), setup)?
    };
    let noted = Arc::clone(&lines);
    let echo = system.actor_of_named(Props::new(move || Noting(Arc::clone(&noted))), "echo").expect("a free name");
    let (transport, provider) = mem::take(&mut *lock(&made));
    let mut host = Self {
      system,
      echo,
      provider: provider.expect("the provider was made"),
      transport: transport.expect("the transport was made"),
      lines,
      driven,
    };
    host.settle("remoting-terminator");
    Ok(host)
  }

  pub(crate) fn own_address() -> Address {
    Address::with_host_port("fraktor", "own", HOST, PORT)
  }

  pub(crate) fn provider(&self) -> Arc<dyn ActorRefProvider> {
    self.provider.upgrade().expect("the system has its provider")
  }

  pub(crate) fn transport(&self) -> Arc<TestTransport> {
    self.transport.upgrade().expect("the provider has its transport")
  }

  /// Does what a transport does with `message` for `PEER` that it took and cannot send: the dead letters get its
  /// envelopes.
  pub(crate) fn drop_envelope(&self, message: Message) {
    let sequenced = Message::new(SystemMessageEnvelope::new(SeqNo::new(1), message));
    let dead_letters = self.system.dead_letters();
    let envelope = OutboundEnvelope::new(sequenced).with_recipient(Arc::from(PEER));
    dead_letters.tell(envelope, dead_letters.no_sender());
  }

  /// Takes the lines that were noted since the last call.
  pub(crate) fn take_lines(&self) -> Vec<String> {
    mem::take(&mut *lock(&self.lines))
  }

  /// The remote watcher, when the system has one.
  pub(crate) fn remote_watcher(&self) -> Option<ActorRef> {
    let found = self.find("remote-watcher");
    (!found.is_empty_local()).then_some(found)
  }

  fn find(&self, name: &str) -> ActorRef {
    self.system.resolve_actor_ref(&ActorPath::from_string(&format!("fraktor://own/system/{name}")).expect("a path"))
  }

  /// Waits until `/user/echo` and then the system actor `name` have done everything that they were told so far.
  pub(crate) fn settle(&mut self, name: &str) {
    if self.driven {
      self.system.run_until_idle();
      return;
    }
    let limit = TestTime::dilated(LIMIT);
    for actor in [self.echo.clone(), self.find(name)] {
      let answer = actor.ask_with_timeout(Identify::new(()), Timeout::new(limit)).try_await_result(limit);
      answer.expect("the actor answers");
    }
  }

  /// Asks the system to end, and waits until the transport is told so.
  pub(crate) fn terminate(&mut self) {
    drop(self.system.terminate());
    let transport = self.transport();
    self.wait("the transport shuts down", |_| transport.shutdowns() > 0);
  }

  /// Ends the shutdown of the transport, well or as a failure, and waits for the end of the system.
  pub(crate) fn end_transport(&mut self, works: bool) {
    self.transport().end_shutdown(works);
    self.wait("the system ends behind the transport", ActorSystem::is_terminated);
  }

  fn wait(&mut self, what: &str, is_reached: impl Fn(&ActorSystem) -> bool) {
    if self.driven {
      self.system.run_until_idle();
      assert!(is_reached(&self.system), "{what}");
      return;
    }
    let limit = Instant::now() + TestTime::dilated(LIMIT);
    while !is_reached(&self.system) {
      assert!(Instant::now() < limit, "{what}");
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
  }
}
