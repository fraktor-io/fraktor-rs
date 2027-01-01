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

//! Checks how a registry works with a host that calls back at once or refuses requests.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::string::ToString;
use alloc::sync::Arc as StdArc;
use alloc::vec::Vec;
use core::mem::take;
use core::net::{Ipv4Addr, SocketAddr};
use std::sync::{Mutex, MutexGuard};

use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{AcceptedId, ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_actor_port::io::requests::{CloseMode, ConnectRequest, Interest, ListenRequest};
use fraktor_actor_port::io::{
  AcceptedTcpStream, IoEvent, IoEventSink, IoSelector, TcpListenerChannel, TcpStreamChannel, TcpTransport,
};

use super::{ChannelReadable, ChannelRegistration, ChannelRegistry, HasFailureMessage, Retry, WorkerForCommand};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::serialization::verification::LibraryMessages;
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::ChannelBoundary;

/// What the host was asked for, with the slot and the generation of the channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Asked {
  Connect(usize, u64),
  FinishConnect(OperationId),
  Interest(Interest, bool),
  Close(CloseMode),
}

#[derive(Default)]
struct HostState {
  asked: Vec<Asked>,
  opened: BTreeSet<ChannelKey>,
  sink: Option<Arc<dyn IoEventSink>>,
  refuses: bool,
}

/// A host that closes a channel within the request, and refuses requests when the test says so.
#[derive(Clone, Default)]
struct PromptHost(Arc<Mutex<HostState>>);

impl PromptHost {
  fn state(&self) -> MutexGuard<'_, HostState> {
    self.0.lock().expect("no test panics with the host")
  }

  fn post(&self, event: IoEvent) {
    let sink = self.state().sink.clone();
    if let Some(sink) = sink {
      sink.post(event);
    }
  }

  fn answer<T>(&self, phase: IoPhase, answer: T) -> Result<T, IoError> {
    if self.state().refuses {
      Err(IoError::new(IoErrorKind::Other, phase))
    } else {
      Ok(answer)
    }
  }
}

impl TcpTransport for PromptHost {
  fn open_selector(&self, _id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError> {
    self.state().sink = Some(Arc::from(sink));
    Ok(Box::new(self.clone()))
  }
}

impl IoSelector for PromptHost {
  fn bind(
    &self,
    _key: ChannelKey,
    _op: OperationId,
    _request: ListenRequest,
  ) -> Result<Box<dyn TcpListenerChannel>, IoError> {
    Err(IoError::new(IoErrorKind::Unsupported, IoPhase::Bind))
  }

  fn connect(
    &self,
    key: ChannelKey,
    _op: OperationId,
    _request: ConnectRequest,
  ) -> Result<Box<dyn TcpStreamChannel>, IoError> {
    self.state().asked.push(Asked::Connect(key.slot(), key.generation()));
    let channel: Box<dyn TcpStreamChannel> = Box::new(SilentStream);
    let answer = self.answer(IoPhase::Connect, channel)?;
    self.state().opened.insert(key);
    Ok(answer)
  }

  fn finish_connect(&self, key: ChannelKey, op: OperationId) -> Result<(), IoError> {
    self.state().asked.push(Asked::FinishConnect(op));
    self.answer(IoPhase::Connect, ()).inspect_err(|_| {
      self.state().opened.remove(&key);
    })
  }

  fn take_accepted(&self, _id: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>> {
    None
  }

  fn adopt(
    &self,
    _key: ChannelKey,
    _op: OperationId,
    _stream: Box<dyn AcceptedTcpStream>,
    _options: SocketOptions,
  ) -> Result<Box<dyn TcpStreamChannel>, IoError> {
    Err(IoError::new(IoErrorKind::Unsupported, IoPhase::Register))
  }

  fn set_interest(&self, key: ChannelKey, interest: Interest, op: Option<OperationId>) -> Result<(), IoError> {
    self.state().asked.push(Asked::Interest(interest, op.is_some()));
    self.answer(IoPhase::Register, ()).inspect_err(|_| {
      self.state().opened.remove(&key);
    })
  }

  fn cancel_and_close(&self, key: ChannelKey, mode: CloseMode) {
    self.state().asked.push(Asked::Close(mode));
    if self.state().opened.remove(&key) {
      self.post(IoEvent::Closed { key });
    }
  }

  fn shutdown(&self) {
    let opened = take(&mut self.state().opened);
    for key in opened {
      self.post(IoEvent::Closed { key });
    }
    let sink = self.state().sink.take();
    drop(sink);
  }
}

struct SilentStream;

impl TcpStreamChannel for SilentStream {
  fn try_read(&mut self, _dst: &mut [u8]) -> Result<usize, IoError> {
    Err(IoError::new(IoErrorKind::WouldBlock, IoPhase::Read))
  }

  fn try_write(&mut self, _src: &[u8]) -> Result<usize, IoError> {
    Err(IoError::new(IoErrorKind::WouldBlock, IoPhase::Write))
  }

  fn shutdown_write(&mut self) -> Result<(), IoError> {
    Ok(())
  }
}

type Heard = Arc<Mutex<Vec<Message>>>;

struct Listener(Heard);

impl Actor for Listener {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("no test panics with the messages").push(message);
    Ok(())
  }
}

/// A registry at a [`PromptHost`], and an actor whose channels it has.
struct Scene {
  system: ActorSystem,
  actor: ActorRef,
  heard: Heard,
  host: PromptHost,
  registry: ChannelRegistry,
}

impl Scene {
  fn new() -> Self {
    let mut system = ActorSystem::new("selection-unit", StdArc::new(ChannelBoundary::new()));
    let heard = Heard::default();
    let of_actor = Arc::clone(&heard);
    let actor = system.actor_of(Props::new(move || Listener(Arc::clone(&of_actor))));
    system.run_until_idle();
    let host = PromptHost::default();
    let transport = host.clone();
    let open_selector = move |id, sink| transport.open_selector(id, sink);
    let registry = ChannelRegistry::open(SelectorId::new(3), &open_selector, &SpinLockFactory).expect("the host opens");
    Self { system, actor, heard, host, registry }
  }

  fn connect(&self) -> Result<ChannelRegistration, IoError> {
    let remote = SocketAddr::from((Ipv4Addr::LOCALHOST, 9));
    let request = ConnectRequest { remote, local: None, options: SocketOptions::default() };
    self.registry.connect(&self.actor, request).map(|(registration, _stream)| registration)
  }

  fn asked(&self) -> Vec<Asked> {
    take(&mut self.host.state().asked)
  }

  fn heard(&mut self) -> Vec<Message> {
    self.system.run_until_idle();
    take(&mut *self.heard.lock().expect("no test panics with the messages"))
  }
}

#[test]
fn a_channel_that_the_host_refuses_leaves_nothing() {
  let scene = Scene::new();
  scene.host.state().refuses = true;

  let refused = scene.connect().err().expect("the host refuses");

  assert_eq!((refused.kind(), refused.phase()), (IoErrorKind::Other, IoPhase::Connect));
  assert_eq!(scene.registry.registrations(), 0);
  scene.host.state().refuses = false;
  let _registration = scene.connect().expect("the host opens the next one");
  assert_eq!(scene.asked(), [Asked::Connect(0, 1), Asked::Connect(0, 2)], "the place is used again");
}

#[test]
fn enabling_an_interest_twice_asks_the_host_once() {
  let mut scene = Scene::new();
  let mut registration = scene.connect().expect("the host opens it");
  scene.asked();

  assert!(registration.enable_interest(Interest::Read).is_ok());
  assert!(registration.enable_interest(Interest::Read).is_ok(), "a second request changes nothing");
  assert_eq!(scene.asked(), [Asked::Interest(Interest::Read, true)]);
  assert!(scene.heard().is_empty());
}

#[test]
fn refused_enable_vacates_the_channel() {
  let scene = Scene::new();
  let mut registration = scene.connect().expect("the host opens it");
  registration.enable_interest(Interest::Read).expect("the host waits for reads");
  scene.host.state().refuses = true;

  let refused = registration.enable_interest(Interest::Write);
  assert_eq!(refused, Err(IoError::new(IoErrorKind::Other, IoPhase::Register)));
  check_vacated_registration(&scene, registration);
}

#[test]
fn refused_disable_vacates_the_channel() {
  let scene = Scene::new();
  let mut registration = scene.connect().expect("the host opens it");
  registration.enable_interest(Interest::Read).expect("the host waits for reads");
  scene.host.state().refuses = true;

  let refused = registration.disable_interest(Interest::Read);
  assert_eq!(refused, Err(IoError::new(IoErrorKind::Other, IoPhase::Register)));
  check_vacated_registration(&scene, registration);
}

fn check_vacated_registration(scene: &Scene, mut registration: ChannelRegistration) {
  assert_eq!(scene.registry.registrations(), 0);
  scene.asked();
  scene.host.state().refuses = false;
  let next = scene.connect().expect("the host reuses the slot");
  assert_eq!(next.key().slot(), registration.key().slot());
  assert_ne!(next.key().generation(), registration.key().generation());
  let retry = registration.enable_interest(Interest::Read);
  assert_eq!(retry, Err(IoError::new(IoErrorKind::Closed, IoPhase::Register)));
  let ran = Arc::new(Mutex::new(false));
  let of_thunk = Arc::clone(&ran);
  registration.cancel_and_close(CloseMode::Graceful, move || *of_thunk.lock().expect("one thunk") = true);
  assert!(*ran.lock().expect("one thunk"), "no Closed event is due");
  assert_eq!(scene.asked(), [Asked::Connect(0, 2)], "the old registration makes no more requests");
  assert_eq!(scene.registry.registrations(), 1);
}

/// Posts `event`, and checks that the actor of the channel hears it and nothing else.
fn check_heard(scene: &mut Scene, event: IoEvent) {
  scene.host.post(event.clone());
  let heard = scene.heard();
  assert_eq!(heard.iter().map(Message::downcast_ref::<IoEvent>).collect::<Vec<_>>(), [Some(&event)]);
}

// `TcpOutgoingConnection.scala:122-143`: a connect that is not finished is looked at again, as often as the
// actor asks for it.
#[test]
fn a_pending_connect_is_looked_at_again_until_it_is_finished() {
  let mut scene = Scene::new();
  let registration = scene.connect().expect("the host opens it");
  let (key, local) = (registration.key(), SocketAddr::from((Ipv4Addr::LOCALHOST, 8)));
  scene.asked();

  check_heard(&mut scene, IoEvent::ConnectPending { key, op: OperationId::new(1) });
  // The request to connect was the first one, and each look is a request of its own.
  for op in [OperationId::new(2), OperationId::new(3)] {
    assert_eq!(registration.finish_connect(), Ok(()));
    assert_eq!(scene.asked(), [Asked::FinishConnect(op)]);
    check_heard(&mut scene, IoEvent::ConnectPending { key, op });
  }
  assert_eq!(registration.finish_connect(), Ok(()));
  let op = OperationId::new(4);
  assert_eq!(scene.asked(), [Asked::FinishConnect(op)]);
  check_heard(&mut scene, IoEvent::Connected { key, op, remote: local, local });
  assert_eq!(scene.registry.registrations(), 1, "the connection keeps its place");
}

// `TcpOutgoingConnection.scala:64-72`: the actor hears why and closes the channel itself.
#[test]
fn a_connect_that_fails_later_keeps_its_place_until_it_is_closed() {
  let mut scene = Scene::new();
  let registration = scene.connect().expect("the host opens it");
  let key = registration.key();
  assert_eq!(registration.finish_connect(), Ok(()));
  scene.asked();

  let error = IoError::new(IoErrorKind::ConnectionRefused, IoPhase::Connect);
  check_heard(&mut scene, IoEvent::ConnectFailed { key, op: OperationId::new(2), error });
  assert_eq!(scene.registry.registrations(), 1);

  drop(registration);
  assert_eq!(scene.asked(), [Asked::Close(CloseMode::Abort)]);
  assert_eq!(scene.registry.registrations(), 0);
}

#[test]
fn refused_finish_connect_vacates_the_channel() {
  let scene = Scene::new();
  let registration = scene.connect().expect("the host opens it");
  scene.host.state().refuses = true;

  assert_eq!(registration.finish_connect(), Err(IoError::new(IoErrorKind::Other, IoPhase::Connect)));
  check_vacated_registration(&scene, registration);
}

#[test]
fn a_closed_channel_does_not_look_at_its_connect() {
  let scene = Scene::new();
  let registration = scene.connect().expect("the host opens it");
  registration.cancel_and_close(CloseMode::Abort, || {});
  let _next = scene.connect().expect("the host reuses the slot");
  scene.asked();

  assert_eq!(registration.finish_connect(), Err(IoError::new(IoErrorKind::Closed, IoPhase::Connect)));
  assert_eq!(scene.asked(), [], "the host is not asked about the next channel either");
  assert_eq!(scene.registry.registrations(), 1, "the next channel keeps its place");
}

#[test]
fn a_host_may_close_within_the_request() {
  let scene = Scene::new();
  let registration = scene.connect().expect("the host opens it");
  scene.asked();
  let (registry, left) = (scene.registry.clone(), Arc::new(Mutex::new(None)));
  let of_thunk = Arc::clone(&left);

  // A lock that is held here would let the registry wait for ever.
  registration.cancel_and_close(CloseMode::Graceful, move || {
    *of_thunk.lock().expect("one thunk") = Some(registry.registrations());
  });

  assert_eq!(*left.lock().expect("one thunk"), Some(0), "it runs after the place is vacant");
  assert_eq!(scene.asked(), [Asked::Close(CloseMode::Graceful)], "the drop does not close it again");
}

#[test]
fn a_dropped_registration_aborts_its_channel() {
  let scene = Scene::new();
  drop(scene.connect().expect("the host opens it"));

  assert_eq!(scene.asked(), [Asked::Connect(0, 1), Asked::Close(CloseMode::Abort)]);
  assert_eq!(scene.registry.registrations(), 0);
}

#[test]
fn a_channel_that_is_closed_already_runs_the_thunk_at_once() {
  let scene = Scene::new();
  let mut registration = scene.connect().expect("the host opens it");
  scene.host.post(IoEvent::Closed { key: registration.key() });
  scene.asked();
  let ran = Arc::new(Mutex::new(false));
  let of_thunk = Arc::clone(&ran);

  let refused = registration.enable_interest(Interest::Write).expect_err("the channel is closed");
  assert_eq!(refused.kind(), IoErrorKind::Closed);
  assert!(registration.disable_interest(Interest::Write).is_ok());
  registration.cancel_and_close(CloseMode::Graceful, move || *of_thunk.lock().expect("one thunk") = true);

  assert!(*ran.lock().expect("one thunk"));
  assert_eq!(scene.asked(), [], "the host has nothing of the channel");
}

#[test]
fn only_an_open_channel_of_this_selector_is_heard() {
  let mut scene = Scene::new();
  let mut old = scene.connect().expect("the host opens it");
  assert!(old.enable_interest(Interest::Read).is_ok());
  let old_key = old.key();
  drop(old);
  let mut new = scene.connect().expect("the host opens it");
  assert!(new.enable_interest(Interest::Read).is_ok());
  let key = new.key();
  assert_eq!((old_key.slot(), key.slot()), (0, 0));

  // The request to connect was the first one of each channel.
  let op = OperationId::new(2);
  let foreign = ChannelKey::new(SelectorId::new(4), key.slot(), key.generation());
  let unknown = ChannelKey::new(key.selector(), 9, 1);
  for key in [old_key, foreign, unknown] {
    scene.host.post(IoEvent::Ready { key, op, interest: Interest::Read });
    scene.host.post(IoEvent::ConnectPending { key, op });
    scene.host.post(IoEvent::Closed { key });
  }
  assert!(scene.heard().is_empty());

  let pending = IoEvent::ConnectPending { key, op: OperationId::new(1) };
  scene.host.post(pending.clone());
  scene.host.post(IoEvent::Ready { key, op, interest: Interest::Read });
  let heard = scene.heard();
  assert_eq!(heard.len(), 2);
  assert_eq!(heard[0].downcast_ref::<IoEvent>(), Some(&pending));
  assert!(heard[1].is::<ChannelReadable>());
}

#[test]
fn a_registry_that_has_shut_down_opens_nothing() {
  let scene = Scene::new();
  let registration = scene.connect().expect("the host opens it");
  scene.asked();

  scene.registry.shutdown();
  scene.registry.shutdown();

  assert_eq!(scene.registry.registrations(), 0);
  let refused = scene.connect().err().expect("the registry is closed");
  assert_eq!((refused.kind(), refused.phase()), (IoErrorKind::Closed, IoPhase::Connect));
  assert_eq!(refused.to_string(), "connect failed: closed");
  drop(registration);
  assert_eq!(scene.asked(), [], "the host is asked for nothing any more");
}

#[test]
fn a_registry_and_its_host_do_not_keep_each_other() {
  let Scene { system, actor, heard, host, registry } = Scene::new();
  let sink: Weak<dyn IoEventSink> = Arc::downgrade(host.state().sink.as_ref().expect("the selector is open"));
  let host_state = Arc::downgrade(&host.0);

  // The host still has the sink, as one that never shuts down.
  drop((registry, host));
  assert!(host_state.upgrade().is_none(), "the host is gone");
  assert!(sink.upgrade().is_none(), "the sink is gone");
  drop((system, actor, heard));
}

#[derive(Debug)]
struct Command;

impl HasFailureMessage for Command {
  fn failure_message(&self) -> Message {
    Message::new(())
  }
}

// `SelectionHandler.scala:73,96-109`: the readiness messages have no marker.
#[test]
fn the_messages_of_a_selector_are_not_verified() {
  let scene = Scene::new();
  let command =
    WorkerForCommand::new(Command, scene.actor.clone(), |_registry| Props::new(|| Listener(Heard::default())));
  let registration = scene.connect().expect("the host opens it");

  assert!(LibraryMessages::includes(&Message::new(Retry::new(command.clone(), 1))));
  assert!(LibraryMessages::includes(&Message::new(command)));
  assert!(LibraryMessages::includes(&Message::new(registration)));
  assert!(!LibraryMessages::includes(&Message::new(ChannelReadable)));
}
