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

//! The lookup of an I/O extension, and what its manager builds on, in a real actor system with threads.
//!
//! `IoSelectionSpec` stands for an extension like `Tcp`: its manager is a system actor with a random pool
//! of selection handlers (`Tcp.scala:887-906`, `TcpManager.scala:59-75`).

mod support {
  mod held_host;
  pub(super) use held_host::HeldHost;
}

use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    extension::{Extension, ExtensionError, ExtensionId},
    logging::{Debug, Error, LogEvent},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  io::{
    manager_ref,
    selection_handler::{
      ChannelReadable, ChannelRegistration, ChannelRegistry, HasFailureMessage, SelectionHandler,
      SelectionHandlerSettings, WorkerForCommand,
    },
    BufferLease, BufferPool, IoExtension,
  },
  message::Message,
  sync::SpinLockFactory,
};
use fraktor_actor_port::io::{
  options::SocketOptions,
  requests::{ConnectRequest, Interest},
  IoEvent,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use support::HeldHost;

const SELECTORS: usize = 2;
const CHANNELS_PER_SELECTOR: u32 = 2;

/// Asks for a channel that `handler` hears of.
#[derive(Clone, Debug)]
struct Connect {
  handler: ActorRef,
}

/// The answer to a [`Connect`] that got no channel.
#[derive(Clone, Debug)]
struct ConnectFailed;

impl HasFailureMessage for Connect {
  fn failure_message(&self) -> Message {
    Message::new(ConnectFailed)
  }
}

/// A worker has opened its channel.
#[derive(Clone, Debug)]
struct Connected;

/// Makes a worker fail.
struct Fail;

/// Opens a channel that waits to be read from, and tells its handler what comes.
struct Worker {
  registry: ChannelRegistry,
  handler: ActorRef,
  registration: Option<ChannelRegistration>,
}

impl Actor for Worker {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let remote = SocketAddr::from((Ipv4Addr::LOCALHOST, 9));
    let request = ConnectRequest { remote, local: None, options: SocketOptions::default() };
    let (mut registration, _stream) = self.registry.connect(&context.self_ref(), request).map_err(ActorError::from)?;
    registration.enable_interest(Interest::Read).map_err(ActorError::from)?;
    self.registration = Some(registration);
    context.tell(&self.handler, Connected);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Fail>() {
      return Err(ActorError::message("the worker fails"));
    }
    if message.is::<ChannelReadable>() {
      context.tell(&self.handler, ChannelReadable);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}

struct Manager {
  settings: SelectionHandlerSettings,
  selectors: Option<ActorRef>,
}

impl Actor for Manager {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let props = SelectionHandler::pool_props(self.settings.clone(), SELECTORS, INTERNAL_DISPATCHER_ID);
    self.selectors = Some(context.actor_of(props, "selectors").map_err(ActorError::from)?);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(connect) = message.downcast_ref::<Connect>() else {
      context.unhandled(message);
      return Ok(());
    };
    let handler = connect.handler.clone();
    let command = WorkerForCommand::new(connect.clone(), context.sender(), move |registry: &ChannelRegistry| {
      let (registry, handler) = (registry.clone(), handler.clone());
      Props::new(move || Worker { registry: registry.clone(), handler: handler.clone(), registration: None })
    });
    let selectors = self.selectors.clone().expect("the manager has started its selectors");
    context.tell(&selectors, command);
    Ok(())
  }
}

struct TestIoExt {
  manager: ActorRef,
}

impl Extension for TestIoExt {}

impl IoExtension for TestIoExt {
  fn manager_ref(&self) -> ActorRef {
    self.manager.clone()
  }
}

/// The id of an I/O extension on `host`, which counts its creations.
struct TestIo {
  host: HeldHost,
  created: Arc<AtomicUsize>,
}

impl TestIo {
  fn new() -> Self {
    let host = HeldHost::default();
    host.state().opens = true;
    Self { host, created: Arc::default() }
  }
}

impl ExtensionId for TestIo {
  type Ext = TestIoExt;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<TestIoExt, ExtensionError> {
    self.created.fetch_add(1, Ordering::SeqCst);
    let settings = SelectionHandlerSettings::new(Box::new(self.host.clone()), Arc::new(SpinLockFactory))
      .with_max_channels_per_selector(NonZeroU32::new(CHANNELS_PER_SELECTOR))
      .with_worker_dispatcher(DEFAULT_DISPATCHER_ID);
    let props = Props::new(move || Manager { settings: settings.clone(), selectors: None });
    let manager = system
      .system_actor_of(props.with_dispatcher(INTERNAL_DISPATCHER_ID), "IO-TEST")
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    Ok(TestIoExt { manager })
  }
}

fn wait() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

/// Opens channels until every selector is full, and returns the workers.
///
/// The pool is random, so a command may be refused while another selector still has a place. Its
/// commander asks again then.
fn fill(io: &ActorRef, probe: &mut TestProbe) -> Vec<ActorRef> {
  let places = SELECTORS * usize::try_from(CHANNELS_PER_SELECTOR).expect("a small number");
  let mut workers = Vec::new();
  while workers.len() < places {
    workers.extend(connect(io, probe));
  }
  workers
}

/// Returns the worker of a new channel, or nothing when the command was refused.
fn connect(io: &ActorRef, probe: &mut TestProbe) -> Option<ActorRef> {
  probe.send(io, Connect { handler: probe.ref_handle() });
  let answer = probe.receive_one(wait()).expect("a command is answered");
  if answer.message().is::<ConnectFailed>() {
    return None;
  }
  assert!(answer.message().is::<Connected>(), "{:?}", answer.message());
  Some(answer.sender().clone())
}

#[test]
fn the_manager_is_a_system_actor_that_the_first_lookup_starts() {
  let mut spec = FraktorSpec::new("IoExtensionLookup");
  let id = TestIo::new();

  let first = manager_ref(&id, spec.system_mut()).expect("the extension starts");
  let second = manager_ref(&id, spec.system_mut()).expect("the extension is there");

  let root = spec.system().dead_letters().path().parent();
  assert_eq!(first.path(), root.with_child("system").with_child("IO-TEST"));
  assert_eq!(second, first);
  assert_eq!(id.created.load(Ordering::SeqCst), 1);
  spec.terminate();
}

#[test]
fn a_full_pool_refuses_a_command_until_a_worker_ends() {
  let mut spec = FraktorSpec::new("IoExtensionCapacity");
  let id = TestIo::new();
  let io = manager_ref(&id, spec.system_mut()).expect("the extension starts");
  let mut probe = TestProbe::new(spec.system_mut());

  let workers = fill(&io, &mut probe);
  assert_eq!(id.host.state().channels.len(), workers.len(), "each worker has a channel");
  for _ in 0..4 {
    assert!(connect(&io, &mut probe).is_none(), "every selector is full");
  }

  probe.watch(&workers[0]);
  spec.system_mut().stop(&workers[0]);
  probe.expect_terminated(&workers[0], wait());
  // The handler may hear of the end after the probe has.
  let deadline = Instant::now() + wait();
  while connect(&io, &mut probe).is_none() {
    assert!(Instant::now() < deadline, "the place of the ended worker is not given back");
  }
  assert!(connect(&io, &mut probe).is_none(), "the freed place is taken again");
  spec.terminate();
}

#[test]
fn a_worker_hears_once_that_its_channel_is_ready() {
  let mut spec = FraktorSpec::new("IoExtensionReadiness");
  let id = TestIo::new();
  let io = manager_ref(&id, spec.system_mut()).expect("the extension starts");
  let mut probe = TestProbe::new(spec.system_mut());
  let worker = connect(&io, &mut probe).expect("the first channel has a place");

  let key = *id.host.state().channels.keys().next().expect("the host has the channel");
  let op = id.host.take_request(key, Interest::Read).expect("the worker waits to read");
  for _ in 0..3 {
    id.host.post(IoEvent::Ready { key, op, interest: Interest::Read });
  }

  assert_eq!(probe.expect_msg_type::<ChannelReadable>(), ChannelReadable);
  spec.system_mut().stop(&worker);
  probe.watch(&worker);
  probe.expect_terminated(&worker, wait());
  spec.terminate();
}

#[test]
fn the_failure_of_a_worker_is_logged_at_the_debug_level_only() {
  let mut spec = FraktorSpec::new("IoExtensionFailure");
  let id = TestIo::new();
  let io = manager_ref(&id, spec.system_mut()).expect("the extension starts");
  let mut probe = TestProbe::new(spec.system_mut());
  let worker = connect(&io, &mut probe).expect("the first channel has a place");
  let source = worker.path().to_string();
  let mut log = TestProbe::new(spec.system_mut());
  let stream = spec.system().event_stream();
  assert!(stream.subscribe(Some(log.ref_handle()), EventClass::of::<Debug>()));
  assert!(stream.subscribe(Some(log.ref_handle()), EventClass::of::<Error>()));

  probe.watch(&worker);
  worker.tell(Fail, worker.no_sender());
  probe.expect_terminated(&worker, wait());

  let said = log.fish_for_message(wait(), |message| {
    assert!(!message.downcast_ref::<Error>().is_some_and(|event| event.log_source() == source), "{message:?}");
    message.downcast_ref::<Debug>().is_some_and(|event| event.log_source() == source)
  });
  assert_eq!(said.downcast_ref::<Debug>().and_then(LogEvent::message), Some("the worker fails"));
  spec.terminate();
}

/// Fills a buffer with a byte and hands its lease to the reader.
struct Filler {
  pool: BufferPool,
  reader: ActorRef,
}

impl Actor for Filler {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(byte) = message.downcast_ref::<u8>() else {
      context.unhandled(message);
      return Ok(());
    };
    let mut lease = self.pool.acquire().map_err(ActorError::from)?;
    lease.fill(*byte);
    context.tell(&self.reader, lease);
    Ok(())
  }
}

/// What a reader found in a buffer, and how many leases were out then.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Read {
  bytes: Vec<u8>,
  leases: u64,
}

struct Reader {
  pool: BufferPool,
  probe: ActorRef,
}

impl Actor for Reader {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(lease) = message.downcast_ref::<BufferLease>() {
      context.tell(&self.probe, Read { bytes: lease.to_vec(), leases: self.pool.checked_out() });
    }
    Ok(())
  }
}

#[test]
fn a_lease_goes_from_one_actor_to_another_and_back_to_its_pool() {
  let mut spec = FraktorSpec::new("IoExtensionLease");
  let mut probe = TestProbe::new(spec.system_mut());
  let pool = BufferPool::new(4, 1, &SpinLockFactory);
  let (of_reader, handler) = (pool.clone(), probe.ref_handle());
  let reader = Props::new(move || Reader { pool: of_reader.clone(), probe: handler.clone() });
  let reader = spec.system_mut().actor_of(reader);
  let of_filler = pool.clone();
  let filler = Props::new(move || Filler { pool: of_filler.clone(), reader: reader.clone() });
  let filler = spec.system_mut().actor_of(filler);

  for byte in [7_u8, 9] {
    probe.send(&filler, byte);
    assert_eq!(probe.expect_msg_type::<Read>(), Read { bytes: vec![byte; 4], leases: 1 });
    // The lease ends with its message, after the reader has answered.
    probe.await_cond(|| (pool.checked_out(), pool.idle()) == (0, 1), wait());
  }
  spec.terminate();
}

#[test]
fn the_end_of_the_system_closes_every_channel_and_leaves_no_circle() {
  let mut spec = FraktorSpec::new("IoExtensionStop");
  let id = TestIo::new();
  let io = manager_ref(&id, spec.system_mut()).expect("the extension starts");
  let mut probe = TestProbe::new(spec.system_mut());
  drop(fill(&io, &mut probe));
  let host = id.host.clone();
  assert_eq!(host.state().sinks.len(), SELECTORS);

  spec.terminate();

  assert!(host.state().channels.is_empty(), "the selectors closed their channels");
  assert!(host.state().sinks.is_empty(), "the selectors dropped their sinks");
  drop((probe, io, id, spec));
  let deadline = Instant::now() + wait();
  while host.holders() > 1 {
    assert!(Instant::now() < deadline, "{} holders of the host are left", host.holders());
    thread::yield_now();
  }
}
