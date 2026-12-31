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

//! The drop of a transport that nobody has shut down (`ArteryTransport.scala:499-517`, `669-710`), without sockets.

extern crate fraktor_remote_testkit;

mod support {
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod test_host;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod test_node;

  pub(super) use test_node::TestNode;
}

use std::{
  future::{ready, Future},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, address::AddressFromUriString, scheduler::TaskExecutor, supervision::ActorError},
  bytes::byte_string::ByteString,
  dispatch::DEFAULT_DISPATCHER_ID,
  pattern::detached::DetachedFuture,
};
use fraktor_actor_port::ExecutionFailure;
use fraktor_remote_domain::{
  association_state::{OutboundSendDecision, RemoteUidState},
  framing::StreamId,
};
use fraktor_remote_kernel::kernel::{
  artery::{
    artery_settings::{AdvancedSettings, AdvancedValues, ArterySettings, ArteryValues},
    inbound::{InboundListener, InboundStreams, StreamFrame},
    outbound::{
      OutboundListener, OutboundOfferError, OutboundStreams, OutboundTransport, TimedAssociation, TransportKillSwitch,
    },
    tcp::ConnectionFlows,
    transport::{TcpTransport, TransportAssociation},
  },
  control::UniqueAddress,
  flush::FlushedAssociation,
};
use fraktor_remote_port::{
  tcp::{ConnectTarget, ConnectionAcceptor, RemoteTcpConnectorPort, RemoteTcpListenerPort, RemoteTcpObserver},
  RemoteClockPort,
};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink},
  error::StreamError,
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};
use support::TestNode;

const ORDINARY: usize = OutboundSendDecision::ORDINARY_QUEUE_INDEX;
/// Half of this passes between two looks for unused associations.
const REMOVE_AFTER: Duration = Duration::from_secs(2);

struct Frozen;

impl RemoteClockPort for Frozen {
  fn now_nanos(&self) -> u64 {
    0
  }
}

struct NoConnections;

impl RemoteTcpConnectorPort for NoConnections {
  fn connect(&self, _: &ConnectTarget, _: Box<dyn RemoteTcpObserver>) {
    panic!("a stream without a message connects");
  }
}

/// Every stream has to end in silence: the transport ends, and nothing has failed.
struct Silent;

impl InboundListener for Silent {
  fn restarts(&self, cause: &StreamError) {
    panic!("the inbound streams restart: {cause}");
  }

  fn terminate(&self, cause: &StreamError) {
    panic!("the inbound streams terminate the system: {cause}");
  }

  fn large_message_dropped(&self) {
    panic!("nobody sends a message");
  }
}

impl OutboundListener<u8> for Silent {
  fn dropped(&self, _: StreamId, pending: Vec<u8>) {
    panic!("nobody sends a message: {pending:?}");
  }

  fn restarts(&self, stream: StreamId, cause: Option<&StreamError>) {
    panic!("{stream:?} restarts: {cause:?}");
  }

  fn quarantine(&self, reason: String) {
    panic!("{reason}");
  }

  fn terminate(&self, stream: StreamId, cause: &StreamError) {
    panic!("{stream:?} terminates the system: {cause}");
  }
}

/// An association whose peer gets the hint and never answers.
struct Unanswered;

impl TimedAssociation for Unanswered {
  fn last_used_nanos(&self) -> u64 {
    0
  }

  fn uid_state(&self) -> RemoteUidState {
    RemoteUidState::UidKnown
  }

  fn quarantine(&self, reason: String) {
    panic!("{reason}");
  }
}

impl FlushedAssociation for Unanswered {
  fn send_termination_hint(&self, _: &ActorRef) -> Result<u32, ActorError> {
    Ok(1)
  }

  fn unique_remote_address(&self) -> Option<UniqueAddress> {
    Some(UniqueAddress::new(AddressFromUriString::apply("pekko://remote@127.0.0.1:1"), 1))
  }
}

impl TransportAssociation for Unanswered {
  fn streams_completed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
    Box::pin(ready(()))
  }

  fn removed_after_quarantined(&self) {
    panic!("the peer is known");
  }
}

/// A listener that counts the calls. It keeps its acceptor, as a listener does that nobody unbinds.
#[derive(Clone, Default)]
struct Listener {
  acceptor: Arc<Mutex<Option<Box<dyn ConnectionAcceptor>>>>,
  unbinds: Arc<AtomicUsize>,
}

impl RemoteTcpListenerPort for Listener {
  fn listen(&self, acceptor: Box<dyn ConnectionAcceptor>) -> Result<(), String> {
    *self.acceptor.lock().expect("acceptor") = Some(acceptor);
    Ok(())
  }

  fn unbind(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    self.unbinds.fetch_add(1, Ordering::SeqCst);
    Box::pin(ready(()))
  }
}

/// Counts the tasks, and forgets them once `is_closed`.
struct Counting {
  tasks: AtomicUsize,
  is_closed: AtomicBool,
  runs: Arc<dyn TaskExecutor>,
}

impl TaskExecutor for Counting {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.tasks.fetch_add(1, Ordering::SeqCst);
    if self.is_closed.load(Ordering::SeqCst) {
      drop(task);
      return Ok(());
    }
    self.runs.execute(task)
  }
}

/// A transport that runs, with the streams of one association.
struct Fixture {
  transport: Arc<TcpTransport<StreamFrame>>,
  switch: TransportKillSwitch,
  inbound: Arc<InboundStreams<StreamFrame>>,
  outbound: Arc<OutboundStreams<u8>>,
  listener: Listener,
  executor: Arc<Counting>,
  node: TestNode,
}

impl Fixture {
  fn start() -> Self {
    let mut node = TestNode::driven("transport");
    let advanced = AdvancedValues {
      dispatcher: DEFAULT_DISPATCHER_ID.to_owned(),
      remove_quarantined_association_after: REMOVE_AFTER,
      ..AdvancedValues::default()
    };
    let advanced = AdvancedSettings::new(advanced).expect("valid settings");
    let settings = ArterySettings::from_values(ArteryValues::default(), advanced).expect("valid settings");
    let supervisor = StreamSupervisor::start(&node.system).expect("a stream supervisor");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let (switch, runs) = (TransportKillSwitch::new(), node.system.execution_context());
    let inbound = InboundStreams::new(
      (settings.clone(), switch.clone()),
      |_| Flow::from_function(|frame: StreamFrame| frame),
      (|_: &StreamFrame| 0, |_| Sink::ignore()),
      Arc::new(Silent),
      (materializer.clone(), Arc::clone(&runs)),
      Frozen,
      true,
    );
    let flows = ConnectionFlows::new(Arc::new(NoConnections), None, settings.clone()).expect("no TLS");
    let outbound = OutboundStreams::new(
      OutboundTransport::new(flows.clone(), settings.clone(), "peer", 1),
      switch.clone(),
      |_| Flow::from_function(|byte: u8| ByteString::from_array(&[byte], 0, 1)),
      Arc::new(Silent) as Arc<dyn OutboundListener<u8>>,
      (materializer, Arc::clone(&runs)),
      Frozen,
      true,
    );
    let listener = Listener::default();
    let executor = Arc::new(Counting { tasks: AtomicUsize::new(0), is_closed: AtomicBool::new(false), runs });
    let transport = TcpTransport::new(
      &node.system,
      (settings, switch.clone()),
      Arc::clone(&inbound),
      flows,
      (Box::new(listener.clone()), ("127.0.0.1".to_owned(), 1)),
      Arc::clone(&executor) as Arc<dyn TaskExecutor>,
      Frozen,
    );
    transport.start().expect("a running transport");
    outbound.associate().expect("running streams");
    node.system.run_until_idle();
    Self { transport, switch, inbound, outbound, listener, executor, node }
  }

  /// Drops the transport, and lets the system do what follows from that.
  fn drop_transport(self) -> Dropped {
    let Self { transport, switch, inbound, outbound, listener, executor, mut node } = self;
    let streams = Arc::clone(&outbound);
    let ends = async move {
      inbound.streams_completed().await;
      streams.streams_completed().await;
    };
    let (have_ended, ended) = (Arc::new(AtomicBool::new(false)), node.system.execution_context());
    let mark = Arc::clone(&have_ended);
    DetachedFuture::start(ends, Arc::clone(&ended)).on_complete(move |_| mark.store(true, Ordering::SeqCst), ended);
    node.system.run_until_idle();
    assert!(!have_ended.load(Ordering::SeqCst), "the streams have ended before the drop");
    assert_eq!(Arc::strong_count(&transport), 1, "the test drops the last reference");
    drop(transport);
    node.system.run_until_idle();
    Dropped { have_ended: have_ended.load(Ordering::SeqCst), switch, outbound, listener, executor, node }
  }
}

/// What is left after the drop.
struct Dropped {
  have_ended: bool,
  switch: TransportKillSwitch,
  outbound: Arc<OutboundStreams<u8>>,
  listener: Listener,
  executor: Arc<Counting>,
  node: TestNode,
}

impl Dropped {
  fn assert_streams_have_ended(&self) {
    assert!(self.have_ended, "a stream outlives its transport");
    assert_eq!(self.outbound.offer(ORDINARY, 1), Err((OutboundOfferError::Stopped, 1)));
    assert_eq!(self.listener.unbinds.load(Ordering::SeqCst), 1, "nobody unbinds the listener");
  }

  /// The scheduler asks the executor for every look at the associations.
  fn assert_looks_for_no_association(&mut self) {
    let tasks = self.executor.tasks.load(Ordering::SeqCst);
    (0..4).for_each(|_| self.node.advance(REMOVE_AFTER));
    assert_eq!(self.executor.tasks.load(Ordering::SeqCst), tasks, "the removal of associations goes on");
  }
}

#[test]
fn a_transport_looks_for_unused_associations_until_it_is_dropped() {
  let mut fixture = Fixture::start();
  assert_eq!(fixture.executor.tasks.load(Ordering::SeqCst), 0);
  fixture.node.advance(REMOVE_AFTER * 2);
  assert_ne!(fixture.executor.tasks.load(Ordering::SeqCst), 0, "nobody looks for unused associations");
  fixture.drop_transport().assert_looks_for_no_association();
}

#[test]
fn a_transport_that_is_dropped_without_a_shutdown_ends_its_streams_and_its_listener() {
  let fixture = Fixture::start();
  assert!(!fixture.switch.is_shutdown());
  let dropped = fixture.drop_transport();
  assert!(dropped.switch.is_shutdown(), "a stream may still start");
  dropped.assert_streams_have_ended();
}

/// The executor of the shutdown gives its work up while the flush waits, so nobody but the drop ends the streams.
#[test]
fn a_transport_ends_although_its_shutdown_is_given_up() {
  let mut fixture = Fixture::start();
  fixture.transport.add_association(Arc::new(Unanswered)).expect("a running transport");
  drop(fixture.transport.shutdown());
  fixture.node.system.run_until_idle();
  assert!(fixture.switch.is_shutdown(), "the shutdown has not begun");
  assert_eq!(Arc::strong_count(&fixture.transport), 2, "the shutdown does not wait for the flush");
  fixture.executor.is_closed.store(true, Ordering::SeqCst);
  fixture.node.advance(AdvancedValues::default().shutdown_flush_timeout * 2);
  let mut dropped = fixture.drop_transport();
  dropped.assert_streams_have_ended();
  dropped.assert_looks_for_no_association();
}
