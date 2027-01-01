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

//! Values of the user that panic as a container of remoting lets go of them (#4090). A second panic while the
//! first one unwinds aborts the process, so every case runs in a child process.
//!
//! Not a port of a Pekko case: Pekko leaves these values to the garbage collector, which fails nobody.

extern crate fraktor_remote_testkit;

use std::{
  env, iter,
  mem::forget,
  panic::{catch_unwind, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_remote_domain::{compression_table::TableVersion, instrument_metadata::InstrumentId};
use fraktor_remote_kernel::kernel::{
  artery::{
    lru_bounded_cache::{LruBoundedCache, LruCachePolicy},
    send_queue::SendQueueBuffer,
    ImmutableLongMap,
  },
  association::{AssociationRegistry, HandshakeInboundOutcome, OutboundDispatch},
  compression::{CompressionTable, DecompressionTable, InboundCompression},
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  control_junction::OutboundControlJunction,
  failure_detector::{DefaultFailureDetectorRegistry, FailureDetector, FailureDetectorRegistry},
  handshake::HandshakeSettings,
  instrument::{InstrumentError, InstrumentedMessage, RemoteInstrument, RemoteInstruments},
  large_message::LargeMessageRouter,
  serialization::remote_deployment::ActorFactoryRegistry,
  system_message::delivery::SystemMessageDelivery,
};
use fraktor_remote_testkit::FakeClock;

const IN_CHILD: &str = "FRAKTOR_REMOTE_CONTAINER_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn(&Bombs)) {
  if env::var_os(IN_CHILD).is_some() {
    return body(&Bombs::default());
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Makes bombs, and counts the ones that went off.
#[derive(Default)]
struct Bombs(Arc<AtomicUsize>);

impl Bombs {
  fn bomb(&self, number: usize) -> Bomb {
    Bomb { number, drops: self.0.clone() }
  }

  fn two(&self) -> Vec<Bomb> {
    vec![self.bomb(0), self.bomb(1)]
  }

  /// Drops `container`, which lets no panic out, and expects `count` drops so far.
  fn expect_after_drop<C>(&self, container: C, count: usize) {
    drop(container);
    assert_eq!(self.0.load(Ordering::SeqCst), count, "every value is dropped");
  }
}

/// A value of the user whose drop panics, also while another panic unwinds.
#[derive(Clone, Debug)]
struct Bomb {
  number: usize,
  drops: Arc<AtomicUsize>,
}

impl PartialEq for Bomb {
  fn eq(&self, other: &Self) -> bool {
    self.number == other.number
  }
}

impl Eq for Bomb {}

impl Drop for Bomb {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    panic!("the drop of value {} panics (expected)", self.number);
  }
}

#[test]
fn a_send_queue_buffer() {
  in_a_child_process("a_send_queue_buffer", |bombs| {
    let mut buffer = SendQueueBuffer::new(2);
    bombs.two().into_iter().for_each(|bomb| buffer.offer(bomb).expect("there is room"));
    bombs.expect_after_drop(buffer, 2);
  });
}

#[test]
fn an_outbound_control_junction() {
  in_a_child_process("an_outbound_control_junction", |bombs| {
    let mut junction = OutboundControlJunction::new(2);
    bombs.two().into_iter().for_each(|bomb| drop(junction.send_control_message(bomb)));
    drop(junction.on_push(bombs.bomb(2)));
    assert_eq!(junction.buffered_len(), 3);
    bombs.expect_after_drop(junction, 3);
  });
}

#[test]
fn a_large_message_router() {
  in_a_child_process("a_large_message_router", |bombs| {
    let mut router = LargeMessageRouter::with_defaults();
    for queue in [0, 1, 2] {
      let decision = router.decision_for_queue_index(queue);
      for bomb in bombs.two() {
        router.enqueue_for_decision(decision, 1, bomb).expect("the message fits");
      }
    }
    assert_eq!([router.pending_control(), router.pending_large(), router.pending_ordinary()], [2; 3]);
    bombs.expect_after_drop(router, 6);
  });
}

/// A delivery with two unacknowledged messages, their two copies to resend, and two waiting messages.
fn busy_delivery(bombs: &Bombs) -> SystemMessageDelivery<Bomb> {
  let mut delivery = SystemMessageDelivery::new(Some(7), 8, 8, 10);
  for bomb in bombs.two().into_iter().chain(bombs.two()) {
    delivery.send(bomb).expect("the queue takes the message");
  }
  // The transport keeps what it was given.
  forget(delivery.take_next());
  forget(delivery.take_next());
  assert!(delivery.resend_tick());
  assert_eq!((delivery.unacknowledged().len(), delivery.control_queue().len()), (2, 2));
  delivery
}

#[test]
fn a_system_message_delivery() {
  in_a_child_process("a_system_message_delivery", |bombs| {
    let delivery = busy_delivery(bombs);
    bombs.expect_after_drop(delivery, 6);
  });
}

#[test]
fn a_stopped_system_message_delivery() {
  in_a_child_process("a_stopped_system_message_delivery", |bombs| {
    let mut delivery = busy_delivery(bombs);
    assert!(delivery.stop());
    assert_eq!(bombs.0.load(Ordering::SeqCst), 2, "the copies to resend are gone");
    assert_eq!(delivery.dead_letters().len(), 4);
    bombs.expect_after_drop(delivery, 6);
  });
}

#[test]
fn a_compression_table() {
  in_a_child_process("a_compression_table", |bombs| {
    let table = CompressionTable::new(1, TableVersion::FIRST, bombs.two().into_iter().zip(0..).collect());
    bombs.expect_after_drop(table, 2);
  });
}

#[test]
fn a_compression_table_with_a_gap() {
  in_a_child_process("a_compression_table_with_a_gap", |bombs| {
    let table = CompressionTable::new(1, TableVersion::FIRST, bombs.two().into_iter().zip(1..).collect());
    let payload = catch_unwind(AssertUnwindSafe(|| table.invert())).expect_err("the ids do not start at 0");
    assert!(payload.downcast_ref::<String>().is_some_and(|text| text.contains("lowest allocated id was 1")));
    bombs.expect_after_drop((), 2);
  });
}

#[test]
fn a_decompression_table() {
  in_a_child_process("a_decompression_table", |bombs| {
    bombs.expect_after_drop(DecompressionTable::new(1, TableVersion::FIRST, bombs.two()), 2);
  });
}

#[test]
fn an_inbound_compression() {
  in_a_child_process("an_inbound_compression", |bombs| {
    let mut compression = InboundCompression::new(1);
    for _ in 0..2 {
      let version = compression.advertise(bombs.two()).expect("no advertisement runs");
      compression.confirm(version);
    }
    compression.advertise(bombs.two()).expect("no advertisement runs");
    bombs.expect_after_drop(compression, 6);
  });
}

#[test]
fn an_immutable_long_map() {
  in_a_child_process("an_immutable_long_map", |bombs| {
    let one = ImmutableLongMap::empty().updated(1, bombs.bomb(1));
    let two = one.updated(2, bombs.bomb(2));
    forget(one);
    bombs.expect_after_drop(two, 2);
  });
}

struct Echo;

impl LruCachePolicy<Bomb, Bomb> for Echo {
  fn compute(&mut self, key: &Bomb) -> Bomb {
    key.clone()
  }

  fn hash(&self, key: &Bomb) -> i32 {
    i32::try_from(key.number).expect("a small number")
  }
}

#[test]
fn an_lru_bounded_cache() {
  in_a_child_process("an_lru_bounded_cache", |bombs| {
    let mut cache = LruBoundedCache::new(4, 4, Echo).expect("a valid size");
    bombs.two().into_iter().for_each(|key| forget(cache.get_or_compute(key)));
    bombs.expect_after_drop(cache, 4);
  });
}

fn peer(port: u16) -> Address {
  Address::with_host_port("pekko", "system", "localhost", port)
}

/// A registry with two associations, in each of which two messages wait for the handshake.
fn waiting_registry(bombs: &Bombs) -> AssociationRegistry<Bomb> {
  let second = Duration::from_secs(1);
  let settings = HandshakeSettings {
    timeout: second,
    retry_interval: second,
    inject_interval: second,
    liveness_probe_interval: None,
  };
  let mut registry = AssociationRegistry::new(UniqueAddress::new(peer(1), 1), settings);
  for (remote, bomb) in [2, 2, 3, 3].into_iter().zip(bombs.two().into_iter().chain(bombs.two())) {
    assert!(registry.send(peer(remote), bomb, 0).delivered().is_empty());
  }
  registry
}

#[test]
fn an_association_registry() {
  in_a_child_process("an_association_registry", |bombs| {
    let registry = waiting_registry(bombs);
    bombs.expect_after_drop(registry, 4);
  });
}

#[test]
fn a_tick_outcome() {
  in_a_child_process("a_tick_outcome", |bombs| {
    let outcome = waiting_registry(bombs).on_tick(u64::MAX);
    assert_eq!(outcome.dead_letters().len(), 4);
    bombs.expect_after_drop(outcome, 4);
  });
}

/// The registry, and the answer to the request of a peer for which two messages wait.
fn accepted_request(bombs: &Bombs) -> (AssociationRegistry<Bomb>, HandshakeInboundOutcome<Bomb>) {
  let mut registry = waiting_registry(bombs);
  let request = HandshakeReq::new(UniqueAddress::new(peer(2), 2), peer(1));
  let outcome = registry.receive_handshake_req(&request, 1);
  assert!(matches!(&outcome, HandshakeInboundOutcome::AcceptedRequest { flushed, .. } if flushed.len() == 2));
  (registry, outcome)
}

/// The registry, and the result of the response of a peer for which two messages wait.
fn accepted_response(bombs: &Bombs) -> (AssociationRegistry<Bomb>, HandshakeInboundOutcome<Bomb>) {
  let mut registry = waiting_registry(bombs);
  let outcome = registry.receive_handshake_rsp(&HandshakeRsp::new(UniqueAddress::new(peer(2), 2)), 1);
  assert!(matches!(&outcome, HandshakeInboundOutcome::AcceptedResponse { flushed, .. } if flushed.len() == 2));
  (registry, outcome)
}

#[test]
fn an_accepted_handshake_request() {
  in_a_child_process("an_accepted_handshake_request", |bombs| {
    let (registry, outcome) = accepted_request(bombs);
    bombs.expect_after_drop(outcome, 2);
    bombs.expect_after_drop(registry, 4);
  });
}

#[test]
fn an_accepted_handshake_response() {
  in_a_child_process("an_accepted_handshake_response", |bombs| {
    let (registry, outcome) = accepted_response(bombs);
    bombs.expect_after_drop(outcome, 2);
    bombs.expect_after_drop(registry, 4);
  });
}

#[test]
fn cleared_messages_of_an_accepted_handshake_request() {
  in_a_child_process("cleared_messages_of_an_accepted_handshake_request", |bombs| {
    let (registry, mut outcome) = accepted_request(bombs);
    let HandshakeInboundOutcome::AcceptedRequest { flushed, .. } = &mut outcome else { panic!("no accepted request") };
    flushed.clear();
    bombs.expect_after_drop((), 2);
    bombs.expect_after_drop((outcome, registry), 4);
  });
}

#[test]
fn replaced_messages_of_an_accepted_handshake_response() {
  in_a_child_process("replaced_messages_of_an_accepted_handshake_response", |bombs| {
    let (registry, mut outcome) = accepted_response(bombs);
    let HandshakeInboundOutcome::AcceptedResponse { flushed, .. } = &mut outcome else {
      panic!("no accepted response")
    };
    *flushed = Default::default();
    bombs.expect_after_drop((), 2);
    bombs.expect_after_drop((outcome, registry), 4);
  });
}

#[test]
fn an_outbound_dispatch() {
  in_a_child_process("an_outbound_dispatch", |bombs| {
    bombs.expect_after_drop(OutboundDispatch::new(1, None, bombs.two()), 2);
  });
}

/// A failure detector of the user.
struct Detector(#[expect(dead_code, reason = "only its drop matters")] Bomb);

impl FailureDetector for Detector {
  fn is_available(&self) -> bool {
    true
  }

  fn is_monitoring(&self) -> bool {
    true
  }

  fn heartbeat(&self) {}
}

#[test]
fn a_failure_detector_registry() {
  in_a_child_process("a_failure_detector_registry", |bombs| {
    let mut registry = FailureDetectorRegistry::new(|| Detector(bombs.bomb(0)));
    [1, 2].into_iter().for_each(|resource| registry.heartbeat(resource));
    registry.reset();
    bombs.expect_after_drop((), 2);
    [1, 2].into_iter().for_each(|resource| registry.heartbeat(resource));
    bombs.expect_after_drop(registry, 4);
  });
}

#[test]
fn a_shared_failure_detector_registry() {
  in_a_child_process("a_shared_failure_detector_registry", |bombs| {
    let registry = DefaultFailureDetectorRegistry::new(|| Detector(bombs.bomb(0)), usize::to_string);
    [1, 2].into_iter().for_each(|resource| registry.heartbeat(resource));
    registry.reset();
    bombs.expect_after_drop((), 2);
    [1, 2].into_iter().for_each(|resource| registry.heartbeat(resource));
    bombs.expect_after_drop(registry, 4);
  });
}

/// An instrument of the user.
struct Instrument(Bomb);

impl RemoteInstrument<()> for Instrument {
  fn identifier(&self) -> InstrumentId {
    let number = u8::try_from(self.0.number).expect("a small number");
    InstrumentId::new(number + 1).expect("a valid identifier")
  }

  fn write_metadata(
    &mut self,
    _message: &InstrumentedMessage<'_, ()>,
    _write: &mut dyn FnMut(&[u8]),
  ) -> Result<(), InstrumentError> {
    Ok(())
  }

  fn message_sent(
    &mut self,
    _message: &InstrumentedMessage<'_, ()>,
    _size: usize,
    _time: Duration,
  ) -> Result<(), InstrumentError> {
    Ok(())
  }

  fn read_metadata(&mut self, _message: &InstrumentedMessage<'_, ()>, _frame: &[u8]) -> Result<(), InstrumentError> {
    Ok(())
  }

  fn message_received(
    &mut self,
    _message: &InstrumentedMessage<'_, ()>,
    _size: usize,
    _time: Duration,
  ) -> Result<(), InstrumentError> {
    Ok(())
  }
}

#[test]
fn remote_instruments() {
  in_a_child_process("remote_instruments", |bombs| {
    let instruments = bombs.two().into_iter().map(|bomb| Box::new(Instrument(bomb)) as Box<dyn RemoteInstrument<()>>);
    bombs.expect_after_drop(RemoteInstruments::new(instruments.collect(), FakeClock::new(0), |_| {}), 2);
  });
}

#[test]
fn remote_instruments_that_fail_to_tell_their_identifier() {
  in_a_child_process("remote_instruments_that_fail_to_tell_their_identifier", |bombs| {
    // No identifier is that large, so the sort panics while it holds both instruments.
    let instruments = [bombs.bomb(1000), bombs.bomb(1001)];
    let instruments = instruments.map(|bomb| Box::new(Instrument(bomb)) as Box<dyn RemoteInstrument<()>>);
    let create = || RemoteInstruments::new(instruments.into(), FakeClock::new(0), |_| {});
    assert!(catch_unwind(AssertUnwindSafe(create)).is_err());
    bombs.expect_after_drop((), 2);
  });
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _cx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn remote_props_and_refused_arguments() {
  in_a_child_process("remote_props_and_refused_arguments", |bombs| {
    let mut factories = ActorFactoryRegistry::new();
    factories.register("Idle", |args| (args.len() == 2).then(|| Props::new(|| Idle))).expect("a new name");
    let args = |count| iter::repeat_with(|| Message::new(bombs.bomb(0))).take(count).collect();
    let props = factories.props("Idle", args(2)).expect("two arguments suit the factory");
    bombs.expect_after_drop(props, 2);
    assert!(factories.props("Idle", args(3)).is_err());
    assert!(factories.props("Missing", args(2)).is_err());
    bombs.expect_after_drop((), 7);
  });
}
