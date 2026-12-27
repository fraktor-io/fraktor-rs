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

//! Adaptive compression hit sampling, table size limits (`actor-refs.max` / `manifests.max`
//! including `off`), and scheduler-driven advertisement intervals (#451).
//!
//! Includes unit/integration tests and the dual-mode MBT replay of
//! `specs/interface/remote_compression_sampling_contract.qnt`.

mod support {
  mod test_host;
  mod test_node;
  mod test_time;

  pub(super) use test_node::TestNode;
  pub(super) use test_time::TestTime;
}

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::Path;
use std::rc::Rc;
use std::result;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::{AdvertisementValues, CompressionValues, HeavyHitterSketch},
  compression::{CompressionMessage, CompressionTable, InboundSampling, TableKind},
  connection::{InboundConnection, InboundEvent, OwnControlLane},
  control::{ControlCodec, HandshakeReq, UniqueAddress},
  envelope::{EnvelopeHeader, HeaderRef},
  handshake::{
    ArteryAssociation, AssociationState, ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply,
    HandshakeTransportSettings, OutboundItem,
  },
  timer::{RemoteTimerSignal, SchedulerRemoteTimer},
};
use fraktor_remote_kernel_domain::{
  compression_table::HitSampler,
  envelope_header::FixedHeader,
  framing::{FrameLength, StreamId, TcpMagic},
};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort, RemoteTimerPort, TimerKey};
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::to_value;
use support::{TestNode, TestTime};

const LOCAL_UID: u64 = 1;
const PEER_UID: u64 = 10;

struct EchoSerializer;

impl RemoteSerializerPort<String> for EchoSerializer {
  type Error = ();

  fn identifier(&self, _: &String) -> result::Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, message: &'a String) -> result::Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(message))
  }

  fn serialize(&self, _: &String, _: &mut dyn FnMut(&[u8])) -> result::Result<(), ()> {
    Ok(())
  }

  fn deserialize(&self, _: u32, manifest: &str, _: &[u8]) -> Option<String> {
    Some(manifest.to_owned())
  }
}

struct DiscardOutlet;

impl HandshakeOutlet<String> for DiscardOutlet {
  fn push(&mut self, _: OutboundItem<String>) {}
}

impl ControlSender for DiscardOutlet {
  fn send_control(&mut self, _: HandshakeReply) {}

  fn send_compression(&mut self, _: &CompressionMessage) {}
}

fn local_address() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "local", "localhost", 2551), LOCAL_UID)
}

fn peer_address() -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "peer", "localhost", 2552), PEER_UID)
}

fn encode_user_frame(sender: &str, recipient: &str, manifest: &str) -> Vec<u8> {
  encode_user_frame_of(PEER_UID, sender, recipient, manifest)
}

fn encode_user_frame_of(origin_uid: u64, sender: &str, recipient: &str, manifest: &str) -> Vec<u8> {
  let header = EnvelopeHeader {
    version: FixedHeader::HIGHEST_VERSION,
    actor_ref_table_version: 0,
    manifest_table_version: 0,
    origin_uid,
    serializer: 99,
    sender: Some(HeaderRef::Literal(sender)),
    recipient: Some(HeaderRef::Literal(recipient)),
    manifest: HeaderRef::Literal(manifest),
    metadata: None,
  };
  let mut body = Vec::new();
  header.encode(&mut body).expect("encodable header");
  let size = u32::try_from(body.len()).expect("frame size");
  [FrameLength::encode_header(size).as_slice(), &body].concat()
}

/// A [`FakeTimer`] that the test drives while the association holds it.
#[derive(Clone)]
struct SharedTimer(Rc<RefCell<FakeTimer>>);

impl SharedTimer {
  fn fire_due(&self) -> Vec<TimerKey> {
    self.0.borrow_mut().fire_due()
  }

  fn is_scheduled(&self, key: TimerKey) -> bool {
    self.0.borrow().is_scheduled(key)
  }

  fn next_deadline_nanos(&self, key: TimerKey) -> Option<u64> {
    self.0.borrow().next_deadline_nanos(key)
  }
}

impl RemoteTimerPort for SharedTimer {
  fn schedule_once(&mut self, key: TimerKey, delay: Duration) {
    self.0.borrow_mut().schedule_once(key, delay);
  }

  fn schedule_with_fixed_delay(&mut self, key: TimerKey, interval: Duration) {
    self.0.borrow_mut().schedule_with_fixed_delay(key, interval);
  }

  fn cancel(&mut self, key: TimerKey) {
    self.0.borrow_mut().cancel(key);
  }
}

/// The hit sampling that the links of one receiving system share.
type SharedSampling = Rc<RefCell<InboundSampling<SharedTimer, FakeClock>>>;

fn shared_timer(clock: &FakeClock) -> SharedTimer {
  SharedTimer(Rc::new(RefCell::new(FakeTimer::new(clock.clone()))))
}

/// The local system's side of the link with one peer.
struct Harness {
  clock: FakeClock,
  sampling: SharedSampling,
  peer: UniqueAddress,
  association: ArteryAssociation<String, DiscardOutlet, SharedTimer, FakeClock>,
  control: InboundConnection<String, EchoSerializer>,
  ordinary: InboundConnection<String, EchoSerializer>,
}

impl Harness {
  fn new(compression_settings: CompressionValues) -> Self {
    let clock = FakeClock::default();
    let sampling = Rc::new(RefCell::new(InboundSampling::new(shared_timer(&clock), clock.clone())));
    Self::connect(peer_address(), compression_settings, clock, sampling)
  }

  /// The link of the same system with `peer`.
  fn link(&self, peer: UniqueAddress) -> Self {
    let settings = *self.association.compression_settings();
    Self::connect(peer, settings, self.clock.clone(), Rc::clone(&self.sampling))
  }

  fn connect(
    peer: UniqueAddress,
    compression_settings: CompressionValues,
    clock: FakeClock,
    sampling: SharedSampling,
  ) -> Self {
    let association = ArteryAssociation::with_compression_settings(
      local_address(),
      peer.address().clone(),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
      compression_settings,
      AssociationState::new(),
      DiscardOutlet,
      shared_timer(&clock),
      clock.clone(),
    )
    .expect("supported table sizes");
    let uid = peer.uid();
    let mut harness = Self {
      clock,
      sampling,
      peer,
      association,
      control: InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], EchoSerializer),
      ordinary: InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], EchoSerializer),
    };
    harness.receive(StreamId::Control, &TcpMagic::DEFAULT.connection_header(StreamId::Control));
    harness.receive(StreamId::Ordinary, &TcpMagic::DEFAULT.connection_header(StreamId::Ordinary));
    harness.handshake(uid);
    harness
  }

  /// Lets `time` pass and delivers the timers that are due.
  fn elapse(&mut self, time: Duration) {
    self.clock.advance(time);
    self.fire_sampling();
    for key in self.association.timers().fire_due() {
      self.association.on_timer(key);
    }
  }

  fn fire_sampling(&mut self) {
    let mut sampling = self.sampling.borrow_mut();
    for key in sampling.timers().fire_due() {
      sampling.on_timer(key);
    }
  }

  fn sampler(&self) -> HitSampler {
    *self.sampling.borrow().sampler()
  }

  fn tick(&mut self) {
    self.sampling.borrow_mut().on_timer(TimerKey::SamplingTick);
  }

  fn is_scheduled(&self, key: TimerKey) -> bool {
    match key {
      | TimerKey::SamplingTick => self.sampling.borrow().timers().is_scheduled(key),
      | _ => self.association.timers().is_scheduled(key),
    }
  }

  /// The inbound streams of the system end.
  fn stop_inbound(&mut self) {
    self.sampling.borrow_mut().stop();
    self.association.stop_inbound();
  }

  fn restart_inbound(&mut self) {
    self.sampling.borrow_mut().restart();
    self.association.restart_inbound();
  }

  fn receive(&mut self, stream: StreamId, bytes: &[u8]) {
    assert_eq!(self.receive_dropped(stream, bytes), 0, "unexpected drop");
  }

  /// Reads `bytes` and returns how many messages were dropped.
  fn receive_dropped(&mut self, stream: StreamId, bytes: &[u8]) -> usize {
    let mut dropped = 0;
    let conn = match stream {
      | StreamId::Control => &mut self.control,
      | StreamId::Ordinary | StreamId::Large => &mut self.ordinary,
    };
    conn
      .receive(bytes, &mut self.association, &mut self.sampling.borrow_mut(), OwnControlLane, |event| {
        dropped += usize::from(matches!(event, InboundEvent::Dropped(_)));
      })
      .expect("valid framing");
    dropped
  }

  /// The peer incarnation `uid` sends a handshake request.
  fn handshake(&mut self, uid: u64) {
    let from = UniqueAddress::new(self.peer.address().clone(), uid);
    let request = HandshakeReq::new(from, local_address().address().clone());
    let frame = ControlCodec::encode(&HandshakeMessage::Request(request), uid).expect("handshake");
    self.receive(StreamId::Control, &frame);
  }

  /// The kinds of the advertisements that the timers produced since the last call, in the order of
  /// [`TableKind::ActorRef`] and [`TableKind::Manifest`].
  fn advertised(&mut self) -> Vec<TableKind> {
    let mut kinds = Vec::new();
    while let Some(CompressionMessage::Advertisement { kind, .. }) = self.association.take_advertisement() {
      kinds.push(kind);
    }
    kinds.sort_by_key(|kind| *kind == TableKind::Manifest);
    kinds
  }

  fn send_user(&mut self, sender: &str, recipient: &str, manifest: &str) {
    let frame = encode_user_frame_of(self.peer.uid(), sender, recipient, manifest);
    self.receive(StreamId::Ordinary, &frame);
  }

  fn ack(&mut self, message: &CompressionMessage) {
    if let CompressionMessage::Advertisement { kind, table, .. } = message {
      let ack = CompressionMessage::Ack { kind: *kind, from: self.peer.clone(), version: table.version() };
      let frame = ControlCodec::encode_compression(&ack, self.peer.uid()).expect("ack");
      self.receive(StreamId::Control, &frame);
    }
  }
}

#[test]
fn adaptive_sampling_mask_transitions_at_every_threshold_boundary() {
  let mut harness = Harness::new(CompressionValues::default());
  let frame = encode_user_frame("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b", "m");

  // 999 msgs in 1s -> rate = 999 -> mask 0
  for _ in 0..999 {
    harness.receive(StreamId::Ordinary, &frame);
  }
  harness.clock.advance(Duration::from_secs(1));
  harness.tick();
  assert_eq!(mask(&harness), HitSampler::MASK_NONE);

  // 1,000 msgs in 1s -> rate = 1,000 -> mask 63
  for _ in 0..1_000 {
    harness.receive(StreamId::Ordinary, &frame);
  }
  harness.clock.advance(Duration::from_secs(1));
  harness.tick();
  assert_eq!(mask(&harness), HitSampler::MASK_64);

  // 10,000 msgs in 1s -> rate = 10,000 -> mask 127
  for _ in 0..10_000 {
    harness.receive(StreamId::Ordinary, &frame);
  }
  harness.clock.advance(Duration::from_secs(1));
  harness.tick();
  assert_eq!(mask(&harness), HitSampler::MASK_128);

  // 100 msgs in 1 ms -> rate = 100,000 -> mask 255
  for _ in 0..100 {
    harness.receive(StreamId::Ordinary, &frame);
  }
  harness.clock.advance(Duration::from_millis(1));
  harness.tick();
  assert_eq!(mask(&harness), HitSampler::MASK_256);

  // Idle 1s -> rate = 0 -> mask returns to 0
  harness.clock.advance(Duration::from_secs(1));
  harness.tick();
  assert_eq!(mask(&harness), HitSampler::MASK_NONE);
}

/// Reads the mask that applies to every peer.
fn mask(harness: &Harness) -> u64 {
  harness.sampler().heavy_hitter_mask()
}

#[test]
fn idle_sampling_ticks_after_a_burst_reset_the_mask_without_another_message() {
  let mut harness = Harness::new(CompressionValues::default());
  let frame = encode_user_frame("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b", "m");
  for _ in 0..10_000 {
    harness.receive(StreamId::Ordinary, &frame);
  }
  harness.elapse(Duration::from_secs(1));
  assert_eq!(mask(&harness), HitSampler::MASK_128);

  harness.elapse(Duration::from_secs(1));
  assert_eq!(mask(&harness), HitSampler::MASK_NONE);
  harness.elapse(Duration::from_secs(1));
  harness.receive(StreamId::Ordinary, &frame);
  assert_eq!(mask(&harness), HitSampler::MASK_NONE);
}

#[test]
fn a_message_just_before_a_late_sampling_tick_does_not_shorten_its_window() {
  let mut harness = Harness::new(CompressionValues::default());
  let frame = encode_user_frame("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b", "m");
  harness.receive(StreamId::Ordinary, &frame);
  harness.clock.advance(Duration::from_secs(1));
  harness.receive(StreamId::Ordinary, &frame);
  harness.elapse(Duration::ZERO);
  // Two messages in one second, not one message in no time.
  assert_eq!(mask(&harness), HitSampler::MASK_NONE);
}

#[test]
fn neither_the_lane_nor_the_state_of_a_peer_moves_the_sampling_window() {
  let deadline = |harness: &Harness| harness.sampling.borrow().timers().next_deadline_nanos(TimerKey::SamplingTick);
  let second = Some(HitSampler::NANOS_PER_SECOND);
  let off = AdvertisementValues { max: None, advertisement_interval: Duration::from_secs(5) };
  let settings = CompressionValues { frequency_sketch: HeavyHitterSketch::Fast, actor_refs: off, manifests: off };
  // Pekko schedules the tick even when both tables are off (`Codecs.scala:408-409`).
  let mut harness = Harness::new(settings);
  assert_eq!(deadline(&harness), second);
  harness.send_user("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b", "m");
  let before = harness.sampler();
  assert_eq!(before.message_count(), 1);

  harness.clock.advance(Duration::from_millis(100));
  harness.association.cancel();
  harness.association.restart_lane();
  assert_eq!((deadline(&harness), harness.sampler()), (second, before), "lane");
  harness.handshake(PEER_UID + 1);
  assert_eq!((deadline(&harness), harness.sampler()), (second, before), "new incarnation");
  harness.association.quarantine_peer();
  assert_eq!((deadline(&harness), harness.sampler()), (second, before), "quarantine");
}

/// How the outbound lane ends while the inbound streams go on.
#[derive(Debug, Clone, Copy)]
enum LaneEnd {
  Cancelled,
  TimedOut,
}

#[test]
fn inbound_compression_timers_outlive_the_outbound_lane() {
  let interval = Duration::from_secs(5);
  let frame = encode_user_frame("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b", "m");
  for end in [LaneEnd::Cancelled, LaneEnd::TimedOut] {
    let mut harness = Harness::new(both_tables(4));
    harness.receive(StreamId::Ordinary, &frame);
    harness.elapse(interval);
    assert_eq!(harness.advertised(), [TableKind::ActorRef, TableKind::Manifest], "{end:?}: offer");

    match end {
      | LaneEnd::Cancelled => harness.association.cancel(),
      | LaneEnd::TimedOut => harness.association.on_timer(TimerKey::HandshakeTimeout),
    }
    assert!(!harness.association.phase().is_running(), "{end:?}");

    // The peer goes on sending: a burst turns sampling on, and an idle second turns it off.
    for _ in 0..10_000 {
      harness.receive(StreamId::Ordinary, &frame);
    }
    harness.elapse(Duration::from_secs(1));
    assert_eq!(mask(&harness), HitSampler::MASK_128, "{end:?}: burst");
    harness.elapse(Duration::from_secs(1));
    assert_eq!(mask(&harness), HitSampler::MASK_NONE, "{end:?}: idle");

    // The tables on offer were not acknowledged, so the next tick sends them again.
    harness.elapse(interval);
    assert_eq!(harness.advertised(), [TableKind::ActorRef, TableKind::Manifest], "{end:?}: resend");
  }
}

#[test]
fn the_end_of_the_inbound_side_stops_its_timers_and_only_them() {
  let keys = [TimerKey::SamplingTick, TimerKey::AdvertiseActorRefs, TimerKey::AdvertiseManifests];
  let frame = encode_user_frame("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b", "m");
  let mut harness = Harness::new(both_tables(4));
  for _ in 0..10_000 {
    harness.receive(StreamId::Ordinary, &frame);
  }
  harness.elapse(Duration::from_secs(1));
  assert_eq!(mask(&harness), HitSampler::MASK_128);

  harness.stop_inbound();
  assert!(harness.association.phase().is_running());
  assert!(harness.is_scheduled(TimerKey::HandshakeTimeout));
  // Neither a handshake, nor a quarantine, nor a restart of the lane brings the timers back.
  harness.handshake(PEER_UID + 1);
  harness.association.quarantine_peer();
  harness.association.cancel();
  harness.association.restart_lane();
  for key in keys {
    assert!(!harness.is_scheduled(key), "{key:?}");
  }

  // A tick that was under way when the inbound side ended does nothing.
  let mut harness = Harness::new(both_tables(4));
  for _ in 0..10_000 {
    harness.receive(StreamId::Ordinary, &frame);
  }
  harness.stop_inbound();
  harness.clock.advance(Duration::from_secs(1));
  for key in keys {
    harness.sampling.borrow_mut().on_timer(key);
    harness.association.on_timer(key);
  }
  assert_eq!(mask(&harness), HitSampler::MASK_NONE);
  assert_eq!(harness.advertised(), []);

  // A new decoder arms its timers again and offers what the peer used.
  harness.restart_inbound();
  let sampler = harness.sampler();
  assert_eq!((sampler.message_count(), sampler.tick_timestamp_nanos()), (0, HitSampler::NANOS_PER_SECOND));
  harness.elapse(Duration::from_secs(5));
  assert_eq!(harness.advertised(), [TableKind::ActorRef, TableKind::Manifest]);
}

/// The manifests that `kind` table of `peer` offers, if it has anything new; the offer is acknowledged.
fn offered_manifests(peer: &mut Harness) -> Option<Vec<String>> {
  let offer = peer.association.advertise_used(TableKind::Manifest).pop()?;
  peer.ack(&offer);
  let CompressionMessage::Advertisement { table, .. } = offer else {
    panic!("expected an advertisement");
  };
  let mut manifests: Vec<String> = table.dictionary().iter().map(|(manifest, _)| manifest.to_string()).collect();
  manifests.sort();
  Some(manifests)
}

#[test]
fn traffic_of_many_peers_activates_sampling_that_no_single_peer_reaches() {
  let (sender, recipient) = ("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b");
  let first = Harness::new(CompressionValues::default());
  let mut peers: Vec<Harness> = (1..20_u16)
    .map(|index| {
      let address = Address::with_host_port("pekko", "peer", "localhost", 2552 + index);
      first.link(UniqueAddress::new(address, PEER_UID + u64::from(index)))
    })
    .collect();
  peers.insert(0, first);
  for (index, peer) in peers.iter_mut().enumerate() {
    for _ in 0..900 {
      peer.send_user(sender, recipient, &format!("own-{index}"));
    }
  }
  peers[0].elapse(Duration::from_secs(1));
  assert_eq!(mask(&peers[0]), HitSampler::MASK_128, "20 peers send 18,000 messages per second together");
  for (index, peer) in peers.iter_mut().enumerate() {
    assert_eq!(offered_manifests(peer), Some(vec![format!("own-{index}")]), "peer {index} keeps its own table");
  }

  // Message 18,048 is the next multiple of 128, so of 48 messages in turn only the last one counts.
  for turn in 0..48 {
    let index = turn % peers.len();
    peers[index].send_user(sender, recipient, &format!("late-{index}"));
  }
  for (index, peer) in peers.iter_mut().enumerate() {
    let expected = (index == 47 % 20).then(|| vec![format!("late-{index}"), format!("own-{index}")]);
    assert_eq!(offered_manifests(peer), expected, "peer {index}");
  }
}

#[test]
fn every_ordinary_frame_counts_whoever_sent_it_and_no_control_frame_does() {
  let mut harness = Harness::new(CompressionValues::default());
  harness.handshake(PEER_UID);
  assert_eq!(harness.sampler().message_count(), 0, "handshakes on the control stream");
  let frame = encode_user_frame_of(PEER_UID + 7, "pekko://x@localhost:1/user/a", "pekko://x@localhost:1/user/b", "m");
  harness.receive(StreamId::Ordinary, &frame);
  assert_eq!(harness.sampler().message_count(), 1, "a refused origin (`Codecs.scala:421-422`)");
  assert_eq!(offered_manifests(&mut harness), None);
}

#[test]
fn compression_max_limits_and_off_are_enforced_per_table_and_sketch() {
  // Both off (None and Some(0)): no timers armed, no hits recorded, no advertisements.
  for off in [None, Some(0)] {
    let settings = CompressionValues {
      frequency_sketch: HeavyHitterSketch::Fast,
      actor_refs: AdvertisementValues { max: off, advertisement_interval: Duration::from_secs(5) },
      manifests: AdvertisementValues { max: off, advertisement_interval: Duration::from_secs(5) },
    };
    let mut harness = Harness::new(settings);
    assert!(!harness.association.timers().is_scheduled(TimerKey::AdvertiseActorRefs));
    assert!(!harness.association.timers().is_scheduled(TimerKey::AdvertiseManifests));
    harness.send_user("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b", "m1");
    assert_eq!(harness.association.advertise_used(TableKind::ActorRef), Vec::new());
    assert_eq!(harness.association.advertise_used(TableKind::Manifest), Vec::new());
  }

  // actor-refs off, manifests max = 4 with CountMinSketch.
  let settings = CompressionValues {
    frequency_sketch: HeavyHitterSketch::CountMin,
    actor_refs: AdvertisementValues { max: None, advertisement_interval: Duration::from_secs(5) },
    manifests: AdvertisementValues { max: Some(4), advertisement_interval: Duration::from_secs(5) },
  };
  let mut harness = Harness::new(settings);
  assert!(!harness.association.timers().is_scheduled(TimerKey::AdvertiseActorRefs));
  assert!(harness.association.timers().is_scheduled(TimerKey::AdvertiseManifests));
  for idx in 0..10 {
    let manifest = format!("manifest-{idx}");
    for _ in 0..=idx {
      harness.send_user("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b", &manifest);
    }
  }
  assert_eq!(harness.association.advertise_used(TableKind::ActorRef), Vec::new());
  let Some(CompressionMessage::Advertisement { kind: TableKind::Manifest, table, .. }) =
    harness.association.advertise_used(TableKind::Manifest).pop()
  else {
    panic!("expected manifest advertisement");
  };
  assert_eq!(table.dictionary().len(), 4, "manifests.max = 4 caps advertised dictionary");
}

fn both_tables(max: usize) -> CompressionValues {
  let table = AdvertisementValues { max: Some(max), advertisement_interval: Duration::from_secs(5) };
  CompressionValues { frequency_sketch: HeavyHitterSketch::Fast, actor_refs: table, manifests: table }
}

/// Counts 300 entries of each kind, advertises them, and offers the same tables back as the peer's.
#[test]
fn a_table_above_the_default_size_is_advertised_and_installed() {
  let mut harness = Harness::new(both_tables(512));
  for idx in 0..300 {
    let sender = format!("pekko://peer@localhost:2552/user/{idx}");
    harness.send_user(&sender, "pekko://local@localhost:2551/user/b", &format!("manifest-{idx}"));
  }
  for (kind, least) in [(TableKind::ActorRef, 301), (TableKind::Manifest, 300)] {
    let Some(CompressionMessage::Advertisement { table, .. }) = harness.association.advertise_used(kind).pop() else {
      panic!("expected an advertisement of {kind:?}");
    };
    assert_eq!(table.dictionary().len(), least, "{kind:?}");
    let (last, id) = table.dictionary().last().expect("entries").clone();
    let table = CompressionTable::new(LOCAL_UID, table.version(), table.dictionary().to_vec());
    let offer = CompressionMessage::Advertisement { kind, from: peer_address(), table };
    let frame = ControlCodec::encode_compression(&offer, PEER_UID).expect("an encodable table");
    let installed = |harness: &Harness| {
      let compression = harness.association.compression().expect("peer");
      let tables = if kind == TableKind::ActorRef { compression.actor_refs() } else { compression.manifests() };
      tables.outbound().table().compress(last.as_ref())
    };

    harness.receive(StreamId::Control, &frame);
    assert_eq!(installed(&harness), Some(id), "{kind:?}");

    // The default limit of 256 entries refuses the same frame.
    let mut default_size = Harness::new(CompressionValues::default());
    assert_eq!(default_size.receive_dropped(StreamId::Control, &frame), 1, "{kind:?}");
    assert_eq!(installed(&default_size), None, "{kind:?}");
  }
}

#[test]
fn an_association_refuses_table_sizes_that_cannot_work() {
  let start = |values| {
    let clock = FakeClock::default();
    ArteryAssociation::<String, _, _, _>::with_compression_settings(
      local_address(),
      peer_address().address().clone(),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
      values,
      AssociationState::new(),
      DiscardOutlet,
      FakeTimer::new(clock.clone()),
      clock,
    )
    .err()
    .map(|refusal| refusal.to_string())
  };
  let not_a_power = "Maximum numbers of heavy hitters should be in form of 2^k for any natural k";
  for (max, refusal) in [
    (0, None),
    (1, None),
    (1 << 16, None),
    (3, Some(not_a_power)),
    (300, Some(not_a_power)),
    (1 << 17, Some("compression max [131072] must be at most [65536]")),
  ] {
    let values = both_tables(max);
    let default = AdvertisementValues::default();
    assert_eq!(start(CompressionValues { manifests: default, ..values }).as_deref(), refusal, "actor-refs {max}");
    assert_eq!(start(CompressionValues { actor_refs: default, ..values }).as_deref(), refusal, "manifests {max}");
  }
}

struct ZeroClock;

impl RemoteClockPort for ZeroClock {
  fn now_nanos(&self) -> u64 {
    0
  }
}

struct AdvertisingOwner {
  association: Option<ArteryAssociation<String, DiscardOutlet, SchedulerRemoteTimer, ZeroClock>>,
  sampling: Option<InboundSampling<SchedulerRemoteTimer, ZeroClock>>,
  mask: Arc<Mutex<u64>>,
  compression_settings: CompressionValues,
  advertised: Arc<Mutex<Vec<TableKind>>>,
}

impl Actor for AdvertisingOwner {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let mut assoc = ArteryAssociation::with_compression_settings(
      local_address(),
      peer_address().address().clone(),
      HandshakeTransportSettings::DEFAULT.lane(StreamId::Ordinary),
      self.compression_settings,
      AssociationState::new(),
      DiscardOutlet,
      SchedulerRemoteTimer::of(context),
      ZeroClock,
    )
    .expect("supported table sizes");
    let mut sampling = InboundSampling::new(SchedulerRemoteTimer::of(context), ZeroClock);
    let mut control = InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], EchoSerializer);
    let mut ordinary = InboundConnection::with_default_limits(&[TcpMagic::DEFAULT], EchoSerializer);
    control
      .receive(
        &TcpMagic::DEFAULT.connection_header(StreamId::Control),
        &mut assoc,
        &mut sampling,
        OwnControlLane,
        |_| {},
      )
      .expect("header");
    ordinary
      .receive(
        &TcpMagic::DEFAULT.connection_header(StreamId::Ordinary),
        &mut assoc,
        &mut sampling,
        OwnControlLane,
        |_| {},
      )
      .expect("header");
    let req = HandshakeReq::new(peer_address(), local_address().address().clone());
    let hs = ControlCodec::encode(&HandshakeMessage::Request(req), PEER_UID).expect("handshake");
    control.receive(&hs, &mut assoc, &mut sampling, OwnControlLane, |_| {}).expect("handshake");
    let frame = encode_user_frame("pekko://peer@localhost:2552/user/a", "pekko://local@localhost:2551/user/b", "m");
    ordinary.receive(&frame, &mut assoc, &mut sampling, OwnControlLane, |_| {}).expect("user frame");
    self.association = Some(assoc);
    self.sampling = Some(sampling);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(signal) = message.downcast_ref::<RemoteTimerSignal>() {
      let assoc = self.association.as_mut().expect("started");
      assoc.receive_timer(signal).expect("scheduled");
      let sampling = self.sampling.as_mut().expect("started");
      sampling.receive_timer(signal).expect("scheduled");
      *self.mask.lock().expect("lock") = sampling.sampler().heavy_hitter_mask();
      while let Some(CompressionMessage::Advertisement { kind, .. }) = assoc.take_advertisement() {
        self.advertised.lock().expect("lock").push(kind);
      }
    }
    Ok(())
  }
}

#[test]
fn scheduler_driven_advertisement_timers_fire_at_configured_intervals_and_respect_off() {
  let advertised = Arc::new(Mutex::new(Vec::new()));
  let shared = Arc::clone(&advertised);
  let mask = Arc::new(Mutex::new(HitSampler::MASK_NONE));
  let shared_mask = Arc::clone(&mask);
  let settings = CompressionValues {
    frequency_sketch: HeavyHitterSketch::Fast,
    actor_refs: AdvertisementValues { max: Some(4), advertisement_interval: Duration::from_millis(100) },
    manifests: AdvertisementValues { max: None, advertisement_interval: Duration::from_millis(100) },
  };
  let mut node = TestNode::driven("compression-timers");
  let _owner = node.system.actor_of(Props::new(move || AdvertisingOwner {
    association: None,
    sampling: None,
    mask: Arc::clone(&shared_mask),
    compression_settings: settings,
    advertised: Arc::clone(&shared),
  }));
  node.system.run_until_idle();
  assert!(advertised.lock().expect("lock").is_empty());

  node.advance(Duration::from_millis(100));
  assert_eq!(*advertised.lock().expect("lock"), vec![TableKind::ActorRef]);
  assert_eq!(*mask.lock().expect("lock"), HitSampler::MASK_NONE);
  // The clock stands still, so the one message of the window arrived in no time.
  node.advance(Duration::from_millis(900));
  assert_eq!(*mask.lock().expect("lock"), HitSampler::MASK_256);

  // Also verify threaded scheduler firing with dilated real-time timeout.
  let threaded_ads = Arc::new(Mutex::new(Vec::new()));
  let threaded_shared = Arc::clone(&threaded_ads);
  let interval = TestTime::dilated(Duration::from_millis(25));
  let threaded_settings = CompressionValues {
    frequency_sketch: HeavyHitterSketch::Fast,
    actor_refs: AdvertisementValues { max: Some(4), advertisement_interval: interval },
    manifests: AdvertisementValues { max: Some(4), advertisement_interval: interval },
  };
  let mut threaded = TestNode::threaded("compression-timers-threaded");
  let _threaded_owner = threaded.system.actor_of(Props::new(move || AdvertisingOwner {
    association: None,
    sampling: None,
    mask: Arc::default(),
    compression_settings: threaded_settings,
    advertised: Arc::clone(&threaded_shared),
  }));
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(5));
  while {
    let seen = threaded_ads.lock().expect("lock");
    !(seen.contains(&TableKind::ActorRef) && seen.contains(&TableKind::Manifest))
  } {
    assert!(Instant::now() < deadline, "both advertisement timers must fire");
    thread::sleep(TestTime::dilated(Duration::from_millis(5)));
  }
  threaded.system.terminate();
}

// ============================================================================
// Dual-mode Quint MBT replay (`remote_compression_sampling_contract.qnt`)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SamplingObserved {
  actor_refs_enabled: bool,
  manifests_enabled: bool,
  message_count: i64,
  heavy_hitter_mask: i64,
  tick_timestamp_nanos: i64,
  tick_message_count: i64,
  now_nanos: i64,
  lane_running: bool,
  sampling_timer_armed: bool,
  actor_ref_timer_armed: bool,
  manifest_timer_armed: bool,
  advertised_actor_ref: bool,
  advertised_manifest: bool,
}

#[derive(Debug, Default, Clone)]
struct ReplayLog {
  action: Rc<RefCell<String>>,
  actions: Rc<RefCell<BTreeSet<String>>>,
  differing: Rc<RefCell<Vec<String>>>,
}

#[derive(Debug, Deserialize)]
#[serde(from = "SamplingObserved")]
struct SamplingState {
  observed: SamplingObserved,
  log: Option<ReplayLog>,
}

impl From<SamplingObserved> for SamplingState {
  fn from(observed: SamplingObserved) -> Self {
    Self { observed, log: None }
  }
}

impl PartialEq for SamplingState {
  fn eq(&self, other: &Self) -> bool {
    let left = to_value(&self.observed).expect("observed state");
    let right = to_value(&other.observed).expect("expected state");
    let differing: Vec<String> = left
      .as_object()
      .expect("object")
      .iter()
      .filter(|(k, v)| right.get(*k) != Some(*v))
      .map(|(k, _)| k.clone())
      .collect();
    if let Some(log) = self.log.as_ref().or(other.log.as_ref()) {
      *log.differing.borrow_mut() = differing.clone();
    }
    differing.is_empty()
  }
}

impl Eq for SamplingState {}

struct SamplingDriver {
  harness: Option<Harness>,
  other: Option<Harness>,
  advertised_actor_ref: bool,
  advertised_manifest: bool,
  log: ReplayLog,
}

impl SamplingDriver {
  fn new(log: ReplayLog) -> Self {
    Self { harness: None, other: None, advertised_actor_ref: false, advertised_manifest: false, log }
  }

  fn init_with(&mut self, refs_on: bool, manifests_on: bool) {
    let settings = CompressionValues {
      frequency_sketch: HeavyHitterSketch::Fast,
      actor_refs: AdvertisementValues { max: refs_on.then_some(4), advertisement_interval: Duration::from_secs(60) },
      manifests: AdvertisementValues {
        max: manifests_on.then_some(4),
        advertisement_interval: Duration::from_secs(60),
      },
    };
    let harness = Harness::new(settings);
    let address = Address::with_host_port("pekko", "other", "localhost", 2553);
    self.other = Some(harness.link(UniqueAddress::new(address, PEER_UID + 1)));
    self.harness = Some(harness);
    self.advertised_actor_ref = false;
    self.advertised_manifest = false;
  }

  fn harness_mut(&mut self) -> &mut Harness {
    self.harness.as_mut().expect("initialized")
  }

  fn harness(&self) -> &Harness {
    self.harness.as_ref().expect("initialized")
  }

  fn observed(&self) -> SamplingObserved {
    let h = self.harness();
    let settings = h.association.compression_settings();
    let sampler = h.sampler();
    SamplingObserved {
      actor_refs_enabled: settings.actor_refs.enabled(),
      manifests_enabled: settings.manifests.enabled(),
      message_count: i64::try_from(sampler.message_count()).expect("i64"),
      heavy_hitter_mask: i64::try_from(sampler.heavy_hitter_mask()).expect("i64"),
      tick_timestamp_nanos: i64::try_from(sampler.tick_timestamp_nanos()).expect("i64"),
      tick_message_count: i64::try_from(sampler.tick_message_count()).expect("i64"),
      now_nanos: i64::try_from(h.clock.now_nanos()).expect("i64"),
      lane_running: h.association.phase().is_running(),
      sampling_timer_armed: h.is_scheduled(TimerKey::SamplingTick),
      actor_ref_timer_armed: h.is_scheduled(TimerKey::AdvertiseActorRefs),
      manifest_timer_armed: h.is_scheduled(TimerKey::AdvertiseManifests),
      advertised_actor_ref: self.advertised_actor_ref,
      advertised_manifest: self.advertised_manifest,
    }
  }
}

impl ReplayDriver for SamplingDriver {
  type State = SamplingState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    *self.log.action.borrow_mut() = action.to_owned();
    self.log.actions.borrow_mut().insert(action.to_owned());
    match action {
      | "init"
      | "initNeverSamples"
      | "initWrongThreshold"
      | "initLaneStopsInboundTimers"
      | "initInboundKeepsTimers"
      | "initSamplesPerPeer" => self.init_with(true, true),
      | "initDisabled" | "initRecordsWhenDisabled" | "initArmsDisabledTimers" => self.init_with(false, false),
      | "initManifestsOnly" => self.init_with(false, true),
      | "receiveFrame" => {
        self.advertised_actor_ref = false;
        self.advertised_manifest = false;
        self.harness_mut().send_user(
          "pekko://peer@localhost:2552/user/a",
          "pekko://local@localhost:2551/user/b",
          "manifest-a",
        );
      },
      | "receiveFromOtherPeer" => {
        self.advertised_actor_ref = false;
        self.advertised_manifest = false;
        self.other.as_mut().expect("initialized").send_user(
          "pekko://other@localhost:2553/user/a",
          "pekko://local@localhost:2551/user/b",
          "manifest-other",
        );
      },
      | "advanceSlow" => {
        self.advertised_actor_ref = false;
        self.advertised_manifest = false;
        let h = self.harness_mut();
        h.clock.advance(Duration::from_secs(1));
        h.tick();
      },
      | "advanceRate64" => {
        self.advertised_actor_ref = false;
        self.advertised_manifest = false;
        let h = self.harness_mut();
        h.clock.advance(Duration::from_millis(1));
        h.tick();
      },
      | "advanceRate128" => {
        self.advertised_actor_ref = false;
        self.advertised_manifest = false;
        let h = self.harness_mut();
        h.clock.advance(Duration::from_micros(100));
        h.tick();
      },
      | "advanceRate256" => {
        self.advertised_actor_ref = false;
        self.advertised_manifest = false;
        let h = self.harness_mut();
        h.clock.advance(Duration::from_micros(10));
        h.tick();
      },
      | "fireActorRefs" => {
        self.advertised_manifest = false;
        let h = self.harness_mut();
        h.association.on_timer(TimerKey::AdvertiseActorRefs);
        if let Some(msg) = h.association.take_advertisement() {
          h.ack(&msg);
          self.advertised_actor_ref = true;
        } else {
          self.advertised_actor_ref = false;
        }
      },
      | "fireManifests" => {
        self.advertised_actor_ref = false;
        let h = self.harness_mut();
        h.association.on_timer(TimerKey::AdvertiseManifests);
        if let Some(msg) = h.association.take_advertisement() {
          h.ack(&msg);
          self.advertised_manifest = true;
        } else {
          self.advertised_manifest = false;
        }
      },
      | "stopLane" | "startLane" | "stopInbound" | "startInbound" => {
        self.advertised_actor_ref = false;
        self.advertised_manifest = false;
        let h = self.harness_mut();
        match action {
          | "stopLane" => h.association.cancel(),
          | "startLane" => h.association.restart_lane(),
          | "stopInbound" => h.stop_inbound(),
          | _ => h.restart_inbound(),
        }
      },
      | other => panic!("unknown action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(SamplingState { observed: self.observed(), log: Some(self.log.clone()) })
  }
}

impl State<SamplingDriver> for SamplingState {
  fn from_driver(driver: &SamplingDriver) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for SamplingDriver {
  type State = SamplingState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(init: &str) -> (Result<()>, ReplayLog) {
  let log = ReplayLog::default();
  let driver = SamplingDriver::new(log.clone());
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("remote_compression_sampling_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("remote_compression_sampling {init}"),
        gen_config: RunConfig {
          spec: "specs/interface/remote_compression_sampling_contract.qnt".into(),
          main: None,
          init: Some(init.to_owned()),
          step: None,
          max_samples: Some(80),
          max_steps: Some(20),
          seed: "0x451".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_compression_sampling_matches_quint_spec() {
  for init in ["init", "initDisabled", "initManifestsOnly"] {
    let (outcome, log) = replay(init);
    if let Err(error) = outcome {
      panic!("{init}: `{}` diverges on {:?}: {error:#}", log.action.borrow(), log.differing.borrow());
    }
    let expected: BTreeSet<String> = [
      init,
      "receiveFrame",
      "receiveFromOtherPeer",
      "advanceSlow",
      "advanceRate64",
      "advanceRate128",
      "advanceRate256",
      "fireActorRefs",
      "fireManifests",
      "stopLane",
      "startLane",
      "stopInbound",
      "startInbound",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(*log.actions.borrow(), expected);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_compression_sampling_rejects_each_mutant() {
  let timers = ["samplingTimerArmed", "actorRefTimerArmed", "manifestTimerArmed"];
  for (mutant, governed) in [
    ("initNeverSamples", ["heavyHitterMask"].as_slice()),
    ("initWrongThreshold", ["heavyHitterMask"].as_slice()),
    ("initRecordsWhenDisabled", ["advertisedActorRef", "advertisedManifest"].as_slice()),
    ("initArmsDisabledTimers", ["actorRefTimerArmed", "manifestTimerArmed"].as_slice()),
    ("initLaneStopsInboundTimers", timers.as_slice()),
    ("initInboundKeepsTimers", timers.as_slice()),
    ("initSamplesPerPeer", ["messageCount"].as_slice()),
  ] {
    let (outcome, log) = replay(mutant);
    assert!(outcome.is_err(), "`{mutant}` unexpectedly agreed with implementation");
    let differing = log.differing.borrow();
    assert!(!differing.is_empty(), "`{mutant}` failed without a differing state");
    assert!(
      differing.iter().all(|field| governed.contains(&field.as_str())),
      "`{mutant}` diverged on unexpected fields: {differing:?}"
    );
  }
}
