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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/OutboundIdleShutdownSpec.scala`
//! (Pekko v2.0.0) plus 1:1 MBT replay of `remote_idle_shutdown.qnt` (#443).
//!
//! Time is a virtual clock passed into the sans-IO association, so no test waits on real time.

extern crate fraktor_remote_testkit;

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use core::{cell::RefCell, mem::take, time::Duration};
use std::borrow::Cow;
use std::rc::Rc;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::InboundSampling,
  connection::{ControlConnection, InboundConnection, InboundEvent, OwnControlLane},
  control::UniqueAddress,
  control_junction::{InboundControlAction, InboundControlJunction, JunctionMessage},
  handshake::{ArteryAssociation, AssociationState, HandshakeTransportSettings},
  quarantine::{
    inbound_quarantine_check::{InboundPacket, InboundPacketKind, InboundQuarantineCheck, InboundQuarantineEnvelope},
    InboundQuarantinedHandler, Quarantined, ThisActorSystemQuarantinedEvent,
  },
  shutdown::{
    ArteryTransportShutdown, IdleShutdownSettings, OutboundIdleAssociation, OutboundStreamState, TransportShutdownPhase,
  },
};
use fraktor_remote_kernel_domain::framing::{FrameLimits, StreamId, TcpMagic};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort, RemoteTimerPort, RemoteTransportPort, TimerKey};
use serde_json::{json, Value};
use support::{call, load, mismatch};

const LOCAL_UID: u64 = 7000;
const REMOTE_UID: u64 = 7001;
const PATIENCE: Duration = Duration::from_secs(10);

fn at(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

/// `stop-idle-outbound-after = 1 s`, `connection-timeout = 2 s`,
/// `remove-quarantined-association-after = 1 s` (spec config), other values from `reference.conf`.
fn settings() -> IdleShutdownSettings {
  let one = Duration::from_secs(1);
  assert!(IdleShutdownSettings::new(Duration::ZERO, one).is_none(), "stop-idle-outbound-after must be positive");
  assert!(IdleShutdownSettings::new(one, one).is_none(), "quarantine-idle must exceed stop-idle");
  let settings = IdleShutdownSettings::new(one, Duration::from_secs(6 * 60 * 60)).expect("valid idle settings");
  assert!(settings.with_stop_quarantined_after_idle(Duration::ZERO).is_none());
  assert!(settings.with_remove_quarantined_association_after(Duration::ZERO).is_none());
  settings
    .with_connection_timeout(Duration::from_secs(2))
    .with_stop_quarantined_after_idle(Duration::from_secs(3))
    .and_then(|s| s.with_remove_quarantined_association_after(one))
    .expect("valid idle shutdown settings")
}

#[derive(Clone, Copy)]
enum Lane {
  Control,
  Ordinary,
}

/// Mirrors `assertStreamActive`: an idle control stream stays active and only drops its
/// idle kill switch, while ordinary streams become inactive.
fn assert_stream_active(association: &OutboundIdleAssociation, lane: Lane, expected: bool) {
  match lane {
    | Lane::Control if expected => assert_eq!(association.control_state(), OutboundStreamState::Active),
    | Lane::Control => {
      if !association.is_removed() {
        assert!(!association.has_control_idle_kill_switch());
      }
    },
    | Lane::Ordinary => assert_eq!(association.ordinary_state() == OutboundStreamState::Active, expected),
  }
}

/// Test setup fixture: an association whose first `ping` completed the handshake at time zero.
fn with_association() -> OutboundIdleAssociation {
  let mut association = OutboundIdleAssociation::new(settings(), at(0));
  assert!(association.complete_handshake(REMOTE_UID, at(0)));
  assert!(association.send(at(0)));
  association
}

fn eventually_stopped(association: &mut OutboundIdleAssociation) {
  association.advance(PATIENCE);
  assert_stream_active(association, Lane::Control, false);
  assert_stream_active(association, Lane::Ordinary, false);
}

fn eliminate_quarantined(harmless: bool) {
  let mut association = with_association();
  assert_stream_active(&association, Lane::Control, true);
  assert_stream_active(&association, Lane::Ordinary, true);
  assert!(association.quarantine(REMOTE_UID, harmless, at(200)));
  assert_eq!(association.last_used(), at(200), "quarantine resets the idle age (newQuarantined)");
  let policy = association.quarantine_policy(REMOTE_UID);
  assert!(policy.is_quarantined());
  assert_eq!(policy.is_harmless(), harmless);
  association.advance(at(3_200));
  assert_eq!(association.control_state(), OutboundStreamState::StoppedQuarantined);
  assert_stream_active(&association, Lane::Ordinary, false);
  assert_eq!((association.idle_timer_due(), association.stop_quarantined_due()), (None, None));
  assert!(association.remove_if_unused(at(3_200)));
  assert!(association.is_removed());
  association.advance(PATIENCE);
  assert_eq!((association.idle_timer_due(), association.stop_quarantined_due()), (None, None));
  assert!(!association.send(at(3_300)));
}

#[derive(Clone, Default)]
struct WireBuffer(Rc<RefCell<Vec<u8>>>);

impl WireBuffer {
  fn drain(&self) -> Vec<u8> {
    take(&mut *self.0.borrow_mut())
  }
}

impl RemoteTransportPort for WireBuffer {
  fn write(&mut self, bytes: &[u8]) {
    self.0.borrow_mut().extend_from_slice(bytes);
  }

  fn close(&mut self) {}
}

struct NoopSerializer;

impl RemoteSerializerPort<()> for NoopSerializer {
  type Error = ();

  fn identifier(&self, _message: &()) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _message: &'a ()) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("u"))
  }

  fn serialize(&self, _message: &(), _write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    Ok(())
  }

  fn deserialize(&self, _serializer: u32, _manifest: &str, _bytes: &[u8]) -> Option<()> {
    None
  }
}

struct NoopTimers;

impl RemoteTimerPort for NoopTimers {
  fn schedule_once(&mut self, _key: TimerKey, _delay: Duration) {}

  fn schedule_with_fixed_delay(&mut self, _key: TimerKey, _interval: Duration) {}

  fn cancel(&mut self, _key: TimerKey) {}
}

struct ZeroClock;

impl RemoteClockPort for ZeroClock {
  fn now_nanos(&self) -> u64 {
    0
  }
}

fn receive_quarantined_over_wire(
  sender: &UniqueAddress,
  receiver: &UniqueAddress,
  notices: &[Quarantined],
) -> Vec<ThisActorSystemQuarantinedEvent> {
  let wire = WireBuffer::default();
  let mut outbound = ControlConnection::new(wire.clone(), NoopSerializer, TcpMagic::DEFAULT, sender.uid());
  for notice in notices {
    outbound.send_quarantined(notice);
  }
  let mut remote_assoc = ArteryAssociation::new(
    receiver.clone(),
    sender.address().clone(),
    HandshakeTransportSettings::DEFAULT.lane(StreamId::Control),
    AssociationState::with_peer(sender.uid()),
    ControlConnection::new(WireBuffer::default(), NoopSerializer, TcpMagic::DEFAULT, receiver.uid()),
    NoopTimers,
    ZeroClock,
  );
  let mut inbound = InboundConnection::new(&[TcpMagic::DEFAULT], FrameLimits::DEFAULT, NoopSerializer);
  let (mut events, mut dropped) = (Vec::new(), Vec::new());
  inbound
    .receive(
      &wire.drain(),
      &mut remote_assoc,
      &mut InboundSampling::new(NoopTimers, ZeroClock),
      OwnControlLane,
      |event| match event {
        | InboundEvent::Delivered { .. } => {},
        | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
        | InboundEvent::Dropped(err) => dropped.push(err),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => events.push(event),
      },
    )
    .expect("well-formed Quarantined control frames");
  assert!(dropped.is_empty(), "valid Quarantined frames must not be dropped: {dropped:?}");
  events
}

fn echo_after_quarantine(harmless: bool, propagate_harmless: bool) {
  let local_system = UniqueAddress::new(Address::with_host_port("pekko", "local-sys", "127.0.0.1", 25520), LOCAL_UID);
  let remote_addr = Address::with_host_port("pekko", "remote-sys", "127.0.0.1", 25521);
  let remote_system = UniqueAddress::new(remote_addr.clone(), REMOTE_UID);

  let mut association = with_association();
  assert!(association.quarantine(REMOTE_UID, harmless, at(100)));
  assert!(!association.send(at(150)));
  let ping = InboundPacket::new(REMOTE_UID, StreamId::Ordinary, InboundPacketKind::Payload, propagate_harmless);
  let policy = association.quarantine_policy(REMOTE_UID);
  assert!(policy.is_quarantined() && policy.is_harmless() == harmless);
  let decision = InboundQuarantineCheck::check(policy, InboundQuarantineEnvelope::current(ping));
  assert!(!decision.delivered() && decision.replied(), "the ping is dropped and Quarantined is sent back");
  let reply = decision
    .quarantined_reply(local_system.clone(), remote_addr.clone())
    .expect("Quarantined reply must be constructed when replied() is true");
  assert_eq!(reply.from(), &local_system);
  assert_eq!(reply.to(), &remote_system);
  assert!(association.send_control(at(2_000)));
  assert_eq!(association.stop_quarantined_due(), Some(at(5_000)), "control sends restart the stop timer");

  // Deliver the Quarantined reply over the production wire path (ControlConnection ->
  // InboundConnection -> InboundQuarantinedHandler) alongside non-matching notices.
  let stale_uid_notice = Quarantined::new(local_system.clone(), UniqueAddress::new(remote_addr, REMOTE_UID + 1));
  let other_addr_notice = Quarantined::new(
    local_system.clone(),
    UniqueAddress::new(Address::with_host_port("pekko", "other-sys", "127.0.0.1", 25522), REMOTE_UID),
  );
  let expected_event = ThisActorSystemQuarantinedEvent::new(remote_system.clone(), local_system.clone());
  let wire_events = receive_quarantined_over_wire(
    &local_system,
    &remote_system,
    &[reply.clone(), stale_uid_notice.clone(), other_addr_notice.clone()],
  );
  assert_eq!(wire_events, core::slice::from_ref(&expected_event));

  // Also verify control-junction routing to InboundQuarantinedHandler (`ArteryTransport.scala:591-599`).
  let mut remote_junction = InboundControlJunction::new();
  let observer_id = remote_junction.attach().expect("control observer attached");
  let handler = InboundQuarantinedHandler::new(remote_system);
  let mut published = Vec::new();
  match remote_junction.on_push(JunctionMessage::Control(reply)) {
    | InboundControlAction::NotifyControl { observers, message, .. } => {
      assert_eq!(observers, [observer_id]);
      assert!(handler.handle_with(&message, |event| published.push(event)));
    },
    | other => panic!("expected NotifyControl for Quarantined reply, got {other:?}"),
  }
  assert!(!handler.handle_with(&stale_uid_notice, |event| published.push(event)));
  assert!(!handler.handle_with(&other_addr_notice, |event| published.push(event)));
  assert_eq!(published, [expected_event]);
}

#[test]
fn be_stopped_when_they_are_idle() {
  let mut association = with_association();
  assert_stream_active(&association, Lane::Control, true);
  assert_stream_active(&association, Lane::Ordinary, true);
  association.advance(at(2_999));
  assert_stream_active(&association, Lane::Ordinary, true);
  assert!(association.has_control_idle_kill_switch());
  eventually_stopped(&mut association);
  assert_eq!(association.idle_timer_due(), Some(PATIENCE + at(500)), "a late fixed-delay tick runs once");
  assert_eq!(association.ordinary_state(), OutboundStreamState::StoppedIdle);
  assert!(association.idle_timer_due().is_some(), "the idle timer keeps running until quarantine or removal");
  association.advance(Duration::MAX);
  assert_eq!(association.idle_timer_due(), None, "a saturated idle deadline cannot fire forever");
}

#[test]
fn still_be_resumable_after_they_have_been_stopped() {
  let mut association = with_association();
  eventually_stopped(&mut association);
  assert!(association.send(PATIENCE + at(100)));
  assert_stream_active(&association, Lane::Control, true);
  assert_stream_active(&association, Lane::Ordinary, true);
  association.advance(PATIENCE + at(1_000));
  assert_stream_active(&association, Lane::Ordinary, true);
  association.advance(PATIENCE + at(1_500));
  assert_stream_active(&association, Lane::Ordinary, false);
}

#[test]
fn eliminate_quarantined_association_when_not_used() {
  eliminate_quarantined(false);
}

#[test]
fn eliminate_quarantined_association_when_not_used_harmless_true() {
  eliminate_quarantined(true);
}

#[test]
fn eliminate_quarantined_association_when_not_used_echo_test() {
  echo_after_quarantine(false, true);
}

#[test]
fn eliminate_quarantined_association_when_not_used_echo_test_harmless_true() {
  echo_after_quarantine(true, true);
}

#[test]
fn remove_inbound_compression_after_quarantine() {
  let mut association = with_association();
  assert!(association.compression_origins().contains(&REMOTE_UID));
  association.advance(PATIENCE);
  assert_stream_active(&association, Lane::Ordinary, false);
  assert!(association.compression_origins().contains(&REMOTE_UID), "compression still exists when idle");
  assert!(association.quarantine(REMOTE_UID, false, PATIENCE));
  assert!(!association.compression_origins().contains(&REMOTE_UID));
}

#[test]
fn remove_inbound_compression_after_restart_with_same_host_port() {
  let mut association = with_association();
  assert!(association.compression_origins().contains(&REMOTE_UID));
  let restarted_uid = REMOTE_UID + 1;
  assert!(association.quarantine(REMOTE_UID, false, at(100)));
  association.advance(at(3_100));
  assert_eq!(association.idle_timer_due(), None, "the quarantine abort cancels the idle timer");
  assert!(association.complete_handshake(restarted_uid, at(3_200)));
  assert_eq!(association.last_used(), at(3_200), "a new incarnation resets the idle age");
  assert_eq!(association.stop_quarantined_due(), None);
  assert!(association.send_control(at(3_200)));
  assert_eq!(association.idle_timer_due(), Some(at(6_200)), "the rematerialized control stream re-arms the idle timer");
  assert!(association.send(at(3_300)));
  assert_ne!(restarted_uid, REMOTE_UID);
  assert!(association.compression_origins().contains(&restarted_uid));
  assert!(!association.compression_origins().contains(&REMOTE_UID));
}

/// One Quint time unit of `remote_idle_shutdown.qnt`.
const UNIT: Duration = Duration::from_millis(250);

fn units(value: Duration) -> i64 {
  i64::try_from(value.as_millis() / UNIT.as_millis()).expect("units fit i64")
}

fn bigint(value: i64) -> Value {
  json!({ "#bigint": value.to_string() })
}

fn uid_set(uids: impl Iterator<Item = u64>) -> Value {
  json!({ "#set": uids.map(|uid| bigint(i64::try_from(uid).expect("uid fits i64"))).collect::<Vec<_>>() })
}

fn stream_name(state: OutboundStreamState) -> &'static str {
  match state {
    | OutboundStreamState::Active => "active",
    | OutboundStreamState::StoppedIdle => "stopped_idle",
    | OutboundStreamState::StoppedQuarantined => "stopped_quarantined",
    | OutboundStreamState::Removed => "removed",
  }
}

fn phase_name(phase: TransportShutdownPhase) -> &'static str {
  match phase {
    | TransportShutdownPhase::Running => "running",
    | TransportShutdownPhase::Flushing => "flushing",
    | TransportShutdownPhase::DrainingStreams => "draining",
    | TransportShutdownPhase::ShuttingDownTransport => "shutting_down",
    | TransportShutdownPhase::Terminated => "terminated",
  }
}

struct Harness {
  association: OutboundIdleAssociation,
  transport: ArteryTransportShutdown,
  now: Duration,
  last_traffic: Duration,
  streams: Vec<u8>,
}

impl Harness {
  fn new() -> Self {
    let settings = IdleShutdownSettings::new(Duration::from_secs(1), Duration::from_secs(4))
      .map(|s| s.with_connection_timeout(Duration::from_secs(2)))
      .and_then(|s| s.with_remove_quarantined_association_after(Duration::from_secs(1)))
      .expect("valid MBT settings");
    Self {
      association: OutboundIdleAssociation::new(settings, Duration::ZERO),
      transport: ArteryTransportShutdown::new(),
      now: Duration::ZERO,
      last_traffic: Duration::ZERO,
      streams: Vec::new(),
    }
  }

  fn apply(&mut self, action: &str) -> Value {
    let (name, args) = call(action);
    let a = &mut self.association;
    match name {
      | "init" => *self = Self::new(),
      | "handshake" => assert!(a.complete_handshake(args[0].parse().expect("uid"), self.now)),
      | "elapse" => self.now += UNIT * args[0].parse::<u32>().expect("units"),
      | "send" => {
        assert!(a.send(self.now));
        self.last_traffic = a.last_used();
      },
      | "sendControl" => assert!(a.send_control(self.now)),
      | "quarantine" => assert!(a.quarantine(a.peer_uid().expect("peer uid"), false, self.now)),
      | "fireTimers" => {
        let earliest = [a.idle_timer_due(), a.stop_quarantined_due()].into_iter().flatten().min().expect("armed timer");
        let delay = UNIT * args[0].parse::<u32>().expect("delay units");
        self.now = earliest + delay;
        a.advance(self.now);
      },
      | "staleTick" => a.advance(self.now),
      | "removeUnused" => assert!(a.remove_if_unused(self.now)),
      | "registerStream" => {
        let id = u8::try_from(self.streams.len() + 1).expect("stream id");
        assert!(self.transport.register_inbound_stream(id));
        self.streams.push(id);
      },
      | "transportShutdown" => {
        let first = self.transport.phase() == TransportShutdownPhase::Running;
        assert_eq!(self.transport.shutdown(), first);
      },
      | "flushFinished" => self.transport.on_flush_finished(args[0] == "true"),
      | "streamCompleted" => self.transport.on_stream_completed(self.streams.pop().expect("pending stream")),
      | "streamsTimeout" => self.transport.on_streams_timeout(),
      | "transportShutdownFinished" => self.transport.on_transport_shutdown_finished(),
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.observe()
  }

  fn observe(&self) -> Value {
    let a = &self.association;
    let quarantined = [1_u64, 2].into_iter().filter(|uid| a.quarantine_policy(*uid).is_quarantined());
    let due = |deadline: Option<Duration>| bigint(deadline.map_or(-1, units));
    json!({
      "now": bigint(units(self.now)),
      "lastTraffic": bigint(units(self.last_traffic)),
      "lastUsed": bigint(units(a.last_used())),
      "ordinary": stream_name(a.ordinary_state()),
      "control": stream_name(a.control_state()),
      "killSwitch": a.has_control_idle_kill_switch(),
      "idleNext": due(a.idle_timer_due()),
      "stopNext": due(a.stop_quarantined_due()),
      "peerUid": bigint(a.peer_uid().map_or(0, |uid| i64::try_from(uid).expect("uid fits i64"))),
      "quarantined": uid_set(quarantined),
      "compression": uid_set(a.compression_origins().iter().copied()),
      "tPhase": phase_name(self.transport.phase()),
      "pending": bigint(i64::try_from(self.transport.pending_streams()).expect("pending fits i64")),
      "timeoutArmed": self.transport.streams_timeout_armed(),
      "tsCount": bigint(i64::from(self.transport.transport_shutdown_count())),
    })
  }
}

#[test]
fn remote_idle_shutdown_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_idle_shutdown_traces.json")) {
    let mut harness = Harness::new();
    let diff = mismatch(&rows, |action| harness.apply(action));
    assert!(diff.is_none(), "{run}: {diff:#?}");
  }
}

#[test]
fn remote_idle_shutdown_rejects_mutants() {
  for (run, step, action, field, actual, mutant) in [
    ("idleStopAndResumeTest", 5, "fireTimers(0)", "ordinary", "stopped_idle", "active"),
    ("quarantineRemovalTest", 10, "fireTimers(0)", "control", "stopped_quarantined", "active"),
    ("transportStreamsTimeoutTest", 4, "flushFinished(true)", "tPhase", "draining", "terminated"),
  ] {
    let mut traces = load::<Value>(include_str!("remote_idle_shutdown_traces.json"));
    let rows = traces.get_mut(run).unwrap();
    rows[step].state[field] = json!(mutant);
    let mut harness = Harness::new();
    let diff = mismatch(rows, |a| harness.apply(a)).expect("phase mutant must diverge");
    assert_eq!((diff.step, diff.action.as_str()), (step, action), "{run}");
    assert_eq!((&diff.actual[field], &diff.expected[field]), (&json!(actual), &json!(mutant)), "{run} {field}");
  }

  let cases = [
    (
      include_str!("remote_idle_shutdown_traffic_keeps_idle_traces.json"),
      "idleStopAndResumeTest",
      4,
      "send",
      "lastUsed",
      3,
      0,
    ),
    (
      include_str!("remote_idle_shutdown_removal_leaks_idle_timer_traces.json"),
      "unknownPeerRemovalTest",
      3,
      "removeUnused",
      "idleNext",
      -1,
      12,
    ),
    (
      include_str!("remote_idle_shutdown_stale_timeout_reshuts_transport_traces.json"),
      "transportStreamsTimeoutTest",
      6,
      "streamsTimeout",
      "tsCount",
      1,
      2,
    ),
    (
      include_str!("remote_idle_shutdown_delayed_timer_fixed_rate_traces.json"),
      "delayedTimerDeliveryTest",
      3,
      "fireTimers(2)",
      "idleNext",
      16,
      14,
    ),
  ];
  for (json_text, run, expected_step, expected_action, field, actual, mutant) in cases {
    let traces = load::<Value>(json_text);
    let mut harness = Harness::new();
    let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("mutant must diverge");
    assert_eq!((diff.step, diff.action.as_str()), (expected_step, expected_action), "{run}");
    let fields = diff.expected.as_object().expect("state object").keys();
    let differing: Vec<&String> = fields.filter(|key| diff.actual[*key] != diff.expected[*key]).collect();
    assert_eq!(differing, [field], "{run}: only {field} may diverge");
    assert_eq!((&diff.actual[field], &diff.expected[field]), (&bigint(actual), &bigint(mutant)), "{run}");
  }

  let comp_traces = load::<Value>(include_str!("remote_idle_shutdown_quarantine_keeps_compression_traces.json"));
  let mut comp_harness = Harness::new();
  let comp_diff =
    mismatch(&comp_traces["quarantineRemovalTest"], |action| comp_harness.apply(action)).expect("mutant must diverge");
  assert_eq!((comp_diff.step, comp_diff.action.as_str()), (4, "quarantine"));
  assert_eq!(
    (&comp_diff.actual["compression"], &comp_diff.expected["compression"]),
    (&uid_set([].into_iter()), &uid_set([1].into_iter()))
  );
}
