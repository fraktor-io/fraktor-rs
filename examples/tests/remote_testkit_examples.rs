// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the remote testkit, custom serializer/envelope, and
//! diagnostics/quarantine examples (#1137).

use std::borrow::Cow;
use std::{cell::RefCell, rc::Rc, time::Duration};

use fraktor_actor_kernel::kernel::actor::address::AddressFromUriString;
use fraktor_remote_adaptor_std::RecordingFlightRecorder;
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  compression::InboundSampling,
  connection::{ControlConnection, InboundConnection, InboundEvent, OwnControlLane},
  control::UniqueAddress,
  envelope::{EnvelopeError, OutboundEnvelope},
  event_log::RollingEventLog,
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetector, FailureDetectorRegistry,
  },
  handshake::{ArteryAssociation, AssociationState, HandshakeSettings, HandshakeTransportSettings},
  quarantine::{
    association::{QuarantineAssociation, QuarantineSendOutcome},
    inbound_quarantine_check::{InboundPacket, InboundPacketKind},
  },
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch},
};
use fraktor_remote_port::{
  RemoteFlightRecorderPort, RemoteSerializerPort, RemoteTimerPort, RemoteTransportPort, TimerKey,
};
use fraktor_remote_testkit::{FakeClock, FakeTimer, FakeTransport};

#[derive(Clone)]
struct SharedTransport(Rc<RefCell<FakeTransport>>);

impl SharedTransport {
  fn new() -> Self {
    Self(Rc::new(RefCell::new(FakeTransport::new())))
  }

  fn drain_chunks(&self) -> Vec<Vec<u8>> {
    let mut inner = self.0.borrow_mut();
    let chunks = inner.written_chunks().to_vec();
    let _drained = inner.take_written_bytes();
    chunks
  }
}

impl RemoteTransportPort for SharedTransport {
  fn write(&mut self, bytes: &[u8]) {
    self.0.borrow_mut().write(bytes);
  }

  fn close(&mut self) {
    self.0.borrow_mut().close();
  }
}

#[derive(Clone)]
struct SharedTimer(Rc<RefCell<FakeTimer>>);

impl SharedTimer {
  fn new(clock: FakeClock) -> Self {
    Self(Rc::new(RefCell::new(FakeTimer::new(clock))))
  }

  fn fire_due(&self) -> Vec<TimerKey> {
    self.0.borrow_mut().fire_due()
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

struct StrictSerializer {
  accepted_manifest: &'static str,
}

impl RemoteSerializerPort<String> for StrictSerializer {
  type Error = &'static str;

  fn identifier(&self, _message: &String) -> Result<u32, Self::Error> {
    Ok(301)
  }

  fn manifest<'a>(&'a self, _message: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(self.accepted_manifest))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), Self::Error> {
    if message == "reject" {
      return Err("rejected");
    }
    write(message.as_bytes());
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<String, &'static str> {
    (serializer == 301 && manifest == self.accepted_manifest)
      .then(|| String::from_utf8(bytes.to_vec()).ok())
      .flatten()
      .ok_or("unreadable")
  }
}

#[test]
fn fake_testkit_drives_partition_retry_and_recovery_deterministically() {
  let clock = FakeClock::new(0);
  let settings = HandshakeSettings {
    timeout: Duration::from_secs(10),
    retry_interval: Duration::from_secs(1),
    inject_interval: Duration::from_secs(60),
    liveness_probe_interval: None,
  };
  let artery = ArterySettings::from_tcp_magic_strings(&["PEKK"]).expect("valid magics");
  let addr_a = AddressFromUriString::apply("fraktor://test@127.0.0.1:2601");
  let addr_b = AddressFromUriString::apply("fraktor://test@127.0.0.1:2602");
  let tx_a = SharedTransport::new();
  let tx_b = SharedTransport::new();
  let timer_a = SharedTimer::new(clock.clone());
  let timer_b = SharedTimer::new(clock.clone());

  let mut assoc_a = ArteryAssociation::new(
    UniqueAddress::new(addr_a.clone(), 11),
    addr_b.clone(),
    settings,
    AssociationState::new(),
    ControlConnection::new(
      tx_a.clone(),
      StrictSerializer { accepted_manifest: "m.v1" },
      artery.advanced().tcp_magic(),
      11,
    ),
    timer_a.clone(),
    clock.clone(),
  );
  let mut assoc_b = ArteryAssociation::new(
    UniqueAddress::new(addr_b, 22),
    addr_a,
    settings,
    AssociationState::new(),
    ControlConnection::new(
      tx_b.clone(),
      StrictSerializer { accepted_manifest: "m.v1" },
      artery.advanced().tcp_magic(),
      22,
    ),
    timer_b,
    clock.clone(),
  );
  let [mut sampling_a, mut sampling_b] =
    [(); 2].map(|()| InboundSampling::new(SharedTimer::new(clock.clone()), clock.clone()));
  let mut in_a = InboundConnection::with_default_limits(
    artery.advanced().tcp_magic_values(),
    StrictSerializer { accepted_manifest: "m.v1" },
  );
  let mut in_b = InboundConnection::with_default_limits(
    artery.advanced().tcp_magic_values(),
    StrictSerializer { accepted_manifest: "m.v1" },
  );

  // Pull initial handshake; deliver only the 5-byte connection header and drop the HandshakeReq
  // frame.
  assoc_a.pull();
  let chunks = tx_a.drain_chunks();
  assert_eq!(chunks.len(), 2);
  in_b
    .receive(&chunks[0], &mut assoc_b, &mut sampling_b, OwnControlLane, |event| match event {
      | InboundEvent::Delivered { .. } => {},
      | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
      | InboundEvent::Dropped(_) => {},
      | InboundEvent::System { .. } => panic!("no system message was sent"),
      | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
    })
    .expect("connection header accepted");
  assert!(assoc_a.phase().retry_armed());

  // Advance clock by retry_interval, fire retry, and deliver after partition heal.
  clock.advance(Duration::from_secs(1));
  assoc_a.pull();
  let fired = timer_a.fire_due();
  assert_eq!(fired, vec![TimerKey::HandshakeRetry]);
  assoc_a.on_timer(TimerKey::HandshakeRetry);

  for chunk in tx_a.drain_chunks() {
    in_b
      .receive(&chunk, &mut assoc_b, &mut sampling_b, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { .. } => {},
        | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
        | InboundEvent::Dropped(_) => {},
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("retry handshake req");
  }
  for chunk in tx_b.drain_chunks() {
    in_a
      .receive(&chunk, &mut assoc_a, &mut sampling_a, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { .. } => {},
        | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
        | InboundEvent::Dropped(_) => {},
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("handshake rsp");
  }
  assert!(assoc_a.phase().passes_user_messages());
  assert_eq!(assoc_a.state().peer_uid(), Some(22));
}

#[test]
fn custom_serializer_counts_outbound_drops_and_rejects_mismatched_manifest() {
  let clock = FakeClock::new(0);
  let artery = ArterySettings::from_tcp_magic_strings(&["PEKK"]).expect("valid magics");
  let addr_a = AddressFromUriString::apply("fraktor://ser@127.0.0.1:2611");
  let addr_b = AddressFromUriString::apply("fraktor://ser@127.0.0.1:2612");
  let tx_a = SharedTransport::new();
  let tx_b = SharedTransport::new();

  let mut assoc_a = ArteryAssociation::new(
    UniqueAddress::new(addr_a.clone(), 51),
    addr_b.clone(),
    HandshakeTransportSettings::DEFAULT.control_lane(),
    AssociationState::new(),
    ControlConnection::new(
      tx_a.clone(),
      StrictSerializer { accepted_manifest: "m.v1" },
      artery.advanced().tcp_magic(),
      51,
    ),
    FakeTimer::new(clock.clone()),
    clock.clone(),
  );
  let mut assoc_b = ArteryAssociation::new(
    UniqueAddress::new(addr_b, 52),
    addr_a,
    HandshakeTransportSettings::DEFAULT.control_lane(),
    AssociationState::new(),
    ControlConnection::new(
      tx_b.clone(),
      StrictSerializer { accepted_manifest: "m.v2" },
      artery.advanced().tcp_magic(),
      52,
    ),
    FakeTimer::new(clock.clone()),
    clock.clone(),
  );
  let [mut sampling_a, mut sampling_b] =
    [(); 2].map(|()| InboundSampling::new(FakeTimer::new(clock.clone()), clock.clone()));
  let mut in_a = InboundConnection::with_default_limits(
    artery.advanced().tcp_magic_values(),
    StrictSerializer { accepted_manifest: "m.v1" },
  );
  let mut in_b = InboundConnection::with_default_limits(
    artery.advanced().tcp_magic_values(),
    StrictSerializer { accepted_manifest: "m.v2" },
  );

  assoc_a.pull();
  for chunk in tx_a.drain_chunks() {
    in_b
      .receive(&chunk, &mut assoc_b, &mut sampling_b, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { .. } => {},
        | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
        | InboundEvent::Dropped(_) => {},
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("hs req");
  }
  for chunk in tx_b.drain_chunks() {
    in_a
      .receive(&chunk, &mut assoc_a, &mut sampling_a, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { .. } => {},
        | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
        | InboundEvent::Dropped(_) => {},
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("hs rsp");
  }

  assoc_a.offer(OutboundEnvelope::new("reject".to_owned())).expect("offer rejected");
  assoc_a.pull();
  assoc_a.push_next();
  assert_eq!(assoc_a.outlet().connection().dropped_messages(), 1);

  assoc_a.offer(OutboundEnvelope::new("payload-v1".to_owned())).expect("offer payload");
  assoc_a.pull();
  assoc_a.push_next();

  let mut delivered = Vec::new();
  let mut dropped = Vec::new();
  for chunk in tx_a.drain_chunks() {
    in_b
      .receive(&chunk, &mut assoc_b, &mut sampling_b, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { message: msg, .. } => delivered.push(msg),
        | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
        | InboundEvent::Dropped(err) => dropped.push(err),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("mismatched manifest frame handled");
  }
  assert!(delivered.is_empty());
  assert_eq!(dropped, vec![EnvelopeError::InvalidUserPayload]);
}

#[test]
fn failure_detector_quarantine_and_flight_recorder_capture_node_loss() {
  let clock = FakeClock::new(0);
  let settings = PhiAccrualSettings::default_settings().with_threshold(8.0).expect("valid threshold");
  let probe = PhiAccrualFailureDetector::new(settings, clock.clone()).expect("valid probe");
  let clock_for_fd = clock.clone();
  let registry = FailureDetectorRegistry::new(move || {
    PhiAccrualFailureDetector::new(settings, clock_for_fd.clone()).expect("valid fd")
  });
  let mut death_watch = RemoteDeathWatch::new(registry);
  let local = AddressFromUriString::apply("fraktor://diag@127.0.0.1:2621");
  let peer = AddressFromUriString::apply("fraktor://diag@127.0.0.1:2622");
  let watcher = RemoteActorRefId::new(local, "/user/monitor", 1);
  let watchee = RemoteActorRefId::new(peer.clone(), "/user/target", 77);

  let _effects = death_watch.watch(watchee, watcher);
  assert!(death_watch.trigger_first_heartbeat(&peer));
  // Advance past the initial heartbeat window while delivering regular responses so a broken
  // receive_heartbeat_rsp implementation would trigger unreachable/quarantine here.
  for _ in 0..10 {
    clock.advance(Duration::from_secs(1));
    probe.heartbeat();
    let _rsp = death_watch.receive_heartbeat_rsp(&peer, 77);
  }
  assert!(probe.is_available());
  assert!(death_watch.reap_unreachable().is_empty());

  clock.advance(Duration::from_secs(15));
  assert!(!probe.is_available());
  let events = death_watch.reap_unreachable();
  assert!(events.iter().any(|ev| matches!(ev, DeathWatchEvent::Quarantine { uid: 77, .. })));
  assert!(events.iter().any(|ev| matches!(ev, DeathWatchEvent::Terminated { address_terminated: true, .. })));

  let mut assoc = QuarantineAssociation::default();
  assert!(assoc.handshake(77));
  assert!(assoc.request_quarantine(77, false));
  assert_eq!(assoc.offer_ordinary(), QuarantineSendOutcome::Dropped);
  assert!(assoc.defer_inbound(InboundPacket::ordinary(77, InboundPacketKind::Payload, false)));
  let decision = assoc.check_inbound().expect("inbound decision");
  assert!(!decision.delivered() && decision.replied());

  let recorder = RecordingFlightRecorder::new();
  recorder.quarantine("fraktor://diag@127.0.0.1:2622", 77);
  assert_eq!(recorder.events(), vec!["quarantine:fraktor://diag@127.0.0.1:2622:77"]);

  let mut log = RollingEventLog::new(4);
  let (_, slot) = log.advance_header();
  assert!(log.try_mark_dirty(slot));
  log.write_byte(slot + 1, 0);
  log.write_byte(slot + 2, 1);
  log.write_byte(slot + 3, 1);
  log.commit(slot);
  assert!(log.check_no_partial_writes() && log.all_records_committed() && log.check_committed_records(&[1]));
}
