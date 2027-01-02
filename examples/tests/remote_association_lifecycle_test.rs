// SPDX-License-Identifier: Apache-2.0

//! Integration tests for Artery TCP association lifecycle, remote death-watch, quarantine
//! enforcement, TCP peer reincarnation, and coordinated transport shutdown.

use std::borrow::Cow;
use std::{cell::Cell, rc::Rc, sync::mpsc, thread, time::Duration};

use fraktor_actor_kernel::kernel::actor::address::AddressFromUriString;
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_adaptor_std::{
  tcp::{StdTcpConnection, StdTcpListener, TcpBindConfig, TcpTransportError},
  RecordingFlightRecorder, StdRemoteClock,
};
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  compression::InboundSampling,
  connection::{ControlConnection, InboundConnection, InboundEvent, OwnControlLane},
  control::UniqueAddress,
  envelope::OutboundEnvelope,
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetectorRegistry,
  },
  handshake::{ArteryAssociation, AssociationState, HandshakeTransportSettings, RefusedOrigin},
  quarantine::association::{QuarantineAssociation, QuarantineSendOutcome},
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch, WatcherEffect},
  shutdown::{ArteryTransportShutdown, TransportShutdownPhase},
};
use fraktor_remote_port::{FrameSinkPort, RemoteClockPort, RemoteSerializerPort};
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const CONTROL_STREAM_ID: u8 = 1;

#[derive(Clone)]
struct DeterministicClock(Rc<Cell<u64>>);

impl DeterministicClock {
  fn new() -> Self {
    Self(Rc::new(Cell::new(1_000_000)))
  }

  fn advance_ms(&self, ms: u64) {
    self.0.set(self.0.get() + ms * 1_000_000);
  }
}

impl RemoteClockPort for DeterministicClock {
  fn now_nanos(&self) -> u64 {
    self.0.get()
  }
}

#[derive(Clone, Copy)]
struct TextSerializer;

impl RemoteSerializerPort<String> for TextSerializer {
  type Error = ();

  fn identifier(&self, _message: &String) -> Result<u32, Self::Error> {
    Ok(101)
  }

  fn manifest<'a>(&'a self, _message: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("lifecycle-test"))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<String, ()> {
    (serializer == 101 && manifest == "lifecycle-test")
      .then(|| String::from_utf8(bytes.to_vec()).ok())
      .flatten()
      .ok_or(())
  }
}

struct TestSink(mpsc::Sender<(u8, Vec<u8>)>);

impl FrameSinkPort for TestSink {
  fn on_frame(&mut self, sid: u8, frame: &[u8]) {
    if self.0.send((sid, frame.to_vec())).is_err() {
      // Receiver dropped during teardown.
    }
  }
}

type TestAssoc = ArteryAssociation<
  OutboundEnvelope<String>,
  ControlConnection<String, StdTcpConnection, TextSerializer>,
  FakeTimer,
  StdRemoteClock,
>;

struct TcpPeer {
  assoc: TestAssoc,
  sampling: InboundSampling<FakeTimer, StdRemoteClock>,
  inbound: InboundConnection<String, TextSerializer>,
  rx: mpsc::Receiver<(u8, Vec<u8>)>,
  reader: Option<thread::JoinHandle<Result<usize, TcpTransportError>>>,
  magic: [u8; 4],
  header_sent: bool,
  refused: Vec<RefusedOrigin>,
}

impl TcpPeer {
  fn new(
    local_uri: &str,
    local_uid: u64,
    remote_uri: &str,
    state: AssociationState,
    conns: (StdTcpConnection, StdTcpConnection),
    timeout: Duration,
  ) -> Self {
    let (out_conn, in_conn) = conns;
    in_conn.set_read_timeout(Some(timeout)).expect("read timeout");
    let (tx, rx) = mpsc::channel();
    let reader = thread::spawn(move || {
      let mut c = in_conn;
      let mut sink = TestSink(tx);
      let mut decoder = StdRemoteBundle::frame_decoder(c.config());
      c.read_frames_into(&mut decoder, &mut sink)
    });
    let artery = ArterySettings::default();
    let magic = artery.advanced().tcp_magic();
    let assoc = ArteryAssociation::new(
      UniqueAddress::new(AddressFromUriString::apply(local_uri), local_uid),
      AddressFromUriString::apply(remote_uri),
      HandshakeTransportSettings::DEFAULT.control_lane(),
      state,
      ControlConnection::new(out_conn, TextSerializer, magic, local_uid),
      FakeTimer::new(FakeClock::new(0)),
      StdRemoteBundle::clock(),
    );
    Self {
      assoc,
      sampling: InboundSampling::new(FakeTimer::new(FakeClock::new(0)), StdRemoteBundle::clock()),
      inbound: InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), TextSerializer),
      rx,
      reader: Some(reader),
      magic: magic.bytes(),
      header_sent: false,
      refused: Vec::new(),
    }
  }

  fn recv(&mut self, timeout: Duration) -> Vec<(u64, String)> {
    let (sid, body) = self.rx.recv_timeout(timeout).expect("receive frame");
    let mut wire = Vec::with_capacity(body.len() + 9);
    if !self.header_sent {
      wire.extend_from_slice(&[self.magic[0], self.magic[1], self.magic[2], self.magic[3], sid]);
      self.header_sent = true;
    }
    wire.extend_from_slice(&u32::try_from(body.len()).expect("frame fits u32").to_le_bytes());
    wire.extend_from_slice(&body);
    let mut out = Vec::new();
    self
      .inbound
      .receive(&wire, &mut self.assoc, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { envelope: env, message: msg } => out.push((env.header().origin_uid, msg)),
        | InboundEvent::Refused { origin, .. } => self.refused.push(origin),
        | InboundEvent::Dropped(err) => panic!("unexpected drop: {err:?}"),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("inbound receive");
    out
  }

  fn send(&mut self, text: &str) {
    self.assoc.offer(OutboundEnvelope::new(text.to_owned())).expect("offer");
    self.assoc.pull();
    self.assoc.push_next();
  }

  fn close_write(&self) {
    assert!(matches!(
      self.assoc.outlet().connection().transport().shutdown_write(),
      Ok(()) | Err(TcpTransportError::Closed)
    ));
  }

  fn join_reader(&mut self) {
    if let Some(handle) = self.reader.take() {
      assert!(handle.join().expect("reader panicked").is_ok());
    }
  }
}

fn connect_pair(
  a: &StdTcpListener,
  b: &StdTcpListener,
  cfg: &TcpBindConfig,
) -> (StdTcpConnection, StdTcpConnection, StdTcpConnection, StdTcpConnection) {
  let (addr_a, addr_b) = (a.local_addr(), b.local_addr());
  let (cfg_a, cfg_b) = (cfg.clone(), cfg.clone());
  let t_a = thread::spawn(move || StdRemoteBundle::connect(addr_b, &cfg_a).expect("connect a->b"));
  let in_b = b.accept().expect("accept b");
  let out_a = t_a.join().expect("join a->b");
  let t_b = thread::spawn(move || StdRemoteBundle::connect(addr_a, &cfg_b).expect("connect b->a"));
  let in_a = a.accept().expect("accept a");
  let out_b = t_b.join().expect("join b->a");
  (out_a, in_a, out_b, in_b)
}

fn complete_handshake(first: &mut TcpPeer, second: &mut TcpPeer, timeout: Duration) {
  first.assoc.pull();
  assert!(second.recv(timeout).is_empty());
  assert!(first.recv(timeout).is_empty());
  second.assoc.pull();
  assert!(first.recv(timeout).is_empty());
  assert!(second.recv(timeout).is_empty());
}

#[test]
fn death_watch_quarantines_unreachable_peer_and_notifies_local_watcher() {
  let clock = DeterministicClock::new();
  let settings = PhiAccrualSettings::default()
    .with_threshold(8.0)
    .and_then(|s| s.with_min_std_deviation(Duration::from_millis(100)))
    .expect("valid settings")
    .with_acceptable_heartbeat_pause(Duration::from_secs(3));
  type Detector = PhiAccrualFailureDetector<DeterministicClock>;
  type Factory = Box<dyn FnMut() -> Detector>;
  let factory_clock = clock.clone();
  let registry = FailureDetectorRegistry::new(Box::new(move || {
    Detector::new(settings, factory_clock.clone()).expect("valid detector")
  }) as Factory);
  let mut dw = RemoteDeathWatch::new(registry);

  let alpha = AddressFromUriString::apply("fraktor://alpha@127.0.0.1:2551");
  let beta = AddressFromUriString::apply("fraktor://beta@127.0.0.1:2552");
  let watcher = RemoteActorRefId::new(alpha, "/user/observer", 1);
  let watchee = RemoteActorRefId::new(beta.clone(), "/user/worker", 11);

  dw.watch(watchee.clone(), watcher.clone());
  assert!(dw.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: beta.clone() }));
  assert_eq!(dw.receive_heartbeat_rsp(&beta, 202), vec![WatcherEffect::ReWatch { watchee: watchee.clone() }]);
  clock.advance_ms(1_000);
  assert!(dw.receive_heartbeat_rsp(&beta, 202).is_empty());
  assert!(dw.reap_unreachable().is_empty(), "heartbeating peer must remain reachable");

  clock.advance_ms(15_000);
  assert_eq!(
    dw.reap_unreachable(),
    vec![
      DeathWatchEvent::DetectedUnreachable { address: beta.clone() },
      DeathWatchEvent::Quarantine { address: beta, uid: 202 },
      DeathWatchEvent::Terminated { watcher, watchee, existence_confirmed: false, address_terminated: true },
    ]
  );
}

#[test]
fn quarantine_association_and_coordinated_shutdown_converge_cleanly() {
  let mut assoc = QuarantineAssociation::default();
  assert!(assoc.handshake(202));
  assert_eq!(assoc.offer_ordinary(), QuarantineSendOutcome::OrdinarySent(202));
  assert!(assoc.request_quarantine(202, false));
  assert_eq!(assoc.begin_notice(), Some((202, false)));
  assert!(assoc.finish_notice());
  assert!(assoc.stop_idle_lanes());
  assert_eq!(format!("{:?}", assoc.streams()), "Idle");
  assert!(assoc.is_quarantined(202));

  let mut shutdown = ArteryTransportShutdown::new();
  assert_eq!(shutdown.phase(), TransportShutdownPhase::Running);
  assert!(shutdown.register_inbound_stream(CONTROL_STREAM_ID));
  assert!(shutdown.register_association_stream(202, 0));
  assert!(shutdown.shutdown());
  assert_eq!(shutdown.phase(), TransportShutdownPhase::Flushing);
  assert!(!shutdown.shutdown(), "second shutdown call must be idempotent");
  shutdown.on_flush_finished(true);
  assert_eq!(shutdown.phase(), TransportShutdownPhase::DrainingStreams);
  shutdown.on_association_stream_completed(202, 0);
  assert_eq!(shutdown.phase(), TransportShutdownPhase::DrainingStreams);
  shutdown.on_stream_completed(CONTROL_STREAM_ID);
  assert_eq!(shutdown.phase(), TransportShutdownPhase::ShuttingDownTransport);
  assert_eq!(shutdown.transport_shutdown_count(), 1);
  shutdown.on_transport_shutdown_finished();
  assert_eq!(shutdown.phase(), TransportShutdownPhase::Terminated);
  assert_eq!(shutdown.transport_shutdown_count(), 1);
}

#[test]
fn tcp_peer_reincarnation_and_transport_driven_shutdown_enforce_quarantine() {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let cfg = StdRemoteBundle::bind_config("127.0.0.1", 0, &ArterySettings::default()).expect("bind config");
  let (rec_a, rec_b) = (RecordingFlightRecorder::new(), RecordingFlightRecorder::new());
  let listener_a = StdRemoteBundle::bind(&cfg, &rec_a).expect("bind alpha");
  let listener_b = StdRemoteBundle::bind(&cfg, &rec_b).expect("bind beta");
  let uri_a = format!("fraktor://alpha@{}:{}", listener_a.canonical_host(), listener_a.canonical_port());
  let uri_b = format!("fraktor://beta@{}:{}", listener_b.canonical_host(), listener_b.canonical_port());

  let (out_a, in_a, out_b, in_b) = connect_pair(&listener_a, &listener_b, &cfg);
  let mut alpha = TcpPeer::new(&uri_a, 101, &uri_b, AssociationState::new(), (out_a, in_a), timeout);
  let mut beta = TcpPeer::new(&uri_b, 202, &uri_a, AssociationState::new(), (out_b, in_b), timeout);
  complete_handshake(&mut alpha, &mut beta, timeout);

  // Quarantine old UID 202 and prove late TCP frame is rejected.
  alpha.assoc.quarantine_peer();
  beta.send("late-from-202");
  assert!(alpha.recv(timeout).is_empty(), "late frame from quarantined UID 202 must be dropped");
  assert_eq!(alpha.refused, [RefusedOrigin::Quarantined]);
  assert!(!alpha.assoc.admit_user(202));

  // Tear down old TCP pair and reconnect with a replacement TCP peer (UID 303).
  alpha.close_write();
  beta.close_write();
  alpha.join_reader();
  beta.join_reader();
  let preserved_state = alpha.assoc.state().clone();

  let (out_a2, in_a2, out_b2, in_b2) = connect_pair(&listener_a, &listener_b, &cfg);
  let mut alpha2 = TcpPeer::new(&uri_a, 101, &uri_b, preserved_state, (out_a2, in_a2), timeout);
  let mut beta_reborn = TcpPeer::new(&uri_b, 303, &uri_a, AssociationState::new(), (out_b2, in_b2), timeout);
  complete_handshake(&mut beta_reborn, &mut alpha2, timeout);

  assert_eq!(alpha2.assoc.state().peer_uid(), Some(303));
  assert!(!alpha2.assoc.admit_user(202), "retired UID 202 must stay rejected after reincarnation");
  assert!(alpha2.assoc.admit_user(303), "reincarnated UID 303 must be admitted");
  beta_reborn.send("hello-from-303");
  assert_eq!(alpha2.recv(timeout), vec![(303, "hello-from-303".to_owned())]);
  assert!(alpha2.refused.is_empty() && beta_reborn.refused.is_empty());

  // Drive ArteryTransportShutdown in lockstep with real TCP closure events.
  let mut shutdown = ArteryTransportShutdown::new();
  assert!(shutdown.register_inbound_stream(CONTROL_STREAM_ID));
  assert!(shutdown.register_association_stream(303, 0));
  assert!(shutdown.shutdown());
  alpha2.close_write();
  beta_reborn.close_write();
  shutdown.on_flush_finished(true);
  beta_reborn.join_reader();
  shutdown.on_association_stream_completed(303, 0);
  alpha2.join_reader();
  shutdown.on_stream_completed(CONTROL_STREAM_ID);
  assert_eq!(shutdown.phase(), TransportShutdownPhase::ShuttingDownTransport);
  listener_a.close(&rec_a);
  listener_b.close(&rec_b);
  shutdown.on_transport_shutdown_finished();
  assert_eq!(shutdown.phase(), TransportShutdownPhase::Terminated);
  assert_eq!(shutdown.transport_shutdown_count(), 1);
}
