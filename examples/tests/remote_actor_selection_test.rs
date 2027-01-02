// SPDX-License-Identifier: Apache-2.0

//! Integration tests for Protobuf `SelectionEnvelope` transport over Artery TCP, deterministic
//! non-constant `ActorSelectionQueueDistributor` lane routing, and cross-node `Identify` /
//! `ActorIdentity` resolution.

use std::{
  borrow::Cow,
  collections::BTreeSet,
  str,
  sync::{mpsc, Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::address::AddressFromUriString;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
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
  handshake::{ArteryAssociation, AssociationState, HandshakeTransportSettings},
  queue_distribution::{ActorSelectionQueueDistributor, SelectionEnvelope, SelectionPathElement},
};
use fraktor_remote_port::{FrameSinkPort, RemoteSerializerPort};
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const SELECTION_SERIALIZER_ID: u32 = 100;
const INNER_IDENTIFY_ID: i32 = 201;
const INNER_DELIVER_ID: i32 = 202;

#[derive(Debug, Clone, PartialEq, Eq)]
struct WireSelection {
  enclosed: Vec<u8>,
  serializer_id: i32,
  patterns: Vec<SelectionPathElement>,
  raw_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TestWire {
  OutboundSelection(SelectionEnvelope),
  InboundSelection(WireSelection),
  Identity { id: u32, path: String, found: bool },
  Reply { from: String, payload: String },
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> Option<u64> {
  let (mut val, mut shift) = (0_u64, 0_u32);
  while *pos < bytes.len() && shift < 64 {
    let b = bytes[*pos];
    *pos += 1;
    val |= u64::from(b & 0x7f) << shift;
    if b & 0x80 == 0 {
      return Some(val);
    }
    shift += 7;
  }
  None
}

fn read_slice<'a>(bytes: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
  let len = usize::try_from(read_varint(bytes, pos)?).ok()?;
  let end = pos.checked_add(len)?;
  let slice = bytes.get(*pos..end)?;
  *pos = end;
  Some(slice)
}

fn decode_element(bytes: &[u8]) -> Option<SelectionPathElement> {
  let (mut kind, mut matcher, mut pos) = (None, None, 0_usize);
  while pos < bytes.len() {
    let tag = read_varint(bytes, &mut pos)?;
    match (tag >> 3, tag & 0x7) {
      | (1, 0) => kind = Some(read_varint(bytes, &mut pos)? as i32),
      | (2, 2) => matcher = Some(str::from_utf8(read_slice(bytes, &mut pos)?).ok()?.to_owned()),
      | _ => return None,
    }
  }
  match kind? {
    | 0 => Some(SelectionPathElement::Parent),
    | 1 => Some(SelectionPathElement::ChildName(matcher?)),
    | 2 => Some(SelectionPathElement::ChildPattern(matcher?)),
    | _ => None,
  }
}

fn decode_selection(bytes: &[u8]) -> Option<WireSelection> {
  let (mut enclosed, mut serializer_id, mut patterns, mut pos) = (Vec::new(), None, Vec::new(), 0_usize);
  while pos < bytes.len() {
    let tag = read_varint(bytes, &mut pos)?;
    match (tag >> 3, tag & 0x7) {
      | (1, 2) => enclosed = read_slice(bytes, &mut pos)?.to_vec(),
      | (2, 0) => serializer_id = Some(read_varint(bytes, &mut pos)? as i64 as i32),
      | (3, 2) => patterns.push(decode_element(read_slice(bytes, &mut pos)?)?),
      | _ => return None,
    }
  }
  Some(WireSelection { enclosed, serializer_id: serializer_id?, patterns, raw_bytes: bytes.to_vec() })
}

#[derive(Clone, Copy)]
struct TestSelectionSerializer;

impl TestSelectionSerializer {
  fn read(serializer: u32, manifest: &str, bytes: &[u8]) -> Option<TestWire> {
    if serializer != SELECTION_SERIALIZER_ID {
      return None;
    }
    match manifest {
      | "selection-envelope" => decode_selection(bytes).map(TestWire::InboundSelection),
      | "actor-identity" => {
        let mut parts = str::from_utf8(bytes).ok()?.splitn(3, '|');
        Some(TestWire::Identity {
          id: parts.next()?.parse().ok()?,
          path: parts.next()?.to_owned(),
          found: parts.next()?.parse().ok()?,
        })
      },
      | "selection-reply" => {
        let mut parts = str::from_utf8(bytes).ok()?.splitn(2, '|');
        Some(TestWire::Reply { from: parts.next()?.to_owned(), payload: parts.next()?.to_owned() })
      },
      | _ => None,
    }
  }
}

impl RemoteSerializerPort<TestWire> for TestSelectionSerializer {
  type Error = ();

  fn identifier(&self, _message: &TestWire) -> Result<u32, Self::Error> {
    Ok(SELECTION_SERIALIZER_ID)
  }

  fn manifest<'a>(&'a self, message: &'a TestWire) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(match message {
      | TestWire::OutboundSelection(_) | TestWire::InboundSelection(_) => "selection-envelope",
      | TestWire::Identity { .. } => "actor-identity",
      | TestWire::Reply { .. } => "selection-reply",
    }))
  }

  fn serialize(&self, message: &TestWire, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    match message {
      | TestWire::OutboundSelection(env) => write(&env.encode_protobuf()),
      | TestWire::InboundSelection(wire) => write(&wire.raw_bytes),
      | TestWire::Identity { id, path, found } => write(format!("{id}|{path}|{found}").as_bytes()),
      | TestWire::Reply { from, payload } => write(format!("{from}|{payload}").as_bytes()),
    }
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<TestWire, ()> {
    Self::read(serializer, manifest, bytes).ok_or(())
  }
}

struct TestSink(mpsc::Sender<(u8, Vec<u8>)>);

impl FrameSinkPort for TestSink {
  fn on_frame(&mut self, sid: u8, frame: &[u8]) {
    if self.0.send((sid, frame.to_vec())).is_err() {
      // Receiver closed during teardown.
    }
  }
}

struct EchoGreeter;

impl Actor for EchoGreeter {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<String>() {
      ctx.sender().tell(format!("echo:{text}"), ctx.self_ref());
    }
    Ok(())
  }
}

type FrameReceiver = mpsc::Receiver<(u8, Vec<u8>)>;
type ReaderJoin = thread::JoinHandle<Result<usize, TcpTransportError>>;
type SelectionAssoc = ArteryAssociation<
  OutboundEnvelope<TestWire>,
  ControlConnection<TestWire, StdTcpConnection, TestSelectionSerializer>,
  FakeTimer,
  StdRemoteClock,
>;

struct SelectionPeer {
  assoc: SelectionAssoc,
  sampling: InboundSampling<FakeTimer, StdRemoteClock>,
  inbound: InboundConnection<TestWire, TestSelectionSerializer>,
  rx: FrameReceiver,
  reader: Option<ReaderJoin>,
  magic: [u8; 4],
  header_sent: bool,
}

impl SelectionPeer {
  fn new(
    local_uri: &str,
    local_uid: u64,
    remote_uri: &str,
    conns: (StdTcpConnection, StdTcpConnection),
    timeout: Duration,
  ) -> Self {
    let (out_conn, in_conn) = conns;
    in_conn.set_read_timeout(Some(timeout)).expect("set read timeout");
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
      AssociationState::new(),
      ControlConnection::new(out_conn, TestSelectionSerializer, magic, local_uid),
      FakeTimer::new(FakeClock::new(0)),
      StdRemoteBundle::clock(),
    );
    Self {
      assoc,
      sampling: InboundSampling::new(FakeTimer::new(FakeClock::new(0)), StdRemoteBundle::clock()),
      inbound: InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), TestSelectionSerializer),
      rx,
      reader: Some(reader),
      magic: magic.bytes(),
      header_sent: false,
    }
  }

  fn send(&mut self, msg: TestWire) {
    self.assoc.offer(OutboundEnvelope::new(msg)).expect("offer wire message");
    self.assoc.pull();
    self.assoc.push_next();
  }

  fn recv(&mut self, timeout: Duration) -> Vec<(u64, TestWire)> {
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
        | InboundEvent::Delivered { envelope: env, message: m } => out.push((env.header().origin_uid, m)),
        | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
        | InboundEvent::Dropped(e) => panic!("dropped envelope: {e:?}"),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("inbound receive");
    out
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

fn elements_for(names: &[&str]) -> Vec<SelectionPathElement> {
  names.iter().map(|name| SelectionPathElement::ChildName((*name).to_owned())).collect()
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

fn resolve_on_server(system: &mut ActorSystem, id: u32, path: &str) -> Option<String> {
  let results: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
  let probe = system.function_ref(&format!("probe-{id}"), {
    let results = Arc::clone(&results);
    move |_, msg| {
      if let Some(identity) = msg.downcast_ref::<ActorIdentity>() {
        results.lock().expect("lock").push(identity.actor_ref().map(|r| r.path().to_string_without_address()));
      }
    }
  });
  system.actor_selection_from_string(path).tell(Identify::new(id), probe);
  system.run_until_idle();
  let resolved = results.lock().expect("lock").pop().flatten();
  resolved
}

fn deliver_on_server(system: &mut ActorSystem, path: &str, payload: String) -> String {
  let reply_box: Arc<Mutex<Vec<String>>> = Arc::default();
  let reply_probe = system.function_ref("reply-probe", {
    let reply_box = Arc::clone(&reply_box);
    move |_, msg| {
      if let Some(text) = msg.downcast_ref::<String>() {
        reply_box.lock().expect("lock").push(text.clone());
      }
    }
  });
  system.actor_selection_from_string(path).tell(payload, reply_probe);
  system.run_until_idle();
  let reply = reply_box.lock().expect("lock").pop().expect("greeter reply");
  reply
}

#[test]
fn selection_envelope_round_trip_and_lane_routing_are_deterministic() {
  let outbound_lanes = 4;
  let inbound_lanes = 4;
  let candidate_paths: [&[&str]; 8] = [
    &["user", "greeter"],
    &["user", "worker-alpha"],
    &["user", "worker-beta"],
    &["user", "worker-gamma"],
    &["user", "router", "shard-0"],
    &["user", "router", "shard-1"],
    &["user", "router", "shard-2"],
    &["user", "router", "shard-3"],
  ];

  let mut observed_outbound = BTreeSet::new();
  let mut observed_inbound = BTreeSet::new();

  for path in candidate_paths {
    let elements = elements_for(path);
    let envelope = SelectionEnvelope::from_elements(elements.clone());
    let bytes = envelope.encode_protobuf();

    let hash_from_env = ActorSelectionQueueDistributor::path_hash_from_envelope(&envelope);
    let hash_from_bytes = ActorSelectionQueueDistributor::path_hash_from_bytes(&bytes);
    assert_eq!(hash_from_bytes, Some(hash_from_env));

    let lane_first = ActorSelectionQueueDistributor::outbound_queue_index(&elements, outbound_lanes);
    let lane_second = ActorSelectionQueueDistributor::outbound_queue_index(&elements, outbound_lanes);
    assert_eq!(lane_first, lane_second, "same target path must stay on one outbound lane");

    let expected_lane =
      ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX + ((hash_from_env & i32::MAX) as usize % outbound_lanes);
    assert_eq!(lane_first, expected_lane, "outbound lane must match hash-based distribution");
    assert!((ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX
      ..ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX + outbound_lanes)
      .contains(&lane_first));
    observed_outbound.insert(lane_first);

    let in_lane = ActorSelectionQueueDistributor::inbound_lane(hash_from_env, 101, inbound_lanes);
    assert!((0..inbound_lanes).contains(&in_lane));
    observed_inbound.insert(in_lane);
  }

  assert!(
    observed_outbound.len() >= 2,
    "distinct paths must distribute across multiple outbound lanes, got {observed_outbound:?}"
  );
  assert!(
    observed_outbound.iter().any(|&lane| lane > ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX),
    "outbound lane distribution must not collapse to ORDINARY_QUEUE_INDEX, got {observed_outbound:?}"
  );
  assert!(
    observed_inbound.len() >= 2,
    "distinct paths must distribute across multiple inbound lanes, got {observed_inbound:?}"
  );
}

#[test]
fn selection_envelope_resolves_and_delivers_between_two_artery_tcp_nodes() {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let cfg = StdRemoteBundle::bind_config("127.0.0.1", 0, &ArterySettings::default()).expect("bind config");
  let (rec_c, rec_s) = (RecordingFlightRecorder::new(), RecordingFlightRecorder::new());
  let listener_c = StdRemoteBundle::bind(&cfg, &rec_c).expect("bind client");
  let listener_s = StdRemoteBundle::bind(&cfg, &rec_s).expect("bind server");
  let uri_c = format!("fraktor://client@{}:{}", listener_c.canonical_host(), listener_c.canonical_port());
  let uri_s = format!("fraktor://server@{}:{}", listener_s.canonical_host(), listener_s.canonical_port());

  let (out_c, in_c, out_s, in_s) = connect_pair(&listener_c, &listener_s, &cfg);
  let mut client = SelectionPeer::new(&uri_c, 101, &uri_s, (out_c, in_c), timeout);
  let mut server = SelectionPeer::new(&uri_s, 202, &uri_c, (out_s, in_s), timeout);

  client.assoc.pull();
  assert!(server.recv(timeout).is_empty());
  assert!(client.recv(timeout).is_empty());
  server.assoc.pull();
  assert!(client.recv(timeout).is_empty());
  assert!(server.recv(timeout).is_empty());

  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(ClockSetup::new(Arc::new(SystemClock::new())));
  let mut server_sys = ActorSystem::with_setup("remote-selection-server", Arc::new(ChannelBoundary::new()), setup);
  server_sys.attach_wait_driver();
  let _greeter = server_sys.actor_of_named(Props::new(|| EchoGreeter), "greeter").expect("spawn greeter");
  server_sys.run_until_idle();

  for (id, segments, expect_found) in
    [(1_u32, &["user", "greeter"][..], true), (2_u32, &["user", "missing"][..], false)]
  {
    let env = SelectionEnvelope::new(id.to_string().into_bytes(), INNER_IDENTIFY_ID, elements_for(segments));
    let expected_hash = ActorSelectionQueueDistributor::path_hash_from_envelope(&env);
    client.send(TestWire::OutboundSelection(env));

    let received = server.recv(timeout);
    assert_eq!(received.len(), 1);
    let (origin_uid, TestWire::InboundSelection(wire)) = &received[0] else {
      panic!("expected InboundSelection over TCP");
    };
    assert_eq!(*origin_uid, 101);
    assert_eq!(wire.serializer_id, INNER_IDENTIFY_ID);
    assert_eq!(ActorSelectionQueueDistributor::path_hash_from_bytes(&wire.raw_bytes), Some(expected_hash));

    let path: String = wire.patterns.iter().map(|p| format!("/{}", p.matcher().expect("matcher"))).collect();
    let found = resolve_on_server(&mut server_sys, id, &path);
    server.send(TestWire::Identity { id, path: found.clone().unwrap_or(path), found: found.is_some() });

    assert_eq!(
      client.recv(timeout),
      vec![(202, TestWire::Identity { id, path: format!("/{}", segments.join("/")), found: expect_found })]
    );
  }

  let deliver = SelectionEnvelope::new(b"hello-tcp".to_vec(), INNER_DELIVER_ID, elements_for(&["user", "greeter"]));
  client.send(TestWire::OutboundSelection(deliver));
  let delivered = server.recv(timeout);
  let (_, TestWire::InboundSelection(wire)) = &delivered[0] else {
    panic!("expected delivery SelectionEnvelope");
  };
  let target: String = wire.patterns.iter().map(|p| format!("/{}", p.matcher().expect("matcher"))).collect();
  let reply_text =
    deliver_on_server(&mut server_sys, &target, str::from_utf8(&wire.enclosed).expect("utf8").to_owned());
  server.send(TestWire::Reply { from: target, payload: reply_text });
  assert_eq!(
    client.recv(timeout),
    vec![(202, TestWire::Reply { from: "/user/greeter".to_owned(), payload: "echo:hello-tcp".to_owned() })]
  );

  client.close_write();
  server.close_write();
  client.join_reader();
  server.join_reader();
  listener_c.close(&rec_c);
  listener_s.close(&rec_s);
  let terminated = server_sys.terminate();
  server_sys.run_until_idle();
  terminated.await_result(timeout);
}
