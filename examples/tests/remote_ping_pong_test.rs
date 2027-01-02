// SPDX-License-Identifier: Apache-2.0

//! Integration tests for two-node Artery TCP ping-pong on ephemeral `127.0.0.1:0` ports.

use std::borrow::Cow;
use std::{sync::mpsc, thread, time::Duration};

use fraktor_actor_kernel::kernel::actor::address::AddressFromUriString;
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_adaptor_std::{
  tcp::{StdTcpConnection, TcpTransportError},
  RecordingFlightRecorder,
};
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  compression::InboundSampling,
  connection::{ControlConnection, InboundConnection, InboundEvent, OwnControlLane},
  control::UniqueAddress,
  envelope::OutboundEnvelope,
  handshake::{ArteryAssociation, AssociationState, HandshakeTransportSettings},
};
use fraktor_remote_port::{FrameSinkPort, RemoteSerializerPort};
use fraktor_remote_testkit::{FakeClock, FakeTimer};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

#[derive(Clone, Copy)]
struct PingSerializer;

impl RemoteSerializerPort<String> for PingSerializer {
  type Error = ();

  fn identifier(&self, _message: &String) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _message: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("ping"))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<String, ()> {
    (serializer == 99 && manifest == "ping").then(|| String::from_utf8(bytes.to_vec()).ok()).flatten().ok_or(())
  }
}

struct TestSink(mpsc::Sender<(u8, Vec<u8>)>);

impl FrameSinkPort for TestSink {
  fn on_frame(&mut self, sid: u8, frame: &[u8]) {
    if self.0.send((sid, frame.to_vec())).is_err() {
      // Receiver closed.
    }
  }
}

type FrameReceiver = mpsc::Receiver<(u8, Vec<u8>)>;
type ReaderJoin = thread::JoinHandle<Result<usize, TcpTransportError>>;

fn spawn_reader(conn: StdTcpConnection, timeout: Duration) -> (FrameReceiver, ReaderJoin) {
  conn.set_read_timeout(Some(timeout)).expect("set read timeout");
  let (tx, rx) = mpsc::channel();
  let handle = thread::spawn(move || {
    let mut c = conn;
    let mut sink = TestSink(tx);
    let mut decoder = StdRemoteBundle::frame_decoder(c.config());
    c.read_frames_into(&mut decoder, &mut sink)
  });
  (rx, handle)
}

fn frame_wire(magic: [u8; 4], sid: u8, body: &[u8], header_sent: &mut bool) -> Vec<u8> {
  assert!((1..=3).contains(&sid), "valid stream id");
  let mut wire = Vec::with_capacity(body.len() + 9);
  if !*header_sent {
    wire.extend_from_slice(&[magic[0], magic[1], magic[2], magic[3], sid]);
    *header_sent = true;
  }
  wire.extend_from_slice(&u32::try_from(body.len()).expect("frame fits u32").to_le_bytes());
  wire.extend_from_slice(body);
  wire
}

#[test]
fn two_nodes_exchange_ping_pong_over_ephemeral_artery_tcp() {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let cfg = StdRemoteBundle::bind_config("127.0.0.1", 0, &ArterySettings::default()).expect("bind config");
  let rec_a = RecordingFlightRecorder::new();
  let rec_b = RecordingFlightRecorder::new();
  let listener_a = StdRemoteBundle::bind(&cfg, &rec_a).expect("bind node-a");
  let listener_b = StdRemoteBundle::bind(&cfg, &rec_b).expect("bind node-b");

  assert_ne!(listener_a.canonical_port(), 0, "ephemeral port must be assigned");
  assert_ne!(listener_b.canonical_port(), 0, "ephemeral port must be assigned");
  assert_ne!(listener_a.canonical_port(), listener_b.canonical_port(), "two listeners must get distinct ports");

  let addr_a_sock = listener_a.local_addr();
  let addr_b_sock = listener_b.local_addr();
  let cfg_a = cfg.clone();
  let cfg_b = cfg;

  let t_a = thread::spawn(move || StdRemoteBundle::connect(addr_b_sock, &cfg_a).expect("connect a->b"));
  let in_b = listener_b.accept().expect("accept on b");
  let out_a = t_a.join().expect("join connect a");

  let t_b = thread::spawn(move || StdRemoteBundle::connect(addr_a_sock, &cfg_b).expect("connect b->a"));
  let in_a = listener_a.accept().expect("accept on a");
  let out_b = t_b.join().expect("join connect b");

  let (rx_a, reader_a) = spawn_reader(in_a, timeout);
  let (rx_b, reader_b) = spawn_reader(in_b, timeout);

  let artery = ArterySettings::from_tcp_magic_strings(&["PEKK"]).expect("valid magics");
  let magic = artery.advanced().tcp_magic();
  let magic_bytes = magic.bytes();
  let addr_a = AddressFromUriString::apply(&format!(
    "fraktor://node-a@{}:{}",
    listener_a.canonical_host(),
    listener_a.canonical_port()
  ));
  let addr_b = AddressFromUriString::apply(&format!(
    "fraktor://node-b@{}:{}",
    listener_b.canonical_host(),
    listener_b.canonical_port()
  ));
  let mut assoc_a = ArteryAssociation::new(
    UniqueAddress::new(addr_a.clone(), 101),
    addr_b.clone(),
    HandshakeTransportSettings::DEFAULT.control_lane(),
    AssociationState::new(),
    ControlConnection::new(out_a, PingSerializer, magic, 101),
    FakeTimer::new(FakeClock::new(0)),
    StdRemoteBundle::clock(),
  );
  let mut assoc_b = ArteryAssociation::new(
    UniqueAddress::new(addr_b, 202),
    addr_a,
    HandshakeTransportSettings::DEFAULT.control_lane(),
    AssociationState::new(),
    ControlConnection::new(out_b, PingSerializer, magic, 202),
    FakeTimer::new(FakeClock::new(0)),
    StdRemoteBundle::clock(),
  );
  let mut inbound_a = InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), PingSerializer);
  let mut inbound_b = InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), PingSerializer);
  let [mut sampling_a, mut sampling_b] =
    [(); 2].map(|()| InboundSampling::new(FakeTimer::new(FakeClock::new(0)), StdRemoteBundle::clock()));
  let (mut hdr_a, mut hdr_b) = (false, false);

  let mut recv_a = |assoc: &mut _| {
    let (sid, body) = rx_a.recv_timeout(timeout).expect("node-a frame");
    let wire = frame_wire(magic_bytes, sid, &body, &mut hdr_a);
    let mut msgs = Vec::new();
    inbound_a
      .receive(&wire, assoc, &mut sampling_a, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { message: m, .. } => msgs.push(m),
        | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
        | InboundEvent::Dropped(e) => panic!("dropped: {e:?}"),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("inbound a");
    msgs
  };
  let mut recv_b = |assoc: &mut _| {
    let (sid, body) = rx_b.recv_timeout(timeout).expect("node-b frame");
    let wire = frame_wire(magic_bytes, sid, &body, &mut hdr_b);
    let mut msgs = Vec::new();
    inbound_b
      .receive(&wire, assoc, &mut sampling_b, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { message: m, .. } => msgs.push(m),
        | InboundEvent::Refused { origin, .. } => panic!("the origin is refused: {origin:?}"),
        | InboundEvent::Dropped(e) => panic!("dropped: {e:?}"),
        | InboundEvent::System { .. } => panic!("no system message was sent"),
        | InboundEvent::ThisActorSystemQuarantined(event) => panic!("nothing quarantined this system: {event:?}"),
      })
      .expect("inbound b");
    msgs
  };

  assoc_a.pull();
  assert!(recv_b(&mut assoc_b).is_empty());
  assert!(recv_a(&mut assoc_a).is_empty());
  assoc_b.pull();
  assert!(recv_a(&mut assoc_a).is_empty());
  assert!(recv_b(&mut assoc_b).is_empty());
  assert!(assoc_a.phase().passes_user_messages());
  assert!(assoc_b.phase().passes_user_messages());

  assoc_a.offer(OutboundEnvelope::new("ping".to_owned())).expect("offer ping");
  assoc_a.pull();
  assoc_a.push_next();
  assert_eq!(recv_b(&mut assoc_b), vec!["ping".to_owned()]);

  assoc_b.offer(OutboundEnvelope::new("pong".to_owned())).expect("offer pong");
  assoc_b.pull();
  assoc_b.push_next();
  assert_eq!(recv_a(&mut assoc_a), vec!["pong".to_owned()]);

  assert!(matches!(
    assoc_a.outlet().connection().transport().shutdown_write(),
    Ok(()) | Err(TcpTransportError::Closed)
  ));
  assert!(matches!(
    assoc_b.outlet().connection().transport().shutdown_write(),
    Ok(()) | Err(TcpTransportError::Closed)
  ));
  assert!(reader_a.join().expect("join reader a").is_ok());
  assert!(reader_b.join().expect("join reader b").is_ok());
  listener_a.close(&rec_a);
  listener_b.close(&rec_b);
}
