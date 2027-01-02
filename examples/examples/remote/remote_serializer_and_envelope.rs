// SPDX-License-Identifier: Apache-2.0

//! Custom remote serialization registry and Artery envelope round-trip across two nodes.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Implementing `RemoteSerializerPort` with multiple serializer IDs and manifests (JSON + compact
//!   binary)
//! - Carrying custom-serialized envelopes through `ControlConnection` and `InboundConnection`
//! - Inspecting `InboundEnvelope::header()` (serializer ID, manifest, origin UID, payload bytes)
//! - Handling serialization failures gracefully (`OutboundConnection::dropped_messages`) without
//!   tearing down the stream
//! - Round-tripping framed Artery envelopes over an ephemeral loopback TCP socket (`127.0.0.1:0`)
//!   via `StdRemoteBundle`
//! - Using the default `fraktor://` URI scheme (override to `pekko://` for Apache Pekko v2.0.0
//!   interoperability via `BootstrapSetup::new().with_protocol(ActorProtocol::Pekko)` and
//!   `ArterySettings::default().with_protocol(ActorProtocol::Pekko)`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example remote_serializer_and_envelope`

use std::{
  borrow::Cow,
  cell::RefCell,
  env,
  io::{self, Write},
  rc::Rc,
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::address::AddressFromUriString;
use fraktor_examples::run_example;
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_adaptor_std::{tcp::TcpTransportError, RecordingFlightRecorder};
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  compression::InboundSampling,
  connection::{ControlConnection, InboundConnection, InboundEvent, OwnControlLane},
  control::{ControlCodec, UniqueAddress},
  envelope::{EnvelopeDecoder, EnvelopeError, HeaderRef, OutboundEnvelope},
  handshake::{ArteryAssociation, AssociationState, HandshakeTransportSettings},
};
use fraktor_remote_port::{FrameSinkPort, RemoteSerializerPort, RemoteTransportPort};
use fraktor_remote_testkit::{FakeClock, FakeTimer, FakeTransport};
use serde::{Deserialize, Serialize};

const JSON_SERIALIZER_ID: u32 = 101;
const BINARY_SERIALIZER_ID: u32 = 102;
const ORDER_MANIFEST: &str = "domain.OrderPlaced.v1";
const TELEMETRY_MANIFEST: &str = "domain.TelemetrySample.v1";
const REJECTED_MANIFEST: &str = "domain.Rejected.v1";

#[derive(Debug, Clone, PartialEq, Eq)]
enum DomainMessage {
  OrderPlaced { order_id: u64, sku: String, qty: u32 },
  TelemetrySample { sensor_id: u16, value_tenths: i32 },
  Rejected { reason: String },
}

#[derive(Serialize, Deserialize)]
struct OrderPayload {
  order_id: u64,
  sku: String,
  qty: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DomainSerializerRegistry;

impl DomainSerializerRegistry {
  fn read(serializer: u32, manifest: &str, bytes: &[u8]) -> Option<DomainMessage> {
    match (serializer, manifest) {
      | (JSON_SERIALIZER_ID, ORDER_MANIFEST) => {
        let payload: OrderPayload = serde_json::from_slice(bytes).ok()?;
        Some(DomainMessage::OrderPlaced { order_id: payload.order_id, sku: payload.sku, qty: payload.qty })
      },
      | (BINARY_SERIALIZER_ID, TELEMETRY_MANIFEST) if bytes.len() == 6 => {
        let sensor_id = u16::from_be_bytes([bytes[0], bytes[1]]);
        let value_tenths = i32::from_be_bytes([bytes[2], bytes[3], bytes[4], bytes[5]]);
        Some(DomainMessage::TelemetrySample { sensor_id, value_tenths })
      },
      | _ => None,
    }
  }
}

impl RemoteSerializerPort<DomainMessage> for DomainSerializerRegistry {
  type Error = &'static str;

  fn identifier(&self, message: &DomainMessage) -> Result<u32, Self::Error> {
    Ok(match message {
      | DomainMessage::OrderPlaced { .. } => JSON_SERIALIZER_ID,
      | DomainMessage::TelemetrySample { .. } => BINARY_SERIALIZER_ID,
      | DomainMessage::Rejected { .. } => JSON_SERIALIZER_ID,
    })
  }

  fn manifest<'a>(&'a self, message: &'a DomainMessage) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(match message {
      | DomainMessage::OrderPlaced { .. } => ORDER_MANIFEST,
      | DomainMessage::TelemetrySample { .. } => TELEMETRY_MANIFEST,
      | DomainMessage::Rejected { .. } => REJECTED_MANIFEST,
    }))
  }

  fn serialize(&self, message: &DomainMessage, write: &mut dyn FnMut(&[u8])) -> Result<(), Self::Error> {
    match message {
      | DomainMessage::OrderPlaced { order_id, sku, qty } => {
        let payload = OrderPayload { order_id: *order_id, sku: sku.clone(), qty: *qty };
        let bytes = serde_json::to_vec(&payload).map_err(|_| "json encode failed")?;
        write(&bytes);
        Ok(())
      },
      | DomainMessage::TelemetrySample { sensor_id, value_tenths } => {
        let mut buf = [0u8; 6];
        buf[0..2].copy_from_slice(&sensor_id.to_be_bytes());
        buf[2..6].copy_from_slice(&value_tenths.to_be_bytes());
        write(&buf);
        Ok(())
      },
      | DomainMessage::Rejected { .. } => Err("message rejected by serializer policy"),
    }
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<DomainMessage, &'static str> {
    Self::read(serializer, manifest, bytes).ok_or("unreadable")
  }
}

#[derive(Clone)]
struct SharedTransport(Rc<RefCell<FakeTransport>>);

impl SharedTransport {
  fn new() -> Self {
    Self(Rc::new(RefCell::new(FakeTransport::new())))
  }

  fn drain(&self) -> Vec<u8> {
    self.0.borrow_mut().take_written_bytes()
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

struct RecordedEnvelope {
  serializer_id: u32,
  manifest: String,
  origin_uid: u64,
  payload_len: usize,
  message: DomainMessage,
}

type OutboundLane = ControlConnection<DomainMessage, SharedTransport, DomainSerializerRegistry>;

struct EnvelopeNode {
  association: ArteryAssociation<OutboundEnvelope<DomainMessage>, OutboundLane, FakeTimer, FakeClock>,
  sampling: InboundSampling<FakeTimer, FakeClock>,
  transport: SharedTransport,
  inbound: InboundConnection<DomainMessage, DomainSerializerRegistry>,
  received: Vec<RecordedEnvelope>,
  dropped_inbound: Vec<EnvelopeError>,
}

impl EnvelopeNode {
  fn new(local_uri: &str, local_uid: u64, remote_uri: &str, clock: FakeClock) -> io::Result<Self> {
    let local = UniqueAddress::new(AddressFromUriString::apply(local_uri), local_uid);
    let remote = AddressFromUriString::apply(remote_uri);
    let artery = ArterySettings::from_tcp_magic_strings(&["PEKK"]).map_err(io::Error::other)?;
    let transport = SharedTransport::new();
    let outbound =
      OutboundLane::new(transport.clone(), DomainSerializerRegistry, artery.advanced().tcp_magic(), local.uid());
    let sampling = InboundSampling::new(FakeTimer::new(clock.clone()), clock.clone());
    let association = ArteryAssociation::new(
      local,
      remote,
      HandshakeTransportSettings::DEFAULT.control_lane(),
      AssociationState::new(),
      outbound,
      FakeTimer::new(clock.clone()),
      clock,
    );
    let inbound =
      InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), DomainSerializerRegistry);
    Ok(Self { association, sampling, transport, inbound, received: Vec::new(), dropped_inbound: Vec::new() })
  }

  fn send(&mut self, message: DomainMessage) -> io::Result<()> {
    self
      .association
      .offer(OutboundEnvelope::new(message))
      .map_err(|_| io::Error::other("outbound lane already holds an offered message"))?;
    self.association.pull();
    self.association.push_next();
    Ok(())
  }

  fn receive(&mut self, bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty() {
      return Ok(());
    }
    let received = &mut self.received;
    let dropped = &mut self.dropped_inbound;
    self
      .inbound
      .receive(bytes, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { envelope, message } => {
          let manifest = match &envelope.header().manifest {
            | HeaderRef::Literal(text) => text.to_string(),
            | HeaderRef::Compressed(idx) => format!("compressed:{idx}"),
          };
          received.push(RecordedEnvelope {
            serializer_id: envelope.header().serializer,
            manifest,
            origin_uid: envelope.header().origin_uid,
            payload_len: envelope.payload().len(),
            message,
          });
        },
        | InboundEvent::Refused { origin, .. } => eprintln!("a message was refused: {origin:?}"),
        | InboundEvent::Dropped(err) => dropped.push(err),
        | InboundEvent::System { .. } => eprintln!("received a system message"),
        | InboundEvent::ThisActorSystemQuarantined(event) => eprintln!("this system was quarantined: {event:?}"),
      })
      .map_err(|err| io::Error::other(format!("inbound framing error: {err:?}")))
  }
}

fn pump(left: &mut EnvelopeNode, right: &mut EnvelopeNode) -> io::Result<()> {
  loop {
    let to_right = left.transport.drain();
    let to_left = right.transport.drain();
    if to_right.is_empty() && to_left.is_empty() {
      return Ok(());
    }
    right.receive(&to_right)?;
    left.receive(&to_left)?;
  }
}

#[derive(Default)]
struct CollectSink(Vec<(u8, Vec<u8>)>);

impl FrameSinkPort for CollectSink {
  fn on_frame(&mut self, stream_id: u8, frame: &[u8]) {
    self.0.push((stream_id, frame.to_vec()));
  }
}

fn dilated(base: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|raw| raw.parse::<f64>().ok())
    .filter(|value| value.is_finite() && *value >= 1.0)
    .unwrap_or(1.0);
  Duration::try_from_secs_f64(base.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

fn loopback_envelope_round_trip(
  origin_uid: u64,
  message: &DomainMessage,
) -> io::Result<(u8, u32, String, DomainMessage)> {
  let registry = DomainSerializerRegistry;
  let mut payload = Vec::new();
  registry
    .serialize(message, &mut |chunk| payload.extend_from_slice(chunk))
    .map_err(|err| io::Error::other(format!("serialize failed: {err}")))?;
  let failed = |err| io::Error::other(format!("no serializer for the message: {err}"));
  let identifier = registry.identifier(message).map_err(failed)?;
  let manifest = registry.manifest(message).map_err(failed)?;
  let frame = ControlCodec::frame(identifier, &manifest, origin_uid, &payload)
    .map_err(|err| io::Error::other(format!("frame encode failed: {err:?}")))?;

  let settings = ArterySettings::from_tcp_magic_strings(&["PEKK"]).map_err(io::Error::other)?;
  let bind_cfg = StdRemoteBundle::bind_config("127.0.0.1", 0, &settings).map_err(io::Error::other)?;
  let recorder = RecordingFlightRecorder::new();
  let listener = StdRemoteBundle::bind(&bind_cfg, &recorder).map_err(|err| io::Error::other(format!("bind: {err}")))?;
  let listen_addr = listener.local_addr();

  let magic = settings.advanced().tcp_magic().bytes();
  let header = [magic[0], magic[1], magic[2], magic[3], 2];
  let wire_bytes = [header.as_slice(), frame.as_slice()].concat();
  // Establish the loopback TCP connection before calling accept() so a connect error fails
  // immediately instead of leaving listener.accept() blocked forever.
  let mut conn = match StdRemoteBundle::connect(listen_addr, &bind_cfg) {
    | Ok(conn) => conn,
    | Err(err) => {
      listener.close(&recorder);
      return Err(io::Error::other(format!("connect: {err}")));
    },
  };
  let sender = thread::spawn(move || -> Result<(), TcpTransportError> {
    conn.write(&wire_bytes);
    match conn.shutdown_write() {
      | Ok(()) | Err(TcpTransportError::Closed) => {},
      | Err(err) => return Err(err),
    }
    conn.close();
    Ok(())
  });

  let mut server = listener.accept().map_err(|err| io::Error::other(format!("accept: {err}")))?;
  server
    .set_read_timeout(Some(dilated(Duration::from_secs(5))))
    .map_err(|err| io::Error::other(format!("set_read_timeout: {err}")))?;
  let mut sink = CollectSink::default();
  let mut decoder = StdRemoteBundle::frame_decoder(server.config());
  let count = server
    .read_frames_into(&mut decoder, &mut sink)
    .map_err(|err| io::Error::other(format!("read_frames_into: {err}")))?;
  server.close();
  listener.close(&recorder);
  sender
    .join()
    .map_err(|_| io::Error::other("sender thread panicked"))?
    .map_err(|err| io::Error::other(format!("sender error: {err}")))?;

  if count != 1 || sink.0.len() != 1 {
    return Err(io::Error::other(format!("expected 1 loopback frame, got {count}")));
  }
  let (stream_id, body) = sink.0.remove(0);
  let mut decoder = EnvelopeDecoder::new();
  decoder.acquire(body).map_err(|err| io::Error::other(format!("acquire: {err:?}")))?;
  let envelope = decoder.decode().map_err(|err| io::Error::other(format!("decode: {err:?}")))?;
  let manifest = match &envelope.header().manifest {
    | HeaderRef::Literal(text) => text.to_string(),
    | HeaderRef::Compressed(idx) => format!("compressed:{idx}"),
  };
  let decoded = registry
    .deserialize(envelope.header().serializer, &manifest, envelope.payload())
    .map_err(|_| io::Error::other("loopback deserialize failed"))?;
  let serializer_id = envelope.header().serializer;
  decoder.finish_delivery();
  Ok((stream_id, serializer_id, manifest, decoded))
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let clock = FakeClock::new(0);
  let mut alpha =
    EnvelopeNode::new("fraktor://shop@127.0.0.1:2561", 4101, "fraktor://shop@127.0.0.1:2562", clock.clone())?;
  let mut beta = EnvelopeNode::new("fraktor://shop@127.0.0.1:2562", 4202, "fraktor://shop@127.0.0.1:2561", clock)?;

  alpha.association.pull();
  pump(&mut alpha, &mut beta)?;

  let order = DomainMessage::OrderPlaced { order_id: 9001, sku: "widget-42".to_owned(), qty: 3 };
  let telemetry = DomainMessage::TelemetrySample { sensor_id: 7, value_tenths: 215 };
  let rejected = DomainMessage::Rejected { reason: "disallowed".to_owned() };

  alpha.send(order.clone())?;
  alpha.send(rejected)?;
  alpha.send(telemetry)?;
  pump(&mut alpha, &mut beta)?;

  for record in &beta.received {
    writeln!(
      out,
      "delivered: origin_uid={} serializer={} manifest={} payload_bytes={} message={:?}",
      record.origin_uid, record.serializer_id, record.manifest, record.payload_len, record.message
    )?;
  }
  writeln!(
    out,
    "outbound_dropped={} inbound_dropped={}",
    alpha.association.outlet().connection().dropped_messages(),
    beta.dropped_inbound.len()
  )?;

  let (stream_id, serializer_id, manifest, decoded) = loopback_envelope_round_trip(4101, &order)?;
  writeln!(
    out,
    "loopback_tcp: stream_id={} serializer={} manifest={} round_trip_ok={}",
    stream_id,
    serializer_id,
    manifest,
    decoded == order
  )?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
