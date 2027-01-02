// SPDX-License-Identifier: Apache-2.0

//! Carrying Protobuf `SelectionEnvelope` payloads over Artery TCP (`Identify` / `ActorIdentity`
//! resolution and message delivery) with deterministic `ActorSelectionQueueDistributor` routing.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Encoding remote `ActorSelection` requests as Protobuf `SelectionEnvelope` frames and sending
//!   them over a real `127.0.0.1:0` Artery TCP association
//! - Computing deterministic outbound lanes and inbound path hashes/lanes via
//!   `ActorSelectionQueueDistributor` directly from received TCP `SelectionEnvelope` bytes
//! - Resolving `Identify` / `ActorIdentity` on the receiving `ActorSystem` for existing and missing
//!   paths, then delivering an enclosed message and returning its reply over Artery TCP
//!
//! Run:
//! `cargo run -p fraktor-examples --example remote_actor_selection`

use std::{
  borrow::Cow,
  io::{self, Write},
  net::SocketAddr,
  str,
  sync::{mpsc, Arc, Mutex},
  thread,
  time::{Duration, Instant},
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
use fraktor_examples::run_example;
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
  timer::{RemoteTimerSignal, SchedulerRemoteTimer},
};
use fraktor_remote_port::{FrameSinkPort, RemoteSerializerPort};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const CLIENT_UID: u64 = 101;
const SERVER_UID: u64 = 202;
const LANE_COUNT: usize = 3;
const WIRE_SERIALIZER_ID: u32 = 100;
const INNER_IDENTIFY_SERIALIZER_ID: i32 = 201;
const INNER_DELIVER_SERIALIZER_ID: i32 = 202;
const MANIFEST_SELECTION: &str = "selection-envelope";
const MANIFEST_IDENTITY: &str = "actor-identity";
const MANIFEST_REPLY: &str = "selection-reply";

#[derive(Debug, Clone, PartialEq, Eq)]
struct DecodedSelection {
  enclosed_message: Vec<u8>,
  serializer_id: i32,
  patterns: Vec<SelectionPathElement>,
  raw_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SelectionWire {
  OutboundSelection(SelectionEnvelope),
  InboundSelection(DecodedSelection),
  Identity { correlation_id: u32, path: String, found: bool },
  Reply { from: String, payload: String },
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> Option<u64> {
  let (mut value, mut shift) = (0_u64, 0_u32);
  while *pos < bytes.len() && shift < 64 {
    let byte = bytes[*pos];
    *pos += 1;
    value |= u64::from(byte & 0x7f) << shift;
    if byte & 0x80 == 0 {
      return Some(value);
    }
    shift += 7;
  }
  None
}

fn read_len_delimited<'a>(bytes: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
  let len = usize::try_from(read_varint(bytes, pos)?).ok()?;
  let end = pos.checked_add(len)?;
  let slice = bytes.get(*pos..end)?;
  *pos = end;
  Some(slice)
}

fn decode_selection_element(bytes: &[u8]) -> Option<SelectionPathElement> {
  let (mut pattern_type, mut matcher, mut pos) = (None, None, 0_usize);
  while pos < bytes.len() {
    let tag = read_varint(bytes, &mut pos)?;
    match (tag >> 3, tag & 0x7) {
      | (1, 0) => pattern_type = Some(read_varint(bytes, &mut pos)? as i32),
      | (2, 2) => matcher = Some(str::from_utf8(read_len_delimited(bytes, &mut pos)?).ok()?.to_owned()),
      | _ => return None,
    }
  }
  match pattern_type? {
    | 0 => Some(SelectionPathElement::Parent),
    | 1 => Some(SelectionPathElement::ChildName(matcher?)),
    | 2 => Some(SelectionPathElement::ChildPattern(matcher?)),
    | _ => None,
  }
}

fn decode_selection_envelope(bytes: &[u8]) -> Option<DecodedSelection> {
  let (mut enclosed_message, mut serializer_id, mut patterns, mut pos) = (Vec::new(), None, Vec::new(), 0_usize);
  while pos < bytes.len() {
    let tag = read_varint(bytes, &mut pos)?;
    match (tag >> 3, tag & 0x7) {
      | (1, 2) => enclosed_message = read_len_delimited(bytes, &mut pos)?.to_vec(),
      | (2, 0) => serializer_id = Some(read_varint(bytes, &mut pos)? as i64 as i32),
      | (3, 2) => patterns.push(decode_selection_element(read_len_delimited(bytes, &mut pos)?)?),
      | _ => return None,
    }
  }
  Some(DecodedSelection { enclosed_message, serializer_id: serializer_id?, patterns, raw_bytes: bytes.to_vec() })
}

fn path_to_elements(path: &str) -> Vec<SelectionPathElement> {
  path.split('/').filter(|segment| !segment.is_empty()).map(|s| SelectionPathElement::ChildName(s.to_owned())).collect()
}

fn patterns_to_path(patterns: &[SelectionPathElement]) -> Option<String> {
  let mut out = String::new();
  for element in patterns {
    let matcher = element.matcher()?;
    out.push('/');
    out.push_str(matcher);
  }
  Some(out)
}

#[derive(Clone, Copy)]
struct WireSerializer;

impl WireSerializer {
  fn read(serializer: u32, manifest: &str, bytes: &[u8]) -> Option<SelectionWire> {
    if serializer != WIRE_SERIALIZER_ID {
      return None;
    }
    match manifest {
      | MANIFEST_SELECTION => decode_selection_envelope(bytes).map(SelectionWire::InboundSelection),
      | MANIFEST_IDENTITY => {
        let mut parts = str::from_utf8(bytes).ok()?.splitn(3, '|');
        let correlation_id = parts.next()?.parse().ok()?;
        let path = parts.next()?.to_owned();
        let found = parts.next()?.parse().ok()?;
        Some(SelectionWire::Identity { correlation_id, path, found })
      },
      | MANIFEST_REPLY => {
        let mut parts = str::from_utf8(bytes).ok()?.splitn(2, '|');
        Some(SelectionWire::Reply { from: parts.next()?.to_owned(), payload: parts.next()?.to_owned() })
      },
      | _ => None,
    }
  }
}

impl RemoteSerializerPort<SelectionWire> for WireSerializer {
  type Error = ();

  fn identifier(&self, _message: &SelectionWire) -> Result<u32, Self::Error> {
    Ok(WIRE_SERIALIZER_ID)
  }

  fn manifest<'a>(&'a self, message: &'a SelectionWire) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(match message {
      | SelectionWire::OutboundSelection(_) | SelectionWire::InboundSelection(_) => MANIFEST_SELECTION,
      | SelectionWire::Identity { .. } => MANIFEST_IDENTITY,
      | SelectionWire::Reply { .. } => MANIFEST_REPLY,
    }))
  }

  fn serialize(&self, message: &SelectionWire, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    match message {
      | SelectionWire::OutboundSelection(envelope) => write(&envelope.encode_protobuf()),
      | SelectionWire::InboundSelection(decoded) => write(&decoded.raw_bytes),
      | SelectionWire::Identity { correlation_id, path, found } => {
        write(format!("{correlation_id}|{path}|{found}").as_bytes());
      },
      | SelectionWire::Reply { from, payload } => {
        write(format!("{from}|{payload}").as_bytes());
      },
    }
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<SelectionWire, ()> {
    Self::read(serializer, manifest, bytes).ok_or(())
  }
}

/// The walkthrough shows every frame, so no handshake request may go between its messages.
const NO_INJECTION: Duration = Duration::from_secs(3600);

/// What reaches a node: a frame of its peer, or a timer that the scheduler of its actor system fired.
enum NodeInput {
  Frame(u8, Vec<u8>),
  Timer(RemoteTimerSignal),
}

/// The timers of the association and those of the hit sampling, which all peers of a node share.
fn scheduled_timers(system: &mut ActorSystem, node: mpsc::Sender<NodeInput>) -> [SchedulerRemoteTimer; 2] {
  let owner = system.function_ref("remote-timers", move |_, message| {
    if let Some(signal) = message.downcast_ref::<RemoteTimerSignal>() {
      if node.send(NodeInput::Timer(signal.clone())).is_err() {
        // The node has shut down.
      }
    }
  });
  [owner.clone(), owner]
    .map(|owner| SchedulerRemoteTimer::new(system.scheduler(), system.default_task_executor(), owner))
}

struct FrameForwarder {
  tx: mpsc::Sender<NodeInput>,
}

impl FrameSinkPort for FrameForwarder {
  fn on_frame(&mut self, sid: u8, frame: &[u8]) {
    if self.tx.send(NodeInput::Frame(sid, frame.to_vec())).is_err() {
      // Receiver dropped during shutdown.
    }
  }
}

type Outbound = ControlConnection<SelectionWire, StdTcpConnection, WireSerializer>;
type Assoc = ArteryAssociation<OutboundEnvelope<SelectionWire>, Outbound, SchedulerRemoteTimer, StdRemoteClock>;

struct PeerIdentity<'a> {
  local_uri: &'a str,
  local_uid: u64,
  remote_uri: &'a str,
}

struct BoundEndpoint {
  system: ActorSystem,
  listener: StdTcpListener,
  recorder: RecordingFlightRecorder,
}

struct NodeEndpoint {
  system: ActorSystem,
  association: Assoc,
  sampling: InboundSampling<SchedulerRemoteTimer, StdRemoteClock>,
  inbound: InboundConnection<SelectionWire, WireSerializer>,
  rx: mpsc::Receiver<NodeInput>,
  reader: Option<thread::JoinHandle<Result<usize, TcpTransportError>>>,
  listener: Option<StdTcpListener>,
  recorder: RecordingFlightRecorder,
  magic_bytes: [u8; 4],
  header_emitted: bool,
}

impl NodeEndpoint {
  fn bind(name: &str, config: &TcpBindConfig) -> io::Result<BoundEndpoint> {
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .with_setup(ClockSetup::new(Arc::new(SystemClock::new())));
    let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    system.attach_wait_driver();
    let recorder = RecordingFlightRecorder::new();
    let listener = StdRemoteBundle::bind(config, &recorder)
      .map_err(|err| io::Error::other(format!("bind {name} failed: {err:?}")))?;
    Ok(BoundEndpoint { system, listener, recorder })
  }

  fn build(
    mut bound: BoundEndpoint,
    peer: PeerIdentity<'_>,
    conns: (StdTcpConnection, StdTcpConnection),
    read_timeout: Duration,
  ) -> io::Result<Self> {
    let (outbound_conn, inbound_conn) = conns;
    inbound_conn
      .set_read_timeout(Some(read_timeout))
      .map_err(|err| io::Error::other(format!("set_read_timeout failed: {err:?}")))?;
    let (tx, rx) = mpsc::channel();
    let [timers, sampling_timers] = scheduled_timers(&mut bound.system, tx.clone());
    let reader = thread::spawn(move || {
      let mut conn = inbound_conn;
      let mut sink = FrameForwarder { tx };
      let mut decoder = StdRemoteBundle::frame_decoder(conn.config());
      conn.read_frames_into(&mut decoder, &mut sink)
    });
    let artery = ArterySettings::default();
    let local = UniqueAddress::new(AddressFromUriString::apply(peer.local_uri), peer.local_uid);
    let remote = AddressFromUriString::apply(peer.remote_uri);
    let outbound = ControlConnection::new(outbound_conn, WireSerializer, artery.advanced().tcp_magic(), local.uid());
    let association = ArteryAssociation::new(
      local,
      remote,
      HandshakeTransportSettings { inject_handshake_interval: NO_INJECTION, ..HandshakeTransportSettings::DEFAULT }
        .control_lane(),
      AssociationState::new(),
      outbound,
      timers,
      StdRemoteBundle::clock(),
    );
    let inbound = InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), WireSerializer);
    Ok(Self {
      system: bound.system,
      association,
      sampling: InboundSampling::new(sampling_timers, StdRemoteBundle::clock()),
      inbound,
      rx,
      reader: Some(reader),
      listener: Some(bound.listener),
      recorder: bound.recorder,
      magic_bytes: artery.advanced().tcp_magic().bytes(),
      header_emitted: false,
    })
  }

  /// The next frame of the peer. The timers that fire while the node waits run first.
  fn next_frame(&mut self, timeout: Duration) -> io::Result<(u8, Vec<u8>)> {
    let limit = Instant::now() + timeout;
    loop {
      match self.rx.recv_timeout(limit.saturating_duration_since(Instant::now())) {
        | Ok(NodeInput::Frame(sid, body)) => return Ok((sid, body)),
        | Ok(NodeInput::Timer(signal)) => self
          .association
          .receive_timer(&signal)
          .and_then(|()| self.sampling.receive_timer(&signal))
          .map_err(|err| io::Error::other(format!("the scheduler refused a timer: {err:?}")))?,
        | Err(err) => return Err(io::Error::other(format!("frame receive timed out: {err}"))),
      }
    }
  }

  fn recv_frame(&mut self, timeout: Duration) -> io::Result<Vec<(u64, SelectionWire)>> {
    let (sid, body) = self.next_frame(timeout)?;
    if !(1..=3).contains(&sid) {
      return Err(io::Error::other(format!("unexpected stream id: {sid}")));
    }
    let mut wire = Vec::with_capacity(body.len() + 9);
    if !self.header_emitted {
      let m = self.magic_bytes;
      wire.extend_from_slice(&[m[0], m[1], m[2], m[3], sid]);
      self.header_emitted = true;
    }
    let len = u32::try_from(body.len()).map_err(|err| io::Error::other(format!("frame too large: {err}")))?;
    wire.extend_from_slice(&len.to_le_bytes());
    wire.extend_from_slice(&body);

    let mut delivered = Vec::new();
    let mut dropped = Vec::new();
    self
      .inbound
      .receive(&wire, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { envelope, message: msg } => delivered.push((envelope.header().origin_uid, msg)),
        | InboundEvent::Refused { origin, .. } => eprintln!("a message was refused: {origin:?}"),
        | InboundEvent::Dropped(err) => dropped.push(err),
        | InboundEvent::System { .. } => eprintln!("received a system message"),
        | InboundEvent::ThisActorSystemQuarantined(event) => eprintln!("this system was quarantined: {event:?}"),
      })
      .map_err(|err| io::Error::other(format!("inbound receive failed: {err:?}")))?;
    if !dropped.is_empty() {
      return Err(io::Error::other(format!("unexpected dropped envelopes: {dropped:?}")));
    }
    Ok(delivered)
  }

  fn send(&mut self, msg: SelectionWire) -> io::Result<()> {
    self.association.offer(OutboundEnvelope::new(msg)).map_err(|_| io::Error::other("outbound lane busy"))?;
    self.association.pull();
    self.association.push_next();
    Ok(())
  }

  fn shutdown_write(&self) -> io::Result<()> {
    match self.association.outlet().connection().transport().shutdown_write() {
      | Ok(()) | Err(TcpTransportError::Closed) => Ok(()),
      | Err(err) => Err(io::Error::other(format!("shutdown_write failed: {err:?}"))),
    }
  }

  fn shutdown(mut self, timeout: Duration) -> io::Result<()> {
    if let Some(handle) = self.reader.take() {
      let read_result = handle.join().map_err(|_| io::Error::other("reader thread panicked"))?;
      read_result.map_err(|err| io::Error::other(format!("reader exited with error: {err:?}")))?;
    }
    if let Some(listener) = self.listener.take() {
      listener.close(&self.recorder);
    }
    let terminated = self.system.terminate();
    self.system.run_until_idle();
    terminated.await_result(timeout);
    Ok(())
  }
}

struct GreeterActor;

impl Actor for GreeterActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<String>() {
      let reply = format!("welcome, {text}!");
      ctx.sender().tell(reply, ctx.self_ref());
    }
    Ok(())
  }
}

fn connect_pair(
  listener_a: &StdTcpListener,
  listener_b: &StdTcpListener,
  config: &TcpBindConfig,
) -> io::Result<(StdTcpConnection, StdTcpConnection, StdTcpConnection, StdTcpConnection)> {
  let addr_a: SocketAddr = listener_a.local_addr();
  let addr_b: SocketAddr = listener_b.local_addr();
  let cfg_a = config.clone();
  let cfg_b = config.clone();

  let t_a = thread::spawn(move || StdRemoteBundle::connect(addr_b, &cfg_a));
  let in_b = listener_b.accept().map_err(|err| io::Error::other(format!("accept server failed: {err:?}")))?;
  let out_a = t_a
    .join()
    .map_err(|_| io::Error::other("connect client thread panicked"))?
    .map_err(|err| io::Error::other(format!("connect client -> server failed: {err:?}")))?;

  let t_b = thread::spawn(move || StdRemoteBundle::connect(addr_a, &cfg_b));
  let in_a = listener_a.accept().map_err(|err| io::Error::other(format!("accept client failed: {err:?}")))?;
  let out_b = t_b
    .join()
    .map_err(|_| io::Error::other("connect server thread panicked"))?
    .map_err(|err| io::Error::other(format!("connect server -> client failed: {err:?}")))?;

  Ok((out_a, in_a, out_b, in_b))
}

fn resolve_local_actor(system: &mut ActorSystem, correlation_id: u32, path: &str) -> io::Result<Option<String>> {
  let results: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
  let probe = system.function_ref(&format!("identify-probe-{correlation_id}"), {
    let results = Arc::clone(&results);
    move |_, message| {
      if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
        if identity.correlation_id().downcast_ref::<u32>() == Some(&correlation_id) {
          let resolved = identity.actor_ref().map(|r| r.path().to_string_without_address());
          if let Ok(mut guard) = results.lock() {
            guard.push(resolved);
          }
        }
      }
    }
  });
  system.actor_selection_from_string(path).tell(Identify::new(correlation_id), probe);
  system.run_until_idle();
  let mut guard = results.lock().map_err(|_| io::Error::other("identify lock poisoned"))?;
  Ok(guard.pop().flatten())
}

fn verify_inbound_selection(origin_uid: u64, decoded: &DecodedSelection) -> io::Result<(bool, bool, String)> {
  let rebuilt =
    SelectionEnvelope::new(decoded.enclosed_message.clone(), decoded.serializer_id, decoded.patterns.clone());
  let expected_hash = ActorSelectionQueueDistributor::path_hash_from_envelope(&rebuilt);
  let wire_hash = ActorSelectionQueueDistributor::path_hash_from_bytes(&decoded.raw_bytes)
    .ok_or_else(|| io::Error::other("failed to hash received SelectionEnvelope bytes"))?;
  let wire_hash_match = wire_hash == expected_hash;
  let inbound_lane = ActorSelectionQueueDistributor::inbound_lane(wire_hash, origin_uid as i64, LANE_COUNT);
  let inbound_lane_valid = (0..LANE_COUNT).contains(&inbound_lane);
  let path = patterns_to_path(&decoded.patterns)
    .ok_or_else(|| io::Error::other("received SelectionEnvelope had empty or unsupported pattern"))?;
  Ok((inbound_lane_valid, wire_hash_match, path))
}

fn deliver_via_selection(system: &mut ActorSystem, path: &str, payload: String) -> io::Result<String> {
  let replies: Arc<Mutex<Vec<String>>> = Arc::default();
  let reply_probe = system.function_ref("remote-reply-bridge", {
    let replies = Arc::clone(&replies);
    move |_, reply| {
      if let Some(text) = reply.downcast_ref::<String>() {
        if let Ok(mut guard) = replies.lock() {
          guard.push(text.clone());
        }
      }
    }
  });
  system.actor_selection_from_string(path).tell(payload, reply_probe);
  system.run_until_idle();
  let response = replies
    .lock()
    .map_err(|_| io::Error::other("reply lock poisoned"))?
    .pop()
    .ok_or_else(|| io::Error::other("greeter actor did not reply"))?;
  Ok(response)
}

fn send_selection_identify(
  client: &mut NodeEndpoint,
  server: &mut NodeEndpoint,
  correlation_id: u32,
  path: &str,
  timeout: Duration,
  out: &mut dyn Write,
) -> io::Result<Option<String>> {
  let elements = path_to_elements(path);
  let outbound_lane = ActorSelectionQueueDistributor::outbound_queue_index(&elements, LANE_COUNT);
  let outbound_lane_valid = (ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX
    ..ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX + LANE_COUNT)
    .contains(&outbound_lane);
  let envelope =
    SelectionEnvelope::new(correlation_id.to_string().into_bytes(), INNER_IDENTIFY_SERIALIZER_ID, elements);
  client.send(SelectionWire::OutboundSelection(envelope))?;

  for (origin_uid, msg) in server.recv_frame(timeout)? {
    if let SelectionWire::InboundSelection(decoded) = msg {
      let (inbound_lane_valid, wire_hash_match, decoded_path) = verify_inbound_selection(origin_uid, &decoded)?;
      if correlation_id == 1 {
        writeln!(
          out,
          "[selection] path={decoded_path} outbound_lane_valid={outbound_lane_valid} inbound_lane_valid={inbound_lane_valid} wire_hash_match={wire_hash_match}"
        )?;
      }
      if decoded.serializer_id != INNER_IDENTIFY_SERIALIZER_ID {
        return Err(io::Error::other("unexpected inner serializer for Identify"));
      }
      let id: u32 = str::from_utf8(&decoded.enclosed_message)
        .map_err(|err| io::Error::other(format!("non-utf8 identify id: {err}")))?
        .parse()
        .map_err(|err| io::Error::other(format!("invalid identify id: {err}")))?;
      let found_path = resolve_local_actor(&mut server.system, id, &decoded_path)?;
      server.send(SelectionWire::Identity {
        correlation_id: id,
        path: found_path.clone().unwrap_or(decoded_path),
        found: found_path.is_some(),
      })?;
    }
  }

  let mut resolved_path = None;
  for (_, rsp) in client.recv_frame(timeout)? {
    if let SelectionWire::Identity { correlation_id: id, path: target, found } = rsp {
      writeln!(out, "[identify] correlation_id={id} path={target} found={found}")?;
      if found {
        resolved_path = Some(target);
      }
    }
  }
  Ok(resolved_path)
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let config = StdRemoteBundle::bind_config("127.0.0.1", 0, &ArterySettings::default()).map_err(io::Error::other)?;

  let bound_client = NodeEndpoint::bind("client-node", &config)?;
  let bound_server = NodeEndpoint::bind("server-node", &config)?;
  let client_uri = format!(
    "fraktor://client-node@{}:{}",
    bound_client.listener.canonical_host(),
    bound_client.listener.canonical_port()
  );
  let server_uri = format!(
    "fraktor://server-node@{}:{}",
    bound_server.listener.canonical_host(),
    bound_server.listener.canonical_port()
  );

  let (out_c, in_c, out_s, in_s) = connect_pair(&bound_client.listener, &bound_server.listener, &config)?;
  let client_id = PeerIdentity { local_uri: &client_uri, local_uid: CLIENT_UID, remote_uri: &server_uri };
  let server_id = PeerIdentity { local_uri: &server_uri, local_uid: SERVER_UID, remote_uri: &client_uri };
  let mut client = NodeEndpoint::build(bound_client, client_id, (out_c, in_c), timeout)?;
  let mut server = NodeEndpoint::build(bound_server, server_id, (out_s, in_s), timeout)?;

  client.association.pull();
  server.recv_frame(timeout)?;
  client.recv_frame(timeout)?;
  server.association.pull();
  client.recv_frame(timeout)?;
  server.recv_frame(timeout)?;
  writeln!(
    out,
    "[handshake] client-node -> server-node: {:?} (peer_uid={})",
    client.association.phase(),
    client.association.state().peer_uid().unwrap_or(0)
  )?;

  let _greeter = server
    .system
    .actor_of_named(Props::new(|| GreeterActor), "greeter")
    .map_err(|err| io::Error::other(format!("failed to spawn greeter: {err:?}")))?;
  server.system.run_until_idle();

  let found_greeter = send_selection_identify(&mut client, &mut server, 1, "/user/greeter", timeout, out)?;
  let _missing = send_selection_identify(&mut client, &mut server, 2, "/user/missing", timeout, out)?;

  let target = found_greeter.ok_or_else(|| io::Error::other("remote /user/greeter was not resolved"))?;
  let deliver_env =
    SelectionEnvelope::new(b"remote caller".to_vec(), INNER_DELIVER_SERIALIZER_ID, path_to_elements(&target));
  client.send(SelectionWire::OutboundSelection(deliver_env))?;

  for (origin_uid, msg) in server.recv_frame(timeout)? {
    if let SelectionWire::InboundSelection(decoded) = msg {
      let (_, wire_hash_match, decoded_path) = verify_inbound_selection(origin_uid, &decoded)?;
      if decoded.serializer_id != INNER_DELIVER_SERIALIZER_ID {
        return Err(io::Error::other("unexpected inner serializer for delivery"));
      }
      let payload = str::from_utf8(&decoded.enclosed_message)
        .map_err(|err| io::Error::other(format!("non-utf8 delivery payload: {err}")))?
        .to_owned();
      writeln!(out, "[deliver] target={decoded_path} wire_hash_match={wire_hash_match} message=\"{payload}\"")?;
      let response = deliver_via_selection(&mut server.system, &decoded_path, payload)?;
      server.send(SelectionWire::Reply { from: decoded_path, payload: response })?;
    }
  }

  for (_, msg) in client.recv_frame(timeout)? {
    if let SelectionWire::Reply { from, payload } = msg {
      writeln!(out, "[reply] from={from} response=\"{payload}\"")?;
    }
  }

  client.shutdown_write()?;
  server.shutdown_write()?;
  client.shutdown(timeout)?;
  server.shutdown(timeout)?;
  writeln!(out, "[shutdown] client-node=terminated server-node=terminated")?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
