// SPDX-License-Identifier: Apache-2.0

//! Resolving a remote actor path over Artery TCP (`Identify` / `ActorIdentity` and
//! `SelectionEnvelope`) and sending messages to the resolved target.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Encoding remote `ActorSelection` paths with `SelectionEnvelope` and computing deterministic
//!   Artery lane routing via `ActorSelectionQueueDistributor`
//! - Resolving remote actor paths (`Identify` / `ActorIdentity`) over a real `127.0.0.1:0` Artery
//!   TCP connection for both existing and missing actors
//! - Delivering a message to the resolved remote actor and receiving its reply over Artery TCP
//!
//! Run:
//! `cargo run -p fraktor-examples --example remote_actor_selection`

use std::{
  io::{self, Write},
  net::SocketAddr,
  str,
  sync::{mpsc, Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem, address::AddressFromUriString, logging::LogLevel, setup::ActorSystemSetup,
    supervision::ActorError, Actor, ActorContext, ActorIdentity, Identify, LoggingSettings, Props,
  },
  message::Message,
};
use fraktor_examples::run_example;
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_adaptor_std::{
  tcp::{StdTcpConnection, StdTcpListener, TcpBindConfig, TcpTransportError},
  RecordingFlightRecorder, StdRemoteClock, StdRemoteTimer,
};
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  compression::InboundCompression,
  connection::{ControlConnection, InboundConnection, OwnControlLane},
  control::UniqueAddress,
  handshake::{ArteryAssociation, AssociationState, HandshakeTransportSettings},
  queue_distribution::{ActorSelectionQueueDistributor, SelectionEnvelope, SelectionPathElement},
};
use fraktor_remote_port::{FrameSinkPort, RemoteSerializerPort};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const CLIENT_UID: u64 = 101;
const SERVER_UID: u64 = 202;

#[derive(Debug, Clone, PartialEq, Eq)]
enum SelectionWire {
  Identify { correlation_id: u32, path: String },
  Identity { correlation_id: u32, path: String, found: bool },
  Deliver { path: String, payload: String },
  Reply { from: String, payload: String },
}

impl SelectionWire {
  fn encode(&self) -> String {
    match self {
      | Self::Identify { correlation_id, path } => format!("IDENTIFY|{correlation_id}|{path}"),
      | Self::Identity { correlation_id, path, found } => format!("IDENTITY|{correlation_id}|{path}|{found}"),
      | Self::Deliver { path, payload } => format!("DELIVER|{path}|{payload}"),
      | Self::Reply { from, payload } => format!("REPLY|{from}|{payload}"),
    }
  }

  fn decode(text: &str) -> Option<Self> {
    let mut parts = text.splitn(4, '|');
    match parts.next()? {
      | "IDENTIFY" => {
        let correlation_id = parts.next()?.parse().ok()?;
        let path = parts.next()?.to_owned();
        Some(Self::Identify { correlation_id, path })
      },
      | "IDENTITY" => {
        let correlation_id = parts.next()?.parse().ok()?;
        let path = parts.next()?.to_owned();
        let found = parts.next()?.parse().ok()?;
        Some(Self::Identity { correlation_id, path, found })
      },
      | "DELIVER" => Some(Self::Deliver { path: parts.next()?.to_owned(), payload: parts.next()?.to_owned() }),
      | "REPLY" => Some(Self::Reply { from: parts.next()?.to_owned(), payload: parts.next()?.to_owned() }),
      | _ => None,
    }
  }
}

#[derive(Clone, Copy)]
struct WireSerializer;

impl RemoteSerializerPort<SelectionWire> for WireSerializer {
  type Error = ();

  fn identifier(&self, _message: &SelectionWire) -> u32 {
    100
  }

  fn manifest<'a>(&'a self, _message: &'a SelectionWire) -> &'a str {
    "selection-wire"
  }

  fn serialize(&self, message: &SelectionWire, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.encode().as_bytes());
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Option<SelectionWire> {
    if serializer != 100 || manifest != "selection-wire" {
      return None;
    }
    let text = str::from_utf8(bytes).ok()?;
    SelectionWire::decode(text)
  }
}

struct FrameForwarder {
  tx: mpsc::Sender<(u8, Vec<u8>)>,
}

impl FrameSinkPort for FrameForwarder {
  fn on_frame(&mut self, sid: u8, frame: &[u8]) {
    if self.tx.send((sid, frame.to_vec())).is_err() {
      // Receiver dropped during shutdown.
    }
  }
}

type Outbound = ControlConnection<SelectionWire, StdTcpConnection, WireSerializer>;
type Assoc = ArteryAssociation<SelectionWire, Outbound, StdRemoteTimer, StdRemoteClock>;

struct BoundEndpoint {
  system: ActorSystem,
  listener: StdTcpListener,
  recorder: RecordingFlightRecorder,
}

struct NodeEndpoint {
  system: ActorSystem,
  association: Assoc,
  inbound: InboundConnection<WireSerializer>,
  manifests: InboundCompression<String>,
  rx: mpsc::Receiver<(u8, Vec<u8>)>,
  reader: Option<thread::JoinHandle<Result<usize, TcpTransportError>>>,
  listener: Option<StdTcpListener>,
  recorder: RecordingFlightRecorder,
  magic_bytes: [u8; 4],
  header_emitted: bool,
}

impl NodeEndpoint {
  fn bind(name: &str, config: &TcpBindConfig) -> io::Result<BoundEndpoint> {
    let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    system.set_clock(Arc::new(SystemClock::new()));
    system.attach_wait_driver();
    let recorder = RecordingFlightRecorder::new();
    let listener = StdRemoteBundle::bind(config, &recorder)
      .map_err(|err| io::Error::other(format!("bind {name} failed: {err:?}")))?;
    Ok(BoundEndpoint { system, listener, recorder })
  }

  fn build(
    bound: BoundEndpoint,
    local_uri: &str,
    local_uid: u64,
    remote_uri: &str,
    conns: (StdTcpConnection, StdTcpConnection),
    read_timeout: Duration,
  ) -> io::Result<Self> {
    let (outbound_conn, inbound_conn) = conns;
    inbound_conn
      .set_read_timeout(Some(read_timeout))
      .map_err(|err| io::Error::other(format!("set_read_timeout failed: {err:?}")))?;
    let (tx, rx) = mpsc::channel();
    let reader = thread::spawn(move || {
      let mut conn = inbound_conn;
      let mut sink = FrameForwarder { tx };
      conn.read_frames_into(&mut sink)
    });
    let artery = ArterySettings::default();
    let local = UniqueAddress::new(AddressFromUriString::apply(local_uri), local_uid);
    let remote = AddressFromUriString::apply(remote_uri);
    let outbound = ControlConnection::new(outbound_conn, WireSerializer, artery.advanced().tcp_magic(), local.uid());
    let association = ArteryAssociation::new(
      local,
      remote,
      HandshakeTransportSettings::DEFAULT.control_lane(),
      AssociationState::new(),
      outbound,
      StdRemoteBundle::timer(),
      StdRemoteBundle::clock(),
    );
    let inbound = InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), WireSerializer);
    Ok(Self {
      system: bound.system,
      association,
      inbound,
      manifests: InboundCompression::new(0),
      rx,
      reader: Some(reader),
      listener: Some(bound.listener),
      recorder: bound.recorder,
      magic_bytes: artery.advanced().tcp_magic().bytes(),
      header_emitted: false,
    })
  }

  fn recv_frame(&mut self, timeout: Duration) -> io::Result<Vec<SelectionWire>> {
    let (sid, body) =
      self.rx.recv_timeout(timeout).map_err(|err| io::Error::other(format!("frame receive timed out: {err}")))?;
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
      .receive(
        &wire,
        &mut self.association,
        OwnControlLane,
        &mut self.manifests,
        |_, msg| delivered.push(msg),
        |err| dropped.push(err),
      )
      .map_err(|err| io::Error::other(format!("inbound receive failed: {err:?}")))?;
    if !dropped.is_empty() {
      return Err(io::Error::other(format!("unexpected dropped envelopes: {dropped:?}")));
    }
    Ok(delivered)
  }

  fn send(&mut self, msg: SelectionWire) -> io::Result<()> {
    self.association.offer(msg).map_err(|_| io::Error::other("outbound lane busy"))?;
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
    terminated
      .await_result(timeout)
      .map_err(|err| io::Error::other(format!("actor system termination failed: {err:?}")))?;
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

fn run(out: &mut dyn Write) -> io::Result<()> {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let config = StdRemoteBundle::bind_config("127.0.0.1", 0, &ArterySettings::default());

  let bound_client = NodeEndpoint::bind("client-node", &config)?;
  let bound_server = NodeEndpoint::bind("server-node", &config)?;

  let client_uri = format!(
    "pekko://client-node@{}:{}",
    bound_client.listener.canonical_host(),
    bound_client.listener.canonical_port()
  );
  let server_uri = format!(
    "pekko://server-node@{}:{}",
    bound_server.listener.canonical_host(),
    bound_server.listener.canonical_port()
  );

  let (out_c, in_c, out_s, in_s) = connect_pair(&bound_client.listener, &bound_server.listener, &config)?;
  let mut client = NodeEndpoint::build(bound_client, &client_uri, CLIENT_UID, &server_uri, (out_c, in_c), timeout)?;
  let mut server = NodeEndpoint::build(bound_server, &server_uri, SERVER_UID, &client_uri, (out_s, in_s), timeout)?;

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

  // Compute deterministic Artery selection lane routing & protobuf hash round-trip.
  let elements =
    vec![SelectionPathElement::ChildName("user".into()), SelectionPathElement::ChildName("greeter".into())];
  let envelope = SelectionEnvelope::from_elements(elements.clone());
  let lane = ActorSelectionQueueDistributor::outbound_queue_index(&elements, 3);
  let outbound_lane_valid = (ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX
    ..ActorSelectionQueueDistributor::ORDINARY_QUEUE_INDEX + 3)
    .contains(&lane);
  let hash_roundtrip = ActorSelectionQueueDistributor::path_hash_from_bytes(&envelope.encode_protobuf())
    == Some(ActorSelectionQueueDistributor::path_hash_from_envelope(&envelope));
  writeln!(
    out,
    "[selection] path=/user/greeter outbound_lane_valid={outbound_lane_valid} hash_roundtrip={hash_roundtrip}"
  )?;

  // Resolve both an existing remote actor and a missing path via Identify / ActorIdentity.
  let mut resolved_path = None;
  for (correlation_id, path) in [(1_u32, "/user/greeter"), (2_u32, "/user/missing")] {
    client.send(SelectionWire::Identify { correlation_id, path: path.to_owned() })?;
    for req in server.recv_frame(timeout)? {
      if let SelectionWire::Identify { correlation_id: id, path: lookup } = req {
        let found_path = resolve_local_actor(&mut server.system, id, &lookup)?;
        server.send(SelectionWire::Identity {
          correlation_id: id,
          path: found_path.clone().unwrap_or(lookup),
          found: found_path.is_some(),
        })?;
      }
    }
    for rsp in client.recv_frame(timeout)? {
      if let SelectionWire::Identity { correlation_id: id, path: target, found } = rsp {
        writeln!(out, "[identify] correlation_id={id} path={target} found={found}")?;
        if found {
          resolved_path = Some(target);
        }
      }
    }
  }

  let target = resolved_path.ok_or_else(|| io::Error::other("remote /user/greeter was not resolved"))?;
  writeln!(out, "[deliver] target={target} message=\"remote caller\"")?;
  client.send(SelectionWire::Deliver { path: target, payload: "remote caller".to_owned() })?;

  for msg in server.recv_frame(timeout)? {
    if let SelectionWire::Deliver { path, payload } = msg {
      let replies: Arc<Mutex<Vec<String>>> = Arc::default();
      let reply_probe = server.system.function_ref("remote-reply-bridge", {
        let replies = Arc::clone(&replies);
        move |_, reply| {
          if let Some(text) = reply.downcast_ref::<String>() {
            if let Ok(mut guard) = replies.lock() {
              guard.push(text.clone());
            }
          }
        }
      });
      server.system.actor_selection_from_string(&path).tell(payload, reply_probe);
      server.system.run_until_idle();
      let response = replies
        .lock()
        .map_err(|_| io::Error::other("reply lock poisoned"))?
        .pop()
        .ok_or_else(|| io::Error::other("greeter actor did not reply"))?;
      server.send(SelectionWire::Reply { from: path, payload: response })?;
    }
  }

  for msg in client.recv_frame(timeout)? {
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
