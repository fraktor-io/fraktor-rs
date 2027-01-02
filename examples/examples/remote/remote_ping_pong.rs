// SPDX-License-Identifier: Apache-2.0

//! Two-node Artery TCP ping-pong between two classic `ActorSystem`s on ephemeral `127.0.0.1:0` ports.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Binding two `StdTcpListener` endpoints on ephemeral `127.0.0.1:0` ports via `StdRemoteBundle`
//! - Completing the bidirectional Artery TCP handshake (`HandshakeReq` / `HandshakeRsp`) over real
//!   loopback sockets with `ArteryAssociation`, `ControlConnection`, and `InboundConnection`
//! - Exchanging serialized messages between actors in two independent `ActorSystem`s and shutting
//!   both transports and actor systems down cleanly
//!
//! Run:
//! `cargo run -p fraktor-examples --example remote_ping_pong`

use std::{
  borrow::Cow,
  io::{self, Write},
  net::SocketAddr,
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
  timer::{RemoteTimerSignal, SchedulerRemoteTimer},
};
use fraktor_remote_port::{FrameSinkPort, RemoteSerializerPort};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const NODE_A_UID: u64 = 101;
const NODE_B_UID: u64 = 202;
const ROUND_TRIPS: u32 = 3;

#[derive(Clone, Copy)]
struct TextSerializer;

impl RemoteSerializerPort<String> for TextSerializer {
  type Error = ();

  fn identifier(&self, _message: &String) -> Result<u32, Self::Error> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _message: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("ping-pong"))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<String, ()> {
    (serializer == 99 && manifest == "ping-pong").then(|| String::from_utf8(bytes.to_vec()).ok()).flatten().ok_or(())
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

struct ChannelFrameSink {
  tx: mpsc::Sender<NodeInput>,
}

impl FrameSinkPort for ChannelFrameSink {
  fn on_frame(&mut self, sid: u8, frame: &[u8]) {
    if self.tx.send(NodeInput::Frame(sid, frame.to_vec())).is_err() {
      // Receiver dropped during shutdown.
    }
  }
}

type OutboundLane = ControlConnection<String, StdTcpConnection, TextSerializer>;
type NodeAssociation = ArteryAssociation<OutboundEnvelope<String>, OutboundLane, SchedulerRemoteTimer, StdRemoteClock>;

struct BoundNode {
  system: ActorSystem,
  listener: StdTcpListener,
  recorder: RecordingFlightRecorder,
}

struct RemoteNode {
  system: ActorSystem,
  association: NodeAssociation,
  sampling: InboundSampling<SchedulerRemoteTimer, StdRemoteClock>,
  inbound: InboundConnection<String, TextSerializer>,
  rx: mpsc::Receiver<NodeInput>,
  reader: Option<thread::JoinHandle<Result<usize, TcpTransportError>>>,
  listener: Option<StdTcpListener>,
  recorder: RecordingFlightRecorder,
  magic_bytes: [u8; 4],
  inbound_header_sent: bool,
  delivered: Vec<String>,
}

impl RemoteNode {
  fn create_system(name: &str) -> ActorSystem {
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .with_setup(ClockSetup::new(Arc::new(SystemClock::new())));
    let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    system.attach_wait_driver();
    system
  }

  fn bind(name: &str, config: &TcpBindConfig) -> io::Result<BoundNode> {
    let recorder = RecordingFlightRecorder::new();
    let listener = StdRemoteBundle::bind(config, &recorder)
      .map_err(|err| io::Error::other(format!("bind {name} failed: {err:?}")))?;
    Ok(BoundNode { system: Self::create_system(name), listener, recorder })
  }

  fn finish_wiring(
    mut bound: BoundNode,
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
    let [timers, sampling_timers] = scheduled_timers(&mut bound.system, tx.clone());
    let reader = thread::spawn(move || {
      let mut conn = inbound_conn;
      let mut sink = ChannelFrameSink { tx };
      let mut decoder = StdRemoteBundle::frame_decoder(conn.config());
      conn.read_frames_into(&mut decoder, &mut sink)
    });
    let artery = ArterySettings::default();
    let local = UniqueAddress::new(AddressFromUriString::apply(local_uri), local_uid);
    let remote = AddressFromUriString::apply(remote_uri);
    let outbound = ControlConnection::new(outbound_conn, TextSerializer, artery.advanced().tcp_magic(), local.uid());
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
    let inbound = InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), TextSerializer);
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
      inbound_header_sent: false,
      delivered: Vec::new(),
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

  fn recv_one_frame(&mut self, timeout: Duration) -> io::Result<Vec<String>> {
    let (sid, body) = self.next_frame(timeout)?;
    if !(1..=3).contains(&sid) {
      return Err(io::Error::other(format!("unexpected stream id: {sid}")));
    }
    let mut wire = Vec::with_capacity(body.len() + 9);
    if !self.inbound_header_sent {
      let m = self.magic_bytes;
      wire.extend_from_slice(&[m[0], m[1], m[2], m[3], sid]);
      self.inbound_header_sent = true;
    }
    let len = u32::try_from(body.len()).map_err(|err| io::Error::other(format!("frame too large: {err}")))?;
    wire.extend_from_slice(&len.to_le_bytes());
    wire.extend_from_slice(&body);

    let mut batch = Vec::new();
    let mut dropped = Vec::new();
    self
      .inbound
      .receive(&wire, &mut self.association, &mut self.sampling, OwnControlLane, |event| match event {
        | InboundEvent::Delivered { message: msg, .. } => batch.push(msg),
        | InboundEvent::Refused { origin, .. } => eprintln!("a message was refused: {origin:?}"),
        | InboundEvent::Dropped(err) => dropped.push(err),
        | InboundEvent::System { .. } => eprintln!("received a system message"),
        | InboundEvent::ThisActorSystemQuarantined(event) => eprintln!("this system was quarantined: {event:?}"),
      })
      .map_err(|err| io::Error::other(format!("inbound receive failed: {err:?}")))?;
    if !dropped.is_empty() {
      return Err(io::Error::other(format!("unexpected dropped envelopes: {dropped:?}")));
    }
    self.delivered.extend(batch.iter().cloned());
    Ok(batch)
  }

  fn send_text(&mut self, text: String) -> io::Result<()> {
    self.association.offer(OutboundEnvelope::new(text)).map_err(|_| io::Error::other("outbound lane busy"))?;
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

struct PongActor {
  replies: Arc<Mutex<Vec<String>>>,
}

impl PongActor {
  fn props(replies: Arc<Mutex<Vec<String>>>) -> Props {
    Props::new(move || Self { replies: Arc::clone(&replies) })
  }
}

impl Actor for PongActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ping) = message.downcast_ref::<String>() {
      if let Some(seq) = ping.strip_prefix("Ping(").and_then(|s| s.strip_suffix(')')) {
        if let Ok(mut guard) = self.replies.lock() {
          guard.push(format!("Pong({seq})"));
        }
      }
    }
    Ok(())
  }
}

struct PingActor {
  received: Arc<Mutex<Vec<String>>>,
}

impl PingActor {
  fn props(received: Arc<Mutex<Vec<String>>>) -> Props {
    Props::new(move || Self { received: Arc::clone(&received) })
  }
}

impl Actor for PingActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(pong) = message.downcast_ref::<String>() {
      if let Ok(mut guard) = self.received.lock() {
        guard.push(pong.clone());
      }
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
  let cfg_for_a = config.clone();
  let cfg_for_b = config.clone();

  let connect_a = thread::spawn(move || StdRemoteBundle::connect(addr_b, &cfg_for_a));
  let inbound_b = listener_b.accept().map_err(|err| io::Error::other(format!("accept on node-b failed: {err:?}")))?;
  let outbound_a = connect_a
    .join()
    .map_err(|_| io::Error::other("connect thread for node-a panicked"))?
    .map_err(|err| io::Error::other(format!("connect node-a -> node-b failed: {err:?}")))?;

  let connect_b = thread::spawn(move || StdRemoteBundle::connect(addr_a, &cfg_for_b));
  let inbound_a = listener_a.accept().map_err(|err| io::Error::other(format!("accept on node-a failed: {err:?}")))?;
  let outbound_b = connect_b
    .join()
    .map_err(|_| io::Error::other("connect thread for node-b panicked"))?
    .map_err(|err| io::Error::other(format!("connect node-b -> node-a failed: {err:?}")))?;

  Ok((outbound_a, inbound_a, outbound_b, inbound_b))
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let settings = ArterySettings::default();
  let config = StdRemoteBundle::bind_config("127.0.0.1", 0, &settings).map_err(io::Error::other)?;

  let bound_a = RemoteNode::bind("node-a", &config)?;
  let bound_b = RemoteNode::bind("node-b", &config)?;
  writeln!(out, "[bind] node=node-a host={} ephemeral_port=assigned", bound_a.listener.canonical_host())?;
  writeln!(out, "[bind] node=node-b host={} ephemeral_port=assigned", bound_b.listener.canonical_host())?;

  let uri_a = format!("fraktor://node-a@{}:{}", bound_a.listener.canonical_host(), bound_a.listener.canonical_port());
  let uri_b = format!("fraktor://node-b@{}:{}", bound_b.listener.canonical_host(), bound_b.listener.canonical_port());

  let (outbound_a, inbound_a, outbound_b, inbound_b) = connect_pair(&bound_a.listener, &bound_b.listener, &config)?;
  let mut node_a = RemoteNode::finish_wiring(bound_a, &uri_a, NODE_A_UID, &uri_b, (outbound_a, inbound_a), timeout)?;
  let mut node_b = RemoteNode::finish_wiring(bound_b, &uri_b, NODE_B_UID, &uri_a, (outbound_b, inbound_b), timeout)?;

  // Complete bidirectional Artery TCP handshake.
  node_a.association.pull();
  node_b.recv_one_frame(timeout)?;
  node_a.recv_one_frame(timeout)?;
  node_b.association.pull();
  node_a.recv_one_frame(timeout)?;
  node_b.recv_one_frame(timeout)?;

  if !node_a.association.phase().passes_user_messages() || !node_b.association.phase().passes_user_messages() {
    return Err(io::Error::other("handshake did not complete on both nodes"));
  }
  writeln!(
    out,
    "[handshake] node-a phase={:?} peer_uid={}",
    node_a.association.phase(),
    node_a.association.state().peer_uid().unwrap_or(0)
  )?;
  writeln!(
    out,
    "[handshake] node-b phase={:?} peer_uid={}",
    node_b.association.phase(),
    node_b.association.state().peer_uid().unwrap_or(0)
  )?;

  let pong_replies: Arc<Mutex<Vec<String>>> = Arc::default();
  let ping_received: Arc<Mutex<Vec<String>>> = Arc::default();
  let ping_actor = node_a.system.actor_of(PingActor::props(Arc::clone(&ping_received)));
  let pong_actor = node_b.system.actor_of(PongActor::props(Arc::clone(&pong_replies)));

  for seq in 1..=ROUND_TRIPS {
    let ping = format!("Ping({seq})");
    writeln!(out, "[exchange] node-a -> node-b: {ping}")?;
    node_a.send_text(ping)?;

    for incoming in node_b.recv_one_frame(timeout)? {
      pong_actor.tell(incoming, node_b.system.dead_letters());
    }
    node_b.system.run_until_idle();

    let pong = pong_replies
      .lock()
      .map_err(|_| io::Error::other("pong lock poisoned"))?
      .pop()
      .ok_or_else(|| io::Error::other("pong actor produced no reply"))?;
    writeln!(out, "[exchange] node-b -> node-a: {pong}")?;
    node_b.send_text(pong)?;

    for incoming in node_a.recv_one_frame(timeout)? {
      ping_actor.tell(incoming, node_a.system.dead_letters());
    }
    node_a.system.run_until_idle();
  }

  let a_count = ping_received.lock().map_err(|_| io::Error::other("ping lock poisoned"))?.len();
  let b_count = node_b.delivered.len();
  writeln!(out, "[summary] round_trips={ROUND_TRIPS} node_a_received={a_count} node_b_received={b_count}")?;

  node_a.shutdown_write()?;
  node_b.shutdown_write()?;
  node_a.shutdown(timeout)?;
  node_b.shutdown(timeout)?;
  writeln!(out, "[shutdown] node-a=terminated node-b=terminated")?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
