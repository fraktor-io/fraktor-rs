// SPDX-License-Identifier: Apache-2.0

//! Artery TCP association lifecycle: establishment, TCP-backed remote death-watch heartbeats with
//! deterministic `ManualClock` failure detection, quarantine enforcement, TCP peer reincarnation,
//! and transport-event-driven clean shutdown.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Establishing a two-node Artery TCP association over ephemeral `127.0.0.1:0` sockets
//! - Driving `RemoteDeathWatch` heartbeat requests and responses over the live TCP association
//!   while advancing a deterministic `ManualClock` in `PhiAccrualFailureDetector` to simulate
//!   heartbeat silence without wall-clock sleeps
//! - Quarantining a failed peer UID (`ArteryAssociation::quarantine_peer`) to reject late TCP
//!   frames from the retired UID, plus the standalone sans-IO `QuarantineAssociation` notice state
//!   machine
//! - Reincarnating the peer over a replacement TCP connection with a fresh UID and real Artery
//!   handshake while preserving the retired UID set
//! - Advancing `ArteryTransportShutdown` strictly as real TCP half-closes, reader EOFs, listener
//!   closures, and `ActorSystem` terminations complete
//!
//! Run:
//! `cargo run -p fraktor-examples --example remote_association_lifecycle`

use std::{
  borrow::Cow,
  cell::Cell,
  io::{self, Write},
  net::SocketAddr,
  rc::Rc,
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
  failure_detector::{
    phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
    FailureDetectorRegistry,
  },
  handshake::{ArteryAssociation, AssociationState, HandshakeTransportSettings},
  quarantine::association::QuarantineAssociation,
  remote_watcher::{DeathWatchEvent, RemoteActorRefId, RemoteDeathWatch, WatcherEffect},
  shutdown::ArteryTransportShutdown,
  timer::{RemoteTimerSignal, SchedulerRemoteTimer},
};
use fraktor_remote_port::{FrameSinkPort, RemoteClockPort, RemoteSerializerPort};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const ALPHA_UID: u64 = 101;
const BETA_UID: u64 = 202;
const BETA_REINCARNATED_UID: u64 = 303;
const CONTROL_STREAM_ID: u8 = 1;
const HEARTBEAT_REQ: &str = "HEARTBEAT";
const HEARTBEAT_RSP: &str = "HEARTBEAT_RSP";

#[derive(Clone, Copy)]
struct PlainSerializer;

impl RemoteSerializerPort<String> for PlainSerializer {
  type Error = ();

  fn identifier(&self, _message: &String) -> Result<u32, Self::Error> {
    Ok(101)
  }

  fn manifest<'a>(&'a self, _message: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed("lifecycle"))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    write(message.as_bytes());
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<String, ()> {
    (serializer == 101 && manifest == "lifecycle").then(|| String::from_utf8(bytes.to_vec()).ok()).flatten().ok_or(())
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

struct ChannelSink {
  tx: mpsc::Sender<NodeInput>,
}

impl FrameSinkPort for ChannelSink {
  fn on_frame(&mut self, sid: u8, frame: &[u8]) {
    if self.tx.send(NodeInput::Frame(sid, frame.to_vec())).is_err() {
      // Receiver dropped during shutdown.
    }
  }
}

#[derive(Clone)]
struct ManualClock(Rc<Cell<u64>>);

impl ManualClock {
  fn new() -> Self {
    Self(Rc::new(Cell::new(1_000_000)))
  }

  fn advance_ms(&self, ms: u64) {
    self.0.set(self.0.get() + ms * 1_000_000);
  }
}

impl RemoteClockPort for ManualClock {
  fn now_nanos(&self) -> u64 {
    self.0.get()
  }
}

type Outbound = ControlConnection<String, StdTcpConnection, PlainSerializer>;
type Assoc = ArteryAssociation<OutboundEnvelope<String>, Outbound, SchedulerRemoteTimer, StdRemoteClock>;

struct PeerIdentity<'a> {
  local_uri: &'a str,
  local_uid: u64,
  remote_uri: &'a str,
}

struct BoundLifecycleNode {
  system: ActorSystem,
  listener: StdTcpListener,
  recorder: RecordingFlightRecorder,
}

struct LifecycleNode {
  system: ActorSystem,
  association: Assoc,
  sampling: InboundSampling<SchedulerRemoteTimer, StdRemoteClock>,
  inbound: InboundConnection<String, PlainSerializer>,
  rx: mpsc::Receiver<NodeInput>,
  reader: Option<thread::JoinHandle<Result<usize, TcpTransportError>>>,
  listener: Option<StdTcpListener>,
  recorder: RecordingFlightRecorder,
  magic_bytes: [u8; 4],
  header_emitted: bool,
}

fn create_actor_system(name: &str) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(ClockSetup::new(Arc::new(SystemClock::new())));
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  system.attach_wait_driver();
  system
}

impl LifecycleNode {
  fn bind(name: &str, config: &TcpBindConfig) -> io::Result<BoundLifecycleNode> {
    let system = create_actor_system(name);
    let recorder = RecordingFlightRecorder::new();
    let listener = StdRemoteBundle::bind(config, &recorder)
      .map_err(|err| io::Error::other(format!("bind {name} failed: {err:?}")))?;
    Ok(BoundLifecycleNode { system, listener, recorder })
  }

  fn build(
    mut bound: BoundLifecycleNode,
    peer: PeerIdentity<'_>,
    state: AssociationState,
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
      let mut sink = ChannelSink { tx };
      let mut decoder = StdRemoteBundle::frame_decoder(conn.config());
      conn.read_frames_into(&mut decoder, &mut sink)
    });
    let artery = ArterySettings::default();
    let local = UniqueAddress::new(AddressFromUriString::apply(peer.local_uri), peer.local_uid);
    let remote = AddressFromUriString::apply(peer.remote_uri);
    let outbound = ControlConnection::new(outbound_conn, PlainSerializer, artery.advanced().tcp_magic(), local.uid());
    let association = ArteryAssociation::new(
      local,
      remote,
      HandshakeTransportSettings { inject_handshake_interval: NO_INJECTION, ..HandshakeTransportSettings::DEFAULT }
        .control_lane(),
      state,
      outbound,
      timers,
      StdRemoteBundle::clock(),
    );
    let inbound = InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), PlainSerializer);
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

  fn recv_frame(&mut self, timeout: Duration) -> io::Result<Vec<(u64, String)>> {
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

  fn send_text(&mut self, msg: String) -> io::Result<()> {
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

  fn join_reader(&mut self) -> io::Result<()> {
    if let Some(handle) = self.reader.take() {
      let read_result = handle.join().map_err(|_| io::Error::other("reader thread panicked"))?;
      read_result.map_err(|err| io::Error::other(format!("reader exited with error: {err:?}")))?;
    }
    Ok(())
  }

  fn close_listener(&mut self) {
    if let Some(listener) = self.listener.take() {
      listener.close(&self.recorder);
    }
  }

  fn terminate_system(&mut self, timeout: Duration) {
    let terminated = self.system.terminate();
    self.system.run_until_idle();
    terminated.await_result(timeout);
  }

  fn into_bound_and_state(mut self) -> io::Result<(BoundLifecycleNode, AssociationState)> {
    self.join_reader()?;
    let state = self.association.state().clone();
    let listener = self.listener.take().ok_or_else(|| io::Error::other("listener already closed"))?;
    Ok((BoundLifecycleNode { system: self.system, listener, recorder: self.recorder }, state))
  }
}

struct RecorderActor {
  log: Arc<Mutex<Vec<String>>>,
}

impl RecorderActor {
  fn props(log: Arc<Mutex<Vec<String>>>) -> Props {
    Props::new(move || Self { log: Arc::clone(&log) })
  }
}

impl Actor for RecorderActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<String>() {
      if let Ok(mut guard) = self.log.lock() {
        guard.push(text.clone());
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
  let cfg_a = config.clone();
  let cfg_b = config.clone();

  let t_a = thread::spawn(move || StdRemoteBundle::connect(addr_b, &cfg_a));
  let in_b = listener_b.accept().map_err(|err| io::Error::other(format!("accept beta failed: {err:?}")))?;
  let out_a = t_a
    .join()
    .map_err(|_| io::Error::other("connect alpha thread panicked"))?
    .map_err(|err| io::Error::other(format!("connect alpha -> beta failed: {err:?}")))?;

  let t_b = thread::spawn(move || StdRemoteBundle::connect(addr_a, &cfg_b));
  let in_a = listener_a.accept().map_err(|err| io::Error::other(format!("accept alpha failed: {err:?}")))?;
  let out_b = t_b
    .join()
    .map_err(|_| io::Error::other("connect beta thread panicked"))?
    .map_err(|err| io::Error::other(format!("connect beta -> alpha failed: {err:?}")))?;

  Ok((out_a, in_a, out_b, in_b))
}

fn exchange_tcp_handshake(first: &mut LifecycleNode, second: &mut LifecycleNode, timeout: Duration) -> io::Result<()> {
  first.association.pull();
  second.recv_frame(timeout)?;
  first.recv_frame(timeout)?;
  second.association.pull();
  first.recv_frame(timeout)?;
  second.recv_frame(timeout)?;
  Ok(())
}

fn exchange_tcp_heartbeat(alpha: &mut LifecycleNode, beta: &mut LifecycleNode, timeout: Duration) -> io::Result<u64> {
  alpha.send_text(HEARTBEAT_REQ.to_owned())?;
  let reqs = beta.recv_frame(timeout)?;
  if !reqs.iter().any(|(_, body)| body == HEARTBEAT_REQ) {
    return Err(io::Error::other("beta did not receive TCP HEARTBEAT"));
  }
  beta.send_text(HEARTBEAT_RSP.to_owned())?;
  let rsps = alpha.recv_frame(timeout)?;
  rsps
    .into_iter()
    .find_map(|(origin_uid, body)| (body == HEARTBEAT_RSP).then_some(origin_uid))
    .ok_or_else(|| io::Error::other("alpha did not receive TCP HEARTBEAT_RSP"))
}

fn run_death_watch(
  alpha: &mut LifecycleNode,
  beta: &mut LifecycleNode,
  uris: (&str, &str),
  timeout: Duration,
  out: &mut dyn Write,
) -> io::Result<u64> {
  let alpha_addr = AddressFromUriString::apply(uris.0);
  let beta_addr = AddressFromUriString::apply(uris.1);
  let clock = ManualClock::new();
  let settings = PhiAccrualSettings::default()
    .with_threshold(8.0)
    .and_then(|s| s.with_min_std_deviation(Duration::from_millis(100)))
    .map_err(|err| io::Error::other(format!("invalid phi settings: {err:?}")))?
    .with_acceptable_heartbeat_pause(Duration::from_secs(3));
  type Detector = PhiAccrualFailureDetector<ManualClock>;
  type Factory = Box<dyn FnMut() -> Detector>;
  let clock_for_factory = clock.clone();
  let registry = FailureDetectorRegistry::new(Box::new(move || {
    Detector::new(settings, clock_for_factory.clone()).expect("valid detector")
  }) as Factory);
  let mut dw = RemoteDeathWatch::new(registry);

  let watcher = RemoteActorRefId::new(alpha_addr, "/user/observer", 1);
  let watchee = RemoteActorRefId::new(beta_addr.clone(), "/user/worker", 11);
  dw.watch(watchee.clone(), watcher.clone());

  // Drive two live TCP heartbeat round-trips triggered by RemoteDeathWatch::heartbeat_tick.
  let mut tcp_heartbeats = 0_u32;
  for round in 0..2 {
    if round > 0 {
      clock.advance_ms(1_000);
    }
    if dw.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: beta_addr.clone() }) {
      let peer_uid = exchange_tcp_heartbeat(alpha, beta, timeout)?;
      let _effects = dw.receive_heartbeat_rsp(&beta_addr, peer_uid);
      tcp_heartbeats += 1;
    }
  }
  let reachable_while_heartbeating = dw.reap_unreachable().is_empty();
  writeln!(
    out,
    "[watch] watching=/user/worker tcp_heartbeats={tcp_heartbeats} reachable_while_heartbeating={reachable_while_heartbeating}"
  )?;

  // Send one final heartbeat over TCP without a reply, then advance ManualClock past the threshold.
  if dw.heartbeat_tick().contains(&WatcherEffect::SendHeartbeat { address: beta_addr }) {
    alpha.send_text(HEARTBEAT_REQ.to_owned())?;
  }
  clock.advance_ms(15_000);
  let events = dw.reap_unreachable();
  let unreachable = events.iter().any(|ev| matches!(ev, DeathWatchEvent::DetectedUnreachable { .. }));
  let quarantine_uid = events
    .iter()
    .find_map(|ev| match ev {
      | DeathWatchEvent::Quarantine { uid, .. } => Some(*uid),
      | _ => None,
    })
    .ok_or_else(|| io::Error::other("death watch did not emit Quarantine event"))?;
  let terminated_address = events.iter().any(|ev| {
    matches!(
      ev,
      DeathWatchEvent::Terminated { watcher: w, watchee: target, existence_confirmed: false, address_terminated: true }
        if w == &watcher && target == &watchee
    )
  });
  writeln!(
    out,
    "[failure-detector] unreachable={unreachable} quarantine_uid={quarantine_uid} terminated_address={terminated_address}"
  )?;
  Ok(quarantine_uid)
}

fn reincarnate_beta_over_tcp(
  alpha: LifecycleNode,
  mut beta: LifecycleNode,
  uris: (&str, &str),
  config: &TcpBindConfig,
  timeout: Duration,
) -> io::Result<(LifecycleNode, LifecycleNode, String)> {
  // Close the retired TCP streams cleanly before reconnecting as a fresh peer incarnation.
  alpha.shutdown_write()?;
  beta.shutdown_write()?;
  let (alpha_bound, alpha_state) = alpha.into_bound_and_state()?;
  beta.join_reader()?;
  beta.terminate_system(timeout);
  let beta_listener = beta.listener.take().ok_or_else(|| io::Error::other("beta listener already closed"))?;
  let beta_reborn_bound = BoundLifecycleNode {
    system: create_actor_system("beta-reincarnated"),
    listener: beta_listener,
    recorder: beta.recorder,
  };

  let (out_a, in_a, out_b, in_b) = connect_pair(&alpha_bound.listener, &beta_reborn_bound.listener, config)?;
  let alpha_id = PeerIdentity { local_uri: uris.0, local_uid: ALPHA_UID, remote_uri: uris.1 };
  let beta_id = PeerIdentity { local_uri: uris.1, local_uid: BETA_REINCARNATED_UID, remote_uri: uris.0 };
  let mut alpha_reconnected = LifecycleNode::build(alpha_bound, alpha_id, alpha_state, (out_a, in_a), timeout)?;
  let mut beta_reborn =
    LifecycleNode::build(beta_reborn_bound, beta_id, AssociationState::new(), (out_b, in_b), timeout)?;

  exchange_tcp_handshake(&mut beta_reborn, &mut alpha_reconnected, timeout)?;

  beta_reborn.send_text("after-reincarnation".to_owned())?;
  let delivered = alpha_reconnected
    .recv_frame(timeout)?
    .into_iter()
    .find_map(|(uid, text)| (uid == BETA_REINCARNATED_UID).then_some(text))
    .ok_or_else(|| io::Error::other("alpha did not receive message from reincarnated beta"))?;

  Ok((alpha_reconnected, beta_reborn, delivered))
}

fn coordinated_tcp_shutdown(
  alpha: &mut LifecycleNode,
  beta_reborn: &mut LifecycleNode,
  timeout: Duration,
  out: &mut dyn Write,
) -> io::Result<()> {
  let mut transport_shutdown = ArteryTransportShutdown::new();
  let _in_reg = transport_shutdown.register_inbound_stream(CONTROL_STREAM_ID);
  let _out_reg = transport_shutdown.register_association_stream(BETA_REINCARNATED_UID, 0);
  let _started = transport_shutdown.shutdown();

  // Flush and half-close outbound TCP writes, then mark flush finished.
  alpha.shutdown_write()?;
  beta_reborn.shutdown_write()?;
  transport_shutdown.on_flush_finished(true);

  // Drain outbound association stream (peer observes EOF) and inbound control stream (alpha EOF).
  beta_reborn.join_reader()?;
  transport_shutdown.on_association_stream_completed(BETA_REINCARNATED_UID, 0);
  alpha.join_reader()?;
  transport_shutdown.on_stream_completed(CONTROL_STREAM_ID);

  // Close TCP listeners and terminate actor systems, then mark transport shutdown finished.
  alpha.close_listener();
  beta_reborn.close_listener();
  alpha.terminate_system(timeout);
  beta_reborn.terminate_system(timeout);
  transport_shutdown.on_transport_shutdown_finished();

  writeln!(
    out,
    "[shutdown] transport_phase={:?} shutdown_count={} actors=terminated",
    transport_shutdown.phase(),
    transport_shutdown.transport_shutdown_count()
  )?;
  Ok(())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let config = StdRemoteBundle::bind_config("127.0.0.1", 0, &ArterySettings::default()).map_err(io::Error::other)?;

  let bound_alpha = LifecycleNode::bind("alpha", &config)?;
  let bound_beta = LifecycleNode::bind("beta", &config)?;
  let alpha_uri =
    format!("fraktor://alpha@{}:{}", bound_alpha.listener.canonical_host(), bound_alpha.listener.canonical_port());
  let beta_uri =
    format!("fraktor://beta@{}:{}", bound_beta.listener.canonical_host(), bound_beta.listener.canonical_port());

  let (out_a, in_a, out_b, in_b) = connect_pair(&bound_alpha.listener, &bound_beta.listener, &config)?;
  let alpha_id = PeerIdentity { local_uri: &alpha_uri, local_uid: ALPHA_UID, remote_uri: &beta_uri };
  let beta_id = PeerIdentity { local_uri: &beta_uri, local_uid: BETA_UID, remote_uri: &alpha_uri };
  let mut alpha = LifecycleNode::build(bound_alpha, alpha_id, AssociationState::new(), (out_a, in_a), timeout)?;
  let mut beta = LifecycleNode::build(bound_beta, beta_id, AssociationState::new(), (out_b, in_b), timeout)?;

  // 1. Association establishment over real Artery TCP sockets.
  exchange_tcp_handshake(&mut alpha, &mut beta, timeout)?;
  writeln!(
    out,
    "[association] alpha <-> beta: phase={:?} peer_uid={}",
    alpha.association.phase(),
    alpha.association.state().peer_uid().unwrap_or(0)
  )?;

  let beta_log: Arc<Mutex<Vec<String>>> = Arc::default();
  let worker = beta.system.actor_of(RecorderActor::props(Arc::clone(&beta_log)));
  alpha.send_text("before-quarantine".to_owned())?;
  for (_, msg) in beta.recv_frame(timeout)? {
    worker.tell(msg, beta.system.dead_letters());
  }
  beta.system.run_until_idle();
  let delivered_before = beta_log
    .lock()
    .map_err(|_| io::Error::other("beta log lock poisoned"))?
    .pop()
    .ok_or_else(|| io::Error::other("beta worker did not receive initial message"))?;
  writeln!(out, "[delivery] before_quarantine=delivered(\"{delivered_before}\")")?;

  // 2. Remote death-watch with live TCP heartbeats and deterministic ManualClock threshold.
  let quarantine_uid = run_death_watch(&mut alpha, &mut beta, (&alpha_uri, &beta_uri), timeout, out)?;

  // 3. Quarantine enforcement on the live TCP association + sans-IO quarantine-notice state machine.
  alpha.association.quarantine_peer();
  beta.send_text("after-quarantine".to_owned())?;
  let late_delivered = alpha.recv_frame(timeout)?;
  let retired = alpha.association.state().retired().contains(&quarantine_uid);
  let late_frame_admitted = !late_delivered.is_empty() || alpha.association.admit_user(quarantine_uid);
  writeln!(out, "[quarantine] uid={quarantine_uid} retired={retired} late_frame_admitted={late_frame_admitted}")?;

  let mut quarantine_assoc = QuarantineAssociation::default();
  let _handshaked = quarantine_assoc.handshake(quarantine_uid);
  let _requested = quarantine_assoc.request_quarantine(quarantine_uid, false);
  let notice_sent = quarantine_assoc.begin_notice() == Some((quarantine_uid, false));
  let _finished = quarantine_assoc.finish_notice();
  let _stopped = quarantine_assoc.stop_idle_lanes();
  writeln!(out, "[quarantine-notice] notice_sent={notice_sent} stream_state={:?}", quarantine_assoc.streams())?;

  // 4. Real TCP peer reincarnation with a replacement peer (fresh UID 303).
  let (mut alpha, mut beta_reborn, delivered_after) =
    reincarnate_beta_over_tcp(alpha, beta, (&alpha_uri, &beta_uri), &config, timeout)?;
  writeln!(
    out,
    "[reincarnation] tcp_handshake={:?} new_uid={} old_uid_admitted={} new_uid_admitted={} delivery=\"{delivered_after}\"",
    alpha.association.phase(),
    alpha.association.state().peer_uid().unwrap_or(0),
    alpha.association.admit_user(BETA_UID),
    alpha.association.admit_user(BETA_REINCARNATED_UID)
  )?;

  // 5. Coordinated shutdown driven by real TCP stream, listener, and ActorSystem closure events.
  coordinated_tcp_shutdown(&mut alpha, &mut beta_reborn, timeout, out)?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
