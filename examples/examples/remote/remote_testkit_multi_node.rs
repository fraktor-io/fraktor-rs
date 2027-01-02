// SPDX-License-Identifier: Apache-2.0

//! Deterministic multi-node remoting scenario using `fraktor-remote-testkit`.
//!
//! No Pekko upstream equivalent (fraktor extension).
//!
//! Teaches:
//! - Driving three Artery peer associations deterministically with `FakeClock`, `FakeTimer`, and `FakeTransport`
//! - Simulating a network partition and message drops without wall-clock sleeps or OS sockets
//! - Triggering deterministic `TimerKey::HandshakeRetry` ticks and recovering after partition heal
//!
//! Run:
//! `cargo run -p fraktor-examples --example remote_testkit_multi_node`

use std::{
  borrow::Cow,
  cell::RefCell,
  io::{self, Write},
  rc::Rc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::address::AddressFromUriString;
use fraktor_examples::run_example;
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::ArterySettings,
  compression::InboundSampling,
  connection::{ControlConnection, InboundConnection, InboundEvent, OwnControlLane},
  control::UniqueAddress,
  envelope::{EnvelopeError, OutboundEnvelope},
  handshake::{ArteryAssociation, AssociationState, HandshakeSettings},
};
use fraktor_remote_port::{RemoteSerializerPort, RemoteTimerPort, RemoteTransportPort, TimerKey};
use fraktor_remote_testkit::{FakeClock, FakeTimer, FakeTransport};

const TEXT_SERIALIZER_ID: u32 = 200;
const TEXT_MANIFEST: &str = "example.TextMessage";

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

struct TextSerializer;

impl RemoteSerializerPort<String> for TextSerializer {
  type Error = ();

  fn identifier(&self, _message: &String) -> Result<u32, Self::Error> {
    Ok(TEXT_SERIALIZER_ID)
  }

  fn manifest<'a>(&'a self, _message: &'a String) -> Result<Cow<'a, str>, Self::Error> {
    Ok(Cow::Borrowed(TEXT_MANIFEST))
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) -> Result<(), Self::Error> {
    write(message.as_bytes());
    Ok(())
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<String, ()> {
    (serializer == TEXT_SERIALIZER_ID && manifest == TEXT_MANIFEST)
      .then(|| String::from_utf8(bytes.to_vec()).ok())
      .flatten()
      .ok_or(())
  }
}

type OutboundLane = ControlConnection<String, SharedTransport, TextSerializer>;

/// The hit sampling of a node, which counts the messages of all its peers together.
type NodeSampling = Rc<RefCell<InboundSampling<SharedTimer, FakeClock>>>;

fn node_sampling(clock: &FakeClock) -> NodeSampling {
  Rc::new(RefCell::new(InboundSampling::new(SharedTimer::new(clock.clone()), clock.clone())))
}

struct PeerLink {
  name: &'static str,
  association: ArteryAssociation<OutboundEnvelope<String>, OutboundLane, SharedTimer, FakeClock>,
  sampling: NodeSampling,
  transport: SharedTransport,
  timer: SharedTimer,
  inbound: InboundConnection<String, TextSerializer>,
  delivered: Vec<String>,
  dropped_envelopes: Vec<EnvelopeError>,
}

impl PeerLink {
  fn new(
    name: &'static str,
    local_uri: &str,
    local_uid: u64,
    remote_uri: &str,
    settings: HandshakeSettings,
    clock: FakeClock,
    sampling: &NodeSampling,
  ) -> io::Result<Self> {
    let local = UniqueAddress::new(AddressFromUriString::apply(local_uri), local_uid);
    let remote = AddressFromUriString::apply(remote_uri);
    let artery = ArterySettings::from_tcp_magic_strings(&["PEKK"]).map_err(io::Error::other)?;
    let transport = SharedTransport::new();
    let timer = SharedTimer::new(clock.clone());
    let outbound = OutboundLane::new(transport.clone(), TextSerializer, artery.advanced().tcp_magic(), local.uid());
    let association =
      ArteryAssociation::new(local, remote, settings, AssociationState::new(), outbound, timer.clone(), clock);
    let inbound = InboundConnection::with_default_limits(artery.advanced().tcp_magic_values(), TextSerializer);
    let sampling = Rc::clone(sampling);
    Ok(Self {
      name,
      association,
      sampling,
      transport,
      timer,
      inbound,
      delivered: Vec::new(),
      dropped_envelopes: Vec::new(),
    })
  }

  fn send_user(&mut self, message: &str) -> io::Result<()> {
    self
      .association
      .offer(OutboundEnvelope::new(message.to_owned()))
      .map_err(|_| io::Error::other(format!("{} could not offer {message}", self.name)))?;
    self.association.pull();
    self.association.push_next();
    Ok(())
  }

  fn receive_bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
    if bytes.is_empty() {
      return Ok(());
    }
    let delivered = &mut self.delivered;
    let dropped = &mut self.dropped_envelopes;
    self
      .inbound
      .receive(bytes, &mut self.association, &mut self.sampling.borrow_mut(), OwnControlLane, |event| match event {
        | InboundEvent::Delivered { message: msg, .. } => delivered.push(msg),
        | InboundEvent::Refused { origin, .. } => eprintln!("a message was refused: {origin:?}"),
        | InboundEvent::Dropped(err) => dropped.push(err),
        | InboundEvent::System { .. } => eprintln!("received a system message"),
        | InboundEvent::ThisActorSystemQuarantined(event) => eprintln!("this system was quarantined: {event:?}"),
      })
      .map_err(|err| io::Error::other(format!("{} framing error: {err:?}", self.name)))
  }

  fn fire_due_timers(&mut self) -> Vec<TimerKey> {
    let fired = self.timer.fire_due();
    for key in &fired {
      self.association.on_timer(*key);
    }
    fired
  }
}

struct SimulatedWire {
  partitioned: bool,
  left_header_delivered: bool,
  right_header_delivered: bool,
  dropped_packets: usize,
  forwarded_packets: usize,
}

impl SimulatedWire {
  const fn new() -> Self {
    Self {
      partitioned: false,
      left_header_delivered: false,
      right_header_delivered: false,
      dropped_packets: 0,
      forwarded_packets: 0,
    }
  }

  fn pump(&mut self, left: &mut PeerLink, right: &mut PeerLink) -> io::Result<()> {
    loop {
      let to_right = left.transport.drain_chunks();
      let to_left = right.transport.drain_chunks();
      if to_right.is_empty() && to_left.is_empty() {
        return Ok(());
      }
      self.deliver_chunks(to_right, right, true)?;
      self.deliver_chunks(to_left, left, false)?;
    }
  }

  fn deliver_chunks(&mut self, chunks: Vec<Vec<u8>>, target: &mut PeerLink, to_right: bool) -> io::Result<()> {
    for chunk in chunks {
      if chunk.is_empty() {
        continue;
      }
      let header_delivered = if to_right { &mut self.right_header_delivered } else { &mut self.left_header_delivered };
      if !*header_delivered {
        *header_delivered = true;
        target.receive_bytes(&chunk)?;
        continue;
      }
      if self.partitioned {
        self.dropped_packets += 1;
        continue;
      }
      self.forwarded_packets += 1;
      target.receive_bytes(&chunk)?;
    }
    Ok(())
  }
}

fn handshake_settings() -> HandshakeSettings {
  HandshakeSettings {
    timeout: Duration::from_secs(10),
    retry_interval: Duration::from_secs(1),
    inject_interval: Duration::from_secs(60),
    liveness_probe_interval: None,
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let clock = FakeClock::new(0);
  let settings = handshake_settings();

  let addr_a = "fraktor://cluster@127.0.0.1:2551";
  let addr_b = "fraktor://cluster@127.0.0.1:2552";
  let addr_c = "fraktor://cluster@127.0.0.1:2553";

  let [at_a, at_b, at_c] = [(); 3].map(|()| node_sampling(&clock));
  let mut a_to_b = PeerLink::new("a->b", addr_a, 1001, addr_b, settings, clock.clone(), &at_a)?;
  let mut b_to_a = PeerLink::new("b->a", addr_b, 2002, addr_a, settings, clock.clone(), &at_b)?;
  let mut a_to_c = PeerLink::new("a->c", addr_a, 1001, addr_c, settings, clock.clone(), &at_a)?;
  let mut c_to_a = PeerLink::new("c->a", addr_c, 3003, addr_a, settings, clock.clone(), &at_c)?;

  let mut wire_ab = SimulatedWire::new();
  let mut wire_ac = SimulatedWire::new();

  // Phase 1: healthy handshake and message delivery between node-a and node-b.
  a_to_b.association.pull();
  wire_ab.pump(&mut a_to_b, &mut b_to_a)?;
  a_to_b.send_user("hello-before-partition")?;
  wire_ab.pump(&mut a_to_b, &mut b_to_a)?;
  writeln!(
    out,
    "phase1: t={}ms ab_phase={:?} b_delivered={:?}",
    clock.now_nanos() / 1_000_000,
    a_to_b.association.phase(),
    b_to_a.delivered
  )?;

  // Phase 2: partition both links; messages to node-b and handshakes to node-c are dropped.
  wire_ab.partitioned = true;
  wire_ac.partitioned = true;

  a_to_b.send_user("dropped-during-partition")?;
  wire_ab.pump(&mut a_to_b, &mut b_to_a)?;

  a_to_c.association.pull();
  wire_ac.pump(&mut a_to_c, &mut c_to_a)?;

  clock.advance(Duration::from_secs(1));
  let fired_during_partition = a_to_c.fire_due_timers();
  wire_ac.pump(&mut a_to_c, &mut c_to_a)?;
  writeln!(
    out,
    "phase2: t={}ms ac_phase={:?} fired={:?} ab_dropped={} ac_dropped={}",
    clock.now_nanos() / 1_000_000,
    a_to_c.association.phase(),
    fired_during_partition,
    wire_ab.dropped_packets,
    wire_ac.dropped_packets
  )?;

  // Phase 3: heal partitions; deterministic retry completes node-a <-> node-c handshake.
  wire_ab.partitioned = false;
  wire_ac.partitioned = false;

  clock.advance(Duration::from_secs(1));
  a_to_c.association.pull();
  let fired_after_heal = a_to_c.fire_due_timers();
  wire_ac.pump(&mut a_to_c, &mut c_to_a)?;

  a_to_b.send_user("recovered-to-b")?;
  wire_ab.pump(&mut a_to_b, &mut b_to_a)?;
  a_to_c.send_user("hello-after-heal")?;
  wire_ac.pump(&mut a_to_c, &mut c_to_a)?;

  writeln!(
    out,
    "phase3: t={}ms ac_phase={:?} fired={:?} b_delivered={:?} c_delivered={:?}",
    clock.now_nanos() / 1_000_000,
    a_to_c.association.phase(),
    fired_after_heal,
    b_to_a.delivered,
    c_to_a.delivered
  )?;
  writeln!(
    out,
    "summary: ab_forwarded={} ab_dropped={} ac_forwarded={} ac_dropped={} dropped_envelopes={}",
    wire_ab.forwarded_packets,
    wire_ab.dropped_packets,
    wire_ac.forwarded_packets,
    wire_ac.dropped_packets,
    b_to_a.dropped_envelopes.len() + c_to_a.dropped_envelopes.len()
  )?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
