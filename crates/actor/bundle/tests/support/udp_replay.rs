// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the replays of the two UDP contracts share.
//!
//! The network does nothing by itself. The replay says when it opens a socket, what it reads, whether it takes a
//! datagram and when it has closed the socket.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::mem;
use std::net::{Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props, Status,
  },
  io::dns::dns_protocol::{Resolve, Resolved},
  io::dns::dns_resource_records::ResourceRecord,
  io::dns::settings::{CachePolicy, Ttl},
  io::dns::SimpleDnsCache,
  io::udp::{UdpSettings, UdpSettingsConfig},
  io::DnsExtensionId,
  message::Message,
  sync::SpinLockFactory,
};
use fraktor_actor_port::io::{
  errors::{IoError, IoErrorKind, IoPhase},
  ids::{ChannelKey, OperationId},
  requests::{CloseMode, Interest},
  IoEvent,
};
use fraktor_testkit_itf::replay::{ReplayDriver, ReplayMode, StepView};
use quint_connect::{Driver, Result as ReplayResult, State};
use serde::{de::IgnoredAny, Deserialize};

use super::{Arrival, Compared, Differences, Fields, Taking, Trail, UdpNet};

/// The number of walks, and the steps of each.
pub const WALKS: (usize, usize) = (40, 25);
/// `BUFFER` of the models.
const BUFFER: u64 = 2;

/// What a writer hears of its datagram.
pub struct Ack(pub i32);

/// An event with its receiver.
type Told = Arc<Mutex<Vec<(String, String)>>>;

/// Notes what a user of UDP hears.
struct Listening {
  name: &'static str,
  text: fn(&Message) -> String,
  told: Told,
}

impl Actor for Listening {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let text =
      message.downcast_ref::<Ack>().map_or_else(|| (self.text)(&message), |Ack(token)| format!("Acked({token})"));
    self.told.lock().expect("no test panics with the notes").push((self.name.to_string(), text));
    Ok(())
  }
}

/// Who asked DNS and waits.
type Askers = Arc<Mutex<Vec<ActorRef>>>;

/// The manager of a DNS extension that answers when the walk says so.
struct Names(Askers);

impl Actor for Names {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.is::<Resolve>(), "{message:?} is no request");
    self.0.lock().expect("no test panics with the askers").push(context.sender());
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub enum Role {
  Commander,
  Handler,
  Writer,
  Closer,
}

/// The phases of both models.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Unused,
  Resolving,
  Opening,
  Ready,
  Connected,
  Unregistering,
  Leaving,
}

impl Phase {
  /// What the hosts of the socket and of the names see of the phase.
  const fn at_host(self) -> &'static str {
    match self {
      | Self::Unused => "unused",
      | Self::Resolving => "resolving",
      | Self::Opening => "opening",
      | Self::Ready | Self::Connected => "open",
      | Self::Unregistering => "closing",
      | Self::Leaving => "aborting",
    }
  }
}

/// The datagram itself tells nothing that the network sees.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Pending {
  Nothing,
  Trying,
  Waiting,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub enum Target {
  Address,
  Known,
  Unanswerable,
  Unknown,
}

/// The events of both models.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Event {
  Bound,
  SimpleSenderReady,
  Unbound,
  Ready,
  Disconnected,
  Received(i32),
  Acked(i32),
  BindFailed,
  SimpleSenderFailed,
  ConnectFailed,
  WriteFailed,
  SendFailed(Target),
}

impl Event {
  fn text(self) -> String {
    match self {
      | Self::Received(bytes) => format!("Received({bytes})"),
      | Self::Acked(token) => format!("Acked({token})"),
      | Self::SendFailed(target) => format!("SendFailed({target:?})"),
      | other => format!("{other:?}"),
    }
  }
}

#[derive(Debug, Deserialize)]
struct Telling {
  to: Role,
  event: Event,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Socket {
  phase: Phase,
  pending: Pending,
  /// Only the number counts.
  inbox: Vec<IgnoredAny>,
  is_reading: bool,
  sent: usize,
  told: Vec<Telling>,
}

#[derive(Debug, Deserialize)]
struct Modelled {
  state: Socket,
}

/// What the users and the network see.
#[derive(Debug, Deserialize)]
#[serde(from = "Modelled")]
pub struct Observed {
  phase: String,
  is_reading: bool,
  is_writing: bool,
  inbox: usize,
  sent: usize,
  /// Sorted by the receiver, because receivers do not hear in a common order.
  told: Vec<(String, String)>,
}

impl From<Modelled> for Observed {
  fn from(Modelled { state }: Modelled) -> Self {
    let mut told: Vec<_> =
      state.told.iter().map(|telling| (format!("{:?}", telling.to), telling.event.text())).collect();
    told.sort_by(|left, right| left.0.cmp(&right.0));
    Self {
      phase: state.phase.at_host().to_string(),
      is_reading: state.is_reading,
      is_writing: state.pending != Pending::Nothing,
      inbox: state.inbox.len(),
      sent: state.sent,
      told,
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let told = self.told.iter().map(|(to, event)| format!("{to}: {event}"));
    vec![
      ("phase", self.phase.clone()),
      ("reading", self.is_reading.to_string()),
      ("writing", self.is_writing.to_string()),
      ("inbox", self.inbox.to_string()),
      ("sent", self.sent.to_string()),
      ("told", told.collect::<Vec<_>>().join(", ")),
    ]
  }
}

pub fn peer() -> SocketAddr {
  (Ipv4Addr::LOCALHOST, 9).into()
}

pub fn broken(phase: IoPhase) -> IoError {
  IoError::new(IoErrorKind::Other, phase)
}

/// What a replay has to know of its extension.
pub struct Subject {
  /// The path of the manager.
  pub manager: &'static str,
  /// The name that the model has for an event.
  pub text: fn(&Message) -> String,
  pub start: fn(&mut ActorSystem, UdpSettings, UdpNet, DnsExtensionId) -> ActorRef,
  /// Does the step of the model.
  pub act: fn(&mut Scene, &str, &dyn StepView) -> ReplayResult,
}

/// The actor system of one walk.
pub struct Scene {
  subject: &'static Subject,
  system: ActorSystem,
  net: UdpNet,
  io: ActorRef,
  askers: Askers,
  told: Told,
  commander: ActorRef,
  handler: ActorRef,
  writer: ActorRef,
  closer: ActorRef,
  /// How many workers there were. Each has its number as a name.
  workers: usize,
}

impl Scene {
  fn new(subject: &'static Subject) -> Self {
    let mut system = ActorSystem::new("UdpMbt", Arc::new(ChannelBoundary::new()));
    let mut config = UdpSettingsConfig::default();
    config.limits.max_channels = Some(1);
    config.limits.selector_association_retries = 0;
    config.limits.direct_buffer_size = BUFFER;
    config.limits.receive_throughput = 1;
    let settings = UdpSettings::try_from(config).expect("a small buffer and one place");
    let (net, askers, told) = (UdpNet::default(), Askers::default(), Told::default());
    let io = (subject.start)(&mut system, settings, net.clone(), dns(&askers));
    let mut party = |name| Self::party_of(&mut system, &told, name, subject.text);
    let (commander, handler, writer, closer) = (party("Commander"), party("Handler"), party("Writer"), party("Closer"));
    system.run_until_idle();
    Self { subject, system, net, io, askers, told, commander, handler, writer, closer, workers: 0 }
  }

  fn party_of(system: &mut ActorSystem, told: &Told, name: &'static str, text: fn(&Message) -> String) -> ActorRef {
    let told = Told::clone(told);
    system.actor_of(Props::new(move || Listening { name, text, told: Told::clone(&told) }))
  }

  pub fn party(&self, role: Role) -> ActorRef {
    match role {
      | Role::Commander => &self.commander,
      | Role::Handler => &self.handler,
      | Role::Writer => &self.writer,
      | Role::Closer => &self.closer,
    }
    .clone()
  }

  /// Whether a worker has the only place.
  fn is_taken(&self) -> bool {
    let is_alive = self
      .net
      .state()
      .sockets
      .last()
      .is_some_and(|socket| socket.closing != Some(CloseMode::Abort) && !socket.is_closed);
    is_alive || !self.askers.lock().expect("no test panics with the askers").is_empty()
  }

  /// Sends a command to the manager, whose host answers with `refusal`.
  pub fn command<M: Send + Sync + 'static>(&mut self, command: M, refusal: Option<IoError>) {
    self.workers += usize::from(!self.is_taken());
    self.net.state().refusal = refusal;
    self.io.tell(command, self.commander.clone());
    self.system.run_until_idle();
    self.net.state().refusal = None;
  }

  /// Sends to the worker that came last.
  pub fn tell<M: Send + Sync + 'static>(&mut self, message: M, sender: Role) {
    self.put(message, sender);
    self.system.run_until_idle();
  }

  fn put<M: Send + Sync + 'static>(&self, message: M, sender: Role) {
    let path = format!("{}/selectors/$a/{}", self.subject.manager, self.workers - 1);
    self.system.actor_selection_from_string(&path).tell(message, self.party(sender));
  }

  /// Ends the open of the socket.
  pub fn complete(&mut self, event: impl FnOnce(ChannelKey, OperationId) -> IoEvent) {
    let mut state = self.net.state();
    let socket = state.sockets.last_mut().expect("the model has a socket");
    let (key, op) = (socket.key, socket.starting.take().expect("the model waits for the host"));
    drop(state);
    self.net.post(key.transport, [event(key.channel, op)]);
    self.system.run_until_idle();
  }

  pub fn arrive(&self, arrivals: impl IntoIterator<Item = Arrival>) {
    self.net.state().sockets.last_mut().expect("the model has a socket").inbox.extend(arrivals);
  }

  /// Sets what the host does with the next datagrams.
  pub fn take(&self, taking: Taking) {
    self.net.state().sockets.last_mut().expect("the model has a socket").taking = taking;
  }

  pub fn ready(&mut self, interest: Interest) {
    let mut state = self.net.state();
    let socket = state.sockets.last_mut().expect("the model has a socket");
    let request = if interest == Interest::Read { &mut socket.read } else { &mut socket.write };
    let (key, op) = (socket.key, request.take().expect("the model waits for the socket"));
    drop(state);
    self.net.post(key.transport, [IoEvent::Ready { key: key.channel, op, interest }]);
    self.system.run_until_idle();
  }

  /// Has the host find the socket readable while `message` is on its way.
  pub fn tell_too_late<M: Send + Sync + 'static>(&mut self, message: M) {
    self.put(message, Role::Commander);
    self.ready(Interest::Read);
  }

  /// Ends each lookup. A socket that has refused the datagram to the name takes no notice.
  pub fn answer(&mut self, is_found: bool) {
    let askers = mem::take(&mut *self.askers.lock().expect("no test panics with the askers"));
    for asker in askers {
      if is_found {
        asker.tell(Resolved::new("unknown", vec![known()]), asker.no_sender());
      } else {
        asker.tell(Status::failure(broken(IoPhase::Connect)), asker.no_sender());
      }
    }
    self.system.run_until_idle();
  }

  /// Ends the handler, and has another one for the next socket.
  pub fn stop_handler(&mut self) {
    self.system.stop(&self.handler);
    self.system.run_until_idle();
    self.answer(true);
    self.handler = Self::party_of(&mut self.system, &self.told, "Handler", self.subject.text);
    self.system.run_until_idle();
  }

  pub fn closed(&mut self) {
    let key = self.net.state().sockets.last().expect("the model has a socket").key;
    self.net.close(key);
    self.system.run_until_idle();
  }

  /// Ends the system. No circle keeps the settings, the selector and the sockets, which have the network.
  fn end(self) {
    let Self { mut system, net, io, askers, told, commander, handler, writer, closer, .. } = self;
    drop(system.terminate());
    system.run_until_idle();
    drop((system, io, askers, told, commander, handler, writer, closer));
    assert_eq!(Arc::strong_count(&net.network), 1, "only the test still has the network");
  }

  fn observed(&self) -> Observed {
    let mut told = self.told.lock().expect("no test panics with the notes").clone();
    told.sort_by(|left, right| left.0.cmp(&right.0));
    let is_resolving = !self.askers.lock().expect("no test panics with the askers").is_empty();
    let state = self.net.state();
    let Some(socket) = state.sockets.last().filter(|socket| !socket.is_closed) else {
      let phase = if is_resolving { "resolving" } else { "unused" };
      return Observed { phase: phase.to_string(), is_reading: false, is_writing: false, inbox: 0, sent: 0, told };
    };
    let phase = match socket.closing {
      | Some(CloseMode::Graceful) => "closing",
      | Some(CloseMode::Abort) => "aborting",
      | None if socket.starting.is_some() => "opening",
      | None => "open",
    };
    Observed {
      phase: phase.to_string(),
      is_reading: socket.read.is_some(),
      is_writing: socket.write.is_some(),
      inbox: if socket.closing.is_some() { 0 } else { socket.inbox.len() },
      sent: socket.sent.iter().map(|(datagram, _)| datagram.len()).sum(),
      told,
    }
  }
}

fn known() -> ResourceRecord {
  ResourceRecord::A { name: "known".to_string(), ttl: Ttl::effectively_forever(), ip: peer().ip() }
}

/// DNS whose cache has an address for `known` and no address for `unanswerable`.
fn dns(askers: &Askers) -> DnsExtensionId {
  let cache = Arc::new(SimpleDnsCache::new(Arc::new(SystemClock::default()), &SpinLockFactory));
  for (name, records) in [("known", vec![known()]), ("unanswerable", Vec::new())] {
    cache.put(Resolve::new(name), Arc::new(Resolved::new(name, records)), CachePolicy::Ttl(Ttl::effectively_forever()));
  }
  let askers = Askers::clone(askers);
  DnsExtensionId::new(cache, Props::new(move || Names(Askers::clone(&askers))))
}

/// The actions of the model that the walks took.
pub type Taken = BTreeSet<String>;

/// The walks of one step, and the extension that they drive.
pub struct Walks {
  subject: &'static Subject,
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

pub fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// What the walks leave behind.
pub struct Record {
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl Record {
  /// The actions that the walks of `step` took, and where the extension left the model.
  pub fn outcome(self, step: &str) -> (Taken, Differences) {
    let (steps_taken, differences) = self.trail.borrow().outcome();
    assert_eq!(steps_taken, WALKS.0 * (WALKS.1 + 1), "{step}: every step of every walk is replayed");
    (self.taken.take(), differences)
  }
}

impl Walks {
  pub fn new(subject: &'static Subject) -> (Self, Record) {
    let trail = Rc::<RefCell<Trail>>::default();
    let taken = Rc::<RefCell<Taken>>::default();
    let record = Record { trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
    (Self { subject, scene: None, trail, taken }, record)
  }

  /// Does the step on the extension.
  pub fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.taken.borrow_mut().insert(action.to_owned());
    if action == "init" {
      self.end_walk();
      self.scene = Some(Scene::new(self.subject));
      return Ok(());
    }
    let scene = self.scene.as_mut().expect("a walk begins with a scene");
    scene.told.lock().expect("no test panics with the notes").clear();
    (self.subject.act)(scene, action, step)
  }

  /// What the users and the network see after the step.
  pub fn observed(&self) -> Compared<Observed> {
    let scene = self.scene.as_ref().expect("a walk begins with a scene");
    Compared::observed(scene.observed(), &self.trail)
  }

  fn end_walk(&mut self) {
    if let Some(scene) = self.scene.take() {
      scene.end();
    }
  }
}

impl Drop for Walks {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.end_walk();
    }
  }
}

impl<D: ReplayDriver<State = Self> + Driver<State = Self>> State<D> for Compared<Observed> {
  fn from_driver(driver: &D) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

pub fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}
