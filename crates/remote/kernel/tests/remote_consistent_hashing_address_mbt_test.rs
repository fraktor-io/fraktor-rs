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

//! Replay of the actor kernel's `specs/boundary/consistent_hashing_address_boundary.qnt` on a consistent-hashing pool
//! in a system with the remote provider.
//!
//! The provider has an address once its transport listens. The transport of the test waits in its start until the walk
//! lets it listen, so a walk can route before and after that. Later the walk can move it to another address.

extern crate fraktor_remote_testkit;

mod support {
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod quint_replay;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod test_host;
  mod test_time;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use test_host::TestBoundary;
  pub(super) use test_time::TestTime;
}

use std::{
  cell::RefCell,
  collections::BTreeSet,
  future::{ready, Future},
  mem,
  num::NonZeroU32,
  pin::Pin,
  rc::Rc,
  slice,
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Mutex, OnceLock, Weak,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_ref_provider::{ActorRefProvider, ActorRefProviderFactory, LocalActorRefProvider},
    actor_system::{ActorSystem, WeakActorSystem},
    dead_letter::DeadLetter,
    logging::{LogEvent, Warning},
    setup::{ActorSystemSetup, BootstrapSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props, ProviderSelection,
  },
  dispatch::{SystemMessage, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
  routing::{
    consistent_hashing::ConsistentHashableEnvelope,
    router_config::{PoolKind, RouterConfig},
    ConsistentHash,
  },
  Done,
};
use fraktor_actor_port::Clock;
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::{AdvancedSettings, AdvancedValues, ArterySettings},
  remote_provider::{
    transport::{RemoteTransport, RemoteTransportError},
    RemoteActorRef, RemoteActorRefProviderFactory, RemoteSettings,
  },
};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, Picks, Replayed, TestBoundary, TestTime};

const LIMIT: Duration = Duration::from_secs(10);
const VIRTUAL_NODES: u32 = 10;
const ROUTEES: [&str; 4] = ["$a", "$b", "$c", "$d"];
/// Where the transport listens first, and where it moves to.
const PORTS: [u16; 2] = [25520, 25521];
/// The addresses of the model, and the start of each path in a ring of them.
const ADDRESSES: [(&str, &str); 3] = [
  ("LocalAddress", "fraktor://own"),
  ("FirstAddress", "fraktor://own@127.0.0.1:25520"),
  ("SecondAddress", "fraktor://own@127.0.0.1:25521"),
];
const TEXT: &str = "a message";

struct StoppedClock;

impl Clock for StoppedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

/// Who got the messages: the name of a routee, or `None` for the dead letters.
type Receivers = Arc<Mutex<Vec<Option<String>>>>;

/// Notes its name for each message.
struct Named(Receivers);

impl Actor for Named {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("no panic").push(Some(context.self_ref().path().name().to_owned()));
    Ok(())
  }
}

/// The addresses of a transport, each empty until the transport has it. The last one counts.
#[derive(Default)]
struct Listening([OnceLock<Address>; 2]);

impl Listening {
  fn begin(&self, place: usize) {
    let address = Address::with_host_port("fraktor", "own", "127.0.0.1", PORTS[place]);
    self.0[place].set(address).expect("the transport gets each address once");
  }

  fn current(&self) -> Option<&Address> {
    self.0.iter().rev().find_map(OnceLock::get)
  }
}

/// A transport that listens once it is told to. The start of its system waits until then.
struct HeldTransport {
  system: WeakActorSystem,
  starts: Sender<WeakActorSystem>,
  released: Mutex<Receiver<()>>,
  listening: Arc<Listening>,
}

impl RemoteTransport for HeldTransport {
  fn start(&self) -> Result<(), RemoteTransportError> {
    let ended = || RemoteTransportError::new("the walk has ended".to_owned());
    self.starts.send(self.system.clone()).map_err(|_| ended())?;
    self.released.lock().expect("no panic").recv().map_err(|_| ended())?;
    self.listening.begin(0);
    Ok(())
  }

  fn addresses(&self) -> &[Address] {
    self.listening.current().map_or(&[], slice::from_ref)
  }

  fn default_address(&self) -> Option<&Address> {
    self.listening.current()
  }

  fn local_address_for_remote(&self, _remote: &Address) -> Result<Address, RemoteTransportError> {
    Err(RemoteTransportError::new("the walk knows no other system".to_owned()))
  }

  fn send(&self, _: &Message, _: Option<&ActorRef>, _: RemoteActorRef<'_>) -> Result<(), RemoteTransportError> {
    Err(RemoteTransportError::new("the walk knows no other system".to_owned()))
  }

  fn send_system_message(&self, _: &SystemMessage, _: RemoteActorRef<'_>) -> Result<(), RemoteTransportError> {
    Err(RemoteTransportError::new("the walk knows no other system".to_owned()))
  }

  fn quarantine(&self, _address: &Address, _uid: Option<i64>, _reason: &str) {}

  fn system_uid(&self) -> i64 {
    1
  }

  fn shutdown(&self) -> Pin<Box<dyn Future<Output = Result<Done, RemoteTransportError>> + Send>> {
    Box::pin(ready(Ok(Done)))
  }
}

/// A system on its way up, or up, with a pool of four routees.
struct Host {
  /// The thread that starts the system, and what lets its transport listen.
  start: Option<(JoinHandle<ActorSystem>, Sender<()>)>,
  running: Option<ActorSystem>,
  system: WeakActorSystem,
  provider: Weak<dyn ActorRefProvider>,
  pool: ActorRef,
  listening: Arc<Listening>,
  told: Receivers,
}

impl Host {
  /// Starts a system up to the start of its transport, and creates the pool there.
  fn starting() -> Self {
    let (starts, started) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let (made, provider) = mpsc::channel();
    let released = Mutex::new(Some(released));
    let listening = Arc::new(Listening::default());
    let heard = Arc::clone(&listening);
    let factory = RemoteActorRefProviderFactory::new(Self::settings(), move |system| {
      let released = released.lock().expect("no panic").take().expect("the provider makes one transport");
      let (starts, released, listening) = (starts.clone(), Mutex::new(released), Arc::clone(&heard));
      Ok(Arc::new(HeldTransport { system, starts, released, listening }) as Arc<dyn RemoteTransport>)
    });
    let factory = move |local: LocalActorRefProvider| {
      let provider = factory.create(local)?;
      made.send(Arc::downgrade(&provider)).expect("the walk waits");
      Ok(provider)
    };
    let bootstrap = BootstrapSetup::new().with_actor_ref_provider_factory(ProviderSelection::Remote, Arc::new(factory));
    let setup = ActorSystemSetup::empty().with_setup(bootstrap).with_setup(ClockSetup::new(Arc::new(StoppedClock)));
    let boundary = Arc::new(TestBoundary::threadless());
    let start = thread::spawn(move || ActorSystem::try_with_setup("own", boundary, setup).expect("the system starts"));

    let limit = TestTime::dilated(LIMIT);
    let provider = provider.recv_timeout(limit).expect("the provider is made");
    let system = started.recv_timeout(limit).expect("the transport starts");
    let told = Receivers::default();
    note_dead_letters(&system, &told);
    let noted = Arc::clone(&told);
    let hashing = PoolKind::ConsistentHashing { virtual_nodes_factor: VIRTUAL_NODES };
    let pool = Props::new(move || Named(Arc::clone(&noted))).with_router(RouterConfig::new(hashing, ROUTEES.len()));
    let pool = system.system_actor_of(pool, "pool").expect("a free name");
    Self { start: Some((start, release)), running: None, system, provider, pool, listening, told }
  }

  fn settings() -> RemoteSettings {
    let advanced = AdvancedValues { dispatcher: INTERNAL_DISPATCHER_ID.to_owned(), ..AdvancedValues::default() };
    RemoteSettings {
      artery: ArterySettings::new(AdvancedSettings::new(advanced).expect("valid settings")),
      ..RemoteSettings::default()
    }
  }

  /// Lets the transport listen, and waits until the system runs.
  fn listen(&mut self) {
    let (start, release) = self.start.take().expect("the transport waits");
    release.send(()).expect("the transport waits");
    self.running = Some(start.join().expect("the system starts"));
  }

  /// Sends one message with `key`, and returns the name of the routee that got it, or `None` when it became a dead
  /// letter.
  fn route(&self, key: &str) -> Option<String> {
    self.pool.tell(ConsistentHashableEnvelope::new(TEXT.to_owned(), key), self.pool.no_sender());
    self.system.run_until_idle();
    let told = mem::take(&mut *self.told.lock().expect("no panic"));
    let [receiver] = told.as_slice() else { panic!("the message has one receiver, not {told:?}") };
    receiver.clone()
  }

  /// The address of the provider, as the model names it.
  fn address(&self) -> Value {
    let provider = self.provider.upgrade().expect("the system has its provider");
    let Some(address) = provider.default_address() else { return unit("Unavailable") };
    let name = match (address.host(), address.port()) {
      | (None, None) => "LocalAddress",
      | (Some("127.0.0.1"), Some(port)) if port == PORTS[0] => "FirstAddress",
      | (Some("127.0.0.1"), Some(port)) if port == PORTS[1] => "SecondAddress",
      | other => panic!("nobody has the address {other:?}"),
    };
    tagged("Available", &unit(name))
  }
}

impl Drop for Host {
  /// Ends a start that the walk left waiting. It fails then, and its thread ends with it.
  fn drop(&mut self) {
    if let Some((start, release)) = self.start.take() {
      drop(release);
      drop(start.join());
    }
  }
}

/// Notes each of the messages of the walk that becomes a dead letter from now on.
fn note_dead_letters(system: &WeakActorSystem, told: &Receivers) {
  let noted = Arc::clone(told);
  let subscriber = system.function_ref("dead-letters-of-the-walk", move |_, message| {
    let letter = message.downcast_ref::<DeadLetter>();
    if letter.and_then(|letter| letter.message().downcast_ref::<String>()).is_some_and(|text| text == TEXT) {
      noted.lock().expect("no panic").push(None);
    }
  });
  let events = system.event_stream().expect("the system runs");
  assert!(events.subscribe(Some(subscriber), EventClass::of::<DeadLetter>()));
}

fn unit(variant: &str) -> Value {
  tagged(variant, &Value::Null)
}

fn tagged(variant: &str, value: &Value) -> Value {
  json!({ "tag": variant, "value": value })
}

fn unrouted() -> Value {
  tagged("Answered", &unit("NoRoutee"))
}

fn placed_by(address: &str) -> Value {
  tagged("Answered", &tagged("PlacedBy", &unit(address)))
}

/// The routee that has `key` in a ring of the full texts below `address`, built apart from the router.
fn routee_of(key: &str, address: &str) -> &'static str {
  let texts = ROUTEES.map(|name| format!("{address}/system/pool/{name}"));
  let ring = ConsistentHash::new(texts, NonZeroU32::new(VIRTUAL_NODES).expect("a positive factor"));
  let text = ring.node_for_str(key).expect("a routee");
  ROUTEES.into_iter().find(|name| text.ends_with(name)).expect("a routee of the pool")
}

/// A key that has another routee in the ring of each address.
fn telling_key() -> String {
  let mut keys = (0..1000).map(|number| format!("key-{number}"));
  let differs = |key: &String| {
    ADDRESSES.iter().map(|(_, start)| routee_of(key, start)).collect::<BTreeSet<_>>().len() == ADDRESSES.len()
  };
  keys.find(differs).expect("the rings differ")
}

struct Walk {
  key: String,
  host: Option<Host>,
  placement: Value,
  /// What the messages of this walk got, without repetitions.
  answers: Vec<String>,
  /// The `answers` of all walks.
  seen: Seen,
}

type Seen = Rc<RefCell<BTreeSet<Vec<String>>>>;

impl Walk {
  fn new(seen: &Seen) -> Self {
    Self { key: telling_key(), host: None, placement: unit("NotAsked"), answers: Vec::new(), seen: Rc::clone(seen) }
  }

  fn host(&mut self) -> &mut Host {
    self.host.as_mut().expect("the walk begins with `init`")
  }

  fn route(&mut self) {
    let key = self.key.clone();
    let (answer, placement) = match self.host().route(&key) {
      | None => ("NoRoutee", unrouted()),
      | Some(name) => {
        let ring = ADDRESSES.iter().find(|(_, start)| routee_of(&key, start) == name);
        let (address, _) = ring.unwrap_or_else(|| panic!("no ring gives `{key}` to {name}"));
        (*address, placed_by(address))
      },
    };
    self.placement = placement;
    if self.answers.last().is_none_or(|last| last != answer) {
      self.answers.push(answer.to_owned());
      self.seen.borrow_mut().insert(self.answers.clone());
    }
  }
}

impl Replayed for Walk {
  /// A mutant changes what the walk expects. The router gets the same message.
  fn apply(&mut self, action: &str, _picks: &Picks<'_>) {
    match action {
      | "init" => {
        self.host = Some(Host::starting());
        self.placement = unit("NotAsked");
        self.answers.clear();
      },
      | "route" | "mutantRouteByStaleRing" | "mutantRouteBeforeTransport" => self.route(),
      | "transportListens" => self.host().listen(),
      | "transportMoves" => self.host().listening.begin(1),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  /// The ring itself is inside the router. The routee of the key shows which one it used.
  fn observe(&self) -> Value {
    let host = self.host.as_ref().expect("the walk begins with `init`");
    json!({ "state": { "placement": self.placement, "promise": { "address": host.address() } } })
  }
}

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("consistent_hashing_address {step}"),
    gen_config: RunConfig {
      spec: "../../actor/kernel/specs/boundary/consistent_hashing_address_boundary.qnt".into(),
      main: Some("consistent_hashing_address_boundary".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: "0x455".to_owned(),
    },
  }
}

const SAMPLES: usize = 20;
const STEPS: usize = 10;

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn consistent_hashing_address_matches_quint_spec() {
  let seen = Seen::default();
  let (driver, log) = drive("step", Walk::new(&seen));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "consistent_hashing_address_boundary/step")
  } else {
    run_test(driver, config("step"))
  };
  let actions = ["init", "route", "transportListens", "transportMoves"];
  assert_eq!(log.assert_followed(outcome), actions.map(str::to_owned).into());
  let whole = ["NoRoutee", "FirstAddress", "SecondAddress"].map(str::to_owned);
  assert!(seen.borrow().contains(whole.as_slice()), "a walk routes before, between and after the changes");
}

/// The stale ring outlives a move of the transport, and the early ring has the local address. The replay must stop at
/// the message that the model places by that ring, where the router takes the new address, or no routee at all.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn consistent_hashing_address_rejects_each_mutant() {
  for (action, model, router) in [
    ("mutantRouteByStaleRing", placed_by("FirstAddress"), placed_by("SecondAddress")),
    ("mutantRouteBeforeTransport", placed_by("LocalAddress"), unrouted()),
  ] {
    let step = format!("{action}Step");
    let (driver, log) = drive(&step, Walk::new(&Seen::default()));
    let outcome = if is_cache_mode() {
      replay_cached(driver, &format!("consistent_hashing_address_boundary/{step}"))
    } else {
      run_test(driver, config(&step))
    };
    log.assert_rejected(outcome, &[action], &["state.placement"]);
    let (at, expected, observed) = log.first_mismatch.take().expect("a mismatch");
    assert_eq!(at, action);
    let (expected, observed) = (&expected["state"]["placement"], &observed["state"]["placement"]);
    assert_eq!((expected, observed), (&model, &router), "`{action}`");
  }
}

/// The router says why it selects no routee, as the `catch` around the lazy `selfAddress` does
/// (`ConsistentHashing.scala:226-242`).
#[test]
fn a_router_warns_while_its_system_has_no_address() {
  let mut host = Host::starting();
  let warnings = Arc::new(Mutex::new(Vec::new()));
  let noted = Arc::clone(&warnings);
  let listener = host.system.function_ref("warnings-of-the-router", move |_, message| {
    let text = message.downcast_ref::<Warning>().and_then(LogEvent::message).map(ToString::to_string);
    noted.lock().expect("no panic").extend(text.filter(|text| text.contains("consistent hash key")));
  });
  let events = host.system.event_stream().expect("the system runs");
  assert!(events.subscribe(Some(listener), EventClass::of::<Warning>()));

  assert_eq!(host.route("a"), None);
  let warning = "Couldn't route message with consistent hash key [a] due to [defaultAddress not available yet]";
  assert_eq!(mem::take(&mut *warnings.lock().expect("no panic")), [warning]);
  host.listen();
  assert!(host.route("a").is_some());
  assert!(warnings.lock().expect("no panic").is_empty());
}
