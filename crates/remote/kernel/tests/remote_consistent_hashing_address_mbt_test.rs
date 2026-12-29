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
//! The provider gives the address of its transport once the transport listens. The transport of the test waits in its
//! start until the walk lets it listen, so a walk can route before and after that.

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
  cell::Cell,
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
    setup::{ActorSystemSetup, BootstrapSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props, ProviderSelection,
  },
  dispatch::{SystemMessage, INTERNAL_DISPATCHER_ID},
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
/// The start of each path in the system, by the address that the provider gives.
const LOCAL: &str = "fraktor://own";
const TRANSPORT: &str = "fraktor://own@127.0.0.1:25520";

struct StoppedClock;

impl Clock for StoppedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

/// Notes its name for each message.
struct Named(Arc<Mutex<Vec<String>>>);

impl Actor for Named {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("no panic").push(context.self_ref().path().name().to_owned());
    Ok(())
  }
}

/// A transport that listens once it is told to. The start of its system waits until then.
struct HeldTransport {
  system: WeakActorSystem,
  starts: Sender<WeakActorSystem>,
  released: Mutex<Receiver<()>>,
  listening: OnceLock<Address>,
}

impl RemoteTransport for HeldTransport {
  fn start(&self) -> Result<(), RemoteTransportError> {
    let ended = || RemoteTransportError::new("the walk has ended".to_owned());
    self.starts.send(self.system.clone()).map_err(|_| ended())?;
    self.released.lock().expect("no panic").recv().map_err(|_| ended())?;
    self.listening.get_or_init(|| Address::with_host_port("fraktor", "own", "127.0.0.1", 25520));
    Ok(())
  }

  fn addresses(&self) -> &[Address] {
    self.listening.get().map_or(&[], slice::from_ref)
  }

  fn default_address(&self) -> Option<&Address> {
    self.listening.get()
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
  told: Arc<Mutex<Vec<String>>>,
}

impl Host {
  /// Starts a system up to the start of its transport, and creates the pool there.
  fn starting() -> Self {
    let (starts, started) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let (made, provider) = mpsc::channel();
    let released = Mutex::new(Some(released));
    let factory = RemoteActorRefProviderFactory::new(Self::settings(), move |system| {
      let released = released.lock().expect("no panic").take().expect("the provider makes one transport");
      let (starts, released) = (starts.clone(), Mutex::new(released));
      Ok(Arc::new(HeldTransport { system, starts, released, listening: OnceLock::new() }) as Arc<dyn RemoteTransport>)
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
    let told = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&told);
    let hashing = PoolKind::ConsistentHashing { virtual_nodes_factor: VIRTUAL_NODES };
    let pool = Props::new(move || Named(Arc::clone(&noted))).with_router(RouterConfig::new(hashing, ROUTEES.len()));
    let pool = system.system_actor_of(pool, "pool").expect("a free name");
    Self { start: Some((start, release)), running: None, system, provider, pool, told }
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

  /// Sends one message with `key`, and returns the name of the routee that got it.
  fn route(&self, key: &str) -> String {
    self.pool.tell(ConsistentHashableEnvelope::new((), key), self.pool.no_sender());
    self.system.run_until_idle();
    let told = mem::take(&mut *self.told.lock().expect("no panic"));
    let [name] = told.as_slice() else { panic!("one routee gets the message, not {told:?}") };
    name.clone()
  }

  /// The start of the paths that the address of the provider gives.
  fn address(&self) -> Value {
    let provider = self.provider.upgrade().expect("the system has its provider");
    let address = provider.default_address();
    match (address.host(), address.port()) {
      | (None, None) => unit("LocalAddress"),
      | (Some("127.0.0.1"), Some(25520)) => unit("TransportAddress"),
      | other => panic!("nobody has the address {other:?}"),
    }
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

fn unit(variant: &str) -> Value {
  json!({ "tag": variant, "value": null })
}

fn placed_by(address: &str) -> Value {
  json!({ "tag": "PlacedBy", "value": unit(address) })
}

/// The routee that has `key` in a ring of the full texts below `address`, built apart from the router.
fn routee_of(key: &str, address: &str) -> &'static str {
  let texts = ROUTEES.map(|name| format!("{address}/system/pool/{name}"));
  let ring = ConsistentHash::new(texts, NonZeroU32::new(VIRTUAL_NODES).expect("a positive factor"));
  let text = ring.node_for_str(key).expect("a routee");
  ROUTEES.into_iter().find(|name| text.ends_with(name)).expect("a routee of the pool")
}

/// A key that has another routee in the ring of the local address than in the ring of the transport's.
fn telling_key() -> String {
  let mut keys = (0..100).map(|number| format!("key-{number}"));
  keys.find(|key| routee_of(key, LOCAL) != routee_of(key, TRANSPORT)).expect("the two rings differ")
}

struct Walk {
  key: String,
  host: Option<Host>,
  placement: Value,
  /// Whether the pool routed before the transport listened, in this walk.
  routed_early: bool,
  /// Whether any walk routed before and after that.
  crossed: Rc<Cell<bool>>,
}

impl Walk {
  fn new(crossed: &Rc<Cell<bool>>) -> Self {
    let placement = unit("NotRouted");
    Self { key: telling_key(), host: None, placement, routed_early: false, crossed: Rc::clone(crossed) }
  }

  fn host(&mut self) -> &mut Host {
    self.host.as_mut().expect("the walk begins with `init`")
  }

  fn route(&mut self) {
    let key = self.key.clone();
    let name = self.host().route(&key);
    self.placement = if name == routee_of(&key, LOCAL) {
      placed_by("LocalAddress")
    } else {
      assert_eq!(name, routee_of(&key, TRANSPORT), "`{key}` has a place in one of the two rings");
      placed_by("TransportAddress")
    };
    if self.host().start.is_some() {
      self.routed_early = true;
    } else if self.routed_early {
      self.crossed.set(true);
    }
  }
}

impl Replayed for Walk {
  /// The mutant changes what the walk expects. The router gets the same message.
  fn apply(&mut self, action: &str, _picks: &Picks<'_>) {
    match action {
      | "init" => {
        self.host = Some(Host::starting());
        self.placement = unit("NotRouted");
        self.routed_early = false;
      },
      | "route" | "mutantRouteByStaleRing" => self.route(),
      | "transportListens" => self.host().listen(),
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
const STEPS: usize = 8;

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn consistent_hashing_address_matches_quint_spec() {
  let crossed = Rc::default();
  let (driver, log) = drive("step", Walk::new(&crossed));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "consistent_hashing_address_boundary/step")
  } else {
    run_test(driver, config("step"))
  };
  let actions = ["init", "route", "transportListens"];
  assert_eq!(log.assert_followed(outcome), actions.map(str::to_owned).into());
  assert!(crossed.get(), "a walk routes before and after the transport listens");
}

/// The mutant keeps the ring from before the transport listened. The replay must stop at the first message after that,
/// where the model still places it by the local address and the router by the transport's.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn consistent_hashing_address_rejects_the_stale_ring() {
  let action = "mutantRouteByStaleRing";
  let crossed = Rc::default();
  let (driver, log) = drive("mutantRouteByStaleRingStep", Walk::new(&crossed));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "consistent_hashing_address_boundary/mutantRouteByStaleRingStep")
  } else {
    run_test(driver, config("mutantRouteByStaleRingStep"))
  };
  log.assert_rejected(outcome, &[action], &["state.placement"]);
  let (at, model, code) = log.first_mismatch.take().expect("a mismatch");
  assert_eq!(at, action);
  let (model, code) = (&model["state"]["placement"], &code["state"]["placement"]);
  assert_eq!((model, code), (&placed_by("LocalAddress"), &placed_by("TransportAddress")));
}
