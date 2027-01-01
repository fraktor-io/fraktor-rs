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

//! Replays `../kernel/specs/interface/consistent_hash_key_contract.qnt` on a real actor system: a
//! consistent-hashing pool gets messages whose keys have a serializer, have none, or break it.

mod support {
  mod hash_keys;
  mod replay_trail;
  pub(super) use hash_keys::{with_key_serializer, MsgKey, PanickingKey, RefusedKey, UnboundKey};
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::mem;
use std::num::NonZeroU32;
use std::rc::Rc;
use std::result::Result as StdResult;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{LogEvent, Warning};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::consistent_hashing::{
  ConsistentHashKey, ConsistentHashMapping, ConsistentHashable, ConsistentHashableEnvelope,
};
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_kernel::kernel::routing::ConsistentHash;
use fraktor_actor_kernel::kernel::serialization::NullSerializer;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{differences_after, with_key_serializer, Compared, Differences, Fields, Trail};
use support::{MsgKey, PanickingKey, RefusedKey, UnboundKey};

const SPEC: &str = "../kernel/specs/interface/consistent_hash_key_contract.qnt";
const MODULE: &str = "consistent_hash_key_contract";
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (60, 8);
const ROUTEES: usize = 5;
const VIRTUAL_NODES: u32 = 10;

/// The `Key` of the model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Key {
  #[serde(rename = "BytesKey")]
  Bytes,
  #[serde(rename = "StringKey")]
  String,
  #[serde(rename = "BoundKey")]
  Bound,
  #[serde(rename = "UnboundKey")]
  Unbound,
  #[serde(rename = "RefusedKey")]
  Refused,
  #[serde(rename = "ThrowingKey")]
  Throwing,
  #[serde(rename = "NullKey")]
  Null,
}

impl Key {
  fn hash_key(self, name: &str) -> ConsistentHashKey {
    match self {
      | Self::Bytes => name.as_bytes().into(),
      | Self::String => name.into(),
      | Self::Bound => ConsistentHashKey::of(MsgKey::new(name)),
      | Self::Unbound => ConsistentHashKey::of(UnboundKey),
      | Self::Refused => ConsistentHashKey::of(RefusedKey),
      | Self::Throwing => ConsistentHashKey::of(PanickingKey),
      | Self::Null => ConsistentHashKey::of(NullSerializer::null_message()),
    }
  }
}

/// The `Source` of the model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Source {
  #[serde(rename = "FromMapping")]
  Mapping,
  #[serde(rename = "FromMessage")]
  Message,
  #[serde(rename = "FromEnvelope")]
  Envelope,
}

/// The `Answer` of the model.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  #[default]
  NotAsked,
  NoRoutee,
  OwnerOfBytes,
  OwnerOfString,
  OwnerOfWireBytes,
}

/// The `Seen` of the model.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
struct Seen {
  answer: Answer,
  warned: i64,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("answer", format!("{:?}", self.answer)), ("warned", self.warned.to_string())]
  }
}

/// A message whose key the hash mapping of the pool finds.
struct Mapped(ConsistentHashKey);

/// A message that has its key itself.
struct Hashable(ConsistentHashKey);

impl ConsistentHashable for Hashable {
  fn consistent_hash_key(&self) -> ConsistentHashKey {
    self.0.clone()
  }
}

/// Notes the path of the routee that gets a message.
struct Noting(Arc<Mutex<Vec<String>>>);

impl Actor for Noting {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> StdResult<(), ActorError> {
    self.0.lock().unwrap().push(context.self_ref().path().to_string());
    Ok(())
  }
}

/// A pool and a key name whose bytes, string and serialized form have three different routees.
struct Scene {
  system: ActorSystem,
  pool: ActorRef,
  name: String,
  /// The routee for each of the three, with the answer that it stands for.
  owners: Vec<(String, Answer)>,
  received: Arc<Mutex<Vec<String>>>,
  warned: Arc<Mutex<i64>>,
}

impl Scene {
  fn new(has_routees: bool) -> Self {
    let setup = with_key_serializer(ActorSystemSetup::empty());
    let mut system = ActorSystem::with_setup("ConsistentHashKeyMbt", Arc::new(ChannelBoundary::new()), setup);
    let warned = Arc::new(Mutex::new(0));
    let listener = system.function_ref("warnings", {
      let warned = Arc::clone(&warned);
      move |_, message| {
        let text = message.downcast_ref::<Warning>().and_then(LogEvent::message).unwrap_or_default();
        *warned.lock().unwrap() += i64::from(text.starts_with("Couldn't route message with consistent hash key ["));
      }
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>()));
    let received = Arc::new(Mutex::new(Vec::new()));
    let noted = Arc::clone(&received);
    let mapping =
      ConsistentHashMapping::new(|message| message.downcast_ref::<Mapped>().map(|message| message.0.clone()));
    let size = if has_routees { ROUTEES } else { 0 };
    let hashing = PoolKind::ConsistentHashing { virtual_nodes_factor: VIRTUAL_NODES };
    let pool = RouterConfig::new(hashing, size).with_hash_mapping(mapping);
    let pool = system.actor_of(Props::new(move || Noting(Arc::clone(&noted))).with_router(pool));
    system.run_until_idle();
    let (name, owners) = Self::telling_name(&system, &pool);
    Self { system, pool, name, owners, received, warned }
  }

  /// Finds the name on a ring built apart from the router. Every pool of the replay has the same ring.
  fn telling_name(system: &ActorSystem, pool: &ActorRef) -> (String, Vec<(String, Answer)>) {
    let children = ["$a", "$b", "$c", "$d", "$e"];
    assert_eq!(children.len(), ROUTEES);
    let root = pool.path().to_string_with_address(system.dead_letters().path().root().address());
    let factor = NonZeroU32::new(VIRTUAL_NODES).expect("a positive factor");
    let ring = ConsistentHash::new(children.map(|child| format!("{root}/{child}")), factor);
    (0..1000)
      .map(|number| format!("key-{number}"))
      .find_map(|name| {
        let owner = |node: Option<&String>| node.expect("a routee").clone();
        let owners = vec![
          (owner(ring.node_for_bytes(name.as_bytes())), Answer::OwnerOfBytes),
          (owner(ring.node_for_str(&name)), Answer::OwnerOfString),
          (owner(ring.node_for_bytes(&MsgKey::wire_bytes(&name))), Answer::OwnerOfWireBytes),
        ];
        let different: BTreeSet<_> = owners.iter().map(|(path, _)| path.clone()).collect();
        (different.len() == owners.len()).then_some((name, owners))
      })
      .expect("a name with three routees")
  }

  fn route(&mut self, source: Source, key: Key) -> Seen {
    let key = key.hash_key(&self.name);
    let message = match source {
      | Source::Mapping => Message::new(Mapped(key)),
      | Source::Message => Message::from_hashable(Hashable(key)),
      | Source::Envelope => Message::new(ConsistentHashableEnvelope::new("in an envelope", key)),
    };
    self.pool.tell(message, self.pool.no_sender());
    self.system.run_until_idle();
    let answer = match mem::take(&mut *self.received.lock().unwrap()).as_slice() {
      | [] => Answer::NoRoutee,
      | [path] => self.owners.iter().find(|(owner, _)| owner == path).expect("the owner of one of the three").1,
      | several => panic!("one routee gets the message, not {several:?}"),
    };
    Seen { answer, warned: mem::take(&mut *self.warned.lock().unwrap()) }
  }
}

#[derive(Default)]
struct KeyDriver {
  scene: Option<Scene>,
  seen: Seen,
  trail: Rc<RefCell<Trail>>,
  routed: Rc<RefCell<BTreeSet<(Source, Key)>>>,
}

fn picked<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let pick = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("a walk picks `{name}`")))?;
  Ok(T::deserialize(pick.clone())?)
}

impl ReplayDriver for KeyDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  /// A mutant changes what the walk expects. The router gets the key of the rule that it breaks.
  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.scene = Some(Scene::new(picked(step, "hasRoutees")?));
      self.seen = Seen::default();
      return Ok(());
    }
    let (source, key) = match action {
      | "route" => (picked(step, "source")?, picked(step, "key")?),
      | "mutantHashesTheText" | "mutantFailsSilently" | "mutantRoutesAFailedKey" | "mutantWarnsWithoutRoutees" => {
        (Source::Envelope, picked(step, "wrong")?)
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    };
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    self.seen = scene.route(source, key);
    self.routed.borrow_mut().insert((source, key));
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Compared::observed(self.seen, &self.trail))
  }
}

impl Driver for KeyDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<KeyDriver> for Compared<Seen> {
  fn from_driver(driver: &KeyDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays walks of `step`. Returns the keys that were routed and where the router left the model.
fn replay(step: &str, mode: ReplayMode) -> (BTreeSet<(Source, Key)>, Differences) {
  let driver = KeyDriver::default();
  let (trail, routed) = (Rc::clone(&driver.trail), Rc::clone(&driver.routed));
  let config = Config {
    test_name: format!("{MODULE}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODULE.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x3564".to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "`{step}`: every step of every walk is replayed");
  (routed.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (routed, differences) = replay("step", mode);
  assert_eq!(differences, Differences::new(), "the router leaves the model");
  assert_eq!(routed.len(), 3 * 7, "every key comes from every source, got {routed:?}");
}

/// The router leaves each broken model at its own step, with exactly this answer or count.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (mutant, field, model, router) in [
    ("mutantHashesTheText", "answer", "OwnerOfString", "OwnerOfWireBytes"),
    ("mutantFailsSilently", "warned", "0", "1"),
    ("mutantRoutesAFailedKey", "answer", "OwnerOfWireBytes", "NoRoutee"),
    ("mutantWarnsWithoutRoutees", "warned", "1", "0"),
  ] {
    let (_, differences) = replay(&format!("{mutant}Step"), mode);
    assert_eq!(differences, differences_after(mutant, &[(field, model, router)]));
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_hash_key_matches_the_model() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_hash_key_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn the_hash_key_matches_the_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn the_hash_key_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
