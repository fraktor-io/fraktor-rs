// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay of `specs/interface/remote_actor_ref_resolve_cache_contract.qnt` on the serializer that reads
//! references for a real actor system (#2803).

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
  pattern::AskFuture,
  serialization::{Serialization, SerializationExtension},
};
use fraktor_remote_kernel::kernel::{control::ProtoWriter, serialization::MiscMessageSerializer};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::support::{
  drive, is_cache_mode, replay_cached, start_system, ComparedState, Log, Picks, ReplayDriver, Replayed,
};

const USER: &str = "pekko://serializers@127.0.0.1:25520/user/";

/// The hash of `org/apache/pekko/util/Unsafe.java:111-145`, written again here: the replay needs
/// paths for given slots, and a product with another hash would then put them elsewhere.
fn fast_hash(text: &str) -> i32 {
  let (mut s0, mut s1) = (391_408_i64, 601_258_i64);
  for character in text.bytes() {
    let mut x = s0 ^ i64::from(character);
    let mut y = s1;
    s0 = y;
    x ^= x << 23;
    y ^= ((y as u64) >> 26) as i64;
    x ^= ((x as u64) >> 17) as i64;
    s1 = x ^ y;
  }
  s0.wrapping_add(s1) as i32
}

/// Actors whose paths have the hashes that the spec gives them. It needs the 11 lowest bits only.
const NAMES: [(&str, &str, i32); 4] =
  [("first", "4JkJ4V", 1023), ("second", "MklOdj", 1023), ("neighbour", "Mt_8Gf", 0), ("frequent", "P18dUj", 511)];

fn names() -> BTreeMap<String, String> {
  let named = NAMES.map(|(key, name, hash)| {
    assert_eq!(fast_hash(&format!("{USER}{name}")) & 2047, hash, "{key}");
    (key.to_owned(), name.to_owned())
  });
  named.into()
}

/// Keeps the address that an answer to its last message goes to.
#[derive(Clone, Default)]
struct Asked(Arc<Mutex<Option<ActorRef>>>);

impl Actor for Asked {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    *self.0.lock().expect("one thread") = Some(context.sender());
    Ok(())
  }
}

struct Harness {
  system: ActorSystem,
  serialization: Arc<Serialization>,
  names: BTreeMap<String, String>,
  /// The actors that have lived at each path, in the order in which they were started.
  actors: BTreeMap<String, Vec<ActorRef>>,
  question: AskFuture,
  resolved: usize,
}

impl Harness {
  fn new() -> Self {
    let mut system = start_system();
    let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
    let names = names();
    let reply_to = Asked::default();
    let asked = reply_to.clone();
    let question = system.actor_of(Props::new(move || asked.clone())).ask("a question");
    system.run_until_idle();
    let address = reply_to.0.lock().expect("one thread").take().expect("the address of the reply");
    let mut harness = Self {
      system,
      serialization,
      names: names.clone(),
      actors: BTreeMap::from([("question".to_owned(), vec![address])]),
      question,
      resolved: 0,
    };
    names.keys().for_each(|key| harness.start(key));
    harness
  }

  fn start(&mut self, key: &str) {
    if self.actors.get(key).and_then(|actors| actors.last()).is_some_and(|actor| !actor.is_terminated()) {
      self.stop(key);
    }
    let actor = self.system.actor_of_named(Props::new(Asked::default), self.names[key].as_str()).expect("a free name");
    self.system.run_until_idle();
    self.actors.entry(key.to_owned()).or_default().push(actor);
  }

  fn stop(&mut self, key: &str) {
    let actor = self.actors[key].last().expect("the actor that lives there").clone();
    if key == "question" {
      actor.tell("the answer", actor.no_sender());
      assert!(self.question.is_completed(), "the ask is answered");
    } else {
      self.system.stop(&actor);
    }
    self.system.run_until_idle();
  }

  fn resolve(&mut self, key: &str) {
    let path = match self.names.get(key) {
      | Some(name) => format!("{USER}{name}"),
      | None => self.actors[key][0].path().to_string(),
    };
    let mut bytes = ProtoWriter::new();
    bytes.bytes::<1>(path.as_bytes());
    let message =
      self.serialization.deserialize(&bytes.finish(), MiscMessageSerializer::DEFAULT_ID, "G").expect("a reference");
    let reference = message.downcast_ref::<ActorRef>().expect("a reference");
    self.resolved = self.actors[key].iter().position(|actor| actor == reference).map_or(0, |index| index + 1);
  }
}

impl Drop for Harness {
  fn drop(&mut self) {
    self.system.terminate();
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | init if init.starts_with("init") => {
        *self = Self::new();
        self.resolve("frequent");
      },
      | "resolve" => self.resolve(&picks.get::<String>("path")),
      | "letAge" => (0..picks.get::<usize>("times")).for_each(|_| self.resolve("frequent")),
      | "stop" => self.stop(&picks.get::<String>("path")),
      | "start" => self.start(&picks.get::<String>("path")),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    json!({ "resolved": self.resolved })
  }
}

/// What the walks of a mutant showed.
#[derive(Debug, Default)]
struct Walks {
  replayed: usize,
  /// Whether the current walk has parted from the code, so that the rest of it says nothing more.
  has_diverged: bool,
  /// Where the walks first parted from the code: the action, and the values that differ after it.
  divergences: BTreeSet<(String, BTreeSet<String>)>,
}

/// Replays every walk, even after one has diverged. `run_test` stops at the first difference it is told
/// of, and it reads the walks in the order of the file system.
struct EveryWalk {
  driver: ReplayDriver<Harness>,
  log: Log,
  walks: Rc<RefCell<Walks>>,
}

impl EveryWalk {
  fn new(init: &str) -> (Self, Rc<RefCell<Walks>>) {
    let (driver, log) = drive(init, Harness::new());
    let walks = Rc::default();
    (Self { driver, log, walks: Rc::clone(&walks) }, walks)
  }
}

impl Driver for EveryWalk {
  type State = NotedState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    let mut walks = self.walks.borrow_mut();
    if step.action_taken.starts_with("init") {
      walks.replayed += 1;
      walks.has_diverged = false;
    }
    if walks.has_diverged {
      return Ok(());
    }
    Driver::step(&mut self.driver, step)
  }
}

/// A state that notes a difference instead of reporting it.
#[derive(Debug, Deserialize)]
#[serde(from = "Value")]
struct NotedState {
  state: ComparedState,
  notes: Option<(Log, Rc<RefCell<Walks>>)>,
}

impl From<Value> for NotedState {
  fn from(state: Value) -> Self {
    Self { state: state.into(), notes: None }
  }
}

impl State<EveryWalk> for NotedState {
  fn from_driver(driver: &EveryWalk) -> ReplayResult<Self> {
    let notes = Some((driver.log.clone(), Rc::clone(&driver.walks)));
    Ok(Self { state: ComparedState::from_driver(&driver.driver)?, notes })
  }
}

impl PartialEq for NotedState {
  fn eq(&self, other: &Self) -> bool {
    let (log, walks) = self.notes.as_ref().or(other.notes.as_ref()).expect("one side is the code under test");
    let mut walks = walks.borrow_mut();
    if !walks.has_diverged && self.state != other.state {
      walks.has_diverged = true;
      walks.divergences.insert((log.action.borrow().clone(), log.differing.borrow().clone()));
    }
    true
  }
}

/// Half the slots show only after five steps in one order, which takes more walks to meet.
fn config(init: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_actor_ref_resolve_cache {init}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_actor_ref_resolve_cache_contract.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(if init == "initHasHalfTheSlots" { 120 } else { 30 }),
      max_steps: Some(50),
      seed: "0x2803".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_actor_ref_resolve_cache_matches_quint_spec() {
  let (driver, log) = drive("init", Harness::new());
  let outcome = if is_cache_mode() {
    replay_cached(driver, "remote_actor_ref_resolve_cache_contract/init")
  } else {
    run_test(driver, config("init"))
  };
  assert_eq!(log.assert_followed(outcome), ["init", "letAge", "resolve", "start", "stop"].map(str::to_owned).into());
}

/// Every walk below breaks one rule. Only a resolution shows which actor a path leads to, so each walk
/// that parts from the code must do so at one, on the actor it led to. A random walk need not meet the
/// broken rule, but one of them must.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_actor_ref_resolve_cache_rejects_each_mutant() {
  for init in [
    "initHasHalfTheSlots",
    "initHasTwiceTheSlots",
    "initEvictsTooEarly",
    "initEvictsTooLate",
    "initForgetsTheUse",
    "initKeepsNobody",
    "initKeepsTheTemporary",
  ] {
    if is_cache_mode() {
      let (driver, log) = drive(init, Harness::new());
      let outcome = replay_cached(driver, &format!("remote_actor_ref_resolve_cache_contract/{init}"));
      log.assert_rejected(outcome, &["resolve"], &["resolved"]);
      continue;
    }
    let config = config(init);
    let samples = config.gen_config.max_samples;
    let (driver, walks) = EveryWalk::new(init);
    if let Err(error) = run_test(driver, config) {
      panic!("`{init}` stopped the replay: {error:#}");
    }
    let walks = walks.take();
    assert_eq!(Some(walks.replayed), samples, "`{init}`: every generated walk is replayed");
    let at_a_resolution = ("resolve".to_owned(), BTreeSet::from(["resolved".to_owned()]));
    assert_eq!(walks.divergences, BTreeSet::from([at_a_resolution]), "`{init}`");
  }
}
