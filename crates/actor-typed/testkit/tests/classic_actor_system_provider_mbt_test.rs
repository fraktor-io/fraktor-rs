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

//! MBT replay of `crates/actor-typed/kernel/specs/interface/classic_actor_system_provider_contract.qnt`
//! (#1881) against a classic and a typed actor system, both driven only
//! through `ClassicActorSystemProvider`.

use std::{
  collections::{BTreeMap, BTreeSet},
  ptr,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem as ClassicActorSystem,
  extension::{Extension, ExtensionError, ExtensionId},
  ClassicActorSystemProvider, Props,
};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors};
use serde::Deserialize;

const PROVIDERS: [&str; 2] = ["classic", "typed"];

#[derive(Debug)]
struct CountedExtension;

impl Extension for CountedExtension {}

struct CountedId {
  creations: Arc<AtomicUsize>,
}

impl ExtensionId for CountedId {
  type Ext = CountedExtension;

  fn create_extension(&self, _system: &mut ClassicActorSystem) -> Result<CountedExtension, ExtensionError> {
    self.creations.fetch_add(1, Ordering::SeqCst);
    Ok(CountedExtension)
  }
}

#[derive(Debug)]
struct FailingExtension;

impl Extension for FailingExtension {}

struct FailingId {
  creations: Arc<AtomicUsize>,
}

impl ExtensionId for FailingId {
  type Ext = FailingExtension;

  fn create_extension(&self, _system: &mut ClassicActorSystem) -> Result<FailingExtension, ExtensionError> {
    self.creations.fetch_add(1, Ordering::SeqCst);
    Err(ExtensionError::new("TestException", "creation fails"))
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
  terminated: BTreeMap<String, bool>,
  ext_state: BTreeMap<String, BTreeMap<String, u8>>,
  creations: BTreeMap<String, BTreeMap<String, usize>>,
  system_actors: BTreeMap<String, Vec<String>>,
  last_provider: String,
  last_result: String,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  #[serde(flatten)]
  state: Snapshot,
}

/// The extension ids and the system actors of one provider.
struct Side {
  counted: CountedId,
  failing: FailingId,
  first: Option<Arc<CountedExtension>>,
  actors: BTreeSet<String>,
}

impl Side {
  fn new() -> Self {
    Self {
      counted: CountedId { creations: Arc::new(AtomicUsize::new(0)) },
      failing: FailingId { creations: Arc::new(AtomicUsize::new(0)) },
      first: None,
      actors: BTreeSet::new(),
    }
  }
}

fn ext_state<E: ExtensionId>(provider: &dyn ClassicActorSystemProvider, id: &E) -> u8 {
  match provider.classic_system().extension(id) {
    | Ok(_) => 1,
    | Err(error) if error.cause_name() == "ExtensionNotRegistered" => 0,
    | Err(_) => 2,
  }
}

fn result_of(state: u8) -> &'static str {
  match state {
    | 0 => "notRegistered",
    | 1 => "created",
    | 2 => "failed",
    | other => panic!("unknown extension state {other}"),
  }
}

/// Splits `register("classic", "counted")` into the action's name, its
/// provider and its second argument.
fn parse_call(action: &str) -> (&str, &str, &str) {
  let (verb, rest) = action.split_once('(').unwrap_or_else(|| panic!("unknown action: {action}"));
  let args: Vec<&str> = rest.trim_end_matches(')').split(',').map(|arg| arg.trim().trim_matches('"')).collect();
  match args.as_slice() {
    | [provider] => (verb, provider, ""),
    | [provider, argument] => (verb, provider, argument),
    | _ => panic!("unexpected arguments: {action}"),
  }
}

struct Harness {
  classic: ClassicActorSystem,
  typed: ActorSystem<()>,
  classic_uid: i64,
  typed_uid: i64,
  sides: BTreeMap<&'static str, Side>,
  last_provider: String,
  last_result: String,
}

impl Harness {
  fn new(run: &str) -> Self {
    let classic = ClassicActorSystem::new(&format!("ProviderMbtClassic{run}"), Arc::new(ChannelBoundary::new()));
    let typed =
      ActorSystem::new(Behaviors::empty::<()>(), &format!("ProviderMbtTyped{run}"), Arc::new(ChannelBoundary::new()));
    let classic_uid = classic.uid();
    let typed_uid = typed.classic().uid();
    let sides = PROVIDERS.iter().map(|p| (*p, Side::new())).collect();
    Self {
      classic,
      typed,
      classic_uid,
      typed_uid,
      sides,
      last_provider: "classic".to_owned(),
      last_result: "none".to_owned(),
    }
  }

  fn provider(&mut self, name: &str) -> (&mut dyn ClassicActorSystemProvider, &mut Side) {
    let side = self.sides.get_mut(name).unwrap_or_else(|| panic!("unknown provider {name}"));
    match name {
      | "classic" => (&mut self.classic, side),
      | "typed" => (&mut self.typed, side),
      | other => panic!("unknown provider {other}"),
    }
  }

  fn step(&mut self, action: &str) {
    if action == "init" {
      return;
    }
    let (verb, name, argument) = parse_call(action);
    let (provider, side) = self.provider(name);
    let result = match (verb, argument) {
      | ("register", "counted") => match side.counted.get(provider) {
        | Ok(extension) => {
          let first = side.first.get_or_insert_with(|| Arc::clone(&extension));
          if Arc::ptr_eq(first, &extension) {
            "created"
          } else {
            "createdAnother"
          }
        },
        | Err(_) => "failed",
      },
      | ("register", "failing") => match side.failing.get(provider) {
        | Ok(_) => "created",
        | Err(_) => "failed",
      },
      | ("lookup", "counted") => result_of(ext_state(provider, &side.counted)),
      | ("lookup", "failing") => result_of(ext_state(provider, &side.failing)),
      | ("spawn", actor) => match provider.classic_system_mut().system_actor_of(Props::empty(), actor) {
        | Ok(_) => {
          side.actors.insert(actor.to_owned());
          "spawned"
        },
        | Err(_) if provider.classic_system().is_terminated() => "refused",
        | Err(_) => "taken",
      },
      | ("terminate", "") => {
        let _termination = provider.classic_system_mut().terminate();
        provider.classic_system_mut().run_until_idle();
        "terminated"
      },
      | _ => panic!("unknown action: {action}"),
    };
    self.last_provider = name.to_owned();
    self.last_result = result.to_owned();
  }

  fn observe(&mut self) -> Snapshot {
    // The provider answers the system behind it at every step.
    assert!(ptr::eq(self.classic.classic_system(), &self.classic));
    assert!(ptr::eq(self.typed.classic_system(), self.typed.classic()));
    assert_eq!(self.classic.classic_system().uid(), self.classic_uid);
    assert_eq!(self.typed.classic_system().uid(), self.typed_uid);

    let mut snapshot = Snapshot {
      terminated: BTreeMap::new(),
      ext_state: BTreeMap::new(),
      creations: BTreeMap::new(),
      system_actors: BTreeMap::new(),
      last_provider: self.last_provider.clone(),
      last_result: self.last_result.clone(),
    };
    for name in PROVIDERS {
      let (provider, side) = self.provider(name);
      let provider: &dyn ClassicActorSystemProvider = provider;
      snapshot.terminated.insert(name.to_owned(), provider.classic_system().is_terminated());
      snapshot.ext_state.insert(
        name.to_owned(),
        BTreeMap::from([
          ("counted".to_owned(), ext_state(provider, &side.counted)),
          ("failing".to_owned(), ext_state(provider, &side.failing)),
        ]),
      );
      snapshot.creations.insert(
        name.to_owned(),
        BTreeMap::from([
          ("counted".to_owned(), side.counted.creations.load(Ordering::SeqCst)),
          ("failing".to_owned(), side.failing.creations.load(Ordering::SeqCst)),
        ]),
      );
      snapshot.system_actors.insert(name.to_owned(), side.actors.iter().cloned().collect());
    }
    snapshot
  }
}

/// The first step at which the implementation and the model disagree.
#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  action: String,
  expected: Snapshot,
  actual: Snapshot,
}

fn replay(json: &str) -> Result<(), Box<Divergence>> {
  let traces: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("valid trace json");
  for (name, frames) in traces {
    let mut harness = Harness::new(&name);
    for (index, frame) in frames.into_iter().enumerate() {
      harness.step(&frame.action);
      let actual = harness.observe();
      if actual != frame.state {
        return Err(Box::new(Divergence {
          run: name,
          step: index,
          action: frame.action,
          expected: frame.state,
          actual,
        }));
      }
    }
  }
  Ok(())
}

#[test]
fn classic_actor_system_provider_replays_the_runs() {
  let json = include_str!("classic_actor_system_provider_traces.json");
  if let Err(divergence) = replay(json) {
    panic!("the implementation diverged from the model: {divergence:?}");
  }
}

#[test]
fn classic_actor_system_provider_rejects_recreating_the_extension() {
  let json = include_str!("classic_actor_system_provider_recreates_extension_traces.json");
  let Divergence { run, step, action, expected, actual } =
    *replay(json).expect_err("recreates_extension must diverge from the registry");
  assert_eq!((run.as_str(), step, action.as_str()), ("registerAndLookUpTest", 3, "register(\"classic\", \"counted\")"));
  assert_eq!(expected.creations["classic"]["counted"], 2);
  assert_eq!(actual.creations["classic"]["counted"], 1);
}

#[test]
fn classic_actor_system_provider_rejects_a_shared_registry() {
  let json = include_str!("classic_actor_system_provider_shared_registry_traces.json");
  let Divergence { run, step, action, expected, actual } =
    *replay(json).expect_err("shared_registry must diverge from the systems' own registries");
  assert_eq!((run.as_str(), step, action.as_str()), ("registerAndLookUpTest", 2, "register(\"classic\", \"counted\")"));
  assert_eq!(expected.ext_state["typed"]["counted"], 1);
  assert_eq!(actual.ext_state["typed"]["counted"], 0);
}

#[test]
fn classic_actor_system_provider_rejects_spawning_after_termination() {
  let json = include_str!("classic_actor_system_provider_spawns_after_terminate_traces.json");
  let Divergence { run, step, action, expected, actual } =
    *replay(json).expect_err("spawns_after_terminate must diverge from a terminated system");
  assert_eq!((run.as_str(), step, action.as_str()), ("systemActorsAndTerminationTest", 6, "spawn(\"typed\", \"b\")"));
  assert_eq!(expected.last_result, "spawned");
  assert_eq!(actual.last_result, "refused");
}
