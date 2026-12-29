// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the local_receptionist Quint runs against the system receptionist.

use std::{
  array,
  collections::BTreeMap,
  fmt::Debug,
  sync::{Arc, Mutex},
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behaviors, Signal},
  receptionist::{Deregistered, Listing, Receptionist, ReceptionistCommand, Registered, ServiceKey},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::TestInbox};
use serde::Deserialize;
use serde_json::{json, Value};

const ACTOR_COUNT: usize = 2;
const QUERY_PROBE: usize = ACTOR_COUNT;

#[derive(Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct Pair {
  actor: usize,
  key: usize,
}

#[derive(Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct ObservedListing {
  recipient: usize,
  key: usize,
  instances: Vec<usize>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Registry {
  services: Vec<Pair>,
  subscribers: Vec<Pair>,
  alive: Vec<usize>,
  running: bool,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Output {
  listings: Vec<ObservedListing>,
  acknowledged: bool,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  registry: Registry,
  output: Output,
}

#[derive(Debug)]
struct Mismatch {
  step: usize,
  action: String,
  actual_registry: Registry,
  expected_registry: Registry,
  actual_output: Output,
  expected_output: Output,
}

struct Replay {
  kit: ActorTestKit,
  receptionist: ActorRef<ReceptionistCommand>,
  keys: [ServiceKey<Listing>; 2],
  actors: [ActorRef<Listing>; ACTOR_COUNT],
  listings: [TestInbox<Listing>; ACTOR_COUNT + 1],
  registered: TestInbox<Registered>,
  deregistered: TestInbox<Deregistered>,
  last_wishes: [Arc<Mutex<Option<ServiceKey<Listing>>>>; ACTOR_COUNT],
  probe_service: ActorRef<Listing>,
}

impl Replay {
  fn new() -> Self {
    let kit = ActorTestKit::new("LocalReceptionistMbt");
    let receptionist = kit.system().receptionist();
    let listings: [TestInbox<Listing>; ACTOR_COUNT + 1] = array::from_fn(|_| TestInbox::new());
    let registered = TestInbox::new();
    let last_wishes: [Arc<Mutex<Option<ServiceKey<Listing>>>>; ACTOR_COUNT] = array::from_fn(|_| Arc::default());
    let actors = array::from_fn(|index| {
      let inbox = listings[index].actor_ref().clone();
      let last_wish = Arc::clone(&last_wishes[index]);
      let receptionist = receptionist.clone();
      let reply_to = registered.actor_ref().clone();
      kit.spawn(Behaviors::receive_with_signal(
        move |_, listing: Listing| {
          inbox.tell(listing);
          Behaviors::same()
        },
        move |ctx, signal| {
          if let (Signal::PostStop, Some(key)) = (signal, last_wish.lock().expect("last wish").take()) {
            receptionist.tell(Receptionist::register_with_reply(&key, ctx.self_ref(), reply_to.clone()));
          }
          Behaviors::same()
        },
      ))
    });
    let probe_service = kit.spawn(Behaviors::receive_message(|_: Listing| Behaviors::same()));
    Self {
      receptionist,
      keys: [ServiceKey::new("a"), ServiceKey::new("b")],
      kit,
      actors,
      listings,
      registered,
      deregistered: TestInbox::new(),
      last_wishes,
      probe_service,
    }
  }

  fn drive(&self) {
    self.kit.system().classic().downgrade().run_until_idle();
  }

  fn apply(&self, action: &str) -> Output {
    let acknowledged = match action {
      | "init" => false,
      | action => {
        let (name, arguments) = action.split_once('(').expect("Quint action with arguments");
        let arguments: Vec<usize> = arguments
          .strip_suffix(')')
          .expect("closing parenthesis")
          .split(',')
          .map(|arg| arg.trim().parse().expect("numeric action argument"))
          .collect();
        self.command(name, &arguments)
      },
    };
    self.drive();
    let mut listings = Vec::new();
    for (recipient, inbox) in self.listings.iter().enumerate() {
      listings.extend(inbox.receive_all().iter().map(|listing| self.observe(recipient, listing)));
    }
    listings.sort();
    Output { listings, acknowledged }
  }

  fn command(&self, name: &str, arguments: &[usize]) -> bool {
    match (name, arguments) {
      | ("register", [key, actor]) => {
        let key = &self.keys[*key];
        let actor = &self.actors[*actor];
        self.receptionist.tell(Receptionist::register_with_reply(
          key,
          actor.clone(),
          self.registered.actor_ref().clone(),
        ));
        self.drive();
        optional_ack(&self.registered, Registered::new(key, actor.clone()))
      },
      | ("deregister", [key, actor]) => {
        let key = &self.keys[*key];
        let actor = &self.actors[*actor];
        self.receptionist.tell(Receptionist::deregister_with_reply(
          key,
          actor.clone(),
          self.deregistered.actor_ref().clone(),
        ));
        self.drive();
        optional_ack(&self.deregistered, Deregistered::new(key, actor.clone()))
      },
      | ("find", [key]) => {
        self.find(&self.keys[*key]);
        false
      },
      | ("subscribe", [key, actor]) => {
        self.receptionist.tell(Receptionist::subscribe(&self.keys[*key], self.actors[*actor].clone()));
        false
      },
      | ("terminate", [actor]) => {
        self.kit.stop(&self.actors[*actor]);
        false
      },
      | ("stopAndRegister", [key, actor]) => {
        let key = &self.keys[*key];
        *self.last_wishes[*actor].lock().expect("last wish") = Some(key.clone());
        self.kit.stop(&self.actors[*actor]);
        self.drive();
        optional_ack(&self.registered, Registered::new(key, self.actors[*actor].clone()))
      },
      | _ => panic!("unknown Quint action {name}({arguments:?})"),
    }
  }

  fn find(&self, key: &ServiceKey<Listing>) {
    self.receptionist.tell(Receptionist::find(key, self.listings[QUERY_PROBE].actor_ref().clone()));
  }

  fn observe(&self, recipient: usize, listing: &Listing) -> ObservedListing {
    let key = self.keys.iter().position(|key| listing.is_for_key(key)).expect("listing for a known key");
    let services = listing.service_instances(&self.keys[key]);
    assert_eq!(services, listing.all_service_instances(&self.keys[key]));
    assert!(listing.services_were_added_or_removed());
    let mut instances: Vec<_> = services
      .iter()
      .map(|service| self.actors.iter().position(|actor| actor == service).expect("listed a known actor"))
      .collect();
    instances.sort_unstable();
    ObservedListing { recipient, key, instances }
  }

  fn snapshot(&self) -> Registry {
    let system = self.kit.system().classic().downgrade();
    let running = !system.is_actor_terminated(&self.receptionist.classic_ref().expect("a runtime receptionist"));
    let mut services = Vec::new();
    let query = &self.listings[QUERY_PROBE];
    for key in self.keys.iter().filter(|_| running) {
      self.find(key);
      self.drive();
      let listing = self.observe(QUERY_PROBE, &query.receive_message());
      assert!(key.identity() == self.keys[listing.key].identity());
      services.extend(listing.instances.into_iter().map(|actor| Pair { actor, key: listing.key }));
    }
    services.sort();
    let subscribers = if running { self.observe_subscribers() } else { Vec::new() };
    let alive = self
      .actors
      .iter()
      .enumerate()
      .filter_map(|(index, actor)| {
        (!system.is_actor_terminated(&actor.classic_ref().expect("a runtime actor"))).then_some(index)
      })
      .collect();
    Registry { services, subscribers, alive, running }
  }

  /// Observes the subscribers of each key by the listings that a probe
  /// service's registration and deregistration publish to them. The probe
  /// leaves the registry as it found it.
  fn observe_subscribers(&self) -> Vec<Pair> {
    let mut subscribers = Vec::new();
    for (key_index, key) in self.keys.iter().enumerate() {
      self.receptionist.tell(Receptionist::register(key, self.probe_service.clone()));
      self.receptionist.tell(Receptionist::deregister(key, self.probe_service.clone()));
      self.drive();
      for (actor, inbox) in self.listings.iter().take(ACTOR_COUNT).enumerate() {
        let published = inbox.receive_all();
        assert!(published.iter().all(|listing| listing.is_for_key(key)), "the probe publishes only its key");
        if !published.is_empty() {
          assert_eq!(published.len(), 2, "one listing for the registration and one for the deregistration");
          subscribers.push(Pair { actor, key: key_index });
        }
      }
    }
    subscribers.sort();
    subscribers
  }
}

fn optional_ack<T: Send + Debug + Eq + 'static>(inbox: &TestInbox<T>, expected: T) -> bool {
  if inbox.has_messages() {
    inbox.expect_message(expected);
    assert!(!inbox.has_messages(), "one acknowledgment per command");
    true
  } else {
    false
  }
}

fn replay_fixture(json: &str) -> Result<(), Box<Mismatch>> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("Quint fixture");
  for frames in runs.into_values() {
    let mut replay = Replay::new();
    for (step, mut frame) in frames.into_iter().enumerate() {
      let actual_output = replay.apply(&frame.action);
      let actual_registry = replay.snapshot();
      frame.registry.services.sort();
      let alive = &frame.registry.alive;
      frame.registry.subscribers.retain(|pair| alive.contains(&pair.actor));
      frame.registry.subscribers.sort();
      frame.output.listings.sort();
      if actual_registry != frame.registry || actual_output != frame.output {
        replay.kit.shutdown_test_kit();
        return Err(Box::new(Mismatch {
          step,
          action: frame.action,
          actual_registry,
          expected_registry: frame.registry,
          actual_output,
          expected_output: frame.output,
        }));
      }
    }
    replay.kit.shutdown_test_kit();
  }
  Ok(())
}

#[test]
fn local_receptionist_replays_the_runs() {
  replay_fixture(include_str!("local_receptionist_traces.json")).expect("the system receptionist follows Quint");
}

#[test]
fn local_receptionist_rejects_silent_duplicate_registration() {
  let traces = include_str!("local_receptionist_silent_duplicate_traces.json");
  let mismatch = replay_fixture(traces).expect_err("duplicate registration still publishes");
  assert_eq!(mismatch.step, 3);
  assert_eq!(mismatch.action, "register(0, 0)");
  assert_eq!(mismatch.actual_output.listings.len(), 1);
  assert!(mismatch.expected_output.listings.is_empty());
}

#[test]
fn local_receptionist_rejects_removal_from_all_keys() {
  let traces = include_str!("local_receptionist_deregister_all_keys_traces.json");
  let mismatch = replay_fixture(traces).expect_err("deregistration preserves the other key");
  assert_eq!(mismatch.step, 6);
  assert_eq!(mismatch.action, "deregister(0, 0)");
  assert_eq!(mismatch.actual_registry.services, [Pair { actor: 0, key: 1 }]);
  assert!(mismatch.expected_registry.services.is_empty());
}

#[test]
fn local_receptionist_rejects_retained_terminated_service() {
  let traces = include_str!("local_receptionist_retain_terminated_service_traces.json");
  let mismatch = replay_fixture(traces).expect_err("DeathWatch removes all registrations of the stopped actor");
  assert_eq!(mismatch.step, 5);
  assert_eq!(mismatch.action, "terminate(0)");
  assert!(mismatch.actual_registry.services.is_empty());
  assert_eq!(mismatch.expected_registry.services, [Pair { actor: 0, key: 0 }, Pair { actor: 0, key: 1 }]);
}

#[test]
fn local_receptionist_rejects_one_watch_for_both_roles() {
  let traces = include_str!("local_receptionist_merge_watches_traces.json");
  let mismatch = replay_fixture(traces).expect_err("a second role fails the receptionist");
  assert_eq!(mismatch.step, 3);
  assert!(!mismatch.actual_registry.running);
  assert!(mismatch.expected_registry.running);
  assert!(mismatch.actual_output.listings.is_empty());
  assert_eq!(mismatch.expected_output.listings.len(), 1);
}

#[test]
fn local_receptionist_replay_rejects_an_erased_subscription() {
  let fixtures: Value = serde_json::from_str(include_str!("local_receptionist_traces.json")).expect("Quint fixture");
  let mut frames = fixtures["registerThenSubscribeTest"].as_array().expect("receptionist trace")[..2].to_vec();
  assert_eq!(frames[1]["action"], "subscribe(0, 1)");
  assert_eq!(frames[1]["registry"]["subscribers"], json!([{ "actor": 1, "key": 0 }]));
  frames[1]["registry"]["subscribers"] = json!([]);
  let trace = json!({ "registerThenSubscribeTest": frames }).to_string();
  let mismatch = replay_fixture(&trace).expect_err("step 1 drops the subscriber from the expected registry");
  assert_eq!(mismatch.step, 1);
  assert_eq!(mismatch.action, "subscribe(0, 1)");
  assert_eq!(mismatch.actual_registry.subscribers, [Pair { actor: 1, key: 0 }]);
  assert!(mismatch.expected_registry.subscribers.is_empty());
  assert_eq!(mismatch.actual_output, mismatch.expected_output);
}

#[test]
fn local_receptionist_rejects_a_conflict_with_a_queued_notice() {
  let traces = include_str!("local_receptionist_conflict_on_queued_notice_traces.json");
  let mismatch = replay_fixture(traces).expect_err("the death notice removes the subscriber watch first");
  assert_eq!(mismatch.step, 3);
  assert_eq!(mismatch.action, "stopAndRegister(0, 0)");
  assert!(mismatch.actual_registry.running);
  assert!(!mismatch.expected_registry.running);
  assert!(mismatch.actual_output.acknowledged);
  assert!(!mismatch.expected_output.acknowledged);
}
