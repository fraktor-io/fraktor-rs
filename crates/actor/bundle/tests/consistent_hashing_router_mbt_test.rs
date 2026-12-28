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

//! 1:1 MBT replay of `../kernel/specs/interface/consistent_hashing_router_contract.qnt` (#1254) against
//! `ActorSystem` + `ConsistentHashingPool` + `ConsistentHash`.

use std::{
  fmt::Debug,
  num::NonZeroU32,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::consistent_hashing::{
  ConsistentHashKey, ConsistentHashMapping, ConsistentHashable, ConsistentHashableEnvelope,
  ConsistentHashingRoutingLogic,
};
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_kernel::kernel::routing::{
  management::GetRoutees, management::RemoveRoutee, management::Routees, ConsistentHash, MurmurHash, Routee,
};
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  ring_len: i64,
  effective_vnodes: i64,
  has_mapping: bool,
  delivered_target: i64,
  envelope_unwrapped: bool,
}

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  state: ModelState,
}

/// Where a replay leaves the model: a variable the router shows differently at a step, or a
/// step the replay cannot drive.
#[derive(Debug, PartialEq, Eq)]
enum Departure {
  Diverged { step: usize, action: String, variable: &'static str, actual: String, model: String },
  CannotReplay(String),
}

fn diverged(
  step: usize,
  action: &str,
  variable: &'static str,
  actual: impl Debug,
  model: impl Debug,
) -> Box<Departure> {
  Box::new(Departure::Diverged {
    step,
    action: action.to_owned(),
    variable,
    actual: format!("{actual:?}"),
    model: format!("{model:?}"),
  })
}

struct EchoProbeActor;

impl Actor for EchoProbeActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    let unwrapped = !message.is::<ConsistentHashableEnvelope>();
    context.tell(&sender, (context.self_ref(), unwrapped));
    Ok(())
  }
}

struct HashableReq {
  key: String,
}

impl ConsistentHashable for HashableReq {
  fn consistent_hash_key(&self) -> ConsistentHashKey {
    ConsistentHashKey::from(self.key.as_str())
  }
}

struct MappedReq {
  key: String,
}

fn parse_init_args(action: &str) -> (usize, u32, bool) {
  let inner = action.strip_prefix("initWith(").and_then(|s| s.strip_suffix(')')).expect("initWith(...)");
  let parts: Vec<&str> = inner.split(',').map(str::trim).collect();
  (parts[0].parse().unwrap(), parts[1].parse().unwrap(), parts[2].parse().unwrap())
}

fn parse_pos_arg(action: &str) -> usize {
  let start = action.find('(').expect("open paren") + 1;
  let end = action.find(')').expect("close paren");
  action[start..end].trim().parse().expect("usize arg")
}

fn query_routees(system: &mut ActorSystem, router: &ActorRef) -> Option<Vec<Routee>> {
  let sink: Arc<Mutex<Vec<Routees>>> = Arc::default();
  let probe = system.function_ref("get-routees-mbt", {
    let sink = sink.clone();
    move |_, msg| {
      if let Some(routees) = msg.downcast_ref::<Routees>() {
        sink.lock().unwrap().push(routees.clone());
      }
    }
  });
  router.tell(GetRoutees, probe);
  system.run_until_idle();
  let result = sink.lock().unwrap().pop().map(|r| r.routees().to_vec());
  result
}

/// Finds a string key whose MurmurHash either wraps past the maximum ring
/// hash (`wrap = true`) or lands before it (`wrap = false`), and when
/// `distinguish_vnodes` is `Some((a, b))`, picks a key whose owner differs
/// between `vnodes = a` and `vnodes = b`.
fn choose_key(routees: &[ActorRef], vnodes: u32, wrap: bool, distinguish_vnodes: Option<(u32, u32)>) -> String {
  let paths: Vec<String> = routees.iter().map(|r| r.path().to_string()).collect();
  let max_hash = paths
    .iter()
    .flat_map(|p| {
      let base = MurmurHash::string_hash(p);
      (1..=vnodes).map(move |v| MurmurHash::concatenate_node_hash(base, v as i32))
    })
    .max()
    .unwrap_or(0);
  let ring_a = distinguish_vnodes.map(|(a, _)| ConsistentHash::new(paths.clone(), NonZeroU32::new(a).unwrap()));
  let ring_b = distinguish_vnodes.map(|(_, b)| ConsistentHash::new(paths.clone(), NonZeroU32::new(b).unwrap()));
  for n in 0..10_000_u32 {
    let candidate = format!("mbt-key-{n}");
    let h = MurmurHash::string_hash(&candidate);
    let matches_wrap = if wrap { h > max_hash } else { h <= max_hash };
    if !matches_wrap {
      continue;
    }
    if let (Some(ra), Some(rb)) = (&ring_a, &ring_b) {
      if ra.node_for_str(&candidate) == rb.node_for_str(&candidate) {
        continue;
      }
    }
    return candidate;
  }
  String::from("mbt-fallback-key")
}

fn replay_trace(steps: &[Step]) -> Result<(), Box<Departure>> {
  let (ring_len, configured_vnodes, has_mapping) = parse_init_args(&steps[0].action);
  let section = DeploymentSection {
    router: RouterSelection::ConsistentHashingPool.into(),
    nr_of_instances: NumberOfInstances::Value(ring_len as i32).into(),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([(String::from("/ch"), section)]).expect("deployer");
  let mut system =
    ActorSystem::with_setup("ChMbt", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty().with_setup(deployer));
  let self_address = system.dead_letters().path().root().address().clone();
  let logic = ConsistentHashingRoutingLogic::new(self_address, configured_vnodes, ConsistentHashMapping::empty());
  let effective_vnodes = logic.virtual_nodes_factor();
  if effective_vnodes as i64 != steps[0].state.effective_vnodes {
    return Err(diverged(
      0,
      &steps[0].action,
      "effectiveVnodes",
      effective_vnodes as i64,
      steps[0].state.effective_vnodes,
    ));
  }
  let replies: Arc<Mutex<Vec<(ActorRef, bool)>>> = Arc::default();
  let probe = system.function_ref("probe", {
    let replies = replies.clone();
    move |_, message| {
      if let Some(pair) = message.downcast_ref::<(ActorRef, bool)>() {
        replies.lock().unwrap().push(pair.clone());
      }
    }
  });
  let dead_letters: Arc<Mutex<Vec<DeadLetter>>> = Arc::default();
  let dl_ref = system.function_ref("dl", {
    let dead_letters = dead_letters.clone();
    move |_, message| dead_letters.lock().unwrap().push(message.downcast_ref::<DeadLetter>().unwrap().clone())
  });
  system.event_stream().subscribe(Some(dl_ref), EventClass::of::<DeadLetter>());

  let mut cfg = RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: configured_vnodes }, ring_len);
  if has_mapping {
    cfg = cfg.with_hash_mapping(ConsistentHashMapping::new(|msg| {
      msg.downcast_ref::<MappedReq>().map(|req| ConsistentHashKey::from(req.key.as_str()))
    }));
  }
  let mut router = system.actor_of(Props::new(|| EchoProbeActor).with_router(cfg.clone()));
  system.run_until_idle();

  let mut current_routees: Vec<ActorRef> = query_routees(&mut system, &router)
    .unwrap_or_default()
    .into_iter()
    .filter_map(|r| match r {
      | Routee::ActorRef(actor) => Some(actor),
      | _ => None,
    })
    .collect();
  if current_routees.len() != ring_len {
    return Err(diverged(0, &steps[0].action, "ringLen", current_routees.len(), ring_len));
  }

  for (index, step) in steps.iter().enumerate().skip(1) {
    replies.lock().unwrap().clear();
    dead_letters.lock().unwrap().clear();

    if step.action == "applySectionFallback" {
      router =
        system.actor_of_named(Props::new(|| EchoProbeActor).with_router(cfg.clone()), "ch").expect("named router");
      system.run_until_idle();
      current_routees = query_routees(&mut system, &router)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|r| match r {
          | Routee::ActorRef(actor) => Some(actor),
          | _ => None,
        })
        .collect();
      replies.lock().unwrap().clear();
      router.tell(MappedReq { key: String::from("fallback-check") }, probe.clone());
      system.run_until_idle();
      let mapping_still_active = replies.lock().unwrap().len() == 1;
      if mapping_still_active != step.state.has_mapping {
        return Err(diverged(index, &step.action, "hasMapping", mapping_still_active, step.state.has_mapping));
      }
      continue;
    }

    if step.action == "clearRoutees" {
      let before = query_routees(&mut system, &router)
        .ok_or_else(|| Box::new(Departure::CannotReplay(String::from("head stopped before clear"))))?;
      if before.len() != current_routees.len() {
        return Err(Box::new(Departure::CannotReplay(format!(
          "routees before clear mismatch: {} vs {}",
          before.len(),
          current_routees.len()
        ))));
      }
      let total = before.len();
      for (idx, routee) in before.into_iter().enumerate() {
        router.tell(RemoveRoutee::new(routee), probe.clone());
        system.run_until_idle();
        let remaining = total - idx - 1;
        if remaining > 0 {
          let after_step = query_routees(&mut system, &router).ok_or_else(|| {
            Box::new(Departure::CannotReplay(format!("head stopped early with {remaining} routees left")))
          })?;
          if after_step.len() != remaining {
            return Err(Box::new(Departure::CannotReplay(format!(
              "routee count after removal: rust={} expected={remaining}",
              after_step.len()
            ))));
          }
        }
      }
      current_routees.clear();
      if step.state.ring_len != 0 {
        return Err(diverged(index, &step.action, "ringLen", 0, step.state.ring_len));
      }
      continue;
    }

    if step.action == "sendPlain" {
      router.tell("plain-no-key", probe.clone());
      system.run_until_idle();
      let reply_count = replies.lock().unwrap().len();
      let expected_delivered = step.state.delivered_target >= 0;
      if (reply_count > 0) != expected_delivered {
        return Err(diverged(index, &step.action, "deliveredTarget", reply_count > 0, expected_delivered));
      }
      let has_dl =
        dead_letters.lock().unwrap().iter().any(|dl| dl.message().downcast_ref::<&str>() == Some(&"plain-no-key"));
      if !expected_delivered && !has_dl {
        return Err(diverged(index, &step.action, "deliveredTarget", "no dead letter", "a dead letter"));
      }
      continue;
    }

    let search_pos = parse_pos_arg(&step.action);
    let wrap = search_pos >= current_routees.len() && !current_routees.is_empty();
    let distinguish = (configured_vnodes != 0 && configured_vnodes != 10).then_some((10, effective_vnodes));
    let key = choose_key(&current_routees, effective_vnodes, wrap, distinguish);
    let expected_owner = if current_routees.is_empty() {
      None
    } else {
      let ring = ConsistentHash::new(
        current_routees.iter().map(|r| r.path().to_string()),
        NonZeroU32::new(effective_vnodes).unwrap(),
      );
      ring.node_for_str(&key).cloned()
    };

    if step.action.starts_with("sendMapped(") {
      router.tell(MappedReq { key }, probe.clone());
    } else if step.action.starts_with("sendEnvelope(") {
      router.tell(ConsistentHashableEnvelope::new("inner", key.as_str()), probe.clone());
    } else if step.action.starts_with("sendHashable(") {
      router.tell(Message::from_hashable(HashableReq { key }), probe.clone());
    } else {
      return Err(Box::new(Departure::CannotReplay(format!("unknown action {}", step.action))));
    }
    system.run_until_idle();

    let got_all: Vec<(ActorRef, bool)> = replies.lock().unwrap().drain(..).collect();
    let expected_delivered = step.state.delivered_target >= 0;
    if expected_delivered {
      if got_all.len() != 1 {
        return Err(diverged(index, &step.action, "deliveredTarget", got_all.len(), 1));
      }
      let (replier, unwrapped) = &got_all[0];
      if expected_owner.as_deref() != Some(replier.path().to_string().as_str()) {
        return Err(diverged(index, &step.action, "deliveredTarget", replier.path().to_string(), expected_owner));
      }
      if *unwrapped != step.state.envelope_unwrapped {
        return Err(diverged(index, &step.action, "envelopeUnwrapped", unwrapped, step.state.envelope_unwrapped));
      }
    } else {
      if !got_all.is_empty() {
        return Err(diverged(index, &step.action, "deliveredTarget", got_all.len(), 0));
      }
      let has_dl = dead_letters.lock().unwrap().iter().any(|dl| {
        dl.message().is::<ConsistentHashableEnvelope>()
          || dl.message().downcast_ref::<&str>() == Some(&"inner")
          || dl.message().is::<MappedReq>()
          || dl.message().is::<HashableReq>()
      });
      if !has_dl {
        return Err(diverged(index, &step.action, "deliveredTarget", "no dead letter", "a dead letter"));
      }
    }
  }
  Ok(())
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  mapping_and_fallback_test: Vec<Step>,
  envelope_unwrap_and_wrap_around_test: Vec<Step>,
  plain_and_empty_to_dead_letters_test: Vec<Step>,
  bug_drops_hash_mapping_test: Vec<Step>,
  bug_no_envelope_unwrap_test: Vec<Step>,
}

#[test]
fn consistent_hashing_router_matches_quint_spec() {
  let traces: Traces = itf::from_str(include_str!("consistent_hashing_router_traces.json")).expect("parse traces");
  for (name, steps) in [
    ("mappingAndFallbackTest", &traces.mapping_and_fallback_test),
    ("envelopeUnwrapAndWrapAroundTest", &traces.envelope_unwrap_and_wrap_around_test),
    ("plainAndEmptyToDeadLettersTest", &traces.plain_and_empty_to_dead_letters_test),
  ] {
    assert!(!steps.is_empty(), "{name} must not be empty");
    replay_trace(steps).unwrap_or_else(|err| panic!("positive trace {name} failed: {err:?}"));
  }
}

#[test]
fn consistent_hashing_router_rejects_broken_mutants() {
  // The mutant drops the hash mapping when the deployment section replaces the router; the
  // router keeps it, so the replay parts at the fallback where the mutant loses the mapping.
  let m1: Traces =
    itf::from_str(include_str!("consistent_hashing_router_drops_hash_mapping_traces.json")).expect("parse m1");
  let steps = &m1.bug_drops_hash_mapping_test;
  assert!(!steps[1].state.has_mapping, "the mutant loses the mapping at the fallback");
  assert_eq!(
    replay_trace(steps),
    Err(Box::new(Departure::Diverged {
      step: 1,
      action: String::from("applySectionFallback"),
      variable: "hasMapping",
      actual: String::from("true"),
      model: String::from("false"),
    }))
  );
  // The mutant hands the envelope itself to the routee; the router unwraps it, so the replay
  // parts at the first envelope the mutant delivers wrapped.
  let m2: Traces =
    itf::from_str(include_str!("consistent_hashing_router_no_envelope_unwrap_traces.json")).expect("parse m2");
  let steps = &m2.bug_no_envelope_unwrap_test;
  assert!(!steps[1].state.envelope_unwrapped, "the mutant delivers the envelope wrapped");
  assert_eq!(
    replay_trace(steps),
    Err(Box::new(Departure::Diverged {
      step: 1,
      action: String::from("sendEnvelope(1)"),
      variable: "envelopeUnwrapped",
      actual: String::from("true"),
      model: String::from("false"),
    }))
  );
}
