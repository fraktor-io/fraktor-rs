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

// Replays the runs of `specs/custom_guardian.qnt` on a system created with
// `ActorSystem::with_guardian` (#734).
//
// The traces come from `custom_guardian_traces.json`, written by
// `scripts/quint_run_fixtures.py`. Every action of the model is an input
// driven here: `createOutside` asks for a top-level actor from outside,
// `tellGuardian` sends the guardian a message, `stopGuardian`,
// `poisonGuardian`, and `failGuardian` make the guardian stop itself, take a
// `PoisonPill`, and fail, and `terminate` ends the system. The system then
// runs until it has nothing left to do, and the replay compares it with the
// model after every step.
//
// The negative controls replay the broken copies of the spec that
// `scripts/quint_run_fixtures.py` writes, one for each invariant: the end
// leaves the system running, an outside creation is accepted, the end stops in
// the reverse order, and the end fails the root guardian. Each check names the
// step where the system rejects the copy.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::UnsupportedOperationException;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;

/// One state of a run, with the action that led to it.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Debug, serde::Deserialize)]
struct Step {
  action: String,
  guardian: String,
  child: String,
  service: String,
  ended: bool,
  outcome: String,
  log: Vec<String>,
  refused: i64,
  accepted: i64,
  told: i64,
}

// A mutant's fixture holds only some of the runs.
#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  guardian_stops_itself_test: Vec<Step>,
  guardian_takes_a_poison_pill_test: Vec<Step>,
  guardian_fails_test: Vec<Step>,
  terminate_stops_the_guardian_test: Vec<Step>,
}

impl Traces {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the custom guardian traces")
  }

  fn runs(self) -> Vec<(&'static str, Vec<Step>)> {
    [
      ("guardianStopsItselfTest", self.guardian_stops_itself_test),
      ("guardianTakesAPoisonPillTest", self.guardian_takes_a_poison_pill_test),
      ("guardianFailsTest", self.guardian_fails_test),
      ("terminateStopsTheGuardianTest", self.terminate_stops_the_guardian_test),
    ]
    .into_iter()
    .filter(|(_, steps)| !steps.is_empty())
    .collect()
  }
}

/// The values the replay compares, in the model's terms.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  guardian: String,
  child: String,
  service: String,
  ended: bool,
  outcome: String,
  log: Vec<String>,
  refused: i64,
  accepted: i64,
  told: i64,
}

impl Observed {
  fn of(step: &Step) -> Self {
    Self {
      guardian: step.guardian.clone(),
      child: step.child.clone(),
      service: step.service.clone(),
      ended: step.ended,
      outcome: step.outcome.clone(),
      log: step.log.clone(),
      refused: step.refused,
      accepted: step.accepted,
      told: step.told,
    }
  }
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
  fn push(&self, entry: impl Into<String>) {
    self.0.lock().expect("log lock").push(entry.into());
  }

  fn entries(&self) -> Vec<String> {
    self.0.lock().expect("log lock").clone()
  }
}

/// An actor that records its `post_stop` under its name.
struct Leaf {
  name: &'static str,
  log: Log,
}

impl Actor for Leaf {
  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push(self.name);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The guardian of the model: one child, a message count, and the three ways
/// it ends from inside.
struct Guardian {
  log: Log,
  told: Arc<Mutex<i64>>,
}

impl Actor for Guardian {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let log = self.log.clone();
    context.actor_of(Props::new(move || Leaf { name: "child", log: log.clone() }), "child").expect("a free child name");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.log.push("guardian");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&'static str>() {
      | Some(&"stop") => {
        let me = context.self_ref();
        context.stop(&me);
      },
      | Some(&"fail") => panic!("the guardian fails"),
      | Some(_) => *self.told.lock().expect("told lock") += 1,
      | None => {},
    };
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  end: TerminationFuture,
  log: Log,
  told: Arc<Mutex<i64>>,
  refused: i64,
  accepted: i64,
}

impl World {
  fn new(name: &str) -> Self {
    let log = Log::default();
    let told = Arc::new(Mutex::new(0));
    let props = Props::new({
      let log = log.clone();
      let told = told.clone();
      move || Guardian { log: log.clone(), told: told.clone() }
    });
    let mut system =
      ActorSystem::with_guardian(name, Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty(), props);
    let service_log = log.clone();
    system
      .system_actor_of(Props::new(move || Leaf { name: "service", log: service_log.clone() }), "service")
      .expect("a free name below /system");
    system.run_until_idle();
    let end = system.when_terminated();
    Self { system, end, log, told, refused: 0, accepted: 0 }
  }

  fn drive(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "createOutside" => match self.system.try_actor_of(Props::empty(), None) {
        | Err(ActorCreationError::UnsupportedOperation(error)) => {
          assert!(error.is::<UnsupportedOperationException>());
          self.refused += 1;
        },
        | Err(other) => panic!("an outside creation is refused only as unsupported: {other:?}"),
        | Ok(_) => self.accepted += 1,
      },
      | "tellGuardian" => self.system.guardian().tell("hello", self.system.dead_letters()),
      | "stopGuardian" => self.system.guardian().tell("stop", self.system.dead_letters()),
      | "poisonGuardian" => self.system.guardian().tell(PoisonPill, self.system.dead_letters()),
      | "failGuardian" => self.system.guardian().tell("fail", self.system.dead_letters()),
      | "terminate" => {
        self.system.terminate();
      },
      | other => panic!("unmapped Quint action {other}"),
    }
    self.system.run_until_idle();
  }

  fn observe(&self) -> Observed {
    let log = self.log.entries();
    let state = |name: &str| if log.iter().any(|entry| entry == name) { "stopped" } else { "running" }.to_string();
    let outcome = match self.end.result() {
      | None => String::new(),
      | Some(Ok(_)) => String::from("ok"),
      | Some(Err(_)) => String::from("failed"),
    };
    Observed {
      guardian: state("guardian"),
      child: state("child"),
      service: state("service"),
      ended: self.system.is_terminated(),
      outcome,
      log,
      refused: self.refused,
      accepted: self.accepted,
      told: *self.told.lock().expect("told lock"),
    }
  }
}

/// The first step of a run where the model and the system differ.
#[derive(Debug)]
struct Difference {
  action: String,
  model: Observed,
  system: Observed,
}

fn replay(run: &str, steps: &[Step]) -> Result<(), Box<Difference>> {
  let mut world = World::new(&format!("customGuardian{}", run.trim_end_matches("Test")));
  for step in steps {
    world.drive(&step.action);
    let system = world.observe();
    let model = Observed::of(step);
    if system != model {
      return Err(Box::new(Difference { action: step.action.clone(), model, system }));
    }
  }
  Ok(())
}

#[test]
fn custom_guardian_runs_replay_on_the_system() {
  for (run, steps) in Traces::load(include_str!("custom_guardian_traces.json")).runs() {
    if let Err(difference) = replay(run, &steps) {
      panic!("{run}: {difference:?}");
    }
  }
}

#[test]
fn custom_guardian_replay_rejects_the_guardian_end_keeps_system_mutant() {
  let runs = Traces::load(include_str!("custom_guardian_guardian_end_keeps_system_traces.json")).runs();
  assert_eq!(runs.len(), 3);
  for (run, steps) in runs {
    match replay(run, &steps) {
      | Err(difference)
        if ["stopGuardian", "poisonGuardian", "failGuardian"].contains(&difference.action.as_str())
          && !difference.model.ended
          && difference.system.ended
          && difference.system.log == ["child", "guardian", "service"] => {},
      | Ok(()) => panic!("{run}: the system follows a guardian whose end leaves it running"),
      | Err(difference) => panic!("{run}: the system must end with its guardian: {difference:?}"),
    }
  }
}

#[test]
fn custom_guardian_replay_rejects_the_outside_accepted_mutant() {
  let runs = Traces::load(include_str!("custom_guardian_outside_accepted_traces.json")).runs();
  assert_eq!(runs.len(), 2);
  for (run, steps) in runs {
    match replay(run, &steps) {
      | Err(difference)
        if difference.action == "createOutside"
          && difference.model.accepted == 1
          && difference.system.accepted == 0
          && difference.system.refused == 1 => {},
      | Ok(()) => panic!("{run}: the system follows a model that accepts a top-level actor from outside"),
      | Err(difference) => panic!("{run}: the system must refuse the first outside creation: {difference:?}"),
    }
  }
}

const END_ACTIONS: [&str; 4] = ["stopGuardian", "poisonGuardian", "failGuardian", "terminate"];

#[test]
fn custom_guardian_replay_rejects_the_reversed_end_order_mutant() {
  let runs = Traces::load(include_str!("custom_guardian_reversed_end_order_traces.json")).runs();
  assert_eq!(runs.len(), 4);
  for (run, steps) in runs {
    match replay(run, &steps) {
      | Err(difference)
        if END_ACTIONS.contains(&difference.action.as_str())
          && difference.model.log == ["service", "guardian", "child"]
          && difference.system.log == ["child", "guardian", "service"] => {},
      | Ok(()) => panic!("{run}: the system follows an end that stops /system first"),
      | Err(difference) => panic!("{run}: the system must stop the child, the guardian, then /system: {difference:?}"),
    }
  }
}

#[test]
fn custom_guardian_replay_rejects_the_root_fails_mutant() {
  let runs = Traces::load(include_str!("custom_guardian_root_fails_traces.json")).runs();
  assert_eq!(runs.len(), 4);
  for (run, steps) in runs {
    match replay(run, &steps) {
      | Err(difference)
        if END_ACTIONS.contains(&difference.action.as_str())
          && difference.model.outcome == "failed"
          && difference.system.outcome == "ok" => {},
      | Ok(()) => panic!("{run}: the system follows an end that fails the root guardian"),
      | Err(difference) => panic!("{run}: the system must end without a failure of the root guardian: {difference:?}"),
    }
  }
}
