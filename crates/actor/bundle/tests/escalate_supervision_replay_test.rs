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

//! Replays `escalate_supervision_contract.qnt` on a real supervision tree.

// Replays the runs of `../kernel/specs/interface/escalate_supervision_contract.qnt` (#891) on a system
// with the top-level actor `p` and its child `c`. Each input of a trace is
// applied, the system runs until idle, and what it shows is compared with
// the state the spec reached: which of `p` and `c` are alive, whether
// `/user` is down, the Error and Warning events, and the children `/user`'s
// strategy hook ran for. The deciders of `p` and `/user` answer what the
// input names; `DPanic` is a decider that throws.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::any::Any;
const SYSTEM_NAME: &str = "EscalateSupervisionReplay";
const GUARDIAN_FAILED: &str = "guardian failed, shutting down system";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Event {
  level: String,
  source: String,
  cause: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  p_alive: bool,
  c_alive: bool,
  user_down: bool,
  events: Vec<Event>,
  hooks: Vec<String>,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  observed: Observation,
}

// Written by scripts/quint_run_fixtures.py. A mutant's fixture holds one run.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  escalation_is_published_only_where_it_is_decided_test: Option<Vec<Step>>,
  an_escalated_failure_keeps_the_childs_cause_test: Option<Vec<Step>>,
  the_user_hook_runs_for_every_top_level_end_test: Option<Vec<Step>>,
  a_throwing_user_decider_stops_the_user_guardian_test: Option<Vec<Step>>,
}

fn traces(text: &str) -> Traces {
  itf::from_str(text).expect("decode the escalate supervision traces")
}

fn fixed() -> Traces {
  traces(include_str!("escalate_supervision_traces.json"))
}

#[derive(Clone, Copy, Debug)]
enum Answer {
  Restart,
  Stop,
  Resume,
  Escalate,
  Panic,
}

impl Answer {
  fn parse(text: &str) -> Self {
    match text.trim() {
      | "DRestart" => Self::Restart,
      | "DStop" => Self::Stop,
      | "DResume" => Self::Resume,
      | "DEscalate" => Self::Escalate,
      | "DPanic" => Self::Panic,
      | other => panic!("unknown answer {other}"),
    }
  }

  fn directive(self, decider: &str) -> Directive {
    match self {
      | Self::Restart => Directive::Restart,
      | Self::Stop => Directive::Stop,
      | Self::Resume => Directive::Resume,
      | Self::Escalate => Directive::Escalate,
      | Self::Panic => panic!("{decider} decider failed"),
    }
  }
}

enum Action {
  Init,
  FailC(Answer, Answer),
  FailP(Answer),
  StopP,
  SpawnP,
  SpawnC,
}

impl Action {
  fn parse(text: &str) -> Self {
    let (name, args) = match text.split_once('(') {
      | Some((name, rest)) => (name, rest.trim_end_matches(')').split(',').map(Answer::parse).collect::<Vec<_>>()),
      | None => (text, Vec::new()),
    };
    match (name, args.as_slice()) {
      | ("init", []) => Self::Init,
      | ("failC", [pd, ud]) => Self::FailC(*pd, *ud),
      | ("failP", [ud]) => Self::FailP(*ud),
      | ("stopP", []) => Self::StopP,
      | ("spawnP", []) => Self::SpawnP,
      | ("spawnC", []) => Self::SpawnC,
      | _ => panic!("unknown action {text}"),
    }
  }
}

/// The answers the deciders of `p` and `/user` give for the next failure.
#[derive(Clone, Copy)]
struct Answers {
  p: Answer,
  user: Answer,
}

type Script = Arc<Mutex<Answers>>;
type Slot = Arc<Mutex<Option<ActorRef>>>;

struct SpawnC;

struct Child;

impl Actor for Child {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"fail"), "c failed");
    Ok(())
  }
}

struct Parent {
  script: Script,
  child: Slot,
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<SpawnC>().is_some() {
      let child = context.actor_of(Props::new(|| Child), "c").expect("p starts c");
      *self.child.lock().unwrap() = Some(child);
    } else if message.downcast_ref::<&'static str>() == Some(&"fail") {
      panic!("p failed");
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let script = Arc::clone(&self.script);
    SupervisorStrategy::default_strategy().with_decider(move |_, _| {
      let answer = script.lock().unwrap().p;
      answer.directive("p")
    })
  }
}

/// Keeps the Error and Warning events, named as the spec names them.
struct EventLog {
  user: String,
  events: Mutex<Vec<Event>>,
}

impl EventLog {
  fn source(&self, source: &str) -> String {
    let p = format!("{}/p", self.user);
    let c = format!("{p}/c");
    let name = match source {
      | "LocalActorRefProvider" => "provider",
      | _ if source == self.user => "user",
      | _ if source == p => "p",
      | _ if source == c => "c",
      | other => other,
    };
    name.to_string()
  }

  fn cause(message: &str) -> String {
    let name = match message {
      | "c failed" => "c",
      | "p failed" => "p",
      | "p decider failed" => "pDecider",
      | "user decider failed" => "userDecider",
      | GUARDIAN_FAILED => "guardian",
      | other => other,
    };
    name.to_string()
  }
}

impl EventSink for EventLog {
  fn publish(&self, event: &dyn LogEvent) {
    let level = match event.level() {
      | LogLevel::Error => "error",
      | LogLevel::Warning => "warning",
      | LogLevel::Off | LogLevel::Info | LogLevel::Debug => return,
    };
    let recorded = Event {
      level: level.to_string(),
      source: self.source(event.log_source()),
      cause: Self::cause(event.message().expect("the event carries a message")),
    };
    self.events.lock().unwrap().push(recorded);
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct World {
  system: ActorSystem,
  script: Script,
  p: ActorRef,
  c: Slot,
  log: Arc<EventLog>,
  hooks: Arc<Mutex<Vec<String>>>,
}

impl World {
  fn new() -> Self {
    let script = Arc::new(Mutex::new(Answers { p: Answer::Restart, user: Answer::Restart }));
    let hooks = Arc::new(Mutex::new(Vec::new()));
    let guardian_script = Arc::clone(&script);
    let guardian_hooks = Arc::clone(&hooks);
    let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(move || {
      let script = Arc::clone(&guardian_script);
      let hooks = Arc::clone(&guardian_hooks);
      SupervisorStrategy::default_strategy()
        .with_decider(move |_, _| {
          let answer = script.lock().unwrap().user;
          answer.directive("user")
        })
        .with_child_terminated(move |_context, child, _siblings| {
          hooks.lock().unwrap().push(child.path().name().to_string());
        })
    }));
    let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
    let user = ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("root path").with_child("user");
    let log = Arc::new(EventLog { user: user.to_string(), events: Mutex::new(Vec::new()) });
    system.set_event_sink(Arc::clone(&log) as Arc<dyn EventSink>);
    let c = Arc::new(Mutex::new(None));
    let p = Self::spawn_p(&mut system, &script, &c);
    let mut world = Self { system, script, p, c, log, hooks };
    world.spawn_c();
    world
  }

  fn spawn_p(system: &mut ActorSystem, script: &Script, c: &Slot) -> ActorRef {
    let script = Arc::clone(script);
    let child = Arc::clone(c);
    let props = Props::new(move || Parent { script: Arc::clone(&script), child: Arc::clone(&child) });
    let p = system.actor_of_named(props, "p").expect("/user starts p");
    system.run_until_idle();
    p
  }

  fn spawn_c(&mut self) {
    self.p.tell(SpawnC, self.system.dead_letters());
    self.system.run_until_idle();
  }

  fn answer(&self, p: Answer, user: Answer) {
    *self.script.lock().unwrap() = Answers { p, user };
  }

  fn fail(&mut self, target: ActorRef) {
    target.tell("fail", self.system.dead_letters());
    self.system.run_until_idle();
  }

  fn apply(&mut self, action: &Action) {
    match action {
      | Action::Init => {},
      | Action::FailC(pd, ud) => {
        self.answer(*pd, *ud);
        let c = self.c.lock().unwrap().clone().expect("c was started");
        self.fail(c);
      },
      | Action::FailP(ud) => {
        self.answer(Answer::Restart, *ud);
        self.fail(self.p.clone());
      },
      | Action::StopP => {
        self.system.stop(&self.p);
        self.system.run_until_idle();
      },
      | Action::SpawnP => self.p = Self::spawn_p(&mut self.system, &self.script, &self.c),
      | Action::SpawnC => self.spawn_c(),
    }
  }

  fn observe(&self) -> Observation {
    let c_alive = self.c.lock().unwrap().as_ref().is_some_and(|c| !self.system.is_actor_terminated(c));
    Observation {
      p_alive: !self.system.is_actor_terminated(&self.p),
      c_alive,
      user_down: self.system.is_terminated(),
      events: self.log.events.lock().unwrap().clone(),
      hooks: self.hooks.lock().unwrap().clone(),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Difference {
  action: String,
  model: Observation,
  actor_system: Observation,
}

fn first_difference(trace: &[Step]) -> Option<Difference> {
  let mut world = World::new();
  for step in trace {
    world.apply(&Action::parse(&step.action));
    let actual = world.observe();
    if actual != step.observed {
      return Some(Difference { action: step.action.clone(), model: step.observed.clone(), actor_system: actual });
    }
  }
  None
}

fn event(level: &str, source: &str, cause: &str) -> Event {
  Event { level: level.to_string(), source: source.to_string(), cause: cause.to_string() }
}

fn observation(alive: (bool, bool), user_down: bool, events: Vec<Event>, hooks: &[&str]) -> Observation {
  Observation {
    p_alive: alive.0,
    c_alive: alive.1,
    user_down,
    events,
    hooks: hooks.iter().map(|name| name.to_string()).collect(),
  }
}

#[test]
fn escalation_is_published_only_where_it_is_decided() {
  let run = fixed().escalation_is_published_only_where_it_is_decided_test.expect("the run is in the fixture");
  assert_eq!(first_difference(&run), None);
}

#[test]
fn an_escalated_failure_keeps_the_childs_cause() {
  let run = fixed().an_escalated_failure_keeps_the_childs_cause_test.expect("the run is in the fixture");
  assert_eq!(first_difference(&run), None);
}

#[test]
fn the_user_hook_runs_for_every_top_level_end() {
  let run = fixed().the_user_hook_runs_for_every_top_level_end_test.expect("the run is in the fixture");
  assert_eq!(first_difference(&run), None);
}

#[test]
fn a_throwing_user_decider_stops_the_user_guardian() {
  let run = fixed().a_throwing_user_decider_stops_the_user_guardian_test.expect("the run is in the fixture");
  assert_eq!(first_difference(&run), None);
}

#[test]
fn replay_rejects_a_failure_published_before_its_escalation() {
  let run = traces(include_str!("escalate_supervision_publish_before_escalate_traces.json"))
    .escalation_is_published_only_where_it_is_decided_test
    .expect("the mutant keeps the run");
  assert_eq!(
    first_difference(&run),
    Some(Difference {
      action: "failC(DEscalate, DRestart)".to_string(),
      model: observation((true, false), false, vec![event("error", "c", "c"), event("error", "p", "c")], &[]),
      actor_system: observation((true, false), false, vec![event("error", "p", "c")], &[]),
    })
  );
}

#[test]
fn replay_rejects_a_user_guardian_without_its_hook() {
  let run = traces(include_str!("escalate_supervision_no_user_hook_traces.json"))
    .the_user_hook_runs_for_every_top_level_end_test
    .expect("the mutant keeps the run");
  assert_eq!(
    first_difference(&run),
    Some(Difference {
      action: "stopP".to_string(),
      model: observation((false, false), false, Vec::new(), &[]),
      actor_system: observation((false, false), false, Vec::new(), &["p"]),
    })
  );
}

#[test]
fn replay_rejects_an_escalation_that_wraps_the_cause() {
  let run = traces(include_str!("escalate_supervision_wrap_escalated_cause_traces.json"))
    .an_escalated_failure_keeps_the_childs_cause_test
    .expect("the mutant keeps the run");
  assert_eq!(
    first_difference(&run),
    Some(Difference {
      action: "failC(DEscalate, DStop)".to_string(),
      model: observation((false, false), false, vec![event("error", "p", "pWrap")], &["p"]),
      actor_system: observation((false, false), false, vec![event("error", "p", "c")], &["p"]),
    })
  );
}

#[test]
fn replay_rejects_a_guardian_that_survives_a_throwing_decider() {
  let mut run = fixed().a_throwing_user_decider_stops_the_user_guardian_test.expect("the run is in the fixture");
  let failure = run.last_mut().expect("the run reaches the throwing decider");
  assert_eq!(failure.action, "failC(DPanic, DPanic)");
  assert!(failure.observed.user_down);
  failure.observed.user_down = false;

  let events = vec![event("error", "provider", "guardian"), event("error", "user", "userDecider")];
  assert_eq!(
    first_difference(&run),
    Some(Difference {
      action: "failC(DPanic, DPanic)".to_string(),
      model: observation((false, false), false, events.clone(), &["p"]),
      actor_system: observation((false, false), true, events, &["p"]),
    })
  );
}
