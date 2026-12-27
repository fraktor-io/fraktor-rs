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

//! Real-path `quint-connect` MBT replay of
//! `crates/actor/kernel/specs/interface/restart_stash_overflow_contract.qnt` (#2619).

use core::any::TypeId;
use std::{
  any::Any,
  cell::RefCell,
  collections::BTreeMap,
  panic::{catch_unwind, AssertUnwindSafe},
  rc::Rc,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::FatalErrorSettings, ActorSystem},
    dispatch_settings::{DispatchSettings, MailboxDefinition},
    logging::{EventSink, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  message::{Message, MessageEnvelope},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/restart_stash_overflow_contract.qnt";
const SEED: &str = "0x2619";

struct Nameless;

impl MessageEnvelope for Nameless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    panic!("no message type")
  }
}

#[derive(Default)]
struct ErrorCollector {
  entries: Mutex<Vec<String>>,
}

impl EventSink for ErrorCollector {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      let source = event.log_source();
      let message = event.message().unwrap_or_default();
      let cause = event.cause_message().unwrap_or_default();
      self.entries.lock().expect("errors").push(format!("{source}|{message}|{cause}"));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct StashRestartActor {
  events: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for StashRestartActor {
  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.events.lock().unwrap().push("post_restart");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Nameless>() {
      self.events.lock().unwrap().push("stashed");
      context.stash()?;
    } else if message.downcast_ref::<&'static str>() == Some(&"fail") {
      context.self_ref().tell("fill", context.self_ref().no_sender());
      panic!("boom");
    } else if message.downcast_ref::<&'static str>() == Some(&"after") {
      self.events.lock().unwrap().push("after");
    }
    Ok(())
  }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ComparedState {
  system_alive: bool,
  restarts: i64,
  stashed_count: i64,
  pre_restart_errors: i64,
  uncaught_errors: i64,
  delivered_after_restart: i64,
  last_action: String,
  #[serde(skip)]
  trail: Option<Rc<RefCell<Trail>>>,
}

impl ComparedState {
  fn differing_fields(&self, other: &Self) -> Vec<&'static str> {
    let mut fields = Vec::new();
    if self.system_alive != other.system_alive {
      fields.push("systemAlive");
    }
    if self.restarts != other.restarts {
      fields.push("restarts");
    }
    if self.stashed_count != other.stashed_count {
      fields.push("stashedCount");
    }
    if self.pre_restart_errors != other.pre_restart_errors {
      fields.push("preRestartErrors");
    }
    if self.uncaught_errors != other.uncaught_errors {
      fields.push("uncaughtErrors");
    }
    if self.delivered_after_restart != other.delivered_after_restart {
      fields.push("deliveredAfterRestart");
    }
    if self.last_action != other.last_action {
      fields.push("lastAction");
    }
    fields
  }
}

struct Harness {
  system: ActorSystem,
  actor: ActorRef,
  errors: Arc<ErrorCollector>,
  events: Arc<Mutex<Vec<&'static str>>>,
  stashed_count: i64,
  last_action: String,
}

impl Harness {
  fn new() -> Self {
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("bounded-1", MailboxDefinition::bounded(1, 10));
    let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false)).with_setup(settings);
    let mut system = ActorSystem::with_setup("RestartStashMbt", Arc::new(ChannelBoundary::new()), setup);
    let errors = Arc::new(ErrorCollector::default());
    system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
    let events = Arc::new(Mutex::new(Vec::new()));
    let actor = system
      .actor_of_named(
        Props::new({
          let events = Arc::clone(&events);
          move || StashRestartActor { events: Arc::clone(&events) }
        })
        .with_dispatcher("bounded-1"),
        "restarting",
      )
      .expect("free name");
    system.run_until_idle();
    Self { system, actor, errors, events, stashed_count: 0, last_action: String::from("init") }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "stashPanickingEnvelope" => {
        self.actor.tell(Message::from_envelope(Nameless), self.actor.no_sender());
        self.system.run_until_idle();
        self.stashed_count = 1;
        self.last_action = String::from("stash_panicking");
      },
      | "failWithFullMailbox" | "mutantTerminatesSystemOnUnstashPanic" | "mutantSkipsPreRestartError" => {
        self.actor.tell("fail", self.actor.no_sender());
        let unwound = catch_unwind(AssertUnwindSafe(|| self.system.run_until_idle())).is_err();
        assert!(!unwound, "unstash overflow panic during restart must not unwind");
        self.stashed_count = 0;
        self.last_action = String::from("fail_with_full_mailbox");
      },
      | "sendAfterRestart" => {
        self.actor.tell("after", self.actor.no_sender());
        self.system.run_until_idle();
        self.last_action = String::from("send_after_restart");
      },
      | "stayIdle" => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
  }

  fn observe(&self) -> ComparedState {
    let events = self.events.lock().unwrap();
    let restarts = events.iter().filter(|&&e| e == "post_restart").count() as i64;
    let delivered_after_restart = events.iter().filter(|&&e| e == "after").count() as i64;
    let logged = self.errors.entries.lock().unwrap();
    let pre_restart_errors = logged
      .iter()
      .filter(|entry| {
        entry.contains("fraktor://RestartStashMbt/user/restarting")
          && entry.contains("no message type")
          && entry.contains("exception in preRestart")
      })
      .count() as i64;
    let uncaught_errors = logged.iter().filter(|entry| entry.contains("Uncaught error from thread")).count() as i64;
    ComparedState {
      system_alive: !self.system.is_terminated(),
      restarts,
      stashed_count: self.stashed_count,
      pre_restart_errors,
      uncaught_errors,
      delivered_after_restart,
      last_action: self.last_action.clone(),
      trail: None,
    }
  }
}

#[derive(Debug, Default)]
struct Trail {
  step_index: usize,
  last_action: String,
  steps_replayed: usize,
  differences: BTreeMap<(usize, String), Vec<&'static str>>,
}

impl PartialEq for ComparedState {
  fn eq(&self, other: &Self) -> bool {
    let (model, actual, trail) = match (&self.trail, &other.trail) {
      | (Some(trail), None) => (other, self, trail),
      | (None, Some(trail)) => (self, other, trail),
      | _ => return self.differing_fields(other).is_empty(),
    };
    let mut trail = trail.borrow_mut();
    let fields = model.differing_fields(actual);
    if !fields.is_empty() {
      let key = (trail.step_index, trail.last_action.clone());
      trail.differences.insert(key, fields);
    }
    true
  }
}

#[derive(Default)]
struct ReplayDriver {
  harness: Option<Harness>,
  trail: Rc<RefCell<Trail>>,
}

impl ItfReplayDriver for ReplayDriver {
  type State = ComparedState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "init" {
      self.harness = Some(Harness::new());
      let mut trail = self.trail.borrow_mut();
      trail.step_index = 0;
      trail.last_action = step.action_taken().to_owned();
    } else {
      {
        let mut trail = self.trail.borrow_mut();
        trail.step_index += 1;
        trail.steps_replayed += 1;
        trail.last_action = step.action_taken().to_owned();
      }
      self.harness.as_mut().expect("init before step").apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplayDriver {
  type State = ComparedState;

  fn config() -> DriverConfig {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<ReplayDriver> for ComparedState {
  fn from_driver(driver: &ReplayDriver) -> QuintResult<Self> {
    let mut state = driver.harness.as_ref().map(Harness::observe).unwrap_or_default();
    state.trail = Some(Rc::clone(&driver.trail));
    Ok(state)
  }
}

fn replay_action(step_action: &str, max_samples: usize, max_steps: usize) -> Trail {
  let driver = ReplayDriver::default();
  let trail = Rc::clone(&driver.trail);
  let config = TestRunner {
    test_name: format!("restart_stash_overflow {step_action}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from("restart_stash_overflow_contract")),
      init: Some(String::from("init")),
      step: Some(String::from(step_action)),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: String::from(SEED),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{step_action} replay failed: {error:#}"));
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_overflow_matches_quint() {
  let random = replay_action("step", 6, 6);
  assert!(random.steps_replayed >= 6, "random trace must replay steps");
  assert_eq!(random.differences, BTreeMap::new(), "random replay diverged: {:?}", random.differences);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_stash_overflow_rejects_mutants() {
  let term_trail = replay_action("stepMutantTerminatesSystem", 1, 2);
  let expected_term = BTreeMap::from([(
    (2, String::from("mutantTerminatesSystemOnUnstashPanic")),
    vec!["systemAlive", "restarts", "preRestartErrors", "uncaughtErrors"],
  )]);
  assert_eq!(
    term_trail.differences, expected_term,
    "stepMutantTerminatesSystem: divergence must match step, action, and fields"
  );

  let skip_trail = replay_action("stepMutantSkipsPreRestartError", 1, 2);
  let expected_skip = BTreeMap::from([((2, String::from("mutantSkipsPreRestartError")), vec!["preRestartErrors"])]);
  assert_eq!(
    skip_trail.differences, expected_skip,
    "stepMutantSkipsPreRestartError: divergence must match step, action, and field"
  );
}
